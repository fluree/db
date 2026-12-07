//! Datalog rules that read edge annotations (claims), and the loud-rejection
//! contract of the rules engine.
//!
//! Scenario: two sources make independently identified claims about the same
//! fact — `alice knows bob` with confidence 0.8 from source A and 0.9 from
//! source B — and a rule derives `trustedKnows` from claims above a threshold.
//! Before the executor-backed engine, every one of these rule shapes silently
//! derived nothing (JSON-LD `@annotation` parsed as a bogus predicate; the
//! SPARQL forms were rejected in a log line the caller never saw).

use crate::support;
use crate::support::{genesis_ledger, normalize_rows, MemoryFluree, MemoryLedger};
use fluree_db_api::FlureeBuilder;
use serde_json::json;

/// Four claims over three edges: alice→bob (0.8 from A, 0.9 from B),
/// bob→carol (0.5 from A), carol→dave (0.95 from B).
async fn claims_ledger(fluree: &MemoryFluree, name: &str) -> MemoryLedger {
    let ledger0 = genesis_ledger(fluree, name).await;
    let data = json!({
        "@context": {"ex": "http://example.org/"},
        "@graph": [
            {"@id": "ex:alice", "ex:knows": {"@id": "ex:bob",
                "@annotation": {"@id": "ex:claim1", "ex:confidence": 0.8, "ex:source": {"@id": "ex:sourceA"}}}},
            {"@id": "ex:alice", "ex:knows": {"@id": "ex:bob",
                "@annotation": {"@id": "ex:claim2", "ex:confidence": 0.9, "ex:source": {"@id": "ex:sourceB"}}}},
            {"@id": "ex:bob", "ex:knows": {"@id": "ex:carol",
                "@annotation": {"@id": "ex:claim3", "ex:confidence": 0.5, "ex:source": {"@id": "ex:sourceA"}}}},
            {"@id": "ex:carol", "ex:knows": {"@id": "ex:dave",
                "@annotation": {"@id": "ex:claim4", "ex:confidence": 0.95, "ex:source": {"@id": "ex:sourceB"}}}}
        ]
    });
    fluree.insert(ledger0, &data).await.unwrap().ledger
}

async fn trusted_pairs(
    fluree: &MemoryFluree,
    ledger: &MemoryLedger,
    rules: serde_json::Value,
) -> Vec<serde_json::Value> {
    let q = json!({
        "@context": {"ex": "http://example.org/", "f": "https://ns.flur.ee/db#"},
        "select": ["?a", "?b"],
        "where": {"@id": "?a", "ex:trustedKnows": {"@id": "?b"}},
        "reasoning": "datalog",
        "rules": rules
    });
    let rows = support::query_jsonld(fluree, ledger, &q)
        .await
        .unwrap()
        .to_jsonld(&ledger.snapshot)
        .unwrap();
    let mut results = normalize_rows(&rows);
    results.sort_by_key(ToString::to_string);
    results
}

fn expected_trusted() -> Vec<serde_json::Value> {
    // claim2 (0.9) and claim4 (0.95) clear 0.85; claim1 (0.8) and claim3 (0.5) do not.
    let mut v = vec![
        json!(["ex:alice", "ex:bob"]),
        json!(["ex:carol", "ex:dave"]),
    ];
    v.sort_by_key(ToString::to_string);
    v
}

// =============================================================================
// Rule bodies that read claims
// =============================================================================

#[tokio::test]
async fn jsonld_rule_reads_inline_annotation() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger = claims_ledger(&fluree, "rules/annotations/inline").await;
    let rules = json!([{
        "@context": {"ex": "http://example.org/"},
        "where": [
            {"@id": "?a", "ex:knows": {"@id": "?b", "@annotation": {"ex:confidence": "?c"}}},
            ["filter", "(> ?c 0.85)"]
        ],
        "insert": {"@id": "?a", "ex:trustedKnows": {"@id": "?b"}}
    }]);
    assert_eq!(
        trusted_pairs(&fluree, &ledger, rules).await,
        expected_trusted()
    );
}

#[tokio::test]
async fn jsonld_rule_reads_claim_first_via_reifies() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger = claims_ledger(&fluree, "rules/annotations/reifies").await;
    // Claim-first: start from the claim's metadata and walk back to the edge.
    let rules = json!([{
        "@context": {"ex": "http://example.org/"},
        "where": [
            {"ex:confidence": "?c", "ex:source": {"@id": "ex:sourceB"},
             "@reifies": {"@id": "?a", "ex:knows": {"@id": "?b"}}},
            ["filter", "(> ?c 0.85)"]
        ],
        "insert": {"@id": "?a", "ex:trustedKnows": {"@id": "?b"}}
    }]);
    assert_eq!(
        trusted_pairs(&fluree, &ledger, rules).await,
        expected_trusted()
    );
}

#[tokio::test]
async fn sparql_rule_reads_annotation_tail() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger = claims_ledger(&fluree, "rules/annotations/sparql-tail").await;
    let rules = json!([{
        "@type": "f:sparql",
        "@value": "PREFIX ex: <http://example.org/> \
                   CONSTRUCT { ?a ex:trustedKnows ?b } \
                   WHERE { ?a ex:knows ?b {| ex:confidence ?c |} FILTER(?c > 0.85) }"
    }]);
    assert_eq!(
        trusted_pairs(&fluree, &ledger, rules).await,
        expected_trusted()
    );
}

#[tokio::test]
async fn sparql_rule_joins_the_reifier_as_a_subject() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger = claims_ledger(&fluree, "rules/annotations/sparql-reifier-var").await;
    // Bind the reifier and read its properties as ordinary triples.
    let rules = json!([{
        "@type": "f:sparql",
        "@value": "PREFIX ex: <http://example.org/> \
                   CONSTRUCT { ?a ex:trustedKnows ?b } \
                   WHERE { ?a ex:knows ?b ~ ?claim . ?claim ex:confidence ?c ; ex:source ?src \
                           FILTER(?c > 0.85 && ?src = ex:sourceB) }"
    }]);
    assert_eq!(
        trusted_pairs(&fluree, &ledger, rules).await,
        expected_trusted()
    );
}

#[tokio::test]
async fn sparql_rule_reads_rdf_reifies_triple_term() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger = claims_ledger(&fluree, "rules/annotations/rdf-reifies").await;
    let rules = json!([{
        "@type": "f:sparql",
        "@value": "PREFIX ex: <http://example.org/> \
                   PREFIX rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#> \
                   CONSTRUCT { ?a ex:trustedKnows ?b } \
                   WHERE { ?claim rdf:reifies <<( ?a ex:knows ?b )>> ; ex:confidence ?c \
                           FILTER(?c > 0.85) }"
    }]);
    assert_eq!(
        trusted_pairs(&fluree, &ledger, rules).await,
        expected_trusted()
    );
}

#[tokio::test]
async fn stored_rule_reads_annotations_and_is_walkable_by_property_path() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger = claims_ledger(&fluree, "rules/annotations/stored").await;
    let rule_data = json!({
        "@context": {"ex": "http://example.org/", "f": "https://ns.flur.ee/db#"},
        "@id": "ex:trustedRule",
        "f:rule": {
            "@type": "f:sparql",
            "@value": "PREFIX ex: <http://example.org/> \
                       CONSTRUCT { ?a ex:trustedKnows ?b } \
                       WHERE { ?a ex:knows ?b {| ex:confidence ?c |} FILTER(?c > 0.85) }"
        }
    });
    let ledger = fluree.insert(ledger, &rule_data).await.unwrap().ledger;

    // The stored rule applies with only `reasoning: datalog`.
    assert_eq!(
        trusted_pairs(&fluree, &ledger, json!([])).await,
        expected_trusted()
    );

    // A derived predicate is walkable with a property path (the derived
    // overlay feeds path evaluation; pinned here because nothing else does).
    // Add a trusted claim on bob→carol so alice reaches dave in three trusted hops.
    let more = json!({
        "@context": {"ex": "http://example.org/"},
        "@id": "ex:bob", "ex:knows": {"@id": "ex:carol",
            "@annotation": {"@id": "ex:claim5", "ex:confidence": 0.99, "ex:source": {"@id": "ex:sourceB"}}}
    });
    let ledger = fluree.insert(ledger, &more).await.unwrap().ledger;
    let q = json!({
        "@context": {"ex": "http://example.org/", "trusted+": {"@path": ["+", "ex:trustedKnows"]}},
        "select": "?x",
        "where": {"@id": "ex:alice", "trusted+": {"@id": "?x"}},
        "reasoning": "datalog"
    });
    let rows = support::query_jsonld(&fluree, &ledger, &q)
        .await
        .unwrap()
        .to_jsonld(&ledger.snapshot)
        .unwrap();
    let mut reach = normalize_rows(&rows);
    reach.sort_by_key(ToString::to_string);
    assert_eq!(
        reach,
        vec![json!("ex:bob"), json!("ex:carol"), json!("ex:dave")],
        "the derived predicate must be walkable transitively"
    );
}

#[tokio::test]
async fn query_time_rule_body_may_use_union_bind_and_full_filters() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger = claims_ledger(&fluree, "rules/annotations/rich-body").await;
    // UNION over the two trusted sources, BIND of a derived score, and a
    // compound filter — none of which the old restricted rule language had.
    let rules = json!([{
        "@type": "f:sparql",
        "@value": "PREFIX ex: <http://example.org/> \
                   CONSTRUCT { ?a ex:trustedKnows ?b } \
                   WHERE { { ?a ex:knows ?b {| ex:confidence ?c ; ex:source ex:sourceB |} } \
                           UNION { ?a ex:knows ?b {| ex:confidence ?c ; ex:source ex:sourceA |} } \
                           BIND(?c * 100 AS ?pct) FILTER(?pct > 85 && ?pct <= 100) }"
    }]);
    assert_eq!(
        trusted_pairs(&fluree, &ledger, rules).await,
        expected_trusted()
    );
}

// =============================================================================
// Loud rejection
// =============================================================================

// =============================================================================
// JSON-LD classification (#1558): the body goes through the standard parser
// =============================================================================

#[tokio::test]
async fn jsonld_rule_expands_bare_context_mapped_keys_and_types() {
    // A bare term (`knows`) and a bare class (`Person`) defined directly in the
    // rule's @context — plain JSON-LD convention — must resolve exactly like
    // their prefixed spellings. The old rule parser encoded them literally and
    // silently matched nothing.
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger0 = genesis_ledger(&fluree, "rules/annotations/bare-terms").await;
    let data = json!({
        "@context": {"ex": "http://example.org/"},
        "@graph": [
            {"@id": "ex:alice", "@type": "ex:Person", "ex:knows": {"@id": "ex:bob"}},
            {"@id": "ex:bob", "@type": "ex:Robot", "ex:knows": {"@id": "ex:carol"}}
        ]
    });
    let ledger = fluree.insert(ledger0, &data).await.unwrap().ledger;
    let rules = json!([{
        "@context": {
            "ex": "http://example.org/",
            "knows": "http://example.org/knows",
            "Person": "http://example.org/Person"
        },
        "where": {"@id": "?a", "@type": "Person", "knows": {"@id": "?b"}},
        "insert": {"@id": "?a", "ex:trustedKnows": {"@id": "?b"}}
    }]);
    assert_eq!(
        trusted_pairs(&fluree, &ledger, rules).await,
        vec![json!(["ex:alice", "ex:bob"])],
        "only the Person's edge derives"
    );
}

#[tokio::test]
async fn jsonld_rule_with_a_stray_keyword_key_is_rejected_not_fabricated() {
    // `@reverse` is a JSON-LD keyword, not a predicate; the old parser minted
    // a predicate literally named "@reverse" and the rule matched nothing.
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger = claims_ledger(&fluree, "rules/annotations/keyword-key").await;
    let rules = json!([{
        "@context": {"ex": "http://example.org/"},
        "where": {"@id": "?a", "@reverse": {"ex:knows": {"@id": "?b"}}},
        "insert": {"@id": "?a", "ex:trustedKnows": {"@id": "?b"}}
    }]);
    let message = rejection(&fluree, &ledger, rules).await;
    assert!(
        message.contains("@reverse"),
        "unexpected rejection message: {message}"
    );
}

async fn rejection(
    fluree: &MemoryFluree,
    ledger: &MemoryLedger,
    rules: serde_json::Value,
) -> String {
    let q = json!({
        "@context": {"ex": "http://example.org/", "f": "https://ns.flur.ee/db#"},
        "select": ["?a", "?b"],
        "where": {"@id": "?a", "ex:trustedKnows": {"@id": "?b"}},
        "reasoning": "datalog",
        "rules": rules
    });
    support::query_jsonld(fluree, ledger, &q)
        .await
        .expect_err("the rule must be rejected and the query must fail")
        .to_string()
}

#[tokio::test]
async fn optional_in_a_jsonld_rule_body_is_rejected_by_name() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger = claims_ledger(&fluree, "rules/reject/optional").await;
    let message = rejection(
        &fluree,
        &ledger,
        json!([{
            "@context": {"ex": "http://example.org/"},
            "where": [
                {"@id": "?a", "ex:knows": {"@id": "?b"}},
                ["optional", {"@id": "?a", "ex:name": "?n"}]
            ],
            "insert": {"@id": "?a", "ex:trustedKnows": {"@id": "?b"}}
        }]),
    )
    .await;
    assert!(
        message.contains("OPTIONAL"),
        "must name the construct: {message}"
    );
}

#[tokio::test]
async fn bang_exists_negates_like_not_exists() {
    // #1786's defect class has two spellings. `NOT EXISTS { … }` lowers to
    // `Exists { negated: true }`; `!EXISTS { … }` lowers to `Not` wrapping a
    // plain `Exists`. Negation is now supported, but only stratified, so the
    // second spelling must be seen as negation too: applied over facts the
    // rule cannot derive, and refused over its own conclusions, where the
    // answer would depend on evaluation order.
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger = claims_ledger(&fluree, "rules/bang-exists").await;
    let pairs = trusted_pairs(
        &fluree,
        &ledger,
        json!([{
            "@type": "f:sparql",
            "@value": "PREFIX ex: <http://example.org/> \
                       CONSTRUCT { ?a ex:trustedKnows ?b } \
                       WHERE { ?a ex:knows ?b . FILTER(!EXISTS { ?b ex:knows ?c }) }"
        }]),
    )
    .await;
    assert_eq!(pairs, vec![json!(["ex:carol", "ex:dave"])]);

    let message = rejection(
        &fluree,
        &ledger,
        json!([{
            "@type": "f:sparql",
            "@value": "PREFIX ex: <http://example.org/> \
                       CONSTRUCT { ?a ex:trustedKnows ?b } \
                       WHERE { ?a ex:knows ?b . FILTER(!EXISTS { ?b ex:trustedKnows ?c }) }"
        }]),
    )
    .await;
    assert!(
        message.contains(
            "negates http://example.org/trustedKnows facts, which depend on its own conclusions"
        ),
        "unexpected rejection message: {message}"
    );
}

#[tokio::test]
async fn typed_literals_in_a_rule_head_are_coerced_to_their_datatype() {
    // A head used to write the value exactly as spelled, tagged with a
    // datatype it did not match: `{"@value": "2024-01-01", "@type": "xsd:date"}`
    // derived a string labelled `xsd:date`. `DATATYPE()` said date while
    // `YEAR()` was unbound — the same value asserted through a transaction
    // coerces, so the derived fact did not even dedup against it. `YEAR()` is
    // the sharpest probe: it binds only for a real date.
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger = claims_ledger(&fluree, "rules/head-typed-literal").await;
    let q = json!({
        "@context": {"ex": "http://example.org/", "xsd": "http://www.w3.org/2001/XMLSchema#"},
        "select": ["?y"],
        "where": [
            {"@id": "ex:alice", "ex:joined": "?d"},
            ["bind", "?y", "(year ?d)"]
        ],
        "reasoning": "datalog",
        "rules": [{
            "@context": {"ex": "http://example.org/", "xsd": "http://www.w3.org/2001/XMLSchema#"},
            "where": {"@id": "?a", "ex:knows": {"@id": "?b"}},
            "insert": {"@id": "?a", "ex:joined": {"@value": "2024-01-01", "@type": "xsd:date"}}
        }]
    });
    let rows = support::query_jsonld(&fluree, &ledger, &q)
        .await
        .expect("query over the derived date")
        .to_jsonld(&ledger.snapshot)
        .unwrap();
    let cell = rows[0].as_array().map_or(&rows[0], |r| &r[0]);
    assert_eq!(
        cell.as_i64(),
        Some(2024),
        "YEAR() must bind on the derived date, which it only does for a real \
         xsd:date rather than a string wearing its label: {rows}"
    );
}

#[tokio::test]
async fn a_rule_head_keeps_a_base_direction() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger = claims_ledger(&fluree, "rules/head-direction").await;
    let q = json!({
        "@context": {"ex": "http://example.org/"},
        "select": ["?t"],
        "where": {"@id": "ex:alice", "ex:title": "?t"},
        "reasoning": "datalog",
        "rules": [{
            "@context": {"ex": "http://example.org/"},
            "where": {"@id": "?a", "ex:knows": {"@id": "?b"}},
            "insert": {"@id": "?a", "ex:title": {"@value": "x", "@language": "ar", "@direction": "rtl"}}
        }]
    });
    let rows = support::query_jsonld(&fluree, &ledger, &q)
        .await
        .expect("query over the derived title")
        .to_jsonld(&ledger.snapshot)
        .unwrap();
    let cell = rows[0].as_array().map_or(&rows[0], |r| &r[0]);
    assert_eq!(
        cell,
        &json!({"@value": "x", "@language": "ar", "@direction": "rtl"}),
        "{rows}"
    );
}

#[tokio::test]
async fn a_rule_head_reads_literal_aliases() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger = claims_ledger(&fluree, "rules/head-literal-aliases").await;
    let q = json!({
        "@context": {"ex": "http://example.org/"},
        "select": ["?t"],
        "where": {"@id": "ex:alice", "ex:title": "?t"},
        "reasoning": "datalog",
        "rules": [{
            "@context": {"ex": "http://example.org/", "v": "@value", "l": "@language",
                         "dir": "@direction"},
            "where": {"@id": "?a", "ex:knows": {"@id": "?b"}},
            "insert": {"@id": "?a", "ex:title": {"v": "x", "l": "ar", "dir": "rtl"}}
        }]
    });
    let rows = support::query_jsonld(&fluree, &ledger, &q)
        .await
        .expect("query over the derived title")
        .to_jsonld(&ledger.snapshot)
        .unwrap();
    let cell = rows[0].as_array().map_or(&rows[0], |r| &r[0]);
    assert_eq!(
        cell,
        &json!({"@value": "x", "@language": "ar", "@direction": "rtl"}),
        "{rows}"
    );
}

#[tokio::test]
async fn a_head_literal_its_datatype_rejects_fails_the_rule() {
    // Coercion is also a validity check: a value the declared datatype cannot
    // accept would otherwise be stored mislabelled.
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger = claims_ledger(&fluree, "rules/head-bad-literal").await;
    let message = rejection(
        &fluree,
        &ledger,
        json!([{
            "@context": {"ex": "http://example.org/", "xsd": "http://www.w3.org/2001/XMLSchema#"},
            "where": {"@id": "?a", "ex:knows": {"@id": "?b"}},
            "insert": {"@id": "?a", "ex:joined": {"@value": "not-a-date", "@type": "xsd:date"}}
        }]),
    )
    .await;
    assert!(
        message.contains("date"),
        "unexpected rejection message: {message}"
    );
}

#[tokio::test]
async fn exists_outside_a_positive_position_is_rejected() {
    // Counting `Not` wrappers is not enough: a truth value can be negated by
    // anything that reads it. Each of these derived facts under a parity-only
    // check, and each is negation — the first by comparison, the second by a
    // branch, the third by carrying the value into a variable and negating it
    // somewhere the walk cannot follow.
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger = claims_ledger(&fluree, "rules/reject/exists-positions").await;
    for (label, body) in [
        (
            "compared against a boolean",
            "?a ex:knows ?b . FILTER(EXISTS { ?b ex:knows ?c } = false)",
        ),
        (
            "an IF branch",
            "?a ex:knows ?b . FILTER(IF(EXISTS { ?b ex:knows ?c }, false, true))",
        ),
        (
            "bound to a variable, negated later",
            "?a ex:knows ?b . BIND(EXISTS { ?b ex:knows ?c } AS ?e) FILTER(!?e)",
        ),
    ] {
        let message = rejection(
            &fluree,
            &ledger,
            json!([{
                "@type": "f:sparql",
                "@value": format!(
                    "PREFIX ex: <http://example.org/> \
                     CONSTRUCT {{ ?a ex:trustedKnows ?b }} WHERE {{ {body} }}"
                )
            }]),
        )
        .await;
        assert!(
            message.contains("EXISTS"),
            "{label}: unexpected rejection message: {message}"
        );
    }
}

#[tokio::test]
async fn exists_under_and_or_stays_allowed() {
    // The rule is positional, not a ban: AND and OR pass a truth value
    // through unchanged, so an EXISTS under them is still monotone and must
    // still run. Without this, the rejection tests above would also pass
    // against a blanket ban on EXISTS.
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger = claims_ledger(&fluree, "rules/allow/exists-under-and").await;
    let rules = json!([{
        "@type": "f:sparql",
        "@value": "PREFIX ex: <http://example.org/> \
                   CONSTRUCT { ?a ex:trustedKnows ?b } \
                   WHERE { ?a ex:knows ?b {| ex:confidence ?c |} \
                           FILTER(?c > 0.85 && EXISTS { ?a ex:knows ?b }) }"
    }]);
    assert_eq!(
        trusted_pairs(&fluree, &ledger, rules).await,
        expected_trusted()
    );
}

#[tokio::test]
async fn double_negated_exists_stays_allowed() {
    // The check tracks the PARITY of the `Not` wrappers rather than banning
    // `Exists` outright: `!!EXISTS` is monotone, so it must still run. A
    // blanket ban would pass the test above while quietly removing a legal
    // construct.
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger = claims_ledger(&fluree, "rules/allow/double-negated-exists").await;
    let rules = json!([{
        "@type": "f:sparql",
        "@value": "PREFIX ex: <http://example.org/> \
                   CONSTRUCT { ?a ex:trustedKnows ?b } \
                   WHERE { ?a ex:knows ?b {| ex:confidence ?c |} \
                           FILTER(?c > 0.85 && !(!EXISTS { ?a ex:knows ?b })) }"
    }]);
    assert_eq!(
        trusted_pairs(&fluree, &ledger, rules).await,
        expected_trusted()
    );
}

#[tokio::test]
async fn subquery_aggregate_over_its_own_conclusions_is_rejected() {
    // An aggregating sub-SELECT used to compute counts inside the fixpoint,
    // over facts still being derived. Aggregates are now stratified: a rule
    // may count only what is complete before it runs, so counting its own
    // head predicate is refused, naming the cycle.
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger = claims_ledger(&fluree, "rules/reject/subquery-group-by").await;
    let message = rejection(
        &fluree,
        &ledger,
        json!([{
            "@type": "f:sparql",
            "@value": "PREFIX ex: <http://example.org/> \
                       CONSTRUCT { ?a ex:trustedKnows ?b } \
                       WHERE { { SELECT ?a (COUNT(?b) AS ?n) WHERE { ?a ex:trustedKnows ?b } \
                                 GROUP BY ?a } ?a ex:knows ?b }"
        }]),
    )
    .await;
    assert!(
        message.contains(
            "aggregates http://example.org/trustedKnows facts, which depend on its own conclusions"
        ),
        "unexpected rejection message: {message}"
    );
}

#[tokio::test]
async fn subquery_limit_in_a_rule_body_is_rejected() {
    // Worse than unsupported: which row survives a LIMIT depends on what has
    // been derived so far, so the rule's output changes with round order.
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger = claims_ledger(&fluree, "rules/reject/subquery-limit").await;
    let message = rejection(
        &fluree,
        &ledger,
        json!([{
            "@type": "f:sparql",
            "@value": "PREFIX ex: <http://example.org/> \
                       CONSTRUCT { ?a ex:trustedKnows ?b } \
                       WHERE { { SELECT ?a ?b WHERE { ?a ex:knows ?b } LIMIT 1 } }"
        }]),
    )
    .await;
    assert!(
        message.contains("LIMIT") && message.contains("subquery"),
        "unexpected rejection message: {message}"
    );
}

#[tokio::test]
async fn body_level_limit_is_rejected_rather_than_silently_cleared() {
    // `build_rule` clears the rule body's own modifiers before execution, so
    // without a check a LIMIT would run as though it had not been written.
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger = claims_ledger(&fluree, "rules/reject/body-limit").await;
    let message = rejection(
        &fluree,
        &ledger,
        json!([{
            "@type": "f:sparql",
            "@value": "PREFIX ex: <http://example.org/> \
                       CONSTRUCT { ?a ex:trustedKnows ?b } \
                       WHERE { ?a ex:knows ?b } LIMIT 1"
        }]),
    )
    .await;
    assert!(
        message.contains("LIMIT"),
        "unexpected rejection message: {message}"
    );
}

#[tokio::test]
async fn head_var_bound_only_in_a_filter_is_rejected() {
    // Range restriction asks which variables a matched row BINDS. It was
    // reading `referenced_vars`, which includes filter operands by design, so
    // a head variable the body only mentions inside a FILTER passed the check
    // and then derived nothing at runtime, silently.
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger = claims_ledger(&fluree, "rules/reject/filter-only-head-var").await;
    let message = rejection(
        &fluree,
        &ledger,
        json!([{
            "@context": {"ex": "http://example.org/"},
            "where": [
                {"@id": "?a", "ex:knows": {"@id": "?b"}},
                ["filter", "(> ?x 0)"]
            ],
            "insert": {"@id": "?a", "ex:trustedKnows": "?x"}
        }]),
    )
    .await;
    assert!(
        message.contains("?x"),
        "unexpected rejection message: {message}"
    );
}

#[tokio::test]
async fn not_exists_in_a_rule_body_is_applied_not_ignored() {
    // Issue #1786: `["not-exists", …]` used to be silently ignored, so the
    // rule derived as if the negation were not there. It was then rejected;
    // now it is evaluated. Bob knows Carol, who knows Dave, so the pair
    // through Carol is excluded.
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger = claims_ledger(&fluree, "rules/not-exists").await;
    let pairs = trusted_pairs(
        &fluree,
        &ledger,
        json!([{
            "@context": {"ex": "http://example.org/"},
            "where": [
                {"@id": "?a", "ex:knows": {"@id": "?b"}},
                ["not-exists", {"@id": "?b", "ex:knows": {"@id": "ex:dave"}}]
            ],
            "insert": {"@id": "?a", "ex:trustedKnows": {"@id": "?b"}}
        }]),
    )
    .await;
    assert_eq!(
        pairs,
        vec![
            json!(["ex:alice", "ex:bob"]),
            json!(["ex:carol", "ex:dave"])
        ]
    );
}

#[tokio::test]
async fn annotation_in_a_rule_head_is_rejected_by_name() {
    // Reifier minting in heads is a follow-up (docs/design/rules-engine.md);
    // until then the gap is loud rather than silently deriving nothing.
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger = claims_ledger(&fluree, "rules/reject/head-annotation").await;
    let message = rejection(&fluree, &ledger, json!([{
        "@context": {"ex": "http://example.org/"},
        "where": {"@id": "?a", "ex:knows": {"@id": "?b", "@annotation": {"@id": "?claim"}}},
        "insert": {"@id": "?a", "ex:trustedKnows": {"@id": "?b", "@annotation": {"ex:derivedFrom": {"@id": "?claim"}}}}
    }])).await;
    assert!(
        message.contains("@annotation"),
        "must name the construct: {message}"
    );
}

#[tokio::test]
async fn sparql_rule_with_minus_is_rejected_by_name() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger = claims_ledger(&fluree, "rules/reject/minus").await;
    let message = rejection(
        &fluree,
        &ledger,
        json!([{
            "@type": "f:sparql",
            "@value": "PREFIX ex: <http://example.org/> \
                       CONSTRUCT { ?a ex:trustedKnows ?b } \
                       WHERE { ?a ex:knows ?b MINUS { ?a ex:blocked ?b } }"
        }]),
    )
    .await;
    assert!(
        message.contains("MINUS"),
        "must name the construct: {message}"
    );
}

// =============================================================================
// Cache and budget
// =============================================================================

#[tokio::test]
async fn datalog_materialization_is_cached_across_identical_queries() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger = claims_ledger(&fluree, "rules/cache").await;
    let rules = json!([{
        "@context": {"ex": "http://example.org/"},
        "where": [
            {"@id": "?a", "ex:knows": {"@id": "?b", "@annotation": {"ex:confidence": "?c"}}},
            ["filter", "(> ?c 0.85)"]
        ],
        "insert": {"@id": "?a", "ex:trustedKnows": {"@id": "?b"}}
    }]);
    let q = json!({
        "@context": {"ex": "http://example.org/"},
        "select": ["?a", "?b"],
        "where": {"@id": "?a", "ex:trustedKnows": {"@id": "?b"}},
        "reasoning": "datalog",
        "rules": rules
    });
    // The hit counter is what makes this test discriminate. Comparing two
    // runs' tallies does not: a recompute on a four-triple ledger reports an
    // identical tally. Asserting the cache is non-empty does not either: under
    // plain `cargo test` any other test in the binary satisfies that.
    //
    // The counter is process-wide, though, and the rest of this binary runs in
    // parallel, so another test's hit lands between any two reads here. A race
    // can only ever ADD hits, never remove them, so the assertions below are
    // written in the direction that survives it: a hit that must happen is
    // `>=`, and a hit that must NOT happen is checked through the tally
    // instead, which is per-query and cannot race.
    let cache = fluree_db_query::reasoning::global_reasoning_cache();
    let hits_before = cache.hits();
    let misses_before = cache.misses();

    let first = support::query_jsonld_tracked(&fluree, &ledger, &q)
        .await
        .unwrap();
    let first_tally = first.reasoning.expect("first run reports reasoning");
    assert_eq!(first_tally.derived_facts, Some(2));
    // Nothing to assert about the counter here: the first run cannot hit its
    // own key, but a parallel test's hit would show up all the same. The
    // tally below carries the real claim.
    assert!(
        !first_tally.capped,
        "the first run must complete, or the cached closure would be partial"
    );

    let second = support::query_jsonld_tracked(&fluree, &ledger, &q)
        .await
        .unwrap();
    let second_tally = second.reasoning.expect("second run reports reasoning");
    assert_eq!(
        second_tally.derived_facts, first_tally.derived_facts,
        "a cache hit must report the cached materialization's tally"
    );
    assert!(
        cache.hits() > hits_before,
        "an identical query must HIT the entry the first run inserted"
    );
    let hits_after_second = cache.hits();

    // A changed rule must miss: the key folds a content hash of the rule set,
    // so editing a rule cannot serve the previous materialization.
    let mut wider = q.clone();
    // 0.4 rather than 0.5: it has to admit a claim on a THIRD edge
    // (bob->carol at 0.5). Admitting claim1 (0.8) alone would derive the
    // alice->bob pair a second time and dedup back to the same tally, which
    // would not distinguish a re-materialization from a hit.
    wider["rules"][0]["where"][1] = json!(["filter", "(> ?c 0.4)"]);
    let third = support::query_jsonld_tracked(&fluree, &ledger, &wider)
        .await
        .unwrap();
    let third_tally = third.reasoning.expect("third run reports reasoning");
    assert_eq!(
        third_tally.derived_facts,
        Some(3),
        "the widened filter must re-materialize, not reuse the cached closure"
    );
    // `derived_facts == 3` above is what proves the miss: the cached closure
    // holds two facts, so a hit could not have reported three. The counter is
    // kept as a cross-check in the one direction a race cannot fake — a miss
    // adds no hit of its own, so any increase came from elsewhere.
    assert!(
        cache.misses() > misses_before,
        "a changed rule must MISS rather than serve the previous closure"
    );
    let _ = hits_after_second;
}

#[tokio::test]
async fn fact_budget_bounds_a_single_round() {
    // 40 nodes in a line, `knows` transitive through a recursive rule: the
    // closure is 780 facts. A cap of 50 must stop INSIDE the round that
    // crosses it, not after the round has derived everything.
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger0 = genesis_ledger(&fluree, "rules/budget").await;
    let nodes: Vec<serde_json::Value> = (0..40)
        .map(|i| json!({"@id": format!("ex:n{i}"), "ex:knows": {"@id": format!("ex:n{}", i + 1)}}))
        .collect();
    let data = json!({"@context": {"ex": "http://example.org/"}, "@graph": nodes});
    let ledger = fluree.insert(ledger0, &data).await.unwrap().ledger;
    let q = json!({
        "@context": {"ex": "http://example.org/"},
        "select": ["?a", "?b"],
        "where": {"@id": "?a", "ex:reach": {"@id": "?b"}},
        "reasoning": "datalog",
        "reasoningBudget": {"maxFacts": 50, "maxSeconds": 30},
        "rules": [
            {"@context": {"ex": "http://example.org/"},
             "where": {"@id": "?a", "ex:knows": {"@id": "?b"}},
             "insert": {"@id": "?a", "ex:reach": {"@id": "?b"}}},
            {"@context": {"ex": "http://example.org/"},
             "where": {"@id": "?a", "ex:reach": {"ex:knows": "?c"}},
             "insert": {"@id": "?a", "ex:reach": {"@id": "?c"}}}
        ]
    });
    let tracked = support::query_jsonld_tracked(&fluree, &ledger, &q)
        .await
        .unwrap();
    let tally = tracked.reasoning.expect("reasoning tally");
    assert!(tally.capped, "the budget must cap the closure: {tally:?}");
    assert_eq!(tally.capped_reason.as_deref(), Some("facts"));
    assert!(
        tally.derived_facts.is_some_and(|n| n <= 51),
        "the fact cap must hold within a round, got {:?} derived facts",
        tally.derived_facts
    );
}

// =============================================================================
// IRI operands in JSON-LD filters (fixed at the query level too)
// =============================================================================

#[tokio::test]
async fn jsonld_query_filter_compares_iris_by_identity() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger = claims_ledger(&fluree, "rules/query-iri-filter").await;
    // `(= ?p ex:knows)` used to compare against the string "ex:knows" and
    // match nothing; `(!= ?p ex:knows)` kept every row.
    let q = json!({
        "@context": {"ex": "http://example.org/"},
        "select": ["?a", "?b"],
        "where": [
            {"@id": "?a", "?p": {"@id": "?b"}},
            ["filter", "(= ?p ex:knows)"]
        ]
    });
    let rows = support::query_jsonld(&fluree, &ledger, &q)
        .await
        .unwrap()
        .to_jsonld(&ledger.snapshot)
        .unwrap();
    let mut results = normalize_rows(&rows);
    results.sort_by_key(ToString::to_string);
    let mut expected = vec![
        json!(["ex:alice", "ex:bob"]),
        json!(["ex:bob", "ex:carol"]),
        json!(["ex:carol", "ex:dave"]),
    ];
    expected.sort_by_key(ToString::to_string);
    assert_eq!(results, expected);

    let q_ne = json!({
        "@context": {"ex": "http://example.org/"},
        "select": ["?a", "?p", "?b"],
        "where": [
            {"@id": "?a", "?p": {"@id": "?b"}},
            ["filter", "(!= ?p ex:knows)"]
        ]
    });
    let rows = support::query_jsonld(&fluree, &ledger, &q_ne)
        .await
        .unwrap()
        .to_jsonld(&ledger.snapshot)
        .unwrap();
    let results = normalize_rows(&rows);
    assert!(
        results.iter().all(|r| r[1] != json!("ex:knows")),
        "`!=` against an IRI must exclude that predicate, got {results:?}"
    );
    assert!(
        results.iter().any(|r| r[1] == json!("ex:source")),
        "`!=` against an IRI must keep the other predicates, got {results:?}"
    );
}

#[tokio::test]
async fn unquoted_atoms_are_iris_only_where_terms_are_compared() {
    // An unquoted atom means an IRI in exactly one place: as the operand of an
    // RDF-term identity comparison. Letting the classifier reach every
    // argument position broke string functions, `(count *)` in HAVING, and —
    // worst — changed what a `bind` WRITES. Each row below is a position the
    // classifier must NOT claim.
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger = claims_ledger(&fluree, "rules/atom-positions").await;

    // String functions take strings. `ex:knows` as a string prefix of the
    // predicate's IRI text would match nothing if it were lowered to an IRI,
    // and the comparison would be a type error rather than a false.
    let q = json!({
        "@context": {"ex": "http://example.org/"},
        "select": ["?s"],
        "where": [
            {"@id": "?s", "?p": {"@id": "?o"}},
            ["filter", "(strStarts (str ?p) http://example.org/kn)"]
        ]
    });
    let rows = support::query_jsonld(&fluree, &ledger, &q)
        .await
        .expect("an unquoted URL inside strStarts stays a string")
        .to_jsonld(&ledger.snapshot)
        .unwrap();
    assert_eq!(
        rows.as_array().map(std::vec::Vec::len).unwrap_or(0),
        3,
        "strStarts must still match on the IRI's text: {rows}"
    );

    // `(count *)` in HAVING: `*` is an aggregate marker, not a term.
    let q = json!({
        "@context": {"ex": "http://example.org/"},
        "select": ["?s", "(as (count ?o) ?n)"],
        "where": {"@id": "?s", "ex:knows": {"@id": "?o"}},
        "groupBy": ["?s"],
        "having": "(> (count *) 0)"
    });
    let rows = support::query_jsonld(&fluree, &ledger, &q)
        .await
        .expect("(count *) in HAVING must still parse")
        .to_jsonld(&ledger.snapshot)
        .unwrap();
    assert!(
        rows.as_array().map(std::vec::Vec::len).unwrap_or(0) > 0,
        "HAVING (count *) must keep its groups: {rows}"
    );

    // And the position that decides what a transaction WRITES: a bare URL
    // bound by `bind` is a literal, as it was before 4.2, not a ref.
    let written = fluree
        .insert(
            genesis_ledger(&fluree, "rules/atom-positions-bind").await,
            &json!({"@context": {"ex": "http://example.org/"}, "@id": "ex:a", "ex:seed": 1}),
        )
        .await
        .expect("seed");
    let updated = fluree
        .update(
            written.ledger,
            &json!({
                "@context": {"ex": "http://example.org/"},
                "where": [
                    {"@id": "?s", "ex:seed": "?v"},
                    ["bind", "?link", "http://example.org/home"]
                ],
                "insert": {"@id": "?s", "ex:link": "?link"}
            }),
        )
        .await
        .expect("bind update");
    let rows = support::query_jsonld(
        &fluree,
        &updated.ledger,
        &json!({
            "@context": {"ex": "http://example.org/"},
            "select": ["?l"],
            "where": {"@id": "ex:a", "ex:link": "?l"}
        }),
    )
    .await
    .expect("read back")
    .to_jsonld(&updated.ledger.snapshot)
    .unwrap();
    let cell = rows[0].as_array().map_or(&rows[0], |r| &r[0]);
    assert_eq!(
        cell.as_str(),
        Some("http://example.org/home"),
        "a bound bare URL must be written as a literal, not a ref: {rows}"
    );
}

#[tokio::test]
async fn filter_iri_operand_forms_across_spellings() {
    // What an unquoted atom means in a filter, pinned across every spelling,
    // because the answer differs by form and the difference is silent.
    //
    // The s-expression form has quoting, so it can tell an IRI operand from a
    // string: a prefixed name resolves through the query's `@context`, a bare
    // absolute URL is an IRI, and a quoted value is a string. The array form
    // has no such syntax — every element is a JSON string — so a bare atom is
    // always a string there, and `iri(…)` is the way to mean the IRI. A
    // constant `iri(…)` argument is expanded as an `@id` is, so a prefixed
    // name the `@context` defines works there as the full IRI does.
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger = claims_ledger(&fluree, "rules/filter-forms").await;

    let matching = 3; // alice->bob, bob->carol, carol->dave
    for (label, filter, expected) in [
        (
            "s-expr prefixed name",
            json!(["filter", "(= ?p ex:knows)"]),
            matching,
        ),
        (
            "s-expr absolute URL",
            json!(["filter", "(= ?p http://example.org/knows)"]),
            matching,
        ),
        (
            "s-expr quoted string",
            json!(["filter", "(= ?p \"ex:knows\")"]),
            0,
        ),
        (
            "array bare atom",
            json!(["filter", ["=", "?p", "ex:knows"]]),
            0,
        ),
        // An update writes the IRI `iri` builds, so a constant argument goes
        // through the `@context` as an insert's `@id` does; unexpanded,
        // `ex:knows` would be written as an IRI of its own under an `ex:`
        // scheme. This case matched nothing before that rule.
        (
            "array iri() with a prefixed name, expanded as an @id is",
            json!(["filter", ["=", "?p", ["iri", "ex:knows"]]]),
            matching,
        ),
        (
            "array iri() with an absolute URL",
            json!(["filter", ["=", "?p", ["iri", "http://example.org/knows"]]]),
            matching,
        ),
    ] {
        let q = json!({
            "@context": {"ex": "http://example.org/"},
            "select": ["?s"],
            "where": [{"@id": "?s", "?p": {"@id": "?o"}}, filter]
        });
        let rows = support::query_jsonld(&fluree, &ledger, &q)
            .await
            .unwrap_or_else(|e| panic!("{label}: {e}"))
            .to_jsonld(&ledger.snapshot)
            .unwrap()
            .as_array()
            .map(std::vec::Vec::len)
            .unwrap_or(0);
        assert_eq!(rows, expected, "{label}");
    }
}

#[tokio::test]
async fn iri_operands_resolve_the_same_way_in_every_expression_position() {
    // Three separate gaps in how an unquoted atom becomes an IRI operand.
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger = claims_ledger(&fluree, "rules/atom-consistency").await;

    // 1. Non-hierarchical schemes. Matching `http://` and `https://` by hand
    //    left every other scheme looking like a compact IRI with an undefined
    //    prefix, so it fell back to a string and matched nothing. `did:key:`
    //    is a common shape in policy.
    let extra = json!({
        "@context": {"ex": "http://example.org/"},
        "@id": "ex:alice",
        "ex:controller": {"@id": "did:key:z6MkExample"}
    });
    let ledger = fluree
        .insert(ledger, &extra)
        .await
        .expect("seed a did")
        .ledger;

    let q = json!({
        "@context": {"ex": "http://example.org/"},
        "select": ["?s"],
        "where": [
            {"@id": "?s", "ex:controller": {"@id": "?c"}},
            ["filter", "(= ?c did:key:z6MkExample)"]
        ]
    });
    let rows = support::query_jsonld(&fluree, &ledger, &q)
        .await
        .expect("a did: operand is an IRI")
        .to_jsonld(&ledger.snapshot)
        .unwrap();
    assert_eq!(
        rows.as_array().map(Vec::len).unwrap_or(0),
        1,
        "a `did:` operand must compare as an IRI: {rows}"
    );

    // 2. Keyword aliases. A context may alias a JSON-LD keyword, and
    //    expanding `type:admin` through `{"type": "@type"}` yields
    //    `@typeadmin`, which is not an IRI and can never match. The author
    //    meant the string, so the atom must stay one.
    let q = json!({
        "@context": {"ex": "http://example.org/", "type": "@type"},
        "select": ["?s"],
        "where": [
            {"@id": "?s", "ex:knows": {"@id": "?o"}},
            ["filter", "(= \"type:admin\" type:admin)"]
        ]
    });
    let rows = support::query_jsonld(&fluree, &ledger, &q)
        .await
        .expect("a keyword-aliased prefix stays a string")
        .to_jsonld(&ledger.snapshot)
        .unwrap();
    assert!(
        rows.as_array().map(Vec::len).unwrap_or(0) > 0,
        "`type:admin` under a keyword alias must stay the string it looks like: {rows}"
    );

    // 3. Position consistency. A computed SELECT column parsed its expression
    //    without the `@context`, so `ex:knows` stayed a string there while the
    //    identical comparison in a FILTER became an IRI operand — the computed
    //    column was therefore always false.
    let q = json!({
        "@context": {"ex": "http://example.org/"},
        "select": ["?s", "(as (= ?p ex:knows) ?isKnows)"],
        "where": {"@id": "?s", "?p": {"@id": "?o"}}
    });
    let rows = support::query_jsonld(&fluree, &ledger, &q)
        .await
        .expect("a computed column resolves prefixes too")
        .to_jsonld(&ledger.snapshot)
        .unwrap();
    let any_true = rows
        .as_array()
        .map(|rs| rs.iter().any(|r| r[1] == json!(true)))
        .unwrap_or(false);
    assert!(
        any_true,
        "`(= ?p ex:knows)` in a SELECT computation must match what it matches \
         in a FILTER: {rows}"
    );
}

#[tokio::test]
async fn two_rules_on_one_subject_are_refused_rather_than_silently_dropped() {
    // `f:rule` is multi-cardinality like any other predicate, and a stored
    // rule's id is its subject, so a subject carrying two rule values used to
    // keep only whichever the index scan returned last — silently, and in an
    // order the author does not control. A reasoning query answered over a
    // rule set that quietly lost a rule is wrong.
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger = claims_ledger(&fluree, "rules/duplicate-id").await;

    let rule_body = |head: &str| {
        json!({
            "@type": "@json",
            "@value": {
                "@context": {"ex": "http://example.org/"},
                "where": {"@id": "?a", "ex:knows": {"@id": "?b"}},
                "insert": {"@id": "?a", head: {"@id": "?b"}}
            }
        })
    };
    let ledger = fluree
        .insert(
            ledger,
            &json!({
                "@context": {"ex": "http://example.org/", "f": "https://ns.flur.ee/db#"},
                "@id": "ex:ruleSubject",
                "f:rule": [rule_body("ex:reaches"), rule_body("ex:contacts")]
            }),
        )
        .await
        .expect("storing two rule values on one subject is a legal write")
        .ledger;

    let q = json!({
        "@context": {"ex": "http://example.org/"},
        "select": ["?a", "?b"],
        "where": {"@id": "?a", "ex:reaches": {"@id": "?b"}},
        "reasoning": "datalog"
    });
    let err = support::query_jsonld(&fluree, &ledger, &q)
        .await
        .expect_err("a reasoning query must not answer over a silently truncated rule set");
    let msg = err.to_string();
    assert!(
        msg.contains("share the id"),
        "the error must say two rules collided: {msg}"
    );
    assert!(
        msg.contains("ruleSubject"),
        "the error must name the subject: {msg}"
    );
}

#[tokio::test]
async fn a_query_time_rule_named_as_a_stored_rule_is_refused() {
    // A run record names each rule by its IRI (`rules`, `rules_fired`), so
    // one IRI must name one rule. A query-time rule whose `@id` is a stored
    // rule's IRI used to run beside it: the record listed the IRI twice and
    // summed the two rules' firings under it.
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger = claims_ledger(&fluree, "rules/query-time-shares-stored-id").await;
    let rule = |head: &str| {
        json!({
            "@context": {"ex": "http://example.org/"},
            "where": {"@id": "?a", "ex:knows": {"@id": "?b"}},
            "insert": {"@id": "?a", head: {"@id": "?b"}}
        })
    };
    let ledger = fluree
        .insert(
            ledger,
            &json!({
                "@context": {"ex": "http://example.org/", "f": "https://ns.flur.ee/db#"},
                "@id": "ex:storedRule",
                "f:rule": {"@type": "@json", "@value": rule("ex:reaches")}
            }),
        )
        .await
        .expect("store a rule")
        .ledger;

    let mut query_time = rule("ex:contacts");
    query_time["@id"] = json!("http://example.org/storedRule");
    let q = json!({
        "@context": {"ex": "http://example.org/"},
        "select": ["?a", "?b"],
        "where": {"@id": "?a", "ex:reaches": {"@id": "?b"}},
        "reasoning": "datalog",
        "rules": [query_time]
    });
    let msg = support::query_jsonld(&fluree, &ledger, &q)
        .await
        .expect_err("a query-time rule may not take a stored rule's IRI")
        .to_string();
    assert!(
        msg.contains("query-time datalog rule <http://example.org/storedRule>")
            && msg.contains("stored rule"),
        "the error must name the rule and say what it collides with: {msg}"
    );
}

#[tokio::test]
async fn a_stored_rule_naming_an_unseen_namespace_still_runs() {
    // Whether a namespace exists is ledger state, not something about a rule's
    // text. A stored rule is re-validated on every reasoning query, so a check
    // that consults that state flips the rule between valid and invalid while
    // the rule sits untouched — and one invalid stored rule fails every datalog
    // query on the ledger.
    //
    // `FILTER(?b != <http://blocked.example/x>)` is correct and true for every
    // row, but was refused until some `blocked.example` data happened to
    // arrive, taking unrelated reasoning down with it.
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger = claims_ledger(&fluree, "rules/unseen-namespace").await;

    let ledger = fluree
        .insert(
            ledger,
            &json!({
                "@context": {"ex": "http://example.org/", "f": "https://ns.flur.ee/db#"},
                "@id": "ex:notBlockedRule",
                "f:rule": {
                    "@type": "@json",
                    "@value": {
                        "@context": {"ex": "http://example.org/"},
                        "where": [
                            {"@id": "?a", "ex:knows": {"@id": "?b"}},
                            ["filter", "(!= ?b (iri \"http://blocked.example/x\"))"]
                        ],
                        "insert": {"@id": "?a", "ex:reaches": {"@id": "?b"}}
                    }
                }
            }),
        )
        .await
        .expect("store the rule")
        .ledger;

    let q = json!({
        "@context": {"ex": "http://example.org/"},
        "select": ["?a", "?b"],
        "where": {"@id": "?a", "ex:reaches": {"@id": "?b"}},
        "reasoning": "datalog"
    });
    let rows = support::query_jsonld(&fluree, &ledger, &q)
        .await
        .expect("a stored rule must not be refused for a namespace the ledger has not seen")
        .to_jsonld(&ledger.snapshot)
        .unwrap();
    assert_eq!(
        rows.as_array().map(Vec::len).unwrap_or(0),
        3,
        "the filter excludes nothing here, so every edge derives: {rows}"
    );

    // A query-time rule still refuses: the author is present, the feedback is
    // immediate, and nothing persists.
    let mut inline = q.clone();
    inline["rules"] = json!([{
        "@context": {"ex": "http://example.org/"},
        "where": [
            {"@id": "?a", "ex:knows": {"@id": "?b"}},
            ["filter", "(!= ?b (iri \"http://blocked.example/x\"))"]
        ],
        "insert": {"@id": "?a", "ex:alsoReaches": {"@id": "?b"}}
    }]);
    let err = support::query_jsonld(&fluree, &ledger, &inline)
        .await
        .expect_err("a query-time rule naming an unseen namespace is still refused");
    assert!(
        err.to_string().contains("blocked.example"),
        "the refusal must name the operand: {err}"
    );
}

#[tokio::test]
async fn typed_literals_in_a_sparql_rule_head_are_coerced_too() {
    // The SPARQL twin of `typed_literals_in_a_rule_head_are_coerced_to_their_
    // datatype`. Both of that fix's original tests used the JSON-LD `insert`
    // shape, so nothing exercised this surface — and this surface was worse
    // than the defect being fixed: the declared datatype was not mislabelled,
    // it was discarded. `lower_construct_template` built the head through a
    // lowering that ends at `TriplePattern::new(s, p, o)` and leaves `dtc`
    // unset, so the head fell back to a datatype guessed from the value and
    // `"2024-01-01"^^xsd:date` stored `xsd:string`.
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger = claims_ledger(&fluree, "rules/sparql-head-typed-literal").await;
    let q = json!({
        "@context": {"ex": "http://example.org/", "xsd": "http://www.w3.org/2001/XMLSchema#"},
        "select": ["?dt", "?y"],
        "where": [
            {"@id": "ex:alice", "ex:joined": "?d"},
            ["bind", "?dt", "(datatype ?d)"],
            ["bind", "?y", "(year ?d)"]
        ],
        "reasoning": "datalog",
        "rules": [{
            "@type": "f:sparql",
            "@value": "PREFIX ex: <http://example.org/>\n\
                       PREFIX xsd: <http://www.w3.org/2001/XMLSchema#>\n\
                       CONSTRUCT { ?a ex:joined \"2024-01-01\"^^xsd:date }\n\
                       WHERE { ?a ex:knows ?b }"
        }]
    });
    let rows = support::query_jsonld(&fluree, &ledger, &q)
        .await
        .expect("query over the derived date")
        .to_jsonld(&ledger.snapshot)
        .unwrap();
    let row = rows[0].as_array().expect("row");
    assert_eq!(
        row[0].as_str(),
        Some("xsd:date"),
        "the declared datatype must survive into the head: {rows}"
    );
    assert_eq!(
        row[1].as_i64(),
        Some(2024),
        "YEAR() binds only on a real xsd:date, not a string wearing its \
         label: {rows}"
    );
}

#[tokio::test]
async fn a_sparql_head_literal_its_datatype_rejects_fails_the_rule() {
    // The SPARQL counterpart of
    // `a_head_literal_its_datatype_rejects_fails_the_rule`, and deliberately
    // not a twin: the two surfaces refuse this at different points.
    //
    // On the JSON-LD surface the value reaches the head as written and
    // `coerced_literal` is what refuses it. On this surface
    // `lower_typed_literal` parses the literal while lowering the CONSTRUCT
    // template, so a value its datatype cannot accept never becomes a head at
    // all — the message here comes from lowering, not from coercion. That is
    // why this test passes whether or not the template carries the datatype,
    // which the coercion test next to it does not.
    //
    // It still earns its place: it pins that the rule is refused rather than
    // storing a mislabelled value, which is the property that matters, and it
    // records which layer owns the check on each surface.
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger = claims_ledger(&fluree, "rules/sparql-head-bad-literal").await;
    let message = rejection(
        &fluree,
        &ledger,
        json!([{
            "@type": "f:sparql",
            "@value": "PREFIX ex: <http://example.org/>\n\
                       PREFIX xsd: <http://www.w3.org/2001/XMLSchema#>\n\
                       CONSTRUCT { ?a ex:joined \"not-a-date\"^^xsd:date }\n\
                       WHERE { ?a ex:knows ?b }"
        }]),
    )
    .await;
    assert!(
        message.contains("date") && message.contains("not-a-date"),
        "the refusal must name the value and its datatype: {message}"
    );
}

// =============================================================================
// `@json` literals are opaque documents
//
// JSON-LD 1.1 defines the `@value` of a `@json` literal as a document carried
// verbatim — the transactor serializes the whole thing into one `rdf:JSON`
// flake. Nothing inside it is a keyword this parser owns. Four walkers in
// `parse/edge_annotations.rs` read into documents; these pin the contract that
// all four stop at the same place, because guarding one of them is what made
// the delete below a silent no-op.
// =============================================================================

fn ex_f_context() -> serde_json::Value {
    json!({"ex": "http://example.org/", "f": "https://ns.flur.ee/db#"})
}

/// A stored-rule body that reads claims. `with_annotation` is the only
/// difference between the control and the subject in the delete pair below.
fn rule_body(with_annotation: bool) -> serde_json::Value {
    let object = if with_annotation {
        json!({"@id": "?b", "@annotation": {"ex:confidence": "?conf"}})
    } else {
        json!({"@id": "?b"})
    };
    json!({
        "@context": {"ex": "http://example.org/"},
        "where": [{"@id": "?a", "ex:knows": object}],
        "insert": {"@id": "?a", "ex:trustedKnows": {"@id": "?b"}}
    })
}

/// How many `f:rule` literals the given subject still carries.
async fn stored_rule_count(fluree: &MemoryFluree, ledger: &MemoryLedger, subject: &str) -> usize {
    let q = json!({
        "@context": ex_f_context(),
        "select": ["?r"],
        "where": {"@id": subject, "f:rule": "?r"}
    });
    support::query_jsonld(fluree, ledger, &q)
        .await
        .expect("rule-count query")
        .to_jsonld(&ledger.snapshot)
        .unwrap()
        .as_array()
        .map(Vec::len)
        .unwrap_or(0)
}

#[tokio::test]
async fn a_stored_json_rule_may_read_annotations() {
    // The documented shape for a stored datalog rule is a `@json` literal, and
    // a rule that reads claims has `@annotation` in its body — so storing the
    // rule that answers "which edges do my claims make trustworthy?" was
    // refused with the annotation-of-annotation deferral. A `@json` value is
    // an opaque JSON document, not JSON-LD, so nothing inside it is a keyword
    // this parser owns.
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger = claims_ledger(&fluree, "rules/stored-json-reads-claims").await;

    let ledger = fluree
        .insert(
            ledger,
            &json!({
                "@context": ex_f_context(),
                "@id": "ex:trustedRule",
                "f:rule": {
                    "@type": "@json",
                    "@value": {
                        "@context": {"ex": "http://example.org/"},
                        "where": [
                            {"@id": "?a", "ex:knows": {
                                "@id": "?b",
                                "@annotation": {"ex:confidence": "?conf"}
                            }},
                            ["filter", "(> ?conf 0.85)"]
                        ],
                        "insert": {"@id": "?a", "ex:trustedKnows": {"@id": "?b"}}
                    }
                }
            }),
        )
        .await
        .expect("a stored rule whose body reads annotations must be storable")
        .ledger;

    let q = json!({
        "@context": {"ex": "http://example.org/"},
        "select": ["?a", "?b"],
        "where": {"@id": "?a", "ex:trustedKnows": {"@id": "?b"}},
        "reasoning": "datalog"
    });
    let rows = support::query_jsonld(&fluree, &ledger, &q)
        .await
        .expect("the stored rule runs")
        .to_jsonld(&ledger.snapshot)
        .unwrap();
    assert_eq!(
        rows.as_array().map(Vec::len).unwrap_or(0),
        2,
        "claim2 (0.9) and claim4 (0.95) clear 0.85; claim1 (0.8) and claim3 (0.5) do not: {rows}"
    );
}

#[tokio::test]
async fn deleting_a_stored_json_rule_works_whether_or_not_its_payload_holds_a_keyword() {
    // The blocking half. Two rules differing ONLY in whether the `@json`
    // payload contains `@annotation`, given the same delete. The delete
    // pre-pass used to recurse through `@value` into the payload, lift the
    // `@annotation` out of it, and strip the predicate that carried it — so
    // the literal in the delete template no longer equaled the literal in the
    // store. The transaction committed and retracted nothing: no error, no
    // signal, wrong answer. The control proves `@json` deletion is not broken
    // in general and isolates the keyword as the only variable.
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger = claims_ledger(&fluree, "rules/json-delete-control-pair").await;

    let plain = rule_body(false);
    let annotated = rule_body(true);

    let ledger = fluree
        .insert(
            ledger,
            &json!({
                "@context": ex_f_context(),
                "@graph": [
                    {"@id": "ex:rulePlain", "f:rule": {"@type": "@json", "@value": plain}},
                    {"@id": "ex:ruleAnn", "f:rule": {"@type": "@json", "@value": annotated}}
                ]
            }),
        )
        .await
        .expect("both rules must store")
        .ledger;

    assert_eq!(
        stored_rule_count(&fluree, &ledger, "ex:rulePlain").await,
        1,
        "control rule must be stored before the delete"
    );
    assert_eq!(
        stored_rule_count(&fluree, &ledger, "ex:ruleAnn").await,
        1,
        "annotated rule must be stored before the delete"
    );

    let mut ledger = ledger;
    for subject in ["ex:rulePlain", "ex:ruleAnn"] {
        let payload = rule_body(subject == "ex:ruleAnn");
        let update = json!({
            "@context": ex_f_context(),
            "where": {"@id": subject, "f:rule": "?r"},
            "delete": {"@id": subject, "f:rule": {"@type": "@json", "@value": payload}}
        });
        ledger = fluree
            .update(ledger, &update)
            .await
            .unwrap_or_else(|e| panic!("delete of {subject} must commit: {e}"))
            .ledger;
    }

    assert_eq!(
        stored_rule_count(&fluree, &ledger, "ex:rulePlain").await,
        0,
        "control: a @json rule with no keyword in its payload deletes"
    );
    assert_eq!(
        stored_rule_count(&fluree, &ledger, "ex:ruleAnn").await,
        0,
        "the same delete must retract the rule whose payload contains @annotation — \
         a committed transaction that retracts nothing is the silent wrong answer"
    );
}

#[tokio::test]
async fn a_json_rule_survives_a_delete_that_also_retracts_a_real_annotation() {
    // The delete pre-pass only runs when the document carries a keyword the
    // lowering passes would rewrite. Put a real `@annotation` delete in the
    // same transaction and it does run — and then the walk into the `@json`
    // payload is the only thing between the delete template and the literal it
    // has to equal. This is the shape the control pair above cannot reach
    // once the opaque payload stops opening the pass by itself: two
    // independent gates make the simple case legal, and only this one holds
    // the delete walker to its own rule.
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger = claims_ledger(&fluree, "rules/json-delete-with-annotation").await;

    let annotated = rule_body(true);
    let ledger = fluree
        .insert(
            ledger,
            &json!({
                "@context": ex_f_context(),
                "@id": "ex:ruleAnn",
                "f:rule": {"@type": "@json", "@value": annotated}
            }),
        )
        .await
        .expect("the rule must store")
        .ledger;
    assert_eq!(
        stored_rule_count(&fluree, &ledger, "ex:ruleAnn").await,
        1,
        "rule must be stored before the delete"
    );

    let update = json!({
        "@context": ex_f_context(),
        "where": {"@id": "ex:ruleAnn", "f:rule": "?r"},
        "delete": [
            {"@id": "ex:ruleAnn", "f:rule": {"@type": "@json", "@value": rule_body(true)}},
            {"@id": "ex:alice", "ex:knows": {"@id": "ex:bob",
                                             "@annotation": {"@id": "ex:claim1"}}}
        ]
    });
    let ledger = fluree
        .update(ledger, &update)
        .await
        .expect("the combined delete must commit")
        .ledger;

    assert_eq!(
        stored_rule_count(&fluree, &ledger, "ex:ruleAnn").await,
        0,
        "the rule must be retracted even though the same transaction opened the \
         delete pre-pass with an unrelated @annotation"
    );

    // By-id annotation deletes retract the occurrence, not the annotation
    // body — so ask which claims still reify alice→bob. claim1 is gone,
    // claim2 remains.
    let claim_q = json!({
        "@context": {"ex": "http://example.org/"},
        "select": ["?c"],
        "where": {"@id": "ex:alice", "ex:knows": {"@id": "ex:bob",
                                                  "@annotation": {"@id": "?c"}}}
    });
    let claims = support::query_jsonld(&fluree, &ledger, &claim_q)
        .await
        .expect("claim query")
        .to_jsonld(&ledger.snapshot)
        .unwrap();
    let remaining = normalize_rows(&claims);
    assert_eq!(
        remaining,
        vec![json!(["ex:claim2"])],
        "the annotation delete in the same transaction must still have taken effect: {claims}"
    );
}

#[tokio::test]
async fn nothing_beside_a_json_literals_payload_is_written() {
    // A value object holds its value, datatype, language and annotation; the
    // expander keeps nothing else of it, so a keyword in another entry is
    // neither lowered nor written: the node holds the JSON literal alone.
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger = claims_ledger(&fluree, "rules/json-sibling-dropped").await;

    let ledger = fluree
        .insert(
            ledger,
            &json!({
                "@context": ex_f_context(),
                "@id": "ex:doc",
                "f:rule": {
                    "@type": "@json",
                    "@value": {"anything": 1},
                    "ex:sibling": {"ex:inner": {"@reifies": {"@id": "ex:someEdge"}}}
                }
            }),
        )
        .await
        .expect("the sibling is not read")
        .ledger;

    let q = json!({
        "@context": ex_f_context(),
        "select": ["?p"],
        "where": {"@id": "ex:doc", "?p": "?o"}
    });
    let rows = support::query_jsonld(&fluree, &ledger, &q)
        .await
        .expect("query")
        .to_jsonld(&ledger.snapshot)
        .unwrap();
    assert_eq!(rows, json!([["f:rule"]]), "ex:doc holds the literal alone");
    let q = json!({
        "@context": ex_f_context(),
        "select": ["?s"],
        "where": {"@id": "?s", "ex:inner": "?o"}
    });
    let rows = support::query_jsonld(&fluree, &ledger, &q)
        .await
        .expect("query")
        .to_jsonld(&ledger.snapshot)
        .unwrap();
    assert_eq!(rows, json!([]), "nothing of the sibling is written");
}

#[tokio::test]
async fn a_context_aliased_json_type_is_opaque_too() {
    // `{"type": "@type"}` is among the most ordinary things a JSON-LD context
    // does, and the expander resolves the key through the context before
    // deciding the literal is `@json`. A predicate that compares the raw key
    // `"@type"` against the raw value `"@json"` disagrees with the expander on
    // exactly this document, and the original bug survives under the alias.
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger = claims_ledger(&fluree, "rules/json-aliased-type").await;

    let ledger = fluree
        .insert(
            ledger,
            &json!({
                "@context": {
                    "ex": "http://example.org/",
                    "f": "https://ns.flur.ee/db#",
                    "type": "@type"
                },
                "@id": "ex:trustedRule",
                "f:rule": {
                    "type": "@json",
                    "@value": {
                        "@context": {"ex": "http://example.org/"},
                        "where": [
                            {"@id": "?a", "ex:knows": {
                                "@id": "?b",
                                "@annotation": {"ex:confidence": "?conf"}
                            }},
                            ["filter", "(> ?conf 0.85)"]
                        ],
                        "insert": {"@id": "?a", "ex:trustedKnows": {"@id": "?b"}}
                    }
                }
            }),
        )
        .await
        .expect("a @json literal typed through a context alias must be opaque too")
        .ledger;

    let q = json!({
        "@context": {"ex": "http://example.org/"},
        "select": ["?a", "?b"],
        "where": {"@id": "?a", "ex:trustedKnows": {"@id": "?b"}},
        "reasoning": "datalog"
    });
    let rows = support::query_jsonld(&fluree, &ledger, &q)
        .await
        .expect("the stored rule runs")
        .to_jsonld(&ledger.snapshot)
        .unwrap();
    assert_eq!(
        rows.as_array().map(Vec::len).unwrap_or(0),
        2,
        "the alias must not change what the rule derives: {rows}"
    );
}

#[tokio::test]
async fn a_json_literal_can_still_carry_an_annotation() {
    // Characterization, not a guard: the wrapper is a literal like any other
    // and annotating a literal is supported. Note that it does NOT pin the
    // payload skip — `@annotation` in predicate position is stripped by
    // `intercept_annotations_for_predicate` before any walker sees the
    // wrapper, so this stays green whatever the opacity rule is. The tests
    // above are the ones that hold that rule.
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger = claims_ledger(&fluree, "rules/json-literal-annotated").await;
    let ledger = fluree
        .insert(
            ledger,
            &json!({
                "@context": {"ex": "http://example.org/"},
                "@id": "ex:doc",
                "ex:payload": {
                    "@type": "@json",
                    "@value": {"anything": 1},
                    "@annotation": {"@id": "ex:claimJ", "ex:confidence": 0.9}
                }
            }),
        )
        .await
        .expect("an annotation on a @json literal is supported")
        .ledger;

    let q = json!({
        "@context": {"ex": "http://example.org/"},
        "select": ["?c"],
        "where": {"@id": "ex:doc", "ex:payload": {"@value": "?v", "@annotation": {"@id": "?c"}}}
    });
    let rows = support::query_jsonld(&fluree, &ledger, &q)
        .await
        .expect("the annotation on the literal is queryable")
        .to_jsonld(&ledger.snapshot)
        .unwrap();
    assert_eq!(
        rows.as_array().map(Vec::len).unwrap_or(0),
        1,
        "the claim on the @json literal must be readable: {rows}"
    );
}
