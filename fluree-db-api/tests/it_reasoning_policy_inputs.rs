//! What a policy-restricted caller may set on reasoning the ledger's rules
//! run under.
//!
//! The administrator's stored rules decide what is derived, and a class or
//! `f:query` policy reading derived facts decides from that what a caller
//! sees. A caller under a non-root view policy may therefore not choose the
//! inputs that shape the closure: the evaluation time rule bodies read
//! (`reasoningTime`) and the budget they run under (`reasoningBudget`). Each
//! is refused with a 400, as query-time rules are, and the same query runs
//! without it, and with it for an unrestricted caller. A closure the
//! ledger's own budget caps fails such a query rather than answering from
//! incomplete reasoning.

use crate::support::{genesis_ledger, normalize_rows};
use fluree_db_api::{FlureeBuilder, GovernanceOptions};
use serde_json::{json, Value};

const EX: &str = "http://example.org/";

fn context() -> Value {
    json!({
        "ex": EX,
        "f": "https://ns.flur.ee/db#",
        "xsd": "http://www.w3.org/2001/XMLSchema#"
    })
}

fn stored_rule(id: &str, rule: Value) -> Value {
    json!({"@id": id, "f:rule": {"@type": "@json", "@value": rule}})
}

/// A grant `ex:u` held on `ex:secret` until 2020: an administrator's rule
/// derives `ex:u ex:mayRead ex:secret` while the grant has not expired at
/// the evaluation time (`NOW()`).
fn grants() -> Value {
    json!({
        "@context": context(),
        "@graph": [
            stored_rule("ex:grantRule", json!({
                "@context": {"ex": EX},
                "where": [
                    {"@id": "?g", "ex:grantee": "?u", "ex:doc": "?d", "ex:until": "?until"},
                    ["filter", "(> ?until (now))"]
                ],
                "insert": {"@id": "?u", "ex:mayRead": {"@id": "?d"}}
            })),
            {"@id": "ex:u", "ex:name": "U"},
            {
                "@id": "ex:g1",
                "ex:grantee": {"@id": "ex:u"},
                "ex:doc": {"@id": "ex:secret"},
                "ex:until": {"@value": "2020-01-01T00:00:00Z", "@type": "xsd:dateTime"}
            },
            {"@id": "ex:secret", "ex:title": "Secret"}
        ]
    })
}

/// `ex:u` may view a subject it may read (`?$identity ex:mayRead ?$this`),
/// and nothing else.
fn as_grantee() -> Value {
    json!({
        "identity": format!("{EX}u"),
        "policy": [{
            "@id": "ex:readGranted",
            "f:action": "f:view",
            "f:query": {"@type": "@json", "@value": {
                "@context": {"ex": EX},
                "where": {"@id": "?$identity", "ex:mayRead": {"@id": "?$this"}}
            }}
        }],
        "default-allow": false
    })
}

fn title_query(ledger_id: &str, extra: Value) -> Value {
    let mut query = json!({
        "@context": context(),
        "from": ledger_id,
        "select": "?t",
        "where": {"@id": "ex:secret", "ex:title": "?t"},
        "reasoning": "datalog"
    });
    for (key, value) in extra.as_object().expect("an object") {
        query[key] = value.clone();
    }
    query
}

/// An OWL 2 RL pass that fails leaves a closure with nothing it would have
/// derived, which a policy can depend on as it can on what a budget cut off.
/// A query under a view policy fails rather than answer from it, with datalog
/// beside it or alone, on both surfaces; an unrestricted caller is answered
/// from what the rules derive.
#[tokio::test]
async fn a_failed_owl_pass_fails_a_query_under_a_view_policy() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "test/policy-inputs/owl-failed:main";
    // A property expression nested past the reasoner's limit fails the
    // OWL 2 RL pass outright.
    let mut graph: Vec<Value> = (0..12)
        .map(|i| {
            json!({"@id": format!("ex:p{i}"), "owl:inverseOf": {"@id": format!("ex:p{}", i + 1)}})
        })
        .collect();
    graph.extend([
        json!({
            "@id": "ex:R", "@type": "owl:Restriction",
            "owl:onProperty": {"@id": "ex:p0"},
            "owl:someValuesFrom": {"@id": "ex:Thing"}
        }),
        json!({"@id": "ex:a", "ex:parent": {"@id": "ex:b"}}),
        stored_rule(
            "ex:childRule",
            json!({
                "@context": {"ex": EX},
                "where": {"@id": "?x", "ex:parent": "?y"},
                "insert": {"@id": "?y", "ex:child": {"@id": "?x"}}
            }),
        ),
    ]);
    let mut context = context();
    context["owl"] = json!("http://www.w3.org/2002/07/owl#");
    let ledger = genesis_ledger(&fluree, ledger_id).await;
    fluree
        .insert(ledger, &json!({"@context": context, "@graph": graph}))
        .await
        .expect("seed");
    let query = |reasoning: Value| {
        json!({
            "@context": {"ex": EX},
            "select": "?x",
            "where": {"@id": "ex:b", "ex:child": "?x"},
            "reasoning": reasoning
        })
    };
    let both = json!(["owl2rl", "datalog"]);

    let view = fluree.db(ledger_id).await.expect("load");
    let root = fluree
        .query(&view, &query(both.clone()))
        .await
        .expect("an unrestricted caller is answered from what the rules derive");
    assert_eq!(
        normalize_rows(&root.to_jsonld(&view.snapshot).expect("to_jsonld")),
        vec![json!("ex:a")]
    );

    let policy = GovernanceOptions {
        policy: Some(json!([{"f:action": "f:view", "f:allow": true}])),
        default_allow: Some(true),
        ..Default::default()
    };
    let restricted = fluree.wrap_policy(view, &policy).await.expect("wrap");
    let sparql = "# PRAGMA reasoning: owl2rl, datalog\nPREFIX ex: <http://example.org/>\n\
                  SELECT ?x WHERE { ex:b ex:child ?x }";
    for (result, what) in [
        (
            fluree.query(&restricted, &query(both)).await,
            "with datalog",
        ),
        (
            fluree.query(&restricted, &query(json!("owl2rl"))).await,
            "alone",
        ),
        (fluree.query(&restricted, sparql).await, "SPARQL"),
    ] {
        let err = match result {
            Ok(_) => panic!("{what}: answered from incomplete reasoning"),
            Err(err) => err.to_string(),
        };
        assert!(
            err.contains("OWL 2 RL") && err.contains("not answered from incomplete reasoning"),
            "{what}: {err}"
        );
    }
}

/// A time before the grant expired: what the caller would choose to regain
/// access.
const BEFORE_EXPIRY: &str = "2019-06-01T00:00:00Z";

/// A restricted caller's `reasoningTime` is refused on both surfaces: the
/// administrator's rule reads `NOW()`, and the policy reads what it derives,
/// so choosing the time chooses access. Without the time, the expired grant
/// derives nothing and the title stays hidden; an unrestricted caller may
/// still set it.
#[tokio::test]
async fn a_restricted_caller_may_not_set_the_reasoning_time() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "test/policy-inputs/time:main";
    let ledger = genesis_ledger(&fluree, ledger_id).await;
    fluree.insert(ledger, &grants()).await.expect("seed");
    let titles = |result: fluree_db_api::QueryResult, snapshot| -> Vec<Value> {
        normalize_rows(&result.to_jsonld(snapshot).expect("to_jsonld"))
    };
    let loaded = fluree.ledger(ledger_id).await.expect("load");

    // Unrestricted, the requested time sets the clock.
    let root = fluree
        .query_connection(&title_query(
            ledger_id,
            json!({"reasoningTime": BEFORE_EXPIRY}),
        ))
        .await
        .expect("an unrestricted caller sets the time");
    assert_eq!(titles(root, &loaded.snapshot), vec![json!("Secret")]);

    // Restricted, without a time: the grant has expired.
    let hidden = fluree
        .query_connection(&title_query(ledger_id, json!({"opts": as_grantee()})))
        .await
        .expect("a restricted caller reasons at the commit time");
    assert_eq!(titles(hidden, &loaded.snapshot), Vec::<Value>::new());

    // Restricted, with a time before the grant expired.
    let mut opts = as_grantee();
    opts["reasoningTime"] = json!(BEFORE_EXPIRY);
    let jsonld = fluree
        .query_connection(&title_query(ledger_id, json!({"opts": opts})))
        .await;
    let sparql = fluree
        .query_from()
        .sparql(&format!(
            "# PRAGMA reasoning: datalog\n\
             # PRAGMA reasoning-time: {BEFORE_EXPIRY}\n\
             PREFIX ex: <{EX}>\n\
             SELECT ?t FROM <{ledger_id}> WHERE {{ ex:secret ex:title ?t }}"
        ))
        .connection_opts(GovernanceOptions {
            identity: Some(format!("{EX}u")),
            policy: Some(as_grantee()["policy"].clone()),
            default_allow: Some(false),
            ..Default::default()
        })
        .execute()
        .await;
    for (result, surface) in [(jsonld, "JSON-LD"), (sparql, "SPARQL")] {
        let err = match result {
            Ok(rows) => panic!(
                "{surface}: the caller's time was used: {:?}",
                titles(rows, &loaded.snapshot)
            ),
            Err(err) => err,
        };
        assert_eq!(err.status_code(), 400, "{surface}: {err}");
        assert_eq!(
            err.error_type(),
            "err:query/ReasoningRefused",
            "{surface}: {err}"
        );
        assert!(
            err.to_string()
                .contains("a query's reasoningTime needs an unrestricted view"),
            "{surface}: {err}"
        );
    }
}

/// People `ex:p0` .. `ex:p9`, each the parent of the next, with `ex:p9` the
/// root. The administrator's rules derive ancestry, and from it that every
/// descendant of the root is `ex:Restricted`; the ledger forces datalog on
/// every request (`f:OverrideNone`), with `extra_reasoning` in its reasoning
/// defaults.
async fn restricted_lineage(
    fluree: &fluree_db_api::Fluree,
    ledger_id: &str,
    extra_reasoning: &str,
) {
    let mut graph = vec![
        stored_rule(
            "ex:ancestorRule",
            json!({
                "@context": {"ex": EX},
                "where": {"@id": "?x", "ex:parent": "?y"},
                "insert": {"@id": "?x", "ex:ancestor": {"@id": "?y"}}
            }),
        ),
        stored_rule(
            "ex:ancestorStep",
            json!({
                "@context": {"ex": EX},
                "where": {"@id": "?x", "ex:parent": {"ex:ancestor": "?z"}},
                "insert": {"@id": "?x", "ex:ancestor": {"@id": "?z"}}
            }),
        ),
        stored_rule(
            "ex:restrictRule",
            json!({
                "@context": {"ex": EX},
                "where": [{"@id": "?x", "ex:ancestor": "?r"}, {"@id": "?r", "@type": "ex:Root"}],
                "insert": {"@id": "?x", "@type": "ex:Restricted"}
            }),
        ),
    ];
    for i in 0..10 {
        let mut person = json!({"@id": format!("ex:p{i}"), "ex:name": format!("P{i}")});
        if i < 9 {
            person["ex:parent"] = json!({"@id": format!("ex:p{}", i + 1)});
        } else {
            person["@type"] = json!("ex:Root");
        }
        graph.push(person);
    }
    let ledger = genesis_ledger(fluree, ledger_id).await;
    let ledger = fluree
        .insert(ledger, &json!({"@context": context(), "@graph": graph}))
        .await
        .expect("seed")
        .ledger;
    fluree
        .stage_owned(ledger)
        .upsert_turtle(&format!(
            r"
            @prefix f: <https://ns.flur.ee/db#> .
            @prefix rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .
            GRAPH <urn:fluree:{ledger_id}#config> {{
                <urn:config:main> rdf:type f:LedgerConfig ;
                                  f:reasoningDefaults <urn:config:reasoning> .
                <urn:config:reasoning> f:reasoningModes f:datalog ;
                                       f:overrideControl f:OverrideNone {extra_reasoning} .
            }}"
        ))
        .execute()
        .await
        .expect("config");
}

/// Hide every `ex:Restricted` subject's facts.
fn hiding_restricted() -> Value {
    json!({
        "policy": [{
            "@id": "ex:hideRestricted",
            "f:required": true,
            "f:onClass": [{"@id": format!("{EX}Restricted")}],
            "f:action": "f:view",
            "f:allow": false
        }],
        "default-allow": true
    })
}

fn names_query(ledger_id: &str, opts: Value) -> Value {
    json!({
        "@context": context(),
        "from": ledger_id,
        "select": "?n",
        "where": {"@id": "?p", "ex:name": "?n"},
        "opts": opts
    })
}

/// A restricted caller's `reasoningBudget` is refused on both surfaces: a
/// budget low enough stops the forced rules before they derive the class
/// the policy denies, and the hidden names came back (with `capped: true`).
/// Without one the rules run to the end and only the root is visible; an
/// unrestricted caller may still set one.
#[tokio::test]
async fn a_restricted_caller_may_not_set_the_reasoning_budget() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "test/policy-inputs/budget:main";
    restricted_lineage(&fluree, ledger_id, "").await;
    let loaded = fluree.ledger(ledger_id).await.expect("load");
    let names = |result: fluree_db_api::QueryResult| -> Vec<Value> {
        normalize_rows(&result.to_jsonld(&loaded.snapshot).expect("to_jsonld"))
    };

    let visible = fluree
        .query_connection(&names_query(ledger_id, hiding_restricted()))
        .await
        .expect("restricted, the forced rules run to the end");
    assert_eq!(names(visible), vec![json!("P9")]);
    let mut capped = names_query(ledger_id, json!({}));
    capped["reasoningBudget"] = json!({"maxFacts": 5});
    fluree
        .query_connection(&capped)
        .await
        .expect("an unrestricted caller sets the budget");

    let mut opts = hiding_restricted();
    opts["reasoningBudget"] = json!({"maxFacts": 5});
    let jsonld = fluree.query_connection(&names_query(ledger_id, opts)).await;
    let sparql = fluree
        .query_from()
        .sparql(&format!(
            "# PRAGMA reasoning-max-facts: 5\n\
             PREFIX ex: <{EX}>\n\
             SELECT ?n FROM <{ledger_id}> WHERE {{ ?p ex:name ?n }}"
        ))
        .connection_opts(GovernanceOptions {
            policy: Some(hiding_restricted()["policy"].clone()),
            default_allow: Some(true),
            ..Default::default()
        })
        .execute()
        .await;
    for (result, surface) in [(jsonld, "JSON-LD"), (sparql, "SPARQL")] {
        let err = match result {
            Ok(rows) => panic!("{surface}: the caller's budget was used: {:?}", names(rows)),
            Err(err) => err,
        };
        assert_eq!(err.status_code(), 400, "{surface}: {err}");
        assert_eq!(
            err.error_type(),
            "err:query/ReasoningRefused",
            "{surface}: {err}"
        );
        assert!(
            err.to_string()
                .contains("a query's reasoningBudget needs an unrestricted view"),
            "{surface}: {err}"
        );
    }
}

/// Under a view policy, reasoning the ledger's own budget caps fails the
/// query, naming the cap, rather than answering from the partial closure,
/// in which the rule deriving the class the policy denies never ran. An
/// unrestricted caller is answered from it, as before, with `capped: true`.
#[tokio::test]
async fn a_capped_closure_fails_a_query_under_a_view_policy() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "test/policy-inputs/capped:main";
    restricted_lineage(&fluree, ledger_id, "; f:reasoningMaxFacts 5").await;

    let root = fluree
        .query_from()
        .jsonld(&names_query(ledger_id, json!({})))
        .track_all()
        .execute_tracked()
        .await
        .expect("an unrestricted caller is answered from the capped closure");
    assert!(
        root.reasoning.expect("a reasoning block").capped,
        "the ledger's budget caps the closure"
    );

    let err = fluree
        .query_connection(&names_query(ledger_id, hiding_restricted()))
        .await
        .expect_err("a restricted caller is not answered from a capped closure");
    assert_eq!(err.status_code(), 400, "{err}");
    let msg = err.to_string();
    assert!(
        msg.contains("the reasoning budget (facts) ran out")
            && msg
                .contains("under a view policy a query is not answered from incomplete reasoning"),
        "{msg}"
    );
}

/// A restricted caller's inline `ontology` is refused, at the top level
/// and in `opts`, with the query's own mode and under the ledger's default
/// one: `ex:ssn rdfs:subPropertyOf ex:identifier` under OWL2-RL derives a
/// visible `ex:identifier` from the SSN the policy hides. An unrestricted
/// caller still brings one.
#[tokio::test]
async fn a_restricted_caller_may_not_bring_an_inline_ontology() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "test/policy-inputs/ontology:main";
    let ledger = genesis_ledger(&fluree, ledger_id).await;
    let ledger = fluree
        .insert(
            ledger,
            &json!({"@context": context(), "@graph": [
                {"@id": "ex:alice", "ex:name": "Alice", "ex:ssn": "111-11-1111"}
            ]}),
        )
        .await
        .expect("seed")
        .ledger;
    // OWL2-RL by default, which a query may override.
    fluree
        .stage_owned(ledger)
        .upsert_turtle(&format!(
            r"
            @prefix f: <https://ns.flur.ee/db#> .
            @prefix rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .
            GRAPH <urn:fluree:{ledger_id}#config> {{
                <urn:config:main> rdf:type f:LedgerConfig ;
                                  f:reasoningDefaults <urn:config:reasoning> .
                <urn:config:reasoning> f:reasoningModes f:owl2rl .
            }}"
        ))
        .execute()
        .await
        .expect("config");
    let loaded = fluree.ledger(ledger_id).await.expect("load");

    let ontology = json!({
        "@context": {"ex": EX, "rdfs": "http://www.w3.org/2000/01/rdf-schema#"},
        "@id": "ex:ssn",
        "rdfs:subPropertyOf": {"@id": "ex:identifier"}
    });
    let hiding_ssn = json!({
        "policy": [{
            "@id": "ex:hideSsn",
            "f:required": true,
            "f:onProperty": [{"@id": format!("{EX}ssn")}],
            "f:action": "f:view",
            "f:allow": false
        }],
        "default-allow": true
    });
    let identifiers = |extra: Value, opts: Value| {
        let mut query = json!({
            "@context": context(),
            "from": ledger_id,
            "select": "?id",
            "where": {"@id": "ex:alice", "ex:identifier": "?id"},
            "opts": opts
        });
        for (key, value) in extra.as_object().expect("an object") {
            if key == "opts" {
                for (k, v) in value.as_object().expect("opts") {
                    query["opts"][k] = v.clone();
                }
            } else {
                query[key] = value.clone();
            }
        }
        query
    };

    let root = fluree
        .query_connection(&identifiers(
            json!({"reasoning": "owl2rl", "ontology": ontology.clone()}),
            json!({}),
        ))
        .await
        .expect("an unrestricted caller brings an ontology");
    assert_eq!(
        normalize_rows(&root.to_jsonld(&loaded.snapshot).expect("to_jsonld")),
        vec![json!("111-11-1111")]
    );

    for (extra, what) in [
        (
            json!({"reasoning": "owl2rl", "ontology": ontology.clone()}),
            "the query's own mode",
        ),
        (
            json!({"ontology": ontology.clone()}),
            "the ledger's default mode",
        ),
        (
            json!({"opts": {"ontology": ontology.clone()}}),
            "in opts, the ledger's default mode",
        ),
    ] {
        let result = fluree
            .query_connection(&identifiers(extra, hiding_ssn.clone()))
            .await;
        let err = match result {
            Ok(rows) => panic!(
                "{what}: the hidden SSN surfaced: {}",
                rows.to_jsonld(&loaded.snapshot).expect("to_jsonld")
            ),
            Err(err) => err,
        };
        assert_eq!(err.status_code(), 400, "{what}: {err}");
        assert_eq!(
            err.error_type(),
            "err:query/ReasoningRefused",
            "{what}: {err}"
        );
        assert!(
            err.to_string()
                .contains("a query's inline ontology needs an unrestricted view"),
            "{what}: {err}"
        );
    }
}

const RULES_GRAPH: &str = "http://example.org/rules";

/// Salaries for `ex:p0` .. `ex:p9`; the ledger reads its rules from its own
/// `f:rulesSource` graph (so `rules_source` names it), where an
/// administrator's rule makes everyone paid over 200000 an `ex:HighEarner`.
async fn salaries(fluree: &fluree_db_api::Fluree, ledger_id: &str) {
    let mut graph = Vec::new();
    for i in 0..10 {
        graph.push(json!({
            "@id": format!("ex:p{i}"),
            "ex:name": format!("P{i}"),
            "ex:salary": 150_000 + 10_000 * i64::from(i)
        }));
    }
    let ledger = genesis_ledger(fluree, ledger_id).await;
    let ledger = fluree
        .insert(ledger, &json!({"@context": context(), "@graph": graph}))
        .await
        .expect("seed")
        .ledger;
    let ledger = fluree
        .update(
            ledger,
            &json!({
                "@context": {"ex": EX, "f": "https://ns.flur.ee/db#"},
                "insert": [["graph", RULES_GRAPH, stored_rule(
                    "ex:highEarnerRule",
                    json!({
                        "@context": {"ex": EX},
                        "where": [{"@id": "?p", "ex:salary": "?s"}, ["filter", "(> ?s 200000)"]],
                        "insert": {"@id": "?p", "@type": "ex:HighEarner"}
                    })
                )]]
            }),
        )
        .await
        .expect("store rule")
        .ledger;
    fluree
        .stage_owned(ledger)
        .upsert_turtle(&format!(
            r"
            @prefix f: <https://ns.flur.ee/db#> .
            @prefix rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .
            GRAPH <urn:fluree:{ledger_id}#config> {{
                <urn:cfg:main>      rdf:type f:LedgerConfig ;
                                    f:datalogDefaults <urn:cfg:datalog> .
                <urn:cfg:datalog>   f:datalogEnabled true ;
                                    f:rulesSource <urn:cfg:rules-ref> .
                <urn:cfg:rules-ref> rdf:type f:GraphRef ;
                                    f:graphSource <urn:cfg:rules-src> .
                <urn:cfg:rules-src> f:graphSelector <{RULES_GRAPH}> .
            }}"
        ))
        .execute()
        .await
        .expect("config");
}

/// `ex:name` values, and nothing else.
fn names_only() -> Value {
    json!({
        "policy": [{
            "@id": "ex:readNames",
            "f:onProperty": [{"@id": format!("{EX}name")}],
            "f:action": "f:view",
            "f:allow": true
        }],
        "default-allow": false
    })
}

/// The rows and tally of a tracked reasoning query for high earners' names
/// over `ledger_id` under `opts`.
async fn high_earners(
    fluree: &fluree_db_api::Fluree,
    ledger_id: &str,
    opts: Value,
) -> (Vec<Value>, fluree_db_api::ReasoningTally) {
    let response = fluree
        .query_from()
        .jsonld(&json!({
            "@context": context(),
            "from": ledger_id,
            "select": "?n",
            "where": {"@id": "?p", "@type": "ex:HighEarner", "ex:name": "?n"},
            "reasoning": "datalog",
            "opts": opts
        }))
        .track_all()
        .execute_tracked()
        .await
        .expect("a tracked reasoning query");
    (
        normalize_rows(&response.result),
        response.reasoning.expect("a reasoning block"),
    )
}

/// The tracked tally of a caller under a non-root view policy leaves out
/// what names the administrator's rules (their names and digests, the
/// facts each derived, and where they were read) and the size of the
/// closure, which counts what the policy hides: `names_only` may not see a
/// salary, and the count of high earners would say how many there are. It
/// keeps whether the run was capped, its time, `rule_set` (an opaque digest
/// of the set) and the data the run read. An unrestricted caller sees all
/// of it.
#[tokio::test]
async fn a_restricted_caller_is_not_shown_the_rules_in_the_tally() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "test/policy-inputs/tally:main";
    salaries(&fluree, ledger_id).await;

    let (_, root) = high_earners(&fluree, ledger_id, json!({})).await;
    assert_eq!(
        root.rules.iter().map(|r| r.id.as_str()).collect::<Vec<_>>(),
        [format!("{EX}highEarnerRule")]
    );
    assert!(!root.rules_fired.is_empty(), "{root:?}");
    let source = root.rules_source.as_ref().expect("a rules source");
    assert_eq!(source.graph, RULES_GRAPH);
    assert_eq!(root.derived_facts, Some(4), "four earn over 200000");
    assert!(root.iterations.is_some(), "{root:?}");

    let (rows, restricted) = high_earners(&fluree, ledger_id, names_only()).await;
    assert_eq!(rows, Vec::<Value>::new(), "the derived class is hidden");
    assert!(restricted.rules.is_empty(), "{restricted:?}");
    assert!(restricted.rules_fired.is_empty(), "{restricted:?}");
    assert!(restricted.rules_source.is_none(), "{restricted:?}");
    assert_eq!(restricted.rule_set, root.rule_set);
    assert_eq!(restricted.data, root.data);
    assert!(!restricted.capped, "{restricted:?}");
    let json = serde_json::to_value(&restricted).expect("serialize");
    let mut keys: Vec<&str> = json
        .as_object()
        .expect("an object")
        .keys()
        .map(String::as_str)
        .collect();
    keys.sort_unstable();
    assert_eq!(
        keys,
        ["capped", "data", "duration_ms", "rule_set"],
        "nothing else is shown: {json}"
    );
}
