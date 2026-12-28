//! Same-ledger `f:rulesSource` routing.
//!
//! Datalog rules live in a non-default named graph; `f:rulesSource`
//! on the config graph points the rule extractor at that graph. The
//! extractor must scan the configured graph rather than the default
//! graph, and the resulting rules must execute against the query
//! graph as usual.

#![cfg(feature = "native")]

use crate::support::{genesis_ledger, normalize_rows};
use fluree_db_api::FlureeBuilder;
use serde_json::json;

fn config_iri(ledger_id: &str) -> String {
    format!("urn:fluree:{ledger_id}#config")
}

/// Seed a non-default graph with a grandparent datalog rule and
/// configure `f:rulesSource` to point at that graph. Returns the
/// post-tx ledger.
async fn seed_rules_in_named_graph(
    fluree: &fluree_db_api::Fluree,
    ledger_id: &str,
    rules_graph_iri: &str,
) -> fluree_db_api::LedgerState {
    let ledger = genesis_ledger(fluree, ledger_id).await;

    // JSON-LD update with `["graph", <iri>, {…}]` sugar so the
    // rule flake lands in the configured rules graph (rather than
    // the default graph). The rule body keeps `@type: @json` so it
    // stores as `FlakeValue::Json` — which `extract_datalog_rules`
    // is the only path that picks up.
    let rule_tx = json!({
        "@context": {
            "ex": "http://example.org/",
            "f":  "https://ns.flur.ee/db#"
        },
        "insert": [
            ["graph", rules_graph_iri, {
                "@id": "ex:grandparentRule",
                "f:rule": {
                    "@type":  "@json",
                    "@value": {
                        "@context": {"ex": "http://example.org/"},
                        "where":    {"@id": "?p", "ex:parent": {"ex:parent": "?g"}},
                        "insert":   {"@id": "?p", "ex:grandparent": {"@id": "?g"}}
                    }
                }
            }]
        ]
    });
    let r = fluree
        .update(ledger, &rule_tx)
        .await
        .expect("seed rule into named graph");
    let ledger = r.ledger;

    // Wire f:rulesSource → rules_graph_iri via the config graph.
    let cfg = config_iri(ledger_id);
    let cfg_trig = format!(
        r"
        @prefix f:   <https://ns.flur.ee/db#> .
        @prefix rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .

        GRAPH <{cfg}> {{
            <urn:cfg:main>     rdf:type           f:LedgerConfig .
            <urn:cfg:main>     f:datalogDefaults  <urn:cfg:datalog> .
            <urn:cfg:datalog>  f:datalogEnabled   true .
            <urn:cfg:datalog>  f:rulesSource      <urn:cfg:rules-ref> .
            <urn:cfg:rules-ref> rdf:type          f:GraphRef ;
                                f:graphSource    <urn:cfg:rules-src> .
            <urn:cfg:rules-src> f:graphSelector  <{rules_graph_iri}> .
        }}
    "
    );
    let r = fluree
        .stage_owned(ledger)
        .upsert_turtle(&cfg_trig)
        .execute()
        .await
        .expect("seed config with f:rulesSource");
    r.ledger
}

async fn insert_family_data(
    fluree: &fluree_db_api::Fluree,
    ledger: fluree_db_api::LedgerState,
) -> fluree_db_api::LedgerState {
    let data = json!({
        "@context": {"ex": "http://example.org/"},
        "@graph": [
            {"@id": "ex:alice", "ex:parent": {"@id": "ex:bob"}},
            {"@id": "ex:bob",   "ex:parent": {"@id": "ex:charlie"}}
        ]
    });
    fluree
        .insert(ledger, &data)
        .await
        .expect("insert family data")
        .ledger
}

async fn query_grandparent(
    fluree: &fluree_db_api::Fluree,
    ledger: &fluree_db_api::LedgerState,
) -> Vec<serde_json::Value> {
    // Deliberately the bare constructor. A view built this way carries no
    // resolved config, so `f:rulesSource` routing depends entirely on query
    // preparation completing the ledger's config defaults
    // (`complete_config_defaults`). This helper used to route through
    // `fluree.db(...)` to work around that not happening (fluree/db#1577);
    // now it is the pin. If these tests start failing with rules ignored,
    // config defaults have stopped reaching bare views.
    let view = fluree_db_api::GraphDb::from_ledger_state(ledger);
    let q = json!({
        "@context": {"ex": "http://example.org/"},
        "select": "?grandparent",
        "where":  {"@id": "ex:alice", "ex:grandparent": "?grandparent"},
        "reasoning": "datalog"
    });
    let rows = fluree
        .query(&view, &q)
        .await
        .unwrap()
        .to_jsonld(&ledger.snapshot)
        .unwrap();
    normalize_rows(&rows)
}

#[tokio::test]
async fn rules_source_in_named_graph_is_honored() {
    // Rules live in a named graph; config wires f:rulesSource at it;
    // the rule must fire and derive `ex:grandparent`.
    let fluree = FlureeBuilder::memory().build_memory();
    let rules_iri = "http://example.org/governance/rules";
    let ledger_id = "rules-src/honored:main";
    let ledger = seed_rules_in_named_graph(&fluree, ledger_id, rules_iri).await;
    let ledger = insert_family_data(&fluree, ledger).await;

    let results = query_grandparent(&fluree, &ledger).await;
    assert!(
        results.contains(&json!("ex:charlie")),
        "f:rulesSource → named graph must route rule extraction; \
         expected charlie derived as alice's grandparent, got: {results:?}"
    );
}

#[tokio::test]
async fn unknown_rules_source_graph_iri_fails_loudly() {
    // Misconfiguration: f:rulesSource points at a graph IRI that
    // doesn't exist in this ledger. Must surface as a config error
    // at db() load time, not silently fall back to "no rules".
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "rules-src/unknown-graph:main";
    let ledger = genesis_ledger(&fluree, ledger_id).await;

    let cfg = config_iri(ledger_id);
    let bad_iri = "http://example.org/this-graph-does-not-exist";
    let cfg_trig = format!(
        r"
        @prefix f:   <https://ns.flur.ee/db#> .
        @prefix rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .

        GRAPH <{cfg}> {{
            <urn:cfg:main>      rdf:type          f:LedgerConfig .
            <urn:cfg:main>      f:datalogDefaults <urn:cfg:datalog> .
            <urn:cfg:datalog>   f:datalogEnabled  true .
            <urn:cfg:datalog>   f:rulesSource     <urn:cfg:rules-ref> .
            <urn:cfg:rules-ref> rdf:type          f:GraphRef ;
                                f:graphSource     <urn:cfg:rules-src> .
            <urn:cfg:rules-src> f:graphSelector   <{bad_iri}> .
        }}
    "
    );
    fluree
        .stage_owned(ledger)
        .upsert_turtle(&cfg_trig)
        .execute()
        .await
        .expect("seed misconfigured rulesSource");

    let err = fluree
        .db(ledger_id)
        .await
        .expect_err("unknown rulesSource graph IRI must fail loudly");
    let msg = err.to_string();
    assert!(
        msg.contains("f:rulesSource") && msg.contains("not found"),
        "expected explicit f:rulesSource error, got: {msg}"
    );
}

#[tokio::test]
async fn rules_source_with_unsupported_at_t_fails_loudly() {
    // f:atT on f:rulesSource is reserved (Phase 3+). Must surface
    // as a config error rather than silently disabling rules.
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "rules-src/unsupported-at-t:main";
    let ledger = genesis_ledger(&fluree, ledger_id).await;

    let cfg = config_iri(ledger_id);
    let cfg_trig = format!(
        r"
        @prefix f:   <https://ns.flur.ee/db#> .
        @prefix rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .

        GRAPH <{cfg}> {{
            <urn:cfg:main>      rdf:type          f:LedgerConfig .
            <urn:cfg:main>      f:datalogDefaults <urn:cfg:datalog> .
            <urn:cfg:datalog>   f:datalogEnabled  true .
            <urn:cfg:datalog>   f:rulesSource     <urn:cfg:rules-ref> .
            <urn:cfg:rules-ref> rdf:type          f:GraphRef ;
                                f:graphSource     <urn:cfg:rules-src> .
            <urn:cfg:rules-src> f:graphSelector   f:defaultGraph ;
                                f:atT             5 .
        }}
    "
    );
    fluree
        .stage_owned(ledger)
        .upsert_turtle(&cfg_trig)
        .execute()
        .await
        .expect("seed config with reserved f:atT");

    let err = fluree
        .db(ledger_id)
        .await
        .expect_err("f:atT on f:rulesSource must surface as a config error");
    let msg = err.to_string();
    assert!(
        msg.contains("f:atT"),
        "expected f:atT mention in error, got: {msg}"
    );
}

#[tokio::test]
async fn rule_in_named_graph_without_rules_source_is_ignored() {
    // Negative control: same rule, same named graph, but NO
    // f:rulesSource configured. The extractor defaults to the
    // query graph (g_id=0); the rule isn't visible there, so no
    // grandparent fact is derived. This proves the wiring above
    // is load-bearing, not a coincidence.
    let fluree = FlureeBuilder::memory().build_memory();
    let rules_iri = "http://example.org/governance/rules";
    let ledger_id = "rules-src/no-config:main";
    let ledger = genesis_ledger(&fluree, ledger_id).await;

    // Same rule, same named graph — but no `f:rulesSource` config.
    let rule_tx = json!({
        "@context": {
            "ex": "http://example.org/",
            "f":  "https://ns.flur.ee/db#"
        },
        "insert": [
            ["graph", rules_iri, {
                "@id": "ex:grandparentRule",
                "f:rule": {
                    "@type":  "@json",
                    "@value": {
                        "@context": {"ex": "http://example.org/"},
                        "where":    {"@id": "?p", "ex:parent": {"ex:parent": "?g"}},
                        "insert":   {"@id": "?p", "ex:grandparent": {"@id": "?g"}}
                    }
                }
            }]
        ]
    });
    let r = fluree.update(ledger, &rule_tx).await.expect("seed rule");
    let ledger = insert_family_data(&fluree, r.ledger).await;

    let results = query_grandparent(&fluree, &ledger).await;
    assert!(
        !results.contains(&json!("ex:charlie")),
        "without f:rulesSource the named-graph rule must not be \
         discovered; got an unexpected derived charlie: {results:?}"
    );
}

/// The tracked `reasoning` block of a grandparent query over `ledger`.
async fn grandparent_tally(
    fluree: &fluree_db_api::Fluree,
    ledger: &fluree_db_api::LedgerState,
) -> fluree_db_api::ReasoningTally {
    let view = fluree_db_api::GraphDb::from_ledger_state(ledger);
    view.query(fluree)
        .jsonld(&json!({
            "@context": {"ex": "http://example.org/"},
            "select": "?grandparent",
            "where":  {"@id": "ex:alice", "ex:grandparent": "?grandparent"},
            "reasoning": "datalog",
            "opts": {"meta": true}
        }))
        .execute_tracked()
        .await
        .expect("tracked query")
        .reasoning
        .expect("a reasoning query reports its reasoning")
}

/// A tracked response says what ran: the rule set by content, the facts each
/// rule derived, and, for rules read from a configured `f:rulesSource` graph
/// rather than the graph the query reads, that graph and the `t` it was read
/// at. Rules stored in the queried graph itself report no source.
#[tokio::test]
async fn the_tally_names_the_rule_set_and_a_rules_source_graph() {
    let fluree = FlureeBuilder::memory().build_memory();
    let rules_iri = "http://example.org/governance/rules";
    let ledger_id = "rules-src/tally:main";
    let ledger = seed_rules_in_named_graph(&fluree, ledger_id, rules_iri).await;
    let ledger = insert_family_data(&fluree, ledger).await;

    let tally = grandparent_tally(&fluree, &ledger).await;
    let source = tally
        .rules_source
        .expect("a rules source graph is reported");
    assert_eq!(source.ledger, ledger_id);
    assert_eq!(source.graph, rules_iri);
    assert_eq!(source.t, ledger.t());
    let configured = tally.rule_set.expect("rule set reported");
    assert_eq!(configured.len(), 64, "SHA-256 hex: {configured}");
    assert_eq!(
        tally.rules_fired.get("http://example.org/grandparentRule"),
        Some(&1),
        "{:?}",
        tally.rules_fired
    );

    // The same rule stored in the default graph, which the query reads.
    let local_id = "rules-src/tally-local:main";
    let local = genesis_ledger(&fluree, local_id).await;
    let local = fluree
        .insert(
            local,
            &json!({
                "@context": {"ex": "http://example.org/", "f": "https://ns.flur.ee/db#"},
                "@id": "ex:grandparentRule",
                "f:rule": {"@type": "@json", "@value": {
                    "@context": {"ex": "http://example.org/"},
                    "where":    {"@id": "?p", "ex:parent": {"ex:parent": "?g"}},
                    "insert":   {"@id": "?p", "ex:grandparent": {"@id": "?g"}}
                }}
            }),
        )
        .await
        .expect("store rule")
        .ledger;
    let local = insert_family_data(&fluree, local).await;
    let tally = grandparent_tally(&fluree, &local).await;
    assert_eq!(tally.rules_source, None);
    assert_eq!(
        tally.rule_set.as_deref(),
        Some(configured.as_str()),
        "the same rule, by id and text, is the same rule set wherever it is stored"
    );
}

/// An `f:rulesSource` naming the default graph, read by a query whose default
/// graph is a named graph, is a graph the query does not read. The tally
/// names it by the `f:defaultGraph` IRI, as it names another ledger's default
/// graph: leaving `rules_source` out would read as "the rules are in the
/// graph the query reads". A query over the default graph itself reads the
/// rules where they are, and reports no source.
#[tokio::test]
async fn the_tally_names_the_default_graph_as_a_rules_source() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "rules-src/tally-default-graph:main";
    let family_iri = "http://example.org/family";
    let ledger = fluree
        .insert(
            genesis_ledger(&fluree, ledger_id).await,
            &json!({
                "@context": {"ex": "http://example.org/", "f": "https://ns.flur.ee/db#"},
                "@id": "ex:grandparentRule",
                "f:rule": {"@type": "@json", "@value": {
                    "@context": {"ex": "http://example.org/"},
                    "where":    {"@id": "?p", "ex:parent": {"ex:parent": "?g"}},
                    "insert":   {"@id": "?p", "ex:grandparent": {"@id": "?g"}}
                }}
            }),
        )
        .await
        .expect("store the rule in the default graph")
        .ledger;
    let cfg = config_iri(ledger_id);
    let ledger = fluree
        .stage_owned(ledger)
        .upsert_turtle(&format!(
            r"
            @prefix f:   <https://ns.flur.ee/db#> .
            @prefix rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .
            GRAPH <{cfg}> {{
                <urn:cfg:main>      rdf:type          f:LedgerConfig ;
                                    f:datalogDefaults <urn:cfg:datalog> .
                <urn:cfg:datalog>   f:datalogEnabled  true ;
                                    f:rulesSource     <urn:cfg:rules-ref> .
                <urn:cfg:rules-ref> rdf:type          f:GraphRef ;
                                    f:graphSource     <urn:cfg:rules-src> .
                <urn:cfg:rules-src> f:graphSelector   f:defaultGraph .
            }}"
        ))
        .execute()
        .await
        .expect("f:rulesSource naming the default graph")
        .ledger;
    let family = |graph: &str| {
        json!({
            "@context": {"ex": "http://example.org/"},
            "insert": [
                ["graph", graph, {"@id": "ex:alice", "ex:parent": {"@id": "ex:bob"}}],
                ["graph", graph, {"@id": "ex:bob", "ex:parent": {"@id": "ex:charlie"}}]
            ]
        })
    };
    let ledger = fluree
        .update(ledger, &family(family_iri))
        .await
        .expect("family data in a named graph")
        .ledger;
    insert_family_data(&fluree, ledger).await;

    let named = grandparent_tally_from(&fluree, json!(format!("{ledger_id}#{family_iri}"))).await;
    assert_eq!(
        named.rules_fired.get("http://example.org/grandparentRule"),
        Some(&1),
        "the default graph's rule ran over the named graph: {:?}",
        named.rules_fired
    );
    let source = named
        .rules_source
        .expect("rules read from a graph the query does not read are reported");
    assert_eq!(source.ledger, ledger_id);
    assert_eq!(source.graph, fluree_vocab::config_iris::DEFAULT_GRAPH);

    let default = grandparent_tally_from(&fluree, json!(ledger_id)).await;
    assert_eq!(default.rules_source, None);
}

/// The tracked `reasoning` block of a grandparent query whose `from` is
/// `from` (a ledger address, or several for a dataset).
async fn grandparent_tally_from(
    fluree: &fluree_db_api::Fluree,
    from: serde_json::Value,
) -> fluree_db_api::ReasoningTally {
    fluree
        .query_from()
        .jsonld(&{
            let mut q = json!({
                "@context": {"ex": "http://example.org/"},
                "select": "?grandparent",
                "where":  {"@id": "ex:alice", "ex:grandparent": "?grandparent"},
                "reasoning": "datalog"
            });
            // A dataset is given as `{"from": …, "fromNamed": […]}`: rules run
            // over a default graph of one graph (#2463), so the other ledger is
            // a named graph, not a second `from`.
            match &from {
                serde_json::Value::Object(dataset) => {
                    for (k, v) in dataset {
                        q[k] = v.clone();
                    }
                }
                _ => q["from"] = from.clone(),
            }
            q
        })
        .track_all()
        .execute_tracked()
        .await
        .unwrap_or_else(|e| panic!("tracked query from {from}: {e:?}"))
        .reasoning
        .unwrap_or_else(|| panic!("a reasoning query from {from} reports its reasoning"))
}

/// A ledger with the grandparent rule in a named graph, family data
/// committed at the first receipt returned, and a later commit at the head
/// (the second).
async fn family_then_a_later_commit(
    fluree: &fluree_db_api::Fluree,
    ledger_id: &str,
) -> (fluree_db_api::CommitReceipt, fluree_db_api::CommitReceipt) {
    let rules_iri = "http://example.org/governance/rules";
    let ledger = seed_rules_in_named_graph(fluree, ledger_id, rules_iri).await;
    let family = fluree
        .insert(
            ledger,
            &json!({
                "@context": {"ex": "http://example.org/"},
                "@graph": [
                    {"@id": "ex:alice", "ex:parent": {"@id": "ex:bob"}},
                    {"@id": "ex:bob",   "ex:parent": {"@id": "ex:charlie"}}
                ]
            }),
        )
        .await
        .expect("insert family data");
    let pinned = family.receipt.clone();
    let head = fluree
        .insert(
            family.ledger,
            &json!({"@context": {"ex": "http://example.org/"}, "@id": "ex:dana", "ex:age": 7}),
        )
        .await
        .expect("a later commit")
        .receipt;
    assert!(head.t > pinned.t, "{} > {}", head.t, pinned.t);
    (pinned, head)
}

/// A tracked response names the data the rules ran over by the commit that
/// produced the queried `t`: the head's own commit for a query at the head,
/// and the earlier commit for one pinned by `t` or by commit, on the single
/// view and the dataset path alike.
#[tokio::test]
async fn the_tally_names_the_data_commit_the_rules_ran_over() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "rules-src/data-commit:main";
    let (pinned, head) = family_then_a_later_commit(&fluree, ledger_id).await;
    let other_id = "rules-src/data-commit-other:main";
    fluree
        .insert(
            genesis_ledger(&fluree, other_id).await,
            &json!({"@context": {"ex": "http://example.org/"}, "@id": "ex:x", "ex:p": 1}),
        )
        .await
        .expect("seed another ledger");

    let named = |receipt: &fluree_db_api::CommitReceipt| fluree_db_api::ReasoningDataTally {
        ledger: ledger_id.to_string(),
        t: receipt.t,
        commit_id: Some(receipt.commit_id.to_string()),
    };
    let at_t = format!("{ledger_id}@t:{}", pinned.t);
    let at_commit = format!("{ledger_id}@commit:{}", pinned.commit_id);
    for (from, expected, what) in [
        (json!(ledger_id), named(&head), "the head"),
        (json!(at_t), named(&pinned), "pinned by t"),
        (json!(at_commit), named(&pinned), "pinned by commit"),
        (
            json!({"from": [ledger_id], "fromNamed": [other_id]}),
            named(&head),
            "a dataset at the head",
        ),
        (
            json!({"from": [at_t], "fromNamed": [other_id]}),
            named(&pinned),
            "a dataset pinned by t",
        ),
    ] {
        let tally = grandparent_tally_from(&fluree, from).await;
        assert_eq!(tally.data, Some(expected), "{what}");
    }
}

/// A view loaded at the head and moved back with `as_of` still holds the
/// head's commit id; its tally names the commit that produced the `t` it
/// reads, not the head's.
#[tokio::test]
async fn the_tally_of_a_view_moved_back_names_the_earlier_commit() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "rules-src/data-commit-as-of:main";
    let (pinned, _head) = family_then_a_later_commit(&fluree, ledger_id).await;
    let query = json!({
        "@context": {"ex": "http://example.org/"},
        "select": "?grandparent",
        "where":  {"@id": "ex:alice", "ex:grandparent": "?grandparent"},
        "reasoning": "datalog"
    });
    let view = fluree
        .db(ledger_id)
        .await
        .expect("head view")
        .as_of(pinned.t);
    let tally = view
        .query(&fluree)
        .jsonld(&query)
        .track_all()
        .execute_tracked()
        .await
        .expect("tracked query")
        .reasoning
        .expect("a reasoning query reports its reasoning");
    assert_eq!(
        tally.data,
        Some(fluree_db_api::ReasoningDataTally {
            ledger: ledger_id.to_string(),
            t: pinned.t,
            commit_id: Some(pinned.commit_id.to_string()),
        })
    );
}
