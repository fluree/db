//! A query's `rulesFrom`: reason with the stored rules of a graph of some
//! ledger, at a pin, in place of the queried ledger's configured ones.
//!
//! The rules ledger R holds `ex:r1` (`@json`: a score over 10 makes an
//! `ex:Candidate`) and `ex:r2` (`f:sparql`: anything scored is an
//! `ex:SparqlCandidate`) in `ex:rules` at its first commit, and later gains
//! `ex:r3` (a score over 1 makes an `ex:Candidate`). The data ledger D scores
//! alice 5 and bob 50; it stores its own rule `ex:own` (every account is an
//! `ex:OwnDerived`) and its config reads `f:rulesSource` from another
//! ledger, M, whose `ex:configured` makes every account an
//! `ex:ConfiguredDerived`. So which classes come back says which rules ran.

#![cfg(feature = "native")]

use crate::support::{genesis_ledger, normalize_rows, normalize_sparql_bindings};
use fluree_db_api::reasoning_index::RefreshOutcome;
use fluree_db_api::{
    CommitReceipt, Fluree, FlureeBuilder, QueryExecutionOptions, ReasoningDataTally,
    ReasoningTally, RulesSourceTally, TrackedErrorResponse, VerifiedIdentity,
};
use serde_json::{json, Value};

const RULES_GRAPH: &str = "http://example.org/rules";
const CONFIGURED_GRAPH: &str = "http://example.org/configured-rules";
const EX: &str = "http://example.org/";

fn config_iri(ledger_id: &str) -> String {
    format!("urn:fluree:{ledger_id}#config")
}

fn rule_r1() -> Value {
    json!({"@id": "ex:r1", "f:rule": {"@type": "@json", "@value": {
        "@context": {"ex": EX},
        "where": [{"@id": "?a", "ex:score": "?s"}, ["filter", "(> ?s 10)"]],
        "insert": {"@id": "?a", "@type": "ex:Candidate"}
    }}})
}

fn rule_r2() -> Value {
    json!({"@id": "ex:r2", "f:rule": {"@type": "f:sparql", "@value":
        "PREFIX ex: <http://example.org/> \
         CONSTRUCT { ?a a ex:SparqlCandidate } WHERE { ?a ex:score ?s }"}})
}

fn rule_r3() -> Value {
    json!({"@id": "ex:r3", "f:rule": {"@type": "@json", "@value": {
        "@context": {"ex": EX},
        "where": [{"@id": "?a", "ex:score": "?s"}, ["filter", "(> ?s 1)"]],
        "insert": {"@id": "?a", "@type": "ex:Candidate"}
    }}})
}

/// A rule making every account an instance of `class`.
fn account_rule(id: &str, class: &str) -> Value {
    json!({"@id": id, "f:rule": {"@type": "@json", "@value": {
        "@context": {"ex": EX},
        "where": {"@id": "?a", "@type": "ex:Account"},
        "insert": {"@id": "?a", "@type": class}
    }}})
}

/// Add `rules` to `graph` of `ledger_id` (created when `create`).
async fn store_rules(
    fluree: &Fluree,
    ledger_id: &str,
    graph: &str,
    rules: Vec<Value>,
    create: bool,
) -> CommitReceipt {
    let ledger = if create {
        genesis_ledger(fluree, ledger_id).await
    } else {
        fluree.ledger(ledger_id).await.expect("load ledger")
    };
    let insert: Vec<Value> = rules
        .into_iter()
        .map(|rule| json!(["graph", graph, rule]))
        .collect();
    fluree
        .update(
            ledger,
            &json!({
                "@context": {"ex": EX, "f": "https://ns.flur.ee/db#"},
                "insert": insert
            }),
        )
        .await
        .expect("store rules")
        .receipt
}

/// D: alice (5) and bob (50), both accounts; its own `ex:own` rule in its
/// default graph; `extra_config` in its config graph (a rules source).
async fn data_ledger(fluree: &Fluree, data_id: &str, extra_config: &str) {
    let data = genesis_ledger(fluree, data_id).await;
    let data = fluree
        .insert(
            data,
            &json!({"@context": {"ex": EX, "f": "https://ns.flur.ee/db#"}, "@graph": [
                {"@id": "ex:alice", "@type": "ex:Account", "ex:score": 5},
                {"@id": "ex:bob", "@type": "ex:Account", "ex:score": 50},
                account_rule("ex:own", "ex:OwnDerived")
            ]}),
        )
        .await
        .expect("seed D")
        .ledger;
    let cfg = config_iri(data_id);
    fluree
        .stage_owned(data)
        .upsert_turtle(&format!(
            r"
            @prefix f:   <https://ns.flur.ee/db#> .
            @prefix rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .
            GRAPH <{cfg}> {{
                <urn:cfg:main> rdf:type f:LedgerConfig .
                {extra_config}
            }}"
        ))
        .execute()
        .await
        .expect("seed D config");
}

/// D's config reads its rules from `model_id`'s configured graph.
fn cross_ledger_rules_source(model_id: &str) -> String {
    format!(
        r"
        <urn:cfg:main>      f:datalogDefaults <urn:cfg:datalog> .
        <urn:cfg:datalog>   f:datalogEnabled  true ;
                            f:rulesSource     <urn:cfg:rules-ref> .
        <urn:cfg:rules-ref> rdf:type          f:GraphRef ;
                            f:graphSource     <urn:cfg:rules-src> .
        <urn:cfg:rules-src> f:ledger          <{model_id}> ;
                            f:graphSelector   <{CONFIGURED_GRAPH}> ."
    )
}

/// The ledgers of the module docs: R (with `ex:r1` and `ex:r2` at its first
/// commit, whose receipt this returns), M, and D reading M's rules.
async fn ledgers(fluree: &Fluree, rules_id: &str, model_id: &str, data_id: &str) -> CommitReceipt {
    let pinned = store_rules(
        fluree,
        rules_id,
        RULES_GRAPH,
        vec![rule_r1(), rule_r2()],
        true,
    )
    .await;
    store_rules(
        fluree,
        model_id,
        CONFIGURED_GRAPH,
        vec![account_rule("ex:configured", "ex:ConfiguredDerived")],
        true,
    )
    .await;
    data_ledger(fluree, data_id, &cross_ledger_rules_source(model_id)).await;
    pinned
}

/// The `(subject, class)` rows a tracked query over D returns, with the
/// tracked `reasoning` block. `extra` is merged into the query at the top
/// level.
async fn classes(
    fluree: &Fluree,
    data_id: &str,
    extra: Value,
) -> Result<(Vec<Value>, ReasoningTally), TrackedErrorResponse> {
    let mut query = json!({
        "@context": {"ex": EX},
        "select": ["?a", "?c"],
        "where": {"@id": "?a", "@type": "?c"},
        "opts": {"meta": true}
    });
    for (key, value) in extra.as_object().expect("an object") {
        query[key] = value.clone();
    }
    let view = fluree.db(data_id).await.expect("load D");
    let response = view.query(fluree).jsonld(&query).execute_tracked().await?;
    let rows = normalize_rows(&response.result);
    let tally = response
        .reasoning
        .expect("a reasoning query reports its reasoning");
    Ok((rows, tally))
}

/// [`classes`] through SPARQL, with `rules_from` in its `rules-from` pragma.
async fn sparql_classes(
    fluree: &Fluree,
    data_id: &str,
    rules_from: &str,
) -> Result<(Vec<Value>, ReasoningTally), TrackedErrorResponse> {
    let sparql = format!(
        "# PRAGMA rules-from: {rules_from}\n\
         # PRAGMA meta: true\n\
         PREFIX ex: <http://example.org/>\n\
         SELECT ?a ?c WHERE {{ ?a a ?c }}"
    );
    let view = fluree.db(data_id).await.expect("load D");
    let response = view.query(fluree).sparql(&sparql).execute_tracked().await?;
    let rows = normalize_sparql_bindings(&response.result)
        .iter()
        .map(|b| {
            let short = |v: &str| {
                let iri = b[v]["value"].as_str().expect("an IRI");
                json!(iri.replacen(EX, "ex:", 1))
            };
            json!([short("a"), short("c")])
        })
        .collect();
    let tally = response
        .reasoning
        .expect("a reasoning query reports its reasoning");
    Ok((rows, tally))
}

fn has(rows: &[Value], subject: &str, class: &str) -> bool {
    rows.contains(&json!([subject, class]))
}

fn rule_ids(tally: &ReasoningTally) -> Vec<&str> {
    tally.rules.iter().map(|r| r.id.as_str()).collect()
}

/// R's rules as of its first commit ran, and nothing else of the stored kind.
#[track_caller]
fn assert_ran_pinned_rules(rows: &[Value], what: &str) {
    assert!(has(rows, "ex:bob", "ex:Candidate"), "{what}: {rows:?}");
    assert!(
        has(rows, "ex:alice", "ex:SparqlCandidate"),
        "{what}: {rows:?}"
    );
    assert!(
        has(rows, "ex:bob", "ex:SparqlCandidate"),
        "{what}: {rows:?}"
    );
    assert!(
        !has(rows, "ex:alice", "ex:Candidate"),
        "ex:r3 came after the pin: {what}: {rows:?}"
    );
    assert!(
        !has(rows, "ex:alice", "ex:OwnDerived") && !has(rows, "ex:alice", "ex:ConfiguredDerived"),
        "rulesFrom replaces D's own and configured rules: {what}: {rows:?}"
    );
}

/// Pinned by commit or by `t`, `rulesFrom` reads R's rules as they were at
/// the pin: a rule added to R after it does not run, and the tally names R,
/// its graph, the pinned `t` and the pinned commit. Unpinned, it reads R's
/// head. Either way D's own and configured rules do not run.
#[tokio::test]
async fn rules_from_reads_the_rules_at_its_pin() {
    let fluree = FlureeBuilder::memory().build_memory();
    let (rules_id, model_id, data_id) = (
        "test/rules-from/pin-rules:main",
        "test/rules-from/pin-model:main",
        "test/rules-from/pin-data:main",
    );
    let pinned = ledgers(&fluree, rules_id, model_id, data_id).await;
    let head = store_rules(&fluree, rules_id, RULES_GRAPH, vec![rule_r3()], false).await;
    assert!(head.t > pinned.t);

    let pinned_source = RulesSourceTally {
        ledger: rules_id.to_string(),
        graph: RULES_GRAPH.to_string(),
        t: pinned.t,
        commit_id: Some(pinned.commit_id.to_string()),
    };
    for (rules_from, what) in [
        (
            format!("{rules_id}@commit:{}#{RULES_GRAPH}", pinned.commit_id),
            "pinned by commit",
        ),
        (
            format!("{rules_id}@t:{}#{RULES_GRAPH}", pinned.t),
            "pinned by t",
        ),
    ] {
        let (rows, tally) = classes(&fluree, data_id, json!({"rulesFrom": rules_from}))
            .await
            .unwrap_or_else(|e| panic!("{what}: {e:?}"));
        assert_ran_pinned_rules(&rows, what);
        assert_eq!(tally.rules_source.as_ref(), Some(&pinned_source), "{what}");
        assert_eq!(
            rule_ids(&tally),
            [format!("{EX}r1"), format!("{EX}r2")],
            "{what}"
        );
    }

    // At the head, ex:r3 runs too, and the tally names the head's commit.
    let (rows, tally) = classes(
        &fluree,
        data_id,
        json!({"rulesFrom": format!("{rules_id}#{RULES_GRAPH}")}),
    )
    .await
    .expect("head");
    assert!(has(&rows, "ex:alice", "ex:Candidate"), "{rows:?}");
    assert!(!has(&rows, "ex:alice", "ex:OwnDerived"), "{rows:?}");
    assert_eq!(
        tally.rules_source,
        Some(RulesSourceTally {
            t: head.t,
            commit_id: Some(head.commit_id.to_string()),
            ..pinned_source
        })
    );
    assert_eq!(
        rule_ids(&tally),
        [format!("{EX}r1"), format!("{EX}r2"), format!("{EX}r3")]
    );
}

/// A `rulesFrom` naming a ledger's default graph (no graph, or `urn:default`)
/// reports it by the `f:defaultGraph` IRI, as the tally names every default
/// graph. Written after the `#`, that IRI names the default graph again, so
/// the record replays as a `rulesFrom`.
#[tokio::test]
async fn rules_from_the_default_graph_names_it_in_the_tally() {
    let fluree = FlureeBuilder::memory().build_memory();
    let (rules_id, model_id, data_id) = (
        "test/rules-from/default-graph-rules:main",
        "test/rules-from/default-graph-model:main",
        "test/rules-from/default-graph-data:main",
    );
    ledgers(&fluree, rules_id, model_id, data_id).await;
    let receipt = fluree
        .insert(
            fluree.ledger(rules_id).await.expect("load R"),
            &json!({"@context": {"ex": EX, "f": "https://ns.flur.ee/db#"}, "@graph": [
                account_rule("ex:inDefault", "ex:DefaultGraphDerived")
            ]}),
        )
        .await
        .expect("a rule in R's default graph")
        .receipt;

    for address in [
        rules_id.to_string(),
        format!("{rules_id}#{}", fluree_db_core::DEFAULT_GRAPH_IRI),
        format!("{rules_id}#{}", fluree_vocab::config_iris::DEFAULT_GRAPH),
    ] {
        let (rows, tally) = classes(&fluree, data_id, json!({"rulesFrom": address}))
            .await
            .unwrap_or_else(|e| panic!("{address}: {e:?}"));
        assert!(
            has(&rows, "ex:alice", "ex:DefaultGraphDerived"),
            "{address}: {rows:?}"
        );
        assert_eq!(rule_ids(&tally), [format!("{EX}inDefault")], "{address}");
        assert_eq!(
            tally.rules_source,
            Some(RulesSourceTally {
                ledger: rules_id.to_string(),
                graph: fluree_vocab::config_iris::DEFAULT_GRAPH.to_string(),
                t: receipt.t,
                commit_id: Some(receipt.commit_id.to_string()),
            }),
            "{address}"
        );
    }
}

/// One IRI names one rule. The rules `rulesFrom` names replace D's stored
/// rules, which are not read, so a rule there on the IRI of one D stores
/// (`ex:own`) is the only rule of that name and runs. A query-time rule run
/// beside them under the same IRI is two rules of one name, and is refused.
#[tokio::test]
async fn a_rule_iri_rules_from_shares_with_the_data_ledger_does_not_collide() {
    let fluree = FlureeBuilder::memory().build_memory();
    let (rules_id, model_id, data_id) = (
        "test/rules-from/shared-iri-rules:main",
        "test/rules-from/shared-iri-model:main",
        "test/rules-from/shared-iri-data:main",
    );
    ledgers(&fluree, rules_id, model_id, data_id).await;
    store_rules(
        &fluree,
        rules_id,
        RULES_GRAPH,
        vec![account_rule("ex:own", "ex:NamedOwn")],
        false,
    )
    .await;
    let rules_from = format!("{rules_id}#{RULES_GRAPH}");

    let (rows, tally) = classes(&fluree, data_id, json!({"rulesFrom": rules_from}))
        .await
        .expect("R's ex:own stands in for D's");
    assert!(has(&rows, "ex:alice", "ex:NamedOwn"), "{rows:?}");
    assert!(!has(&rows, "ex:alice", "ex:OwnDerived"), "{rows:?}");
    assert_eq!(
        rule_ids(&tally),
        [format!("{EX}own"), format!("{EX}r1"), format!("{EX}r2")]
    );

    let err = classes(
        &fluree,
        data_id,
        json!({"rulesFrom": rules_from, "rules": [{
            "@id": format!("{EX}own"),
            "@context": {"ex": EX},
            "where": {"@id": "?a", "@type": "ex:Account"},
            "insert": {"@id": "?a", "@type": "ex:QueryTimeOwn"}
        }]}),
    )
    .await
    .expect_err("a query-time rule under a rulesFrom rule's IRI");
    assert_eq!(err.status, 400, "{}", err.error);
    assert!(
        err.error
            .contains(&format!("query-time datalog rule <{EX}own>")),
        "{}",
        err.error
    );
}

/// A query-time rule's `@id` names it by the IRI its context expands it to,
/// as a stored rule is named by its subject's: a compact `@id` for a stored
/// rule's IRI is refused as the full one is, whether the rule is a body, a
/// stored-rule document (with a context of its own, or only its rule value's)
/// or a SPARQL rule, and whether the stored rule is D's own or read from
/// another ledger. One no stored rule has runs, and the tally names it by its
/// IRI.
#[tokio::test]
async fn a_compact_query_time_rule_id_names_the_iri_it_expands_to() {
    let fluree = FlureeBuilder::memory().build_memory();
    let (rules_id, model_id, data_id) = (
        "test/rules-from/compact-id-rules:main",
        "test/rules-from/compact-id-model:main",
        "test/rules-from/compact-id-data:main",
    );
    ledgers(&fluree, rules_id, model_id, data_id).await;
    let body = || {
        json!({
            "where": {"@id": "?a", "@type": "ex:Account"},
            "insert": {"@id": "?a", "@type": "ex:QueryTimeOwn"}
        })
    };
    let with = |mut value: Value, extra: Value| {
        for (key, v) in extra.as_object().expect("an object") {
            value[key] = v.clone();
        }
        value
    };
    let context = json!({"@context": {"ex": EX}});
    let sparql = json!({"@type": "f:sparql", "@value": format!(
        "PREFIX ex: <{EX}> CONSTRUCT {{ ?a a ex:QueryTimeOwn }} WHERE {{ ?a a ex:Account }}"
    )});
    let shapes = |id: &str| {
        let id = json!({ "@id": id });
        [
            (
                "a rule body",
                with(with(body(), context.clone()), id.clone()),
            ),
            (
                "a stored-rule document",
                with(
                    json!({"f:rule": {"@type": "@json", "@value": with(body(), context.clone())}}),
                    with(context.clone(), id.clone()),
                ),
            ),
            (
                "a stored-rule document, its rule value's context",
                with(
                    json!({"f:rule": {"@type": "@json", "@value": with(body(), context.clone())}}),
                    id.clone(),
                ),
            ),
            (
                "a SPARQL rule",
                with(sparql.clone(), with(context.clone(), id)),
            ),
        ]
    };

    // D stores ex:own; ex:configured is read from M.
    for (stored, what) in [("own", "D's own"), ("configured", "another ledger's")] {
        for (shape, rule) in shapes(&format!("ex:{stored}")) {
            let err = classes(
                &fluree,
                data_id,
                json!({"reasoning": "datalog", "rules": [rule]}),
            )
            .await
            .err()
            .unwrap_or_else(|| panic!("{shape} ran beside {what} rule of its IRI"));
            assert_eq!(err.status, 400, "{shape}, {what}: {}", err.error);
            assert!(
                err.error
                    .contains(&format!("query-time datalog rule <{EX}{stored}>")),
                "{shape}, {what}: {}",
                err.error
            );
        }
    }
    for (shape, rule) in shapes("ex:mine") {
        let (rows, tally) = classes(
            &fluree,
            data_id,
            json!({"reasoning": "datalog", "rules": [rule]}),
        )
        .await
        .unwrap_or_else(|e| panic!("{shape}: {} {}", e.status, e.error));
        assert!(
            has(&rows, "ex:alice", "ex:QueryTimeOwn"),
            "{shape}: {rows:?}"
        );
        assert!(
            rule_ids(&tally).contains(&format!("{EX}mine").as_str()),
            "{shape}: {:?}",
            rule_ids(&tally)
        );
    }
}

/// The same ledger queried with and without `rulesFrom`, back to back and
/// again with the reasoning cache warm: each query gets its own rules' facts
/// and rule set. A `rulesFrom` that left the configured rules in what the
/// reasoning settles to, or a cache key that did not tell the two apart,
/// would serve one query the other's answer.
#[tokio::test]
async fn rules_from_and_the_configured_rules_do_not_share_an_answer() {
    let fluree = FlureeBuilder::memory().build_memory();
    let (rules_id, model_id, data_id) = (
        "test/rules-from/cache-rules:main",
        "test/rules-from/cache-model:main",
        "test/rules-from/cache-data:main",
    );
    let pinned = ledgers(&fluree, rules_id, model_id, data_id).await;
    let rules_from = json!({
        "rulesFrom": format!("{rules_id}@commit:{}#{RULES_GRAPH}", pinned.commit_id)
    });

    let mut rule_sets = Vec::new();
    for round in ["cold", "warm"] {
        let (rows, configured) = classes(&fluree, data_id, json!({"reasoning": "datalog"}))
            .await
            .expect("configured rules");
        assert!(has(&rows, "ex:alice", "ex:OwnDerived"), "{round}: {rows:?}");
        assert!(
            has(&rows, "ex:alice", "ex:ConfiguredDerived"),
            "{round}: {rows:?}"
        );
        assert!(!has(&rows, "ex:bob", "ex:Candidate"), "{round}: {rows:?}");
        assert_eq!(
            configured.rules_source.as_ref().map(|s| s.ledger.as_str()),
            Some(model_id),
            "{round}"
        );

        let (rows, named) = classes(&fluree, data_id, rules_from.clone())
            .await
            .expect("rulesFrom");
        assert_ran_pinned_rules(&rows, round);
        assert_eq!(
            named.rules_source.as_ref().map(|s| s.ledger.as_str()),
            Some(rules_id),
            "{round}"
        );
        assert_ne!(configured.rule_set, named.rule_set, "{round}");
        rule_sets.push((configured.rule_set, named.rule_set));
    }
    assert_eq!(
        rule_sets[0], rule_sets[1],
        "a warm cache answers as a cold one"
    );
}

/// Register D's `{"reasoning": "datalog"}` program and publish its first
/// generation: D's own rule and the rules its config reads from M.
async fn index_the_configured_rules(
    fluree: &Fluree,
    data_id: &str,
) -> fluree_db_core::reasoning_index::ReasoningIndexId {
    let index = fluree
        .register_reasoning_index(data_id, &json!({"reasoning": "datalog"}))
        .await
        .expect("register");
    let outcome = fluree
        .refresh_reasoning_index(data_id, &index)
        .await
        .expect("refresh");
    assert!(
        matches!(outcome, RefreshOutcome::Published { .. }),
        "{outcome:?}"
    );
    index
}

/// An index built with D's own and configured rules answers D's datalog
/// queries, and not a `rulesFrom` query, which runs other rules.
#[tokio::test]
async fn a_reasoning_index_does_not_answer_rules_from() {
    let fluree = FlureeBuilder::memory().build_memory();
    let (rules_id, model_id, data_id) = (
        "test/rules-from/index-rules:main",
        "test/rules-from/index-model:main",
        "test/rules-from/index-data:main",
    );
    ledgers(&fluree, rules_id, model_id, data_id).await;
    index_the_configured_rules(&fluree, data_id).await;

    let (rows, tally) = classes(&fluree, data_id, json!({"reasoning": "datalog"}))
        .await
        .expect("configured rules");
    assert!(tally.index.is_some(), "the index answers its own rules");
    assert!(has(&rows, "ex:alice", "ex:ConfiguredDerived"), "{rows:?}");

    let (rows, tally) = classes(
        &fluree,
        data_id,
        json!({"rulesFrom": format!("{rules_id}#{RULES_GRAPH}")}),
    )
    .await
    .expect("rulesFrom");
    assert!(tally.index.is_none(), "{:?}", tally.index);
    assert_ran_pinned_rules(&rows, "rulesFrom at R's head");
}

/// A tracked answer from an index names the data its generation was computed
/// from and where D's configured rules come from, as a query-time run does;
/// a caller under a view policy is not shown where the rules come from.
#[tokio::test]
async fn an_index_answer_names_its_data_and_rules_source() {
    let fluree = FlureeBuilder::memory().build_memory();
    let (rules_id, model_id, data_id) = (
        "test/rules-from/served-rules:main",
        "test/rules-from/served-model:main",
        "test/rules-from/served-data:main",
    );
    ledgers(&fluree, rules_id, model_id, data_id).await;
    index_the_configured_rules(&fluree, data_id).await;

    let (_, tally) = classes(&fluree, data_id, json!({"reasoning": "datalog"}))
        .await
        .expect("served");
    let index = tally.index.as_deref().expect("the index answers");
    assert_eq!(
        tally.data,
        Some(ReasoningDataTally {
            ledger: data_id.to_string(),
            t: index.basis_t,
            commit_id: Some(index.basis_commit.clone()),
        })
    );
    assert_eq!(
        tally
            .rules_source
            .as_ref()
            .map(|s| (s.ledger.as_str(), s.graph.as_str())),
        Some((model_id, CONFIGURED_GRAPH))
    );

    // Through the ledger's handle, which applies the query's own policy.
    let restricted = json!({
        "@context": {"ex": EX, "f": "https://ns.flur.ee/db#"},
        "select": ["?a", "?c"],
        "where": {"@id": "?a", "@type": "?c"},
        "reasoning": "datalog",
        "opts": {"meta": true, "default-allow": true, "policy": [{
            "@id": "ex:denyNothing",
            "f:required": true,
            "f:onClass": [{"@id": "http://example.org/Nothing"}],
            "f:action": "f:view",
            "f:allow": false
        }]}
    });
    let tally = fluree
        .graph(data_id)
        .query()
        .jsonld(&restricted)
        .execute_tracked()
        .await
        .expect("served under a view policy")
        .reasoning
        .expect("a reasoning query reports its reasoning");
    assert!(
        tally.index.is_some(),
        "the index answers a restricted caller"
    );
    assert!(tally.data.is_some());
    assert_eq!(tally.rules_source, None);
}

/// The rules D's config reads from M are part of what its index was built
/// with: when M's rules change, the index stops answering, and a refresh
/// rebuilds it with them although D has not moved.
#[tokio::test]
async fn a_reasoning_index_follows_the_configured_rules_ledger() {
    let fluree = FlureeBuilder::memory().build_memory();
    let (rules_id, model_id, data_id) = (
        "test/rules-from/follow-rules:main",
        "test/rules-from/follow-model:main",
        "test/rules-from/follow-data:main",
    );
    ledgers(&fluree, rules_id, model_id, data_id).await;
    let index = index_the_configured_rules(&fluree, data_id).await;
    store_rules(
        &fluree,
        model_id,
        CONFIGURED_GRAPH,
        vec![account_rule("ex:configuredLater", "ex:ConfiguredLater")],
        false,
    )
    .await;

    let datalog = json!({"reasoning": "datalog"});
    let (rows, tally) = classes(&fluree, data_id, datalog.clone())
        .await
        .expect("M's changed rules");
    assert!(tally.index.is_none(), "{:?}", tally.index);
    assert!(has(&rows, "ex:alice", "ex:ConfiguredLater"), "{rows:?}");

    let outcome = fluree
        .refresh_reasoning_index(data_id, &index)
        .await
        .expect("refresh");
    assert!(
        matches!(outcome, RefreshOutcome::Published { .. }),
        "{outcome:?}"
    );
    let (rows, tally) = classes(&fluree, data_id, datalog)
        .await
        .expect("the rebuilt index");
    assert!(tally.index.is_some(), "the rebuilt index answers");
    assert!(has(&rows, "ex:alice", "ex:ConfiguredLater"), "{rows:?}");
}

/// A local `f:rulesSource` graph is replaced too: its rules do not run.
#[tokio::test]
async fn rules_from_replaces_a_local_rules_source() {
    let fluree = FlureeBuilder::memory().build_memory();
    let rules_id = "test/rules-from/local-rules:main";
    let data_id = "test/rules-from/local-data:main";
    let local_graph = "http://example.org/local-rules";
    store_rules(
        &fluree,
        rules_id,
        RULES_GRAPH,
        vec![rule_r1(), rule_r2()],
        true,
    )
    .await;
    data_ledger(
        &fluree,
        data_id,
        &format!(
            r"
            <urn:cfg:main>      f:datalogDefaults <urn:cfg:datalog> .
            <urn:cfg:datalog>   f:rulesSource     <urn:cfg:rules-ref> .
            <urn:cfg:rules-ref> rdf:type          f:GraphRef ;
                                f:graphSource     <urn:cfg:rules-src> .
            <urn:cfg:rules-src> f:graphSelector   <{local_graph}> ."
        ),
    )
    .await;
    store_rules(
        &fluree,
        data_id,
        local_graph,
        vec![account_rule("ex:local", "ex:LocalDerived")],
        false,
    )
    .await;

    let (rows, _) = classes(&fluree, data_id, json!({"reasoning": "datalog"}))
        .await
        .expect("configured");
    assert!(has(&rows, "ex:alice", "ex:LocalDerived"), "{rows:?}");

    let (rows, tally) = classes(
        &fluree,
        data_id,
        json!({"rulesFrom": format!("{rules_id}#{RULES_GRAPH}")}),
    )
    .await
    .expect("rulesFrom");
    assert!(!has(&rows, "ex:alice", "ex:LocalDerived"), "{rows:?}");
    assert!(has(&rows, "ex:bob", "ex:Candidate"), "{rows:?}");
    assert_eq!(rule_ids(&tally), [format!("{EX}r1"), format!("{EX}r2")]);
}

/// Query-time `rules` still run beside the rules `rulesFrom` names, and
/// `rulesFrom` is read from `opts` as the other reasoning keys are.
#[tokio::test]
async fn query_time_rules_run_beside_rules_from() {
    let fluree = FlureeBuilder::memory().build_memory();
    let (rules_id, model_id, data_id) = (
        "test/rules-from/beside-rules:main",
        "test/rules-from/beside-model:main",
        "test/rules-from/beside-data:main",
    );
    ledgers(&fluree, rules_id, model_id, data_id).await;
    let (rows, tally) = classes(
        &fluree,
        data_id,
        json!({
            "opts": {"meta": true, "rulesFrom": format!("{rules_id}#{RULES_GRAPH}")},
            "rules": [{
                "@context": {"ex": EX},
                "where": {"@id": "?a", "@type": "ex:Account"},
                "insert": {"@id": "?a", "@type": "ex:QueryDerived"}
            }]
        }),
    )
    .await
    .expect("rules and rulesFrom");
    assert!(has(&rows, "ex:alice", "ex:QueryDerived"), "{rows:?}");
    assert!(has(&rows, "ex:bob", "ex:Candidate"), "{rows:?}");
    assert!(!has(&rows, "ex:alice", "ex:OwnDerived"), "{rows:?}");
    assert_eq!(tally.rules.len(), 3, "{:?}", tally.rules);
    assert_eq!(
        tally.rules_source.map(|s| s.ledger),
        Some(rules_id.to_string())
    );
}

/// SPARQL twin: `# PRAGMA rules-from:` reads the same rules at the same pin.
#[tokio::test]
async fn rules_from_pragma_reads_the_rules_at_its_pin() {
    let fluree = FlureeBuilder::memory().build_memory();
    let (rules_id, model_id, data_id) = (
        "test/rules-from/sparql-rules:main",
        "test/rules-from/sparql-model:main",
        "test/rules-from/sparql-data:main",
    );
    let pinned = ledgers(&fluree, rules_id, model_id, data_id).await;
    store_rules(&fluree, rules_id, RULES_GRAPH, vec![rule_r3()], false).await;

    let (rows, tally) = sparql_classes(
        &fluree,
        data_id,
        &format!("{rules_id}@commit:{}#{RULES_GRAPH}", pinned.commit_id),
    )
    .await
    .expect("SPARQL rulesFrom");
    assert_ran_pinned_rules(&rows, "SPARQL");
    assert_eq!(
        tally.rules_source,
        Some(RulesSourceTally {
            ledger: rules_id.to_string(),
            graph: RULES_GRAPH.to_string(),
            t: pinned.t,
            commit_id: Some(pinned.commit_id.to_string()),
        })
    );
}

/// A rule in the named graph that does not parse fails the query naming it
/// and the ledger it came from; one of another datatype fails naming the
/// rule, as it does for a configured rules source.
#[tokio::test]
async fn an_invalid_rule_from_is_named_with_its_ledger() {
    let fluree = FlureeBuilder::memory().build_memory();
    let (rules_id, model_id, data_id) = (
        "test/rules-from/invalid-rules:main",
        "test/rules-from/invalid-model:main",
        "test/rules-from/invalid-data:main",
    );
    ledgers(&fluree, rules_id, model_id, data_id).await;
    let rules_from = json!({"rulesFrom": format!("{rules_id}#{RULES_GRAPH}")});
    store_rules(
        &fluree,
        rules_id,
        RULES_GRAPH,
        vec![
            json!({"@id": "ex:r5", "f:rule": {"@type": "@json", "@value": {
                "@context": {"ex": EX},
                "where": [{"@id": "?a", "ex:score": "?s"},
                          ["optional", {"@id": "?a", "ex:note": "?n"}]],
                "insert": {"@id": "?a", "@type": "ex:Noted"}
            }}}),
        ],
        false,
    )
    .await;
    let err = classes(&fluree, data_id, rules_from.clone())
        .await
        .expect_err("an OPTIONAL rule is refused");
    assert_eq!(err.status, 400, "{}", err.error);
    assert!(
        err.error
            .contains(&format!("datalog rule <{EX}r5> from ledger '{rules_id}'"))
            && err.error.contains("OPTIONAL"),
        "{}",
        err.error
    );
}

/// What `rulesFrom` names has to exist, and naming what does not is the
/// caller's mistake, reported as the same mistake in a query's own `from` is:
/// a ledger that is not on this instance is a 404 `LedgerNotFound`, and a
/// graph R does not hold a 404 `GraphNotFound`. (A configured cross-ledger
/// `f:rulesSource` keeps its 502: there the missing upstream is the
/// config's.) A pin past R's head is a 400, as a query's own pin is, and so
/// are an address that does not parse and a system graph, by keyword or by
/// IRI.
#[tokio::test]
async fn what_rules_from_names_has_to_exist() {
    let fluree = FlureeBuilder::memory().build_memory();
    let (rules_id, model_id, data_id) = (
        "test/rules-from/missing-rules:main",
        "test/rules-from/missing-model:main",
        "test/rules-from/missing-data:main",
    );
    let pinned = ledgers(&fluree, rules_id, model_id, data_id).await;
    let missing_ledger = "test/rules-from/nope:main";
    let missing_graph = format!("{rules_id}#http://example.org/no-such-graph");

    // The same mistakes in a query's own `from`.
    let from = |from: String| {
        let fluree = &fluree;
        async move {
            fluree
                .query_connection(&json!({
                    "from": from,
                    "select": "?s",
                    "where": {"@id": "?s", "?p": "?o"}
                }))
                .await
                .expect_err("a from naming what is not there")
        }
    };
    let rules_from = |address: String| {
        let fluree = &fluree;
        async move {
            let view = fluree.db(data_id).await.expect("load D");
            fluree
                .query(
                    &view,
                    &json!({
                        "select": "?s",
                        "where": {"@id": "?s", "?p": "?o"},
                        "rulesFrom": address
                    }),
                )
                .await
                .expect_err("a rulesFrom naming what is not there")
        }
    };
    for (address, status, error_type, needle, what) in [
        (
            format!("{missing_ledger}#{RULES_GRAPH}"),
            404,
            "err:db/LedgerNotFound",
            missing_ledger.to_string(),
            "a ledger that is not here",
        ),
        (
            missing_graph.clone(),
            404,
            "err:db/GraphNotFound",
            format!("http://example.org/no-such-graph in ledger '{rules_id}'"),
            "a graph R does not hold",
        ),
    ] {
        let named = rules_from(address.clone()).await;
        assert_eq!(named.status_code(), status, "{what}: {named}");
        assert_eq!(named.error_type(), error_type, "{what}: {named}");
        assert!(named.to_string().contains(&needle), "{what}: {named}");
        let own = from(address.replace(&format!("#{RULES_GRAPH}"), "")).await;
        assert_eq!(
            (own.status_code(), own.error_type()),
            (named.status_code(), named.error_type()),
            "{what}: as a query's own from reports it ({own})"
        );
    }

    for (address, needle, what) in [
        (
            format!("{rules_id}@t:{}#{RULES_GRAPH}", pinned.t + 5),
            format!(
                "Target t={} is beyond current head t={} for '{rules_id}'",
                pinned.t + 5,
                pinned.t
            ),
            "a pin past R's head",
        ),
        (
            format!("{rules_id}#config"),
            "holds no rules".to_string(),
            "a system graph by keyword",
        ),
        (
            format!("{rules_id}#urn:fluree:{rules_id}#config"),
            "holds no rules".to_string(),
            "a system graph by IRI",
        ),
        (
            format!("{rules_id}@nope:1#{RULES_GRAPH}"),
            "rulesFrom".to_string(),
            "an address that does not parse",
        ),
    ] {
        let err = classes(&fluree, data_id, json!({"rulesFrom": address}))
            .await
            .expect_err(what);
        assert_eq!(err.status, 400, "{what}: {}", err.error);
        assert!(err.error.contains(&needle), "{what}: {}", err.error);
    }
}

/// The `t` of `fluree`'s cached copy of `ledger`, cached now if it is not.
async fn cached_t(fluree: &Fluree, ledger: &str) -> i64 {
    fluree
        .ledger_cached(ledger)
        .await
        .expect("a cached ledger")
        .snapshot()
        .await
        .t
}

/// Instances share one storage and nameservice. Each reader caches R; the
/// writer then commits `ex:r3` to it. A pin past a reader's copy, at the
/// writer's commit, reads R as published, by `t`, by commit and by time, on
/// both surfaces, and a pin past the published head is still refused. The
/// first such pin brings the copy up to the published ledger, reading its
/// record once (the rules are then read from the copy, not from a second
/// load), and requests that pin past it together bring it up once between
/// them. A pin the copy holds is answered from it, reading no more of the
/// nameservice than the live head every pin reads to find its ledger.
/// Unpinned, `rulesFrom` and a configured `f:rulesSource` read the published
/// head as well.
#[tokio::test]
async fn a_pin_past_the_cached_rules_ledger_reads_it_as_published() {
    use crate::support::recording_ns::{Asked, RecordingLookups};
    use fluree_db_api::NameServiceMode;
    use std::sync::Arc;

    let storage = fluree_db_core::MemoryStorage::new();
    let names = Arc::new(fluree_db_nameservice::memory::MemoryNameService::new());
    let writer = FlureeBuilder::memory()
        .build_with(storage.clone(), NameServiceMode::ReadWrite(names.clone()));
    let recording = Arc::new(RecordingLookups::new(names.clone()));
    let reader = FlureeBuilder::memory().build_with(
        storage.clone(),
        NameServiceMode::ReadOnly(recording.clone()),
    );
    let (rules_id, model_id, data_id) = (
        "test/rules-from/published-rules:main",
        "test/rules-from/published-model:main",
        "test/rules-from/published-data:main",
    );
    let first = ledgers(&writer, rules_id, model_id, data_id).await;
    assert_eq!(cached_t(&reader, rules_id).await, first.t);
    // A reader per pin and surface below: each pins past a copy of its own.
    let mut stale_readers = Vec::new();
    for _ in 0..6 {
        let reader = FlureeBuilder::memory()
            .build_with(storage.clone(), NameServiceMode::ReadOnly(names.clone()));
        assert_eq!(cached_t(&reader, rules_id).await, first.t);
        stale_readers.push(reader);
    }
    let (rows, _) = classes(&reader, data_id, json!({"reasoning": "datalog"}))
        .await
        .expect("configured rules, caching M");
    assert!(has(&rows, "ex:alice", "ex:ConfiguredDerived"), "{rows:?}");

    let second = store_rules(&writer, rules_id, RULES_GRAPH, vec![rule_r3()], false).await;
    let model_head = store_rules(
        &writer,
        model_id,
        CONFIGURED_GRAPH,
        vec![account_rule("ex:configuredLater", "ex:ConfiguredLater")],
        false,
    )
    .await;
    assert_eq!(
        cached_t(&reader, rules_id).await,
        first.t,
        "the reader's copy of R is behind the writer's commit"
    );

    let published = RulesSourceTally {
        ledger: rules_id.to_string(),
        graph: RULES_GRAPH.to_string(),
        t: second.t,
        commit_id: Some(second.commit_id.to_string()),
    };
    let by_t = format!("{rules_id}@t:{}#{RULES_GRAPH}", second.t);
    let by_commit = format!("{rules_id}@commit:{}#{RULES_GRAPH}", second.commit_id);
    // A time after the writer's commit: the copy's head is the last commit
    // it holds before that time, but not the last one there is.
    let by_time = format!(
        "{rules_id}@time:{}#{RULES_GRAPH}",
        chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true)
    );
    for (rules_from, what) in [
        (by_t.as_str(), "pinned by t"),
        (by_commit.as_str(), "pinned by commit"),
        (by_time.as_str(), "pinned by time"),
    ] {
        for surface in ["JSON-LD", "SPARQL"] {
            let reader = stale_readers.pop().expect("a reader per pin and surface");
            assert_eq!(cached_t(&reader, rules_id).await, first.t, "behind");
            let answer = match surface {
                "JSON-LD" => classes(&reader, data_id, json!({"rulesFrom": rules_from})).await,
                _ => sparql_classes(&reader, data_id, rules_from).await,
            };
            let (rows, tally) =
                answer.unwrap_or_else(|e| panic!("{surface}, {what}: {} {}", e.status, e.error));
            assert!(
                has(&rows, "ex:alice", "ex:Candidate"),
                "{surface}, {what}: {rows:?}"
            );
            assert_eq!(
                tally.rules_source.as_ref(),
                Some(&published),
                "{surface}, {what}"
            );
            assert_eq!(
                cached_t(&reader, rules_id).await,
                second.t,
                "{surface}, {what}: the copy caught up"
            );
        }
    }

    // The first pin past the copy brings it up, reading R's record once: the
    // rules, not cached yet, are read from the copy rather than from a second
    // load. The next reads only the live head, as a pin the copy holds does.
    let reads_of_r = |from: usize| -> Vec<Asked> {
        recording.asked()[from..]
            .iter()
            .filter(|(_, id)| id == rules_id)
            .map(|(asked, _)| *asked)
            .collect()
    };
    assert_eq!(cached_t(&reader, rules_id).await, first.t, "behind");
    for (expected, what) in [
        (
            vec![Asked::LiveHead, Asked::Record],
            "the first pin past the copy",
        ),
        (vec![Asked::LiveHead], "the next"),
    ] {
        let before = recording.asked().len();
        classes(&reader, data_id, json!({"rulesFrom": by_t}))
            .await
            .unwrap_or_else(|e| panic!("{what}: {} {}", e.status, e.error));
        assert_eq!(reads_of_r(before), expected, "{what}");
        assert_eq!(cached_t(&reader, rules_id).await, second.t, "{what}");
    }

    let (rows, tally) = classes(
        &reader,
        data_id,
        json!({"rulesFrom": format!("{rules_id}#{RULES_GRAPH}")}),
    )
    .await
    .expect("unpinned");
    assert!(has(&rows, "ex:alice", "ex:Candidate"), "unpinned: {rows:?}");
    assert_eq!(tally.rules_source.as_ref(), Some(&published), "unpinned");
    let (rows, tally) = classes(&reader, data_id, json!({"reasoning": "datalog"}))
        .await
        .expect("configured rules");
    assert!(has(&rows, "ex:alice", "ex:ConfiguredLater"), "{rows:?}");
    assert_eq!(
        tally.rules_source.map(|s| (s.t, s.commit_id)),
        Some((model_head.t, Some(model_head.commit_id.to_string()))),
        "the configured source at M's published head"
    );

    // Past the published head, or at a commit R does not hold at all:
    // refused, the first naming the published head.
    let err = classes(
        &reader,
        data_id,
        json!({"rulesFrom": format!("{rules_id}@t:{}#{RULES_GRAPH}", second.t + 1)}),
    )
    .await
    .expect_err("a pin past the published head");
    assert_eq!(err.status, 400, "{}", err.error);
    assert!(
        err.error.contains(&format!(
            "Target t={} is beyond current head t={} for '{rules_id}'",
            second.t + 1,
            second.t
        )),
        "{}",
        err.error
    );
    let err = classes(
        &reader,
        data_id,
        json!({"rulesFrom": format!(
            "{rules_id}@commit:{}#{RULES_GRAPH}",
            model_head.commit_id
        )}),
    )
    .await
    .expect_err("a commit of another ledger");
    assert_eq!(err.status, 404, "{}", err.error);

    // Requests that pin past the copy together bring it up once.
    let third = store_rules(
        &writer,
        rules_id,
        RULES_GRAPH,
        vec![account_rule("ex:r4", "ex:FromR4")],
        false,
    )
    .await;
    assert_eq!(cached_t(&reader, rules_id).await, second.t, "behind again");
    let before = recording.asked().len();
    let at_third = format!("{rules_id}@t:{}#{RULES_GRAPH}", third.t);
    let answers = futures::future::join_all(
        (0..8).map(|_| classes(&reader, data_id, json!({"rulesFrom": at_third.clone()}))),
    )
    .await;
    for answer in answers {
        let (rows, _) = answer.expect("a pin past the copy");
        assert!(has(&rows, "ex:alice", "ex:FromR4"), "{rows:?}");
    }
    let records = reads_of_r(before)
        .into_iter()
        .filter(|asked| *asked == Asked::Record)
        .count();
    assert_eq!(records, 1, "one catch-up for the eight requests");
    assert_eq!(cached_t(&reader, rules_id).await, third.t);
}

/// A pin the copy holds reads only R's live head, wherever R's head is, and
/// so does the same pin again. The request's policy is applied to the rules
/// ledger at the pin, which is before R's head: it opens R there once for a
/// commit and the same policy inputs, and the answer is kept, refusal or not.
#[tokio::test]
async fn a_pinned_rules_ledger_is_opened_for_policy_once() {
    use crate::support::recording_ns::{Asked, RecordingLookups};
    use fluree_db_api::{GovernanceOptions, NameServiceMode};
    use std::sync::Arc;

    let storage = fluree_db_core::MemoryStorage::new();
    let names = Arc::new(fluree_db_nameservice::memory::MemoryNameService::new());
    let writer = FlureeBuilder::memory()
        .build_with(storage.clone(), NameServiceMode::ReadWrite(names.clone()));
    let recording = Arc::new(RecordingLookups::new(names));
    let reader =
        FlureeBuilder::memory().build_with(storage, NameServiceMode::ReadOnly(recording.clone()));
    let (rules_id, model_id, data_id) = (
        "test/rules-from/policy-once-rules:main",
        "test/rules-from/policy-once-model:main",
        "test/rules-from/policy-once-data:main",
    );
    let first = ledgers(&writer, rules_id, model_id, data_id).await;
    store_rules(&writer, rules_id, RULES_GRAPH, vec![rule_r3()], false).await;
    let reads_of_r = |from: usize| -> Vec<Asked> {
        recording.asked()[from..]
            .iter()
            .filter(|(_, id)| id == rules_id)
            .map(|(asked, _)| *asked)
            .collect()
    };
    let at_first = format!("{rules_id}@t:{}#{RULES_GRAPH}", first.t);
    let query = json!({
        "@context": {"ex": EX},
        "from": data_id,
        "select": "?a",
        "where": {"@id": "?a", "@type": "ex:Candidate"},
        "rulesFrom": at_first
    });

    // Ungoverned: the copy answers the pin.
    classes(&reader, data_id, json!({"rulesFrom": at_first}))
        .await
        .expect("a pin the copy holds");
    let before = recording.asked().len();
    let (rows, tally) = classes(&reader, data_id, json!({"rulesFrom": at_first}))
        .await
        .expect("a pin the copy holds");
    assert_ran_pinned_rules(&rows, "a pin the copy holds");
    assert_eq!(tally.rules_source.map(|s| s.t), Some(first.t));
    assert_eq!(reads_of_r(before), [Asked::LiveHead]);

    // Governed by the ledgers' defaults.
    let before = recording.asked().len();
    reader.query_connection(&query).await.expect("governed");
    assert!(
        reads_of_r(before).contains(&Asked::Record),
        "R is opened at the pin to apply its policy"
    );
    let before = recording.asked().len();
    let rows = reader.query_connection(&query).await.expect("governed");
    assert_eq!(rows.row_count(), 1);
    assert_eq!(reads_of_r(before), [Asked::LiveHead], "once");

    // Other policy inputs are another question, asked once too.
    let allowing = |default_allow: bool| GovernanceOptions {
        identity: Some(format!("{EX}nobody")),
        default_allow: Some(default_allow),
        ..Default::default()
    };
    let governed = |opts: GovernanceOptions| {
        let (reader, query) = (&reader, &query);
        async move {
            let view = reader.db(data_id).await.expect("load D");
            let view = reader.wrap_policy(view, &opts).await.expect("wrap");
            let mut query = query.clone();
            query.as_object_mut().unwrap().remove("from");
            (view.is_root(), reader.query(&view, &query).await)
        }
    };
    let (root, answer) = governed(allowing(true)).await;
    assert!(root, "an identity no policy names, allowed by default");
    answer.expect("unrestricted on both ledgers");
    let before = recording.asked().len();
    let (_, answer) = governed(allowing(true)).await;
    answer.expect("unrestricted on both ledgers");
    assert_eq!(reads_of_r(before), [Asked::LiveHead], "once");
    let (root, answer) = governed(allowing(false)).await;
    assert!(!root);
    assert_eq!(answer.expect_err("restricted").status_code(), 400);
}

/// Whether the caller sees the rules ledger unrestricted is asked again when
/// the ledger its policies are read from may have moved: R's commit has not
/// changed, and its answer has.
#[tokio::test]
async fn a_rules_ledgers_policy_is_read_again_where_another_ledger_holds_it() {
    let fluree = FlureeBuilder::memory().build_memory();
    let (rules_id, policy_id, data_id) = (
        "test/rules-from/governed-rules:main",
        "test/rules-from/governing:main",
        "test/rules-from/governed-data:main",
    );
    let policies = "http://example.org/policies";
    let governing = genesis_ledger(&fluree, policy_id).await;
    fluree
        .stage_owned(governing)
        .upsert_turtle(&format!(
            "@prefix ex: <{EX}> . GRAPH <{policies}> {{ ex:doc ex:note ex:none . }}"
        ))
        .execute()
        .await
        .expect("a policy graph with no policies");
    store_rules(&fluree, rules_id, RULES_GRAPH, vec![rule_r1()], true).await;
    let cfg = config_iri(rules_id);
    fluree
        .stage_owned(fluree.ledger(rules_id).await.expect("load R"))
        .upsert_turtle(&format!(
            r"
            @prefix f:   <https://ns.flur.ee/db#> .
            @prefix rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .
            GRAPH <{cfg}> {{
                <urn:cfg:main>       rdf:type         f:LedgerConfig ;
                                     f:policyDefaults <urn:cfg:policy> .
                <urn:cfg:policy>     f:defaultAllow   true ;
                                     f:policyClass    f:AccessPolicy ;
                                     f:policySource   <urn:cfg:policy-ref> .
                <urn:cfg:policy-ref> rdf:type         f:GraphRef ;
                                     f:graphSource    <urn:cfg:policy-src> .
                <urn:cfg:policy-src> f:ledger         <{policy_id}> ;
                                     f:graphSelector  <{policies}> .
            }}"
        ))
        .execute()
        .await
        .expect("R's policy source");
    data_ledger(&fluree, data_id, "").await;
    let query = json!({
        "@context": {"ex": EX},
        "from": data_id,
        "select": "?a",
        "where": {"@id": "?a", "@type": "ex:Candidate"},
        "rulesFrom": format!("{rules_id}#{RULES_GRAPH}")
    });
    for what in ["no policy restricts the caller on R", "and again"] {
        let rows = fluree.query_connection(&query).await.expect(what);
        assert_eq!(rows.row_count(), 1, "{what}");
    }

    let governing = fluree.ledger(policy_id).await.expect("load the policies");
    fluree
        .stage_owned(governing)
        .upsert_turtle(&format!(
            r"
            @prefix f:   <https://ns.flur.ee/db#> .
            @prefix rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .
            @prefix ex:  <{EX}> .
            GRAPH <{policies}> {{
                ex:hideRules rdf:type     f:AccessPolicy ;
                             f:action     f:view ;
                             f:onProperty f:rule ;
                             f:allow      false .
            }}"
        ))
        .execute()
        .await
        .expect("a policy restricting R");
    let err = fluree
        .query_connection(&query)
        .await
        .expect_err("the caller is restricted on R now");
    assert_eq!(err.status_code(), 400, "{err}");
    assert_eq!(err.error_type(), "err:query/ReasoningRefused", "{err}");
    assert!(
        err.to_string()
            .contains("rules named with rulesFrom need an unrestricted view"),
        "{err}"
    );
}

/// Whether the caller sees the rules ledger unrestricted at a pin is asked
/// again after a graph of R is dropped, though R's commit at the pin has not
/// changed: a drop takes what the graph held as of every earlier `t`. A drop
/// of a graph the policy does not read leaves the answer as it was; a drop of
/// the graph the caller's identity is bound from (R's default graph) refuses
/// the pin, as it refuses a request whose answer was never kept.
#[tokio::test]
async fn a_rules_ledgers_policy_is_read_again_after_a_later_drop() {
    use fluree_db_api::GovernanceOptions;

    let fluree = FlureeBuilder::memory().build_memory();
    let (rules_id, model_id, data_id) = (
        "test/rules-from/verdict-drop-rules:main",
        "test/rules-from/verdict-drop-model:main",
        "test/rules-from/verdict-drop-data:main",
    );
    ledgers(&fluree, rules_id, model_id, data_id).await;
    let other_graph = "http://example.org/other";
    let pin = fluree
        .update(
            fluree.ledger(rules_id).await.expect("load R"),
            &json!({"@context": {"ex": EX}, "insert": [
                {"@id": "ex:doc", "ex:note": "in the default graph"},
                ["graph", other_graph, {"@id": "ex:doc", "ex:note": "in another graph"}]
            ]}),
        )
        .await
        .expect("notes in R's default graph and another")
        .receipt;
    let rules_from = format!("{rules_id}@t:{}#{RULES_GRAPH}", pin.t);
    let governed = |identity: &str| {
        let (fluree, rules_from) = (&fluree, rules_from.clone());
        let identity = format!("{EX}{identity}");
        async move {
            let opts = GovernanceOptions {
                identity: Some(identity),
                default_allow: Some(true),
                ..Default::default()
            };
            let view = fluree.db(data_id).await.expect("load D");
            let view = fluree.wrap_policy(view, &opts).await.expect("wrap");
            assert!(view.is_root(), "an identity no policy names, allowed");
            let query = json!({
                "@context": {"ex": EX},
                "select": "?a",
                "where": {"@id": "?a", "@type": "ex:Candidate"},
                "rulesFrom": rules_from
            });
            fluree.query(&view, &query).await
        }
    };
    for what in ["unrestricted on R at the pin", "and kept"] {
        let rows = governed("nobody").await.expect(what);
        assert_eq!(rows.row_count(), 1, "{what}");
    }

    fluree
        .graph(rules_id)
        .transact()
        .sparql_update(&format!("DROP GRAPH <{other_graph}>"))
        .commit()
        .await
        .expect("drop a graph the policy does not read");
    let rows = governed("nobody")
        .await
        .expect("a graph the policy does not read was dropped");
    assert_eq!(rows.row_count(), 1);

    fluree
        .graph(rules_id)
        .transact()
        .sparql_update("DROP DEFAULT")
        .commit()
        .await
        .expect("drop R's default graph");
    let never_kept = governed("somebody")
        .await
        .expect_err("the identity's graph was dropped since the pin");
    assert_eq!(never_kept.status_code(), 404, "{never_kept}");
    let kept = governed("nobody")
        .await
        .expect_err("the identity's graph was dropped since the pin");
    assert_eq!(kept.to_string(), never_kept.to_string());
}

/// A pin before a removal took a rule out of R's history is refused as any
/// read of that rule as of then is, though this instance read (and cached)
/// those rules before the removal. R's head and a pin at or after it answer,
/// and so does a pin of a graph's rules when something else was removed.
#[tokio::test]
async fn a_pin_that_needs_a_removed_rule_is_refused() {
    use fluree_db_api::retention::{FactSelector, RemovalRequest};

    let fluree = FlureeBuilder::memory().build_memory();
    let (rules_id, model_id, data_id) = (
        "test/rules-from/removed-rules:main",
        "test/rules-from/removed-model:main",
        "test/rules-from/removed-data:main",
    );
    let first = ledgers(&fluree, rules_id, model_id, data_id).await;
    let head = fluree
        .insert(
            fluree.ledger(rules_id).await.expect("load R"),
            &json!({"@context": {"ex": EX}, "@id": "ex:doc", "ex:note": "n"}),
        )
        .await
        .expect("a note in R")
        .receipt;
    let remove = |subject: &str, predicate: &str, graph: Option<&str>| {
        let request = RemovalRequest {
            occurrences: vec![],
            matching: vec![FactSelector {
                subject: subject.to_string(),
                predicate: predicate.to_string(),
                graph: graph.map(str::to_string),
                object: None,
            }],
        };
        let fluree = &fluree;
        async move {
            fluree
                .remove_occurrences(rules_id, request)
                .await
                .expect("remove")
        }
    };
    let at = |t: i64| json!({"rulesFrom": format!("{rules_id}@t:{t}#{RULES_GRAPH}")});
    for what in ["the rules as of the pin", "and cached"] {
        let (rows, _) = classes(&fluree, data_id, at(first.t)).await.expect(what);
        assert_ran_pinned_rules(&rows, what);
    }

    remove(&format!("{EX}doc"), &format!("{EX}note"), None).await;
    let (rows, _) = classes(&fluree, data_id, at(first.t))
        .await
        .expect("no rule was removed");
    assert_ran_pinned_rules(&rows, "a note removed");
    assert!(head.t > first.t);

    remove(
        &format!("{EX}r1"),
        "https://ns.flur.ee/db#rule",
        Some(RULES_GRAPH),
    )
    .await;
    let err = classes(&fluree, data_id, at(first.t))
        .await
        .expect_err("a rule removed since the pin");
    assert_eq!(err.status, 410, "{}", err.error);
    let now = fluree.ledger(rules_id).await.expect("load R").t();
    for rules_from in [
        at(now),
        json!({"rulesFrom": format!("{rules_id}#{RULES_GRAPH}")}),
    ] {
        let (rows, _) = classes(&fluree, data_id, rules_from.clone())
            .await
            .unwrap_or_else(|e| panic!("{rules_from}: {} {}", e.status, e.error));
        assert!(!has(&rows, "ex:bob", "ex:Candidate"), "{rows:?}");
        assert!(has(&rows, "ex:bob", "ex:SparqlCandidate"), "{rows:?}");
    }
}

/// `DROP GRAPH` takes what a graph held as of every earlier `t`: a pin before
/// the drop finds no such graph, as a query's own `from` does, though this
/// instance read (and cached) the rules there before. The rules of R's other
/// graphs are still read at that pin.
#[tokio::test]
async fn a_pin_before_its_graph_was_dropped_finds_no_graph() {
    let fluree = FlureeBuilder::memory().build_memory();
    let (rules_id, model_id, data_id) = (
        "test/rules-from/dropped-rules:main",
        "test/rules-from/dropped-model:main",
        "test/rules-from/dropped-data:main",
    );
    ledgers(&fluree, rules_id, model_id, data_id).await;
    let other_graph = "http://example.org/other-rules";
    let pin = store_rules(
        &fluree,
        rules_id,
        other_graph,
        vec![account_rule("ex:other", "ex:OtherDerived")],
        false,
    )
    .await;
    let at_pin = |graph: &str| json!({"rulesFrom": format!("{rules_id}@t:{}#{graph}", pin.t)});
    for what in ["the rules as of the pin", "and cached"] {
        let (rows, _) = classes(&fluree, data_id, at_pin(RULES_GRAPH))
            .await
            .expect(what);
        assert_ran_pinned_rules(&rows, what);
    }

    fluree
        .graph(rules_id)
        .transact()
        .sparql_update(&format!("DROP GRAPH <{RULES_GRAPH}>"))
        .commit()
        .await
        .expect("drop the rules graph");
    let err = classes(&fluree, data_id, at_pin(RULES_GRAPH))
        .await
        .expect_err("the graph was dropped");
    assert_eq!(err.status, 404, "{}", err.error);
    assert!(err.error.contains(RULES_GRAPH), "{}", err.error);
    let (rows, _) = classes(&fluree, data_id, at_pin(other_graph))
        .await
        .expect("another graph at the pin");
    assert!(has(&rows, "ex:alice", "ex:OtherDerived"), "{rows:?}");
}

/// When several instances share a storage root, another can drop R and create
/// it again under its name while this one holds the old R in its cache. A
/// `@t:` pin reads the rules R holds there now, not the dropped ledger's at
/// the same `t`.
#[tokio::test]
async fn a_pin_reads_the_ledger_created_again_under_the_name() {
    let (writer, reader) = crate::support::instances_sharing_storage();
    let (rules_id, model_id, data_id) = (
        "test/rules-from/again-rules:main",
        "test/rules-from/again-model:main",
        "test/rules-from/again-data:main",
    );
    let first = ledgers(&writer, rules_id, model_id, data_id).await;
    // The reader holds the old R, past the `t` the new one will reach.
    store_rules(&writer, rules_id, RULES_GRAPH, vec![rule_r3()], false).await;
    let at_first = json!({"rulesFrom": format!("{rules_id}@t:{}#{RULES_GRAPH}", first.t)});
    assert!(cached_t(&reader, rules_id).await > first.t);
    let (rows, _) = classes(&reader, data_id, at_first.clone())
        .await
        .expect("the old R");
    assert_ran_pinned_rules(&rows, "the old R");

    writer
        .drop_ledger("test/rules-from/again-rules", fluree_db_api::DropMode::Hard)
        .await
        .expect("drop R");
    let again = store_rules(
        &writer,
        rules_id,
        RULES_GRAPH,
        vec![account_rule("ex:again", "ex:Again")],
        true,
    )
    .await;
    assert_eq!(again.t, first.t);

    let (rows, tally) = classes(&reader, data_id, at_first)
        .await
        .expect("R as it is now");
    assert!(has(&rows, "ex:alice", "ex:Again"), "{rows:?}");
    assert!(!has(&rows, "ex:bob", "ex:Candidate"), "{rows:?}");
    assert_eq!(
        tally.rules_source.and_then(|s| s.commit_id),
        Some(again.commit_id.to_string())
    );
}

/// When several instances share a storage root, another can drop R's rules
/// graph while this one holds R, and its rules as of a pin, from before the
/// drop. A pin this instance's copy holds, by `t` or by commit, then finds no
/// such graph, on both surfaces, as the instance that dropped it does: a
/// later drop changes every earlier pin, not only one past the copy.
#[tokio::test]
async fn a_pin_the_copy_holds_finds_a_graph_another_instance_dropped() {
    let (rules_id, model_id, data_id) = (
        "test/rules-from/dropped-elsewhere-rules:main",
        "test/rules-from/dropped-elsewhere-model:main",
        "test/rules-from/dropped-elsewhere-data:main",
    );
    async fn ask(
        fluree: &Fluree,
        surface: &str,
        data_id: &str,
        rules_from: &str,
    ) -> Result<(Vec<Value>, ReasoningTally), TrackedErrorResponse> {
        match surface {
            "JSON-LD" => classes(fluree, data_id, json!({"rulesFrom": rules_from})).await,
            _ => sparql_classes(fluree, data_id, rules_from).await,
        }
    }
    for surface in ["JSON-LD", "SPARQL"] {
        for pin in ["t", "commit"] {
            let what = format!("{surface}, pinned by {pin}");
            let (writer, reader) = crate::support::instances_sharing_storage();
            let first = ledgers(&writer, rules_id, model_id, data_id).await;
            let rules_from = match pin {
                "t" => format!("{rules_id}@t:{}#{RULES_GRAPH}", first.t),
                _ => format!("{rules_id}@commit:{}#{RULES_GRAPH}", first.commit_id),
            };
            for read in ["the rules as of the pin", "and cached"] {
                let (rows, _) = ask(&reader, surface, data_id, &rules_from)
                    .await
                    .unwrap_or_else(|e| panic!("{what}, {read}: {} {}", e.status, e.error));
                assert_ran_pinned_rules(&rows, &format!("{what}, {read}"));
            }

            writer
                .graph(rules_id)
                .transact()
                .sparql_update(&format!("DROP GRAPH <{RULES_GRAPH}>"))
                .commit()
                .await
                .expect("drop the rules graph");
            assert_eq!(
                cached_t(&reader, rules_id).await,
                first.t,
                "{what}: the reader's copy of R holds the pin and not the drop"
            );

            let here = ask(&writer, surface, data_id, &rules_from)
                .await
                .expect_err("dropped, where it was dropped");
            assert_eq!(here.status, 404, "{what}: {}", here.error);
            let err = ask(&reader, surface, data_id, &rules_from)
                .await
                .expect_err("dropped, on the other instance");
            assert_eq!(
                (err.status, &err.error),
                (here.status, &here.error),
                "{what}"
            );
            assert!(err.error.contains(RULES_GRAPH), "{what}: {}", err.error);
        }
    }
}

/// `rulesFrom` lets a caller choose the rules a run reasons with, so it is
/// admin-only exactly where query-time `rules` are: refused, naming it,
/// under a non-root view policy and where the ledger's config denies
/// query-time rules to the request. The allow-listed identity runs it.
#[tokio::test]
async fn rules_from_is_refused_where_query_time_rules_are() {
    let fluree = FlureeBuilder::memory().build_memory();
    let rules_id = "test/rules-from/gate-rules:main";
    store_rules(
        &fluree,
        rules_id,
        RULES_GRAPH,
        vec![rule_r1(), rule_r2()],
        true,
    )
    .await;
    let rules_from = format!("{rules_id}#{RULES_GRAPH}");

    // Under a permissive but non-root view policy.
    let policy_id = "test/rules-from/gate-policy:main";
    data_ledger(&fluree, policy_id, "").await;
    let err = fluree
        .query_connection(&json!({
            "@context": {"ex": EX},
            "from": policy_id,
            "opts": {"policy": [{"f:action": "f:view", "f:allow": true}], "default-allow": true},
            "select": "?a",
            "where": {"@id": "?a", "@type": "ex:Candidate"},
            "rulesFrom": rules_from
        }))
        .await
        .expect_err("rulesFrom under a non-root view policy");
    assert_eq!(err.status_code(), 400, "{err}");
    assert_eq!(err.error_type(), "err:query/ReasoningRefused", "{err}");
    assert!(
        err.to_string()
            .contains("rules named with rulesFrom need an unrestricted view"),
        "{err}"
    );

    // Where the config denies query-time rules to all but one identity.
    let denied_id = "test/rules-from/gate-config:main";
    data_ledger(
        &fluree,
        denied_id,
        r"
        <urn:cfg:main>     f:datalogDefaults    <urn:cfg:datalog> .
        <urn:cfg:datalog>  f:datalogEnabled     true ;
                           f:allowQueryTimeRules false ;
                           f:overrideControl    <urn:cfg:oc> .
        <urn:cfg:oc>       f:controlMode        f:IdentityRestricted ;
                           f:allowedIdentities  <did:key:admin> .",
    )
    .await;
    let query = json!({
        "@context": {"ex": EX},
        "select": "?a",
        "where": {"@id": "?a", "@type": "ex:Candidate"},
        "rulesFrom": rules_from
    });
    let candidates_as = |identity: Option<&'static str>| {
        let (fluree, query) = (&fluree, &query);
        async move {
            let state = fluree.ledger(denied_id).await.expect("load");
            let db = fluree_db_api::GraphDb::from_ledger_state(&state);
            let mut options = QueryExecutionOptions::new();
            if let Some(id) = identity {
                options = options.with_server_identity(VerifiedIdentity::new(id));
            }
            fluree
                .query_with_options(&db, query, options)
                .await
                .map(|r| r.to_jsonld(&state.snapshot).expect("to_jsonld"))
        }
    };
    assert_eq!(
        candidates_as(Some("did:key:admin")).await.expect("admin"),
        json!(["ex:bob"])
    );
    for identity in [Some("did:key:other"), None] {
        let err = candidates_as(identity).await.expect_err("denied");
        assert_eq!(err.status_code(), 400, "{identity:?}: {err}");
        assert_eq!(
            err.error_type(),
            "err:query/ReasoningRefused",
            "{identity:?}: {err}"
        );
        assert!(
            err.to_string()
                .contains("does not allow rules named with rulesFrom for this request"),
            "{identity:?}: {err}"
        );
    }
}

/// The rules ledger's own view policy governs a `rulesFrom` read of it: a
/// caller its `f:policyDefaults` restrict may not run its rules through
/// another ledger, on either surface, and is refused as a caller restricted
/// on the queried ledger is. The same caller runs the rules of a rules
/// ledger with no policy, and an embedder's plain view (no policy applied
/// to the request) is not checked.
#[tokio::test]
async fn rules_from_is_refused_where_the_rules_ledger_restricts_the_caller() {
    let fluree = FlureeBuilder::memory().build_memory();
    let (open_id, closed_id, data_id) = (
        "test/rules-from/open-rules:main",
        "test/rules-from/closed-rules:main",
        "test/rules-from/policy-gate-data:main",
    );
    for rules_id in [open_id, closed_id] {
        store_rules(&fluree, rules_id, RULES_GRAPH, vec![rule_r1()], true).await;
    }
    let cfg = config_iri(closed_id);
    fluree
        .stage_owned(fluree.ledger(closed_id).await.expect("load closed"))
        .upsert_turtle(&format!(
            r"
            @prefix f:   <https://ns.flur.ee/db#> .
            @prefix rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .
            GRAPH <{cfg}> {{
                <urn:cfg:main>   rdf:type         f:LedgerConfig ;
                                 f:policyDefaults <urn:cfg:policy> .
                <urn:cfg:policy> f:defaultAllow   false .
            }}"
        ))
        .execute()
        .await
        .expect("closed's policy defaults");
    data_ledger(&fluree, data_id, "").await;

    let jsonld = |rules_id: &str| {
        json!({
            "@context": {"ex": EX},
            "from": data_id,
            "select": "?a",
            "where": {"@id": "?a", "@type": "ex:Candidate"},
            "rulesFrom": format!("{rules_id}#{RULES_GRAPH}")
        })
    };
    let sparql = |rules_id: &str| {
        format!(
            "# PRAGMA rules-from: {rules_id}#{RULES_GRAPH}\n\
             PREFIX ex: <http://example.org/>\n\
             SELECT ?a FROM <{data_id}> WHERE {{ ?a a ex:Candidate }}"
        )
    };

    // Control: a rules ledger with no policy.
    let rows = fluree
        .query_connection(&jsonld(open_id))
        .await
        .expect("an unrestricted rules ledger");
    assert_eq!(rows.row_count(), 1, "ex:bob is a candidate");
    fluree
        .query_connection_sparql(&sparql(open_id))
        .await
        .expect("an unrestricted rules ledger, SPARQL");

    let refusals = [
        fluree.query_connection(&jsonld(closed_id)).await.err(),
        fluree
            .query_connection_sparql(&sparql(closed_id))
            .await
            .err(),
    ];
    for (err, surface) in refusals.into_iter().zip(["JSON-LD", "SPARQL"]) {
        let err = err.unwrap_or_else(|| panic!("{surface}: the closed ledger's rules ran"));
        assert_eq!(err.status_code(), 400, "{surface}: {err}");
        assert_eq!(
            err.error_type(),
            "err:query/ReasoningRefused",
            "{surface}: {err}"
        );
        assert!(
            err.to_string()
                .contains("rules named with rulesFrom need an unrestricted view"),
            "{surface}: {err}"
        );
    }

    // An embedder's plain view applies no policy to the request.
    let (rows, _) = classes(
        &fluree,
        data_id,
        json!({"rulesFrom": format!("{closed_id}#{RULES_GRAPH}")}),
    )
    .await
    .expect("a plain view");
    assert!(has(&rows, "ex:bob", "ex:Candidate"), "{rows:?}");
}

/// Where the config sets the request's reasoning, naming other rules is
/// changing it, so `rulesFrom` is refused as query-time `rules` are; where
/// it turns datalog off, `rulesFrom` (which turns datalog on) is refused
/// saying so. A history query refuses it as it refuses any reasoning.
#[tokio::test]
async fn rules_from_is_refused_where_the_config_or_the_query_rules_out_reasoning() {
    let fluree = FlureeBuilder::memory().build_memory();
    let rules_id = "test/rules-from/forced-rules:main";
    store_rules(&fluree, rules_id, RULES_GRAPH, vec![rule_r1()], true).await;
    let rules_from = format!("{rules_id}#{RULES_GRAPH}");

    for (data_id, config, needle) in [
        (
            "test/rules-from/forced-modes:main",
            r"
            <urn:cfg:main>   f:reasoningDefaults <urn:cfg:reason> .
            <urn:cfg:reason> f:reasoningModes    f:datalog ;
                             f:overrideControl   f:OverrideNone .",
            "so a query cannot name its own rules with rulesFrom",
        ),
        (
            "test/rules-from/datalog-off:main",
            r"
            <urn:cfg:main>    f:datalogDefaults <urn:cfg:datalog> .
            <urn:cfg:datalog> f:datalogEnabled  false ;
                              f:overrideControl f:OverrideNone .",
            "reasoning mode 'datalog' (rulesFrom turns it on)",
        ),
    ] {
        data_ledger(&fluree, data_id, config).await;
        let err = classes(&fluree, data_id, json!({"rulesFrom": rules_from}))
            .await
            .expect_err(needle);
        assert_eq!(err.status, 400, "{needle}: {}", err.error);
        assert!(err.error.contains(needle), "{needle}: {}", err.error);
    }

    let history_id = "test/rules-from/history:main";
    data_ledger(&fluree, history_id, "").await;
    let err = fluree
        .query_from()
        .jsonld(&json!({
            "@context": {"ex": EX},
            "from": format!("{history_id}@t:1"),
            "to": format!("{history_id}@t:latest"),
            "select": ["?v", "?t"],
            "where": [{"@id": "ex:alice", "ex:score": {"@value": "?v", "@t": "?t"}}],
            "rulesFrom": rules_from
        }))
        .execute_tracked()
        .await
        .expect_err("rulesFrom on a history query");
    assert_eq!(err.status, 400, "{}", err.error);
    assert!(
        err.error
            .contains("reasoning is not supported for history/changes queries"),
        "{}",
        err.error
    );
}

/// A write evaluates no reasoning, so a write naming a rules source is
/// refused rather than ignored, on both surfaces and with the same reason:
/// `rulesFrom` at the top level of a JSON-LD update and in its `opts`, and
/// the pragma on a SPARQL update.
#[tokio::test]
async fn a_write_refuses_rules_from() {
    let fluree = FlureeBuilder::memory().build_memory();
    let data_id = "test/rules-from/update:main";
    data_ledger(&fluree, data_id, "").await;
    let t_before = fluree.ledger(data_id).await.unwrap().t();
    let rules_from = "test/rules-from/any:main#http://example.org/rules";
    let graph = fluree.graph(data_id);
    let update = |extra: Value| {
        let mut doc = json!({
            "@context": {"ex": EX},
            "where": {"@id": "?a", "@type": "ex:Candidate"},
            "insert": {"@id": "?a", "ex:flagged": true}
        });
        doc.as_object_mut()
            .unwrap()
            .extend(extra.as_object().unwrap().clone());
        doc
    };
    let mut refusals = Vec::new();
    for (shown, extra) in [
        ("`rulesFrom`", json!({"rulesFrom": rules_from})),
        (
            "`opts.rulesFrom`",
            json!({"opts": {"rulesFrom": rules_from}}),
        ),
    ] {
        let err = graph
            .transact()
            .update(&update(extra))
            .commit()
            .await
            .expect_err(shown);
        refusals.push((shown, err));
    }
    let err = graph
        .transact()
        .sparql_update(&format!(
            "# PRAGMA rules-from: {rules_from}\n\
             PREFIX ex: <http://example.org/>\n\
             INSERT {{ ?a ex:flagged true }} WHERE {{ ?a a ex:Candidate }}"
        ))
        .commit()
        .await
        .expect_err("the rules-from pragma on an update");
    refusals.push(("pragma `rules-from`", err));
    for (shown, err) in refusals {
        assert_eq!(err.status_code(), 400, "{shown}: {err}");
        let message = err.to_string();
        assert!(
            message.contains(&format!("{shown} applies to queries, not updates"))
                && message.contains("does not evaluate reasoning"),
            "{shown}: {message}"
        );
    }
    assert_eq!(fluree.ledger(data_id).await.unwrap().t(), t_before);
}

/// An explanation reads the reasoning keys a query does, `rulesFrom`
/// included: bob's candidacy is explained by R's `ex:r1`, and the rule set it
/// reports is the one the query ran.
#[tokio::test]
async fn an_explanation_reads_rules_from() {
    let fluree = FlureeBuilder::memory().build_memory();
    let (rules_id, model_id, data_id) = (
        "test/rules-from/explain-rules:main",
        "test/rules-from/explain-model:main",
        "test/rules-from/explain-data:main",
    );
    ledgers(&fluree, rules_id, model_id, data_id).await;
    let rules_from = format!("{rules_id}#{RULES_GRAPH}");
    let (_, tally) = classes(&fluree, data_id, json!({"rulesFrom": rules_from}))
        .await
        .expect("query");

    let view = fluree.db(data_id).await.expect("load D");
    let explanation = fluree
        .explain_derived(
            &view,
            &json!({
                "@context": {"ex": EX},
                "rulesFrom": rules_from,
                "explain": {"@id": "ex:bob", "@type": "ex:Candidate"}
            }),
        )
        .await
        .expect("explain");
    assert_eq!(Some(explanation.rule_set), tally.rule_set);
    let rules: Vec<&str> = explanation
        .facts
        .iter()
        .flat_map(|fact| fact.derivations.iter().map(|d| d.rule.as_str()))
        .collect();
    assert_eq!(rules, [format!("{EX}r1")], "{:?}", explanation.facts);
}
