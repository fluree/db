//! SPARQL datalog rule integration tests
//!
//! `f:rule` datalog rules can be written as SPARQL `CONSTRUCT ... WHERE ...`
//! queries by storing the literal with the `f:sparql` datatype. The
//! CONSTRUCT template is the rule head (insert); the WHERE clause is the
//! rule body.

use crate::support;
use crate::support::{genesis_ledger, normalize_rows};
use fluree_db_api::FlureeBuilder;
use serde_json::json;

/// Grandparent derivation via a SPARQL CONSTRUCT rule — the SPARQL twin of
/// `datalog_grandparent_rule` in `it_datalog_rules.rs`.
#[tokio::test]
async fn sparql_rule_grandparent() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger0 = genesis_ledger(&fluree, "datalog/sparql-grandparent").await;

    let rule_data = json!({
        "@context": { "f": "https://ns.flur.ee/db#" },
        "@graph": [
            {
                "@id": "http://example.org/grandparentRule",
                "f:rule": {
                    "@type": "https://ns.flur.ee/db#sparql",
                    "@value": "PREFIX ex: <http://example.org/> \
                               CONSTRUCT { ?person ex:grandparent ?grandparent } \
                               WHERE { ?person ex:parent ?p . ?p ex:parent ?grandparent }"
                }
            }
        ]
    });
    let ledger = fluree.insert(ledger0, &rule_data).await.unwrap().ledger;

    let family_data = json!({
        "@context": { "ex": "http://example.org/" },
        "@graph": [
            {"@id": "ex:alice", "ex:parent": {"@id": "ex:bob"}},
            {"@id": "ex:bob", "ex:parent": {"@id": "ex:charlie"}}
        ]
    });
    let ledger = fluree.insert(ledger, &family_data).await.unwrap().ledger;

    let q = json!({
        "@context": { "ex": "http://example.org/" },
        "select": "?grandparent",
        "where": {"@id": "ex:alice", "ex:grandparent": "?grandparent"},
        "reasoning": "datalog"
    });

    let rows = support::query_jsonld(&fluree, &ledger, &q)
        .await
        .unwrap()
        .to_jsonld(&ledger.snapshot)
        .unwrap();
    let results = normalize_rows(&rows);

    assert!(
        results.contains(&json!("ex:charlie")),
        "Alice should have grandparent Charlie via SPARQL rule, got {results:?}"
    );
}

/// SPARQL rule with a FILTER comparison in the body.
#[tokio::test]
async fn sparql_rule_with_filter() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger0 = genesis_ledger(&fluree, "datalog/sparql-filter").await;

    let rule_data = json!({
        "@context": { "f": "https://ns.flur.ee/db#" },
        "@graph": [
            {
                "@id": "http://example.org/seniorRule",
                "f:rule": {
                    "@type": "https://ns.flur.ee/db#sparql",
                    "@value": "PREFIX ex: <http://example.org/> \
                               PREFIX rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#> \
                               CONSTRUCT { ?person rdf:type ex:Senior } \
                               WHERE { ?person ex:age ?age FILTER(?age >= 62) }"
                }
            }
        ]
    });
    let ledger = fluree.insert(ledger0, &rule_data).await.unwrap().ledger;

    let people = json!({
        "@context": { "ex": "http://example.org/" },
        "@graph": [
            {"@id": "ex:alice", "ex:age": 70},
            {"@id": "ex:bob", "ex:age": 30}
        ]
    });
    let ledger = fluree.insert(ledger, &people).await.unwrap().ledger;

    let q = json!({
        "@context": { "ex": "http://example.org/" },
        "select": "?person",
        "where": {"@id": "?person", "@type": "ex:Senior"},
        "reasoning": "datalog"
    });

    let rows = support::query_jsonld(&fluree, &ledger, &q)
        .await
        .unwrap()
        .to_jsonld(&ledger.snapshot)
        .unwrap();
    let results = normalize_rows(&rows);

    assert!(
        results.contains(&json!("ex:alice")),
        "Alice (70) should be derived as Senior, got {results:?}"
    );
    assert!(
        !results.contains(&json!("ex:bob")),
        "Bob (30) must not be derived as Senior, got {results:?}"
    );
}

/// A SPARQL rule using a non-monotonic construct (OPTIONAL) is rejected
/// with an error naming the construct and the rule, and the query fails —
/// a fixpoint cannot evaluate a left join soundly, and silently skipping the
/// rule would answer over an incomplete rule set.
#[tokio::test]
async fn sparql_rule_unsupported_construct_rejected_loudly() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger0 = genesis_ledger(&fluree, "datalog/sparql-unsupported").await;

    let rule_data = json!({
        "@context": { "f": "https://ns.flur.ee/db#" },
        "@graph": [
            {
                "@id": "http://example.org/badRule",
                "f:rule": {
                    "@type": "https://ns.flur.ee/db#sparql",
                    "@value": "PREFIX ex: <http://example.org/> \
                               CONSTRUCT { ?x ex:derived true } \
                               WHERE { ?x ex:a ?y OPTIONAL { ?x ex:b ?z } }"
                }
            },
            {
                "@id": "http://example.org/goodRule",
                "f:rule": {
                    "@type": "https://ns.flur.ee/db#sparql",
                    "@value": "PREFIX ex: <http://example.org/> \
                               CONSTRUCT { ?x ex:hasA true } \
                               WHERE { ?x ex:a ?y }"
                }
            }
        ]
    });
    let ledger = fluree.insert(ledger0, &rule_data).await.unwrap().ledger;

    let data = json!({
        "@context": { "ex": "http://example.org/" },
        "@graph": [ {"@id": "ex:thing", "ex:a": 1} ]
    });
    let ledger = fluree.insert(ledger, &data).await.unwrap().ledger;

    let q = json!({
        "@context": { "ex": "http://example.org/" },
        "select": "?x",
        "where": {"@id": "?x", "ex:hasA": true},
        "reasoning": "datalog"
    });
    let err = support::query_jsonld(&fluree, &ledger, &q)
        .await
        .expect_err("a stored rule with OPTIONAL must fail the query, not be skipped");
    let message = err.to_string();
    assert!(
        message.contains("OPTIONAL") && message.contains("badRule"),
        "the rejection must name the construct and the rule, got: {message}"
    );
}

/// A rule reads lists as members, as the derivations it writes store them:
/// one asking for cells, which would derive facts about cells nothing
/// stores, is refused and fails the query rather than being read otherwise.
#[tokio::test]
async fn sparql_rule_asking_for_list_cells_is_refused() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger0 = genesis_ledger(&fluree, "datalog/sparql-rdf-lists").await;
    let rule_data = json!({
        "@context": { "f": "https://ns.flur.ee/db#" },
        "@id": "http://example.org/cellRule",
        "f:rule": {
            "@type": "https://ns.flur.ee/db#sparql",
            "@value": "# PRAGMA rdf-lists: true\n\
                       PREFIX ex: <http://example.org/> \
                       CONSTRUCT { ?x ex:hasA true } WHERE { ?x ex:a ?y }"
        }
    });
    let ledger = fluree.insert(ledger0, &rule_data).await.unwrap().ledger;
    let data = json!({
        "@context": { "ex": "http://example.org/" },
        "@id": "ex:thing", "ex:a": 1
    });
    let ledger = fluree.insert(ledger, &data).await.unwrap().ledger;
    let q = json!({
        "@context": { "ex": "http://example.org/" },
        "select": "?x",
        "where": {"@id": "?x", "ex:hasA": true},
        "reasoning": "datalog"
    });
    let err = support::query_jsonld(&fluree, &ledger, &q)
        .await
        .expect_err("a rule asking for list cells must fail the query");
    assert!(
        err.to_string().contains("rdf-lists does not apply"),
        "{err}"
    );
}

/// SPARQL twin of `datalog_rule_literal_bound_property_variable_does_not_abort_other_rules`
/// in `it_datalog_rules.rs`. `TermResolution::Incompatible` is shared engine
/// code below both front-ends, and a SPARQL rule can put a variable in
/// predicate position too (`?x ?p ?v`). A rule that binds `?p` to a literal and
/// then reuses it as a predicate matches nothing — but must NOT abort the
/// sibling rule's derivations for the whole query (the pre-fix behaviour turned
/// the literal-in-predicate case into a hard error that dropped every rule).
#[tokio::test]
async fn sparql_rule_literal_bound_predicate_variable_does_not_abort_other_rules() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger0 = genesis_ledger(&fluree, "datalog/sparql-literal-pred").await;

    let rule_data = json!({
        "@context": { "f": "https://ns.flur.ee/db#" },
        "@graph": [
            {
                "@id": "http://example.org/grandparentRule",
                "f:rule": {
                    "@type": "https://ns.flur.ee/db#sparql",
                    "@value": "PREFIX ex: <http://example.org/> \
                               CONSTRUCT { ?person ex:grandparent ?gp } \
                               WHERE { ?person ex:parent ?p . ?p ex:parent ?gp }"
                }
            },
            {
                // `?tp` binds to the STRING value of ex:tag, then is reused in
                // predicate position — a literal can never be a predicate.
                "@id": "http://example.org/literalPredicateRule",
                "f:rule": {
                    "@type": "https://ns.flur.ee/db#sparql",
                    "@value": "PREFIX ex: <http://example.org/> \
                               CONSTRUCT { ?x ex:derived ?v } \
                               WHERE { ?x ex:tag ?tp . ?x ?tp ?v }"
                }
            }
        ]
    });
    let ledger = fluree.insert(ledger0, &rule_data).await.unwrap().ledger;

    let data = json!({
        "@context": { "ex": "http://example.org/" },
        "@graph": [
            {"@id": "ex:alice", "ex:parent": {"@id": "ex:bob"}, "ex:tag": "blue"},
            {"@id": "ex:bob", "ex:parent": {"@id": "ex:charlie"}}
        ]
    });
    let ledger = fluree.insert(ledger, &data).await.unwrap().ledger;

    let q = json!({
        "@context": { "ex": "http://example.org/" },
        "select": "?grandparent",
        "where": {"@id": "ex:alice", "ex:grandparent": "?grandparent"},
        "reasoning": "datalog"
    });
    let rows = support::query_jsonld(&fluree, &ledger, &q)
        .await
        .unwrap()
        .to_jsonld(&ledger.snapshot)
        .unwrap();
    assert!(
        normalize_rows(&rows).contains(&json!("ex:charlie")),
        "sound rule's derivations must survive a sibling SPARQL rule's literal-bound \
         predicate variable, got {rows:?}"
    );
}

/// A CONSTRUCT template that annotates an edge is rejected by name, not run
/// with the annotation dropped. One that writes into a named graph runs, and
/// a graph the ledger does not have is an error naming it rather than a
/// silent write into the default graph.
#[tokio::test]
async fn sparql_rule_head_with_annotation_or_missing_graph_rejected() {
    for (name, template, expected) in [
        (
            "annotatedHead",
            "?x ex:derived ?y ~ ?r",
            "annotates an edge",
        ),
        (
            "graphHead",
            "GRAPH ex:inferred { ?x ex:derived ?y }",
            "<http://example.org/inferred>, which this ledger does not have",
        ),
    ] {
        let fluree = FlureeBuilder::memory().build_memory();
        let ledger0 = genesis_ledger(&fluree, &format!("datalog/sparql-head-{name}")).await;
        let rule_data = json!({
            "@context": { "f": "https://ns.flur.ee/db#" },
            "@id": format!("http://example.org/{name}"),
            "f:rule": {
                "@type": "https://ns.flur.ee/db#sparql",
                "@value": format!(
                    "PREFIX ex: <http://example.org/> \
                     CONSTRUCT {{ {template} }} WHERE {{ ?x ex:a ?y }}"
                )
            }
        });
        let ledger = fluree.insert(ledger0, &rule_data).await.unwrap().ledger;
        let data = json!({
            "@context": { "ex": "http://example.org/" },
            "@graph": [ {"@id": "ex:thing", "ex:a": 1} ]
        });
        let ledger = fluree.insert(ledger, &data).await.unwrap().ledger;

        let q = json!({
            "@context": { "ex": "http://example.org/" },
            "select": "?x",
            "where": {"@id": "?x", "ex:derived": "?y"},
            "reasoning": "datalog"
        });
        let err = support::query_jsonld(&fluree, &ledger, &q)
            .await
            .expect_err("the rule must be rejected, not run without its annotation or graph");
        let message = err.to_string();
        assert!(
            message.contains(name) && message.contains(expected),
            "{name}: {message}"
        );
    }
}

#[tokio::test]
async fn sparql_rule_head_with_triple_term_rejected() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger0 = genesis_ledger(&fluree, "datalog/sparql-head-term").await;
    let rule_data = json!({
        "@context": { "f": "https://ns.flur.ee/db#" },
        "@id": "http://example.org/termHead",
        "f:rule": {
            "@type": "https://ns.flur.ee/db#sparql",
            "@value": "PREFIX ex: <http://example.org/> \
                       CONSTRUCT { ?x ex:derived <<( ?x ex:a ?y )>> } WHERE { ?x ex:a ?y }"
        }
    });
    let ledger = fluree.insert(ledger0, &rule_data).await.unwrap().ledger;
    let data = json!({
        "@context": { "ex": "http://example.org/" },
        "@graph": [ {"@id": "ex:thing", "ex:a": 1} ]
    });
    let ledger = fluree.insert(ledger, &data).await.unwrap().ledger;
    let q = json!({
        "@context": { "ex": "http://example.org/" },
        "select": "?x",
        "where": {"@id": "?x", "ex:derived": "?y"},
        "reasoning": "datalog"
    });
    let err = support::query_jsonld(&fluree, &ledger, &q)
        .await
        .expect_err("a rule head cannot write a triple term");
    let message = err.to_string();
    assert!(
        message.contains("termHead") && message.contains("triple term"),
        "{message}"
    );
}

/// A write evaluates no reasoning. An update whose where names a fact only a
/// rule derives used to accept `"reasoning": "datalog"`, ignore it, match
/// nothing and commit, which read exactly like "the rules derived nothing".
/// Each placement, the same option on an insert, and the SPARQL pragma are
/// now a 400 that says a write does not evaluate reasoning, and the ledger is
/// left as it was. `"reasoning": "none"`, which asks for what a write does
/// anyway, is refused too, as the SPARQL pragma is whatever its value.
#[tokio::test]
async fn writes_refuse_reasoning() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "datalog/write-refuses-reasoning:main";
    fluree
        .create_ledger(ledger_id)
        .await
        .expect("create ledger");
    let graph = fluree.graph(ledger_id);
    let ctx = json!({"ex": "http://example.org/", "f": "https://ns.flur.ee/db#"});
    let seed = json!({
        "@context": ctx,
        "@graph": [
            {"@id": "ex:alice", "@type": "ex:Account"},
            {"@id": "ex:bob", "@type": "ex:Account"},
            {
                "@id": "ex:r2",
                "f:rule": {
                    "@type": "f:sparql",
                    "@value": "PREFIX ex: <http://example.org/> \
                               CONSTRUCT { ?a a ex:SparqlCandidate } WHERE { ?a a ex:Account }"
                }
            }
        ]
    });
    graph.transact().insert(&seed).commit().await.expect("seed");

    let select = |where_: serde_json::Value, reasoning: bool| {
        let mut q = json!({"@context": ctx, "select": "?a", "where": where_});
        if reasoning {
            q["reasoning"] = json!("datalog");
        }
        q
    };
    let rows = |q: serde_json::Value| {
        let graph = &graph;
        async move {
            let rows = graph
                .query()
                .jsonld(&q)
                .execute_formatted()
                .await
                .expect("query");
            let mut rows: Vec<String> = rows
                .as_array()
                .unwrap_or_else(|| panic!("rows: {rows}"))
                .iter()
                .map(|v| v.as_str().unwrap_or_default().to_string())
                .collect();
            rows.sort();
            rows
        }
    };
    let candidates = json!({"@id": "?a", "@type": "ex:SparqlCandidate"});
    assert_eq!(
        rows(select(candidates.clone(), true)).await,
        ["ex:alice", "ex:bob"],
        "a query under reasoning reads the derived candidates"
    );
    let t_before = fluree.ledger(ledger_id).await.unwrap().t();

    let update = |extra: serde_json::Value| {
        let mut doc = json!({
            "@context": ctx,
            "where": candidates,
            "insert": {"@id": "?a", "ex:flagged": true}
        });
        doc.as_object_mut()
            .unwrap()
            .extend(extra.as_object().unwrap().clone());
        doc
    };
    let mut refusals = Vec::new();
    for (surface, extra) in [
        ("update, top level", json!({"reasoning": "datalog"})),
        ("update, opts", json!({"opts": {"reasoning": "datalog"}})),
        ("update, rules", json!({"rules": []})),
    ] {
        let err = graph
            .transact()
            .update(&update(extra))
            .commit()
            .await
            .expect_err(surface);
        refusals.push((surface, err));
    }
    let insert = json!({
        "@context": ctx,
        "opts": {"reasoning": "datalog"},
        "@id": "ex:carol",
        "@type": "ex:Account"
    });
    let err = graph
        .transact()
        .insert(&insert)
        .commit()
        .await
        .expect_err("insert, opts");
    refusals.push(("insert, opts", err));
    let err = graph
        .transact()
        .sparql_update(
            "# PRAGMA reasoning: datalog\n\
             PREFIX ex: <http://example.org/>\n\
             INSERT { ?a ex:flagged true } WHERE { ?a a ex:SparqlCandidate }",
        )
        .commit()
        .await
        .expect_err("SPARQL reasoning pragma");
    refusals.push(("SPARQL pragma", err));
    for (surface, err) in refusals {
        assert_eq!(err.status_code(), 400, "{surface}: {err}");
        let message = err.to_string();
        assert!(
            message.contains("applies to queries, not updates")
                && message.contains("does not evaluate reasoning"),
            "{surface}: {message}"
        );
    }
    assert_eq!(
        fluree.ledger(ledger_id).await.unwrap().t(),
        t_before,
        "a refused write commits nothing"
    );

    // `"reasoning": "none"` is refused like any other value, and commits
    // nothing.
    let none = json!({
        "@context": ctx,
        "where": {"@id": "?a", "@type": "ex:Account"},
        "insert": {"@id": "?a", "ex:flagged": true},
        "reasoning": "none"
    });
    let err = graph
        .transact()
        .update(&none)
        .commit()
        .await
        .expect_err("reasoning none on a write");
    assert_eq!(err.status_code(), 400, "{err}");
    assert!(
        err.to_string().contains("does not evaluate reasoning"),
        "{err}"
    );
    assert_eq!(
        fluree.ledger(ledger_id).await.unwrap().t(),
        t_before,
        "a refused write commits nothing"
    );
}
