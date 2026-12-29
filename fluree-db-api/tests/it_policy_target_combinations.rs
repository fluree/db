//! A rule's targets intersect: one naming properties, classes and subjects
//! applies to the facts that match all of them, wherever the rule is kept.
//!
//! [`Targets::cover`] states that rule on its own, and every case is checked
//! against it.

#![cfg(feature = "native")]

use crate::support::{genesis_ledger, rebuild_and_publish_index};
use fluree_db_api::{Fluree, FlureeBuilder, GovernanceOptions};
use serde_json::{json, Value};
use std::collections::BTreeSet;

const EX: &str = "http://example.org/ns/";
const F: &str = "https://ns.flur.ee/db#";
const MODEL_GRAPH: &str = "http://example.org/governance/policy";

const PROPERTIES: [&str; 2] = ["limit", "note"];
/// `(subject, its types, whether it is a Vip)`; every one has both properties.
const PAYEES: [(&str, &[&str], bool); 5] = [
    ("both", &["Payee", "Vip"], true),
    ("vip", &["Vip"], true),
    ("payee", &["Payee"], false),
    ("untyped", &[], false),
    // Gold is a subclass of Vip.
    ("gold", &["Gold"], true),
];
const TARGET_SUBJECTS: [&str; 2] = ["both", "payee"];

type Facts = BTreeSet<(String, String)>;

#[derive(Clone, Copy, Debug)]
struct Targets {
    property: bool,
    class: bool,
    subject: bool,
}

impl Targets {
    fn all() -> impl Iterator<Item = Targets> {
        (0..8).map(|bits| Targets {
            property: bits & 1 != 0,
            class: bits & 2 != 0,
            subject: bits & 4 != 0,
        })
    }

    fn cover(self, subject: &str, is_vip: bool, property: &str) -> bool {
        (!self.property || property == "limit")
            && (!self.class || is_vip)
            && (!self.subject || TARGET_SUBJECTS.contains(&subject))
    }

    fn rule(self, actions: &[&str], allow: bool) -> Value {
        let iri = |name: &str| json!({"@id": format!("{EX}{name}")});
        let mut rule = json!({
            "@id": format!("{EX}rule"),
            "@type": format!("{EX}Rule"),
            format!("{F}action"): actions
                .iter()
                .map(|a| json!({"@id": format!("{F}{a}")}))
                .collect::<Vec<_>>(),
            format!("{F}allow"): allow,
        });
        if self.property {
            rule[format!("{F}onProperty")] = json!([iri("limit")]);
        }
        if self.class {
            rule[format!("{F}onClass")] = json!([iri("Vip")]);
        }
        if self.subject {
            rule[format!("{F}onSubject")] = json!(TARGET_SUBJECTS.map(iri));
        }
        rule
    }
}

/// Where the rule is kept.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Kept {
    /// In the request.
    Inline,
    /// In the ledger, selected by the request's policy class.
    Stored,
    /// In the ledger, selected by the ledger's config.
    Configured,
    /// In another ledger the config names.
    ModelLedger,
}

const EVERYWHERE: [Kept; 4] = [
    Kept::Inline,
    Kept::Stored,
    Kept::Configured,
    Kept::ModelLedger,
];

/// A ledger of [`PAYEES`] governed by `rule`, and the options a request to it
/// carries. The default is the opposite of what the rule decides.
async fn governed_ledger(
    fluree: &Fluree,
    ledger_id: &str,
    kept: Kept,
    rule: Value,
) -> GovernanceOptions {
    let default_allow = rule[format!("{F}allow")] == json!(false);
    let mut graph: Vec<Value> = PAYEES
        .iter()
        .map(|(name, types, _)| {
            let mut node = json!({
                "@id": format!("{EX}{name}"),
                format!("{EX}limit"): 100,
                format!("{EX}note"): "n",
            });
            if !types.is_empty() {
                node["@type"] = json!(types.iter().map(|t| format!("{EX}{t}")).collect::<Vec<_>>());
            }
            node
        })
        .collect();
    graph.push(json!({
        "@id": format!("{EX}Gold"),
        "http://www.w3.org/2000/01/rdf-schema#subClassOf": {"@id": format!("{EX}Vip")},
    }));
    if matches!(kept, Kept::Stored | Kept::Configured) {
        graph.push(rule.clone());
    }
    let ledger = genesis_ledger(fluree, ledger_id).await;
    let ledger = fluree
        .insert(ledger, &json!({"@graph": graph}))
        .await
        .expect("seed payees")
        .ledger;

    let source = if kept == Kept::ModelLedger {
        let (name, branch) = ledger_id.split_once(':').expect("name:branch");
        let model_id = format!("{name}-model:{branch}");
        genesis_ledger(fluree, &model_id).await;
        fluree
            .graph(&model_id)
            .transact()
            .upsert(&json!({"@graph": [{"@id": MODEL_GRAPH, "@graph": [rule]}]}))
            .commit()
            .await
            .expect("seed the model ledger");
        format!(
            "<urn:cfg:policy> f:policySource <urn:cfg:ref> .
             <urn:cfg:ref> a f:GraphRef ; f:graphSource <urn:cfg:src> .
             <urn:cfg:src> f:ledger <{model_id}> ; f:graphSelector <{MODEL_GRAPH}> ."
        )
    } else {
        String::new()
    };
    match kept {
        Kept::Inline => GovernanceOptions {
            policy: Some(json!([rule])),
            default_allow: Some(default_allow),
            ..Default::default()
        },
        Kept::Stored => GovernanceOptions {
            policy_class: Some(vec![format!("{EX}Rule")]),
            default_allow: Some(default_allow),
            ..Default::default()
        },
        Kept::Configured | Kept::ModelLedger => {
            fluree
                .stage_owned(ledger)
                .upsert_turtle(&format!(
                    "@prefix f: <{F}> .
                     GRAPH <urn:fluree:{ledger_id}#config> {{
                         <urn:cfg:main> a f:LedgerConfig ; f:policyDefaults <urn:cfg:policy> .
                         <urn:cfg:policy> f:defaultAllow {default_allow} ;
                                          f:policyClass <{EX}Rule> .
                         {source}
                     }}"
                ))
                .execute()
                .await
                .expect("policy defaults");
            GovernanceOptions::default()
        }
    }
}

/// The facts of [`PROPERTIES`] visible under `opts`: read by a scan of each
/// property, and by one of every property.
async fn visible(fluree: &Fluree, ledger_id: &str, opts: &GovernanceOptions) -> (Facts, Facts) {
    let view = fluree
        .db_with_policy(ledger_id, opts)
        .await
        .expect("governed view");
    let local = |iri: &Value| {
        let iri = iri.as_str().expect("an IRI");
        iri.strip_prefix(EX).unwrap_or(iri).to_string()
    };
    let rows = |query: Value| {
        let view = &view;
        async move {
            let result = fluree.query(view, &query).await.expect("query");
            let rows = result.to_jsonld(&view.snapshot).expect("rows");
            rows.as_array().expect("an array").clone()
        }
    };

    let mut by_property = Facts::new();
    for p in PROPERTIES {
        let query = json!({
            "select": ["?s", "?o"],
            "where": {"@id": "?s", format!("{EX}{p}"): "?o"}
        });
        for row in rows(query).await {
            by_property.insert((local(&row[0]), p.to_string()));
        }
    }
    let every_property = rows(json!({"select": ["?s", "?p"], "where": {"@id": "?s", "?p": "?o"}}))
        .await
        .iter()
        .map(|row| (local(&row[0]), local(&row[1])))
        .filter(|(_, p)| PROPERTIES.contains(&p.as_str()))
        .collect();
    (by_property, every_property)
}

fn expected(targets: Targets, allow: bool) -> Facts {
    let mut facts = Facts::new();
    for (name, _, is_vip) in PAYEES {
        for p in PROPERTIES {
            if targets.cover(name, is_vip, p) == allow {
                facts.insert((name.to_string(), p.to_string()));
            }
        }
    }
    facts
}

#[tokio::test]
async fn reads_are_decided_on_every_target_a_rule_names() {
    let mut failures = Vec::new();
    for (n, targets) in Targets::all().enumerate() {
        for allow in [true, false] {
            for kept in EVERYWHERE {
                let fluree = FlureeBuilder::memory().build_memory();
                let ledger_id = format!("targets/read-{n}-{allow}-{kept:?}:main").to_lowercase();
                let rule = targets.rule(&["view"], allow);
                let opts = governed_ledger(&fluree, &ledger_id, kept, rule).await;
                let expected = expected(targets, allow);
                for indexed in [false, true] {
                    if indexed {
                        rebuild_and_publish_index(&fluree, &ledger_id).await;
                    }
                    let (by_property, every_property) = visible(&fluree, &ledger_id, &opts).await;
                    for (scan, seen) in [("one", by_property), ("every", every_property)] {
                        if seen != expected {
                            failures.push(format!(
                                "{targets:?} allow={allow} {kept:?} indexed={indexed}, scan of \
                                 {scan} property: extra {:?}, missing {:?}",
                                seen.difference(&expected).collect::<Vec<_>>(),
                                expected.difference(&seen).collect::<Vec<_>>(),
                            ));
                        }
                    }
                }
            }
        }
    }
    assert!(
        failures.is_empty(),
        "{} cases:\n{}",
        failures.len(),
        failures.join("\n")
    );
}

/// One write to `ledger_id` under the policy `opts` and its config select.
async fn write_allowed(
    fluree: &Fluree,
    ledger_id: &str,
    opts: &GovernanceOptions,
    node: &Value,
) -> bool {
    let ledger = fluree.ledger(ledger_id).await.expect("ledger");
    let policy = fluree_db_api::build_transact_policy_context(
        fluree,
        &ledger.snapshot,
        ledger.novelty.as_ref(),
        Some(ledger.novelty.as_ref()),
        ledger.t(),
        opts,
    )
    .await
    .expect("policy")
    .expect("a policy governs the write");
    let written = fluree
        .graph(ledger_id)
        .transact()
        .insert(node)
        .policy(policy)
        .commit()
        .await;
    match written {
        Ok(_) => true,
        Err(e) if e.to_string().to_lowercase().contains("policy") => false,
        Err(e) => panic!("the write failed for another reason: {e}"),
    }
}

#[tokio::test]
async fn updates_are_decided_on_every_target_a_rule_names() {
    let mut failures = Vec::new();
    for (n, targets) in Targets::all().enumerate() {
        for allow in [true, false] {
            for kept in EVERYWHERE {
                for action in ["modify", "update"] {
                    let fluree = FlureeBuilder::memory().build_memory();
                    let ledger_id =
                        format!("targets/{action}-{n}-{allow}-{kept:?}:main").to_lowercase();
                    let rule = targets.rule(&[action], allow);
                    let opts = governed_ledger(&fluree, &ledger_id, kept, rule).await;
                    for (name, _, is_vip) in PAYEES {
                        for p in PROPERTIES {
                            let node =
                                json!({"@id": format!("{EX}{name}"), format!("{EX}{p}"): "new"});
                            let allowed = write_allowed(&fluree, &ledger_id, &opts, &node).await;
                            if allowed != (targets.cover(name, is_vip, p) == allow) {
                                failures.push(format!(
                                    "{targets:?} allow={allow} {kept:?} f:{action}: {name} {p} \
                                     was {}",
                                    if allowed { "written" } else { "refused" }
                                ));
                            }
                        }
                    }
                }
            }
        }
    }
    assert!(
        failures.is_empty(),
        "{} cases:\n{}",
        failures.len(),
        failures.join("\n")
    );
}

/// A grant to create one class with some of its properties covers neither
/// another class nor an untyped subject.
#[tokio::test]
async fn a_create_grant_is_held_to_its_class_and_properties() {
    let rdf_type = "http://www.w3.org/1999/02/22-rdf-syntax-ns#type";
    for kept in EVERYWHERE {
        let fluree = FlureeBuilder::memory().build_memory();
        let ledger_id = format!("targets/create-{kept:?}:main").to_lowercase();
        let targets = Targets {
            property: true,
            class: true,
            subject: false,
        };
        let mut rule = targets.rule(&["create"], true);
        rule[format!("{F}onProperty")] = json!([{"@id": rdf_type}, {"@id": format!("{EX}limit")}]);
        let opts = governed_ledger(&fluree, &ledger_id, kept, rule).await;

        let new = |name: &str, class: Option<&str>, property: &str| {
            let mut node = json!({"@id": format!("{EX}{name}"), format!("{EX}{property}"): 1});
            if let Some(class) = class {
                node["@type"] = json!(format!("{EX}{class}"));
            }
            node
        };
        for (node, allowed) in [
            (new("new-vip", Some("Vip"), "limit"), true),
            (new("new-vip-note", Some("Vip"), "note"), false),
            (new("new-payee", Some("Payee"), "limit"), false),
            (new("new-untyped", None, "limit"), false),
        ] {
            assert_eq!(
                write_allowed(&fluree, &ledger_id, &opts, &node).await,
                allowed,
                "{kept:?}: {node}"
            );
        }
    }
}
