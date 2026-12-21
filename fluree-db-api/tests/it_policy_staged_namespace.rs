//! Modify policies that name a term whose namespace the write being judged
//! brings in (allocated while staging, not yet in the ledger's committed
//! namespace table): `f:query` conditions that read such a term's text, and
//! rules whose target is such a term.
//!
//! A condition reads such a term through `STR()` the way it reads any other:
//! the decision must match the one made once the namespace is committed.
//! Each case runs with the namespace new to the write and, as the control,
//! with it committed by an earlier transaction; conditions are written in
//! SPARQL and in JSON-LD, and the write in JSON-LD, SPARQL UPDATE and
//! Turtle, and as a commit pushed from another branch.

use crate::support::genesis_ledger;
use fluree_db_api::{FlureeBuilder, GovernanceOptions};
use serde_json::{json, Value as JsonValue};

const LINK: &str = "http://example.org/ns/link";

/// How a condition is written.
#[derive(Clone, Copy, Debug)]
enum Condition {
    Sparql,
    JsonLd,
}

/// How the write under test is written.
#[derive(Clone, Copy, Debug)]
enum Write {
    JsonLd,
    SparqlUpdate,
    /// A Turtle insert, which stages its parsed flakes directly.
    Turtle,
    /// A commit written on a branch with no policy, pushed to the ledger
    /// under the policy.
    Push,
    /// The JSON-LD write as the second operation of a transaction whose
    /// first may bring in the namespace, the policy built before either.
    SecondOperation,
}

/// A policy whose only grant to modify `ex:link` is a required condition
/// that the new value's IRI starts with `prefix` (or, `negated`, does not).
fn policy(condition: Condition, prefix: &str, negated: bool) -> GovernanceOptions {
    let query = match condition {
        Condition::Sparql => {
            let test = format!("STRSTARTS(STR($value), \"{prefix}\")");
            let test = if negated { format!("!{test}") } else { test };
            json!({"@type": "f:sparql", "@value": format!("ASK {{ FILTER({test}) }}")})
        }
        Condition::JsonLd => {
            let test = format!("(strStarts (str ?$value) \"{prefix}\")");
            let test = if negated {
                format!("(not {test})")
            } else {
                test
            };
            json!({"@type": "@json", "@value": {"where": [["filter", test]]}})
        }
    };
    GovernanceOptions {
        policy: Some(json!([
            {
                "@id": "ex:linkRule",
                "f:required": true,
                "f:onProperty": [{"@id": LINK}],
                "f:action": [{"@id": "f:modify"}],
                "f:query": query
            },
            {
                "@id": "ex:everythingElse",
                "f:action": [{"@id": "f:view"}, {"@id": "f:modify"}],
                "f:allow": true
            }
        ])),
        default_allow: Some(false),
        ..Default::default()
    }
}

/// Write `ex:bm1 ex:link <link>` to `ledger_id` under `opts`.
async fn write_link(
    fluree: &fluree_db_api::Fluree,
    ledger_id: &str,
    opts: &GovernanceOptions,
    write: Write,
    link: &str,
) -> fluree_db_api::Result<()> {
    let jsonld = json!({"@id": "http://example.org/ns/bm1", LINK: {"@id": link}});
    let triple = format!("<http://example.org/ns/bm1> <{LINK}> <{link}> .");
    write_under(fluree, ledger_id, opts, write, &jsonld, &triple, None).await
}

/// Write one statement, given as JSON-LD and as an N-Triples line, to
/// `ledger_id` through `write` under `opts`, the policy built on the ledger
/// as it stands before the write. `first` is the operation staged before it
/// for [`Write::SecondOperation`].
async fn write_under(
    fluree: &fluree_db_api::Fluree,
    ledger_id: &str,
    opts: &GovernanceOptions,
    write: Write,
    jsonld: &JsonValue,
    triple: &str,
    first: Option<&JsonValue>,
) -> fluree_db_api::Result<()> {
    if let Write::Push = write {
        return push_link(fluree, ledger_id, opts, jsonld).await;
    }
    if let Write::SecondOperation = write {
        use fluree_db_api::{CommitOpts, TransactionOptions, TxnOperation};
        let first = first.expect("a first operation");
        let mut txn = fluree
            .begin_transaction(
                ledger_id,
                TransactionOptions {
                    governance: opts.clone(),
                    ..Default::default()
                },
            )
            .await?;
        txn.stage(TxnOperation::Insert(first.clone())).await?;
        txn.stage(TxnOperation::Insert(jsonld.clone())).await?;
        return txn.commit(CommitOpts::default()).await.map(|_| ());
    }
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
    drop(ledger);
    let sparql = format!("INSERT DATA {{ {triple} }}");
    let graph = fluree.graph(ledger_id);
    let tx = graph.transact();
    let tx = match write {
        Write::JsonLd => tx.insert(jsonld),
        Write::SparqlUpdate => tx.sparql_update(&sparql),
        Write::Turtle => tx.insert_turtle(triple),
        Write::Push | Write::SecondOperation => unreachable!("written above"),
    };
    tx.policy(policy).commit().await.map(|_| ())
}

/// Write `data` on a new branch of `ledger_id` with no policy, then push
/// that commit to `ledger_id` under `opts`.
async fn push_link(
    fluree: &fluree_db_api::Fluree,
    ledger_id: &str,
    opts: &GovernanceOptions,
    data: &JsonValue,
) -> fluree_db_api::Result<()> {
    let name = ledger_id.strip_suffix(":main").expect("a main branch");
    let base = fluree
        .ledger(ledger_id)
        .await
        .expect("ledger")
        .head_commit_id
        .expect("head");
    fluree
        .create_branch(name, "src", None, None)
        .await
        .expect("branch");
    let src = format!("{name}:src");
    fluree
        .graph(&src)
        .transact()
        .insert(data)
        .commit()
        .await
        .expect("write on the branch");
    let mut page = fluree
        .export_commit_range(
            &fluree.ledger_cached(&src).await.expect("branch handle"),
            &fluree_db_api::ExportCommitsRequest {
                lineage: true,
                base_id: Some(base),
                ..Default::default()
            },
        )
        .await
        .expect("export");
    page.commits.reverse();
    fluree
        .push_commits(
            ledger_id,
            fluree_db_api::PushCommitsRequest {
                commits: page.commits,
                blobs: page.blobs,
                ..Default::default()
            },
            opts,
            &fluree.default_index_config(),
        )
        .await
        .map(|_| ())
}

/// Whether `err` is a modify-policy refusal: a staging error on a local
/// write, a 403 on a push.
fn is_policy_refusal(err: &fluree_db_api::ApiError) -> bool {
    matches!(
        err,
        fluree_db_api::ApiError::Transact(fluree_db_api::TransactError::PolicyViolation(_))
    ) || (err.status_code() == 403
        && err
            .to_string()
            .contains("Policy enforcement prevents modification"))
}

#[tokio::test]
async fn modify_condition_reads_an_iri_in_a_namespace_the_write_introduces() {
    const ALLOWED: &str = "http://new.example/allowed/page";
    const FORBIDDEN: &str = "http://new.example/forbidden/page";
    // (label, required prefix, negated, written link, whether it is allowed)
    let cases = [
        (
            "allow-list, allowed",
            "http://new.example/allowed/",
            false,
            ALLOWED,
            true,
        ),
        (
            "allow-list, other",
            "http://new.example/allowed/",
            false,
            FORBIDDEN,
            false,
        ),
        (
            "deny-list, forbidden",
            "http://new.example/forbidden/",
            true,
            FORBIDDEN,
            false,
        ),
        (
            "deny-list, other",
            "http://new.example/forbidden/",
            true,
            ALLOWED,
            true,
        ),
    ];
    let fluree = FlureeBuilder::memory().build_memory();
    let mut misses: Vec<String> = Vec::new();
    let mut n = 0;
    for (label, prefix, negated, link, allowed) in cases {
        for condition in [Condition::Sparql, Condition::JsonLd] {
            for write in [
                Write::JsonLd,
                Write::SparqlUpdate,
                Write::Turtle,
                Write::Push,
            ] {
                for known in [false, true] {
                    n += 1;
                    let ledger_id = format!("policy-staged-ns/case-{n}:main");
                    let ledger = genesis_ledger(&fluree, &ledger_id).await;
                    let mut seed: Vec<JsonValue> = vec![
                        json!({"@id": "http://example.org/ns/bm1", "http://example.org/ns/note": "a bookmark"}),
                    ];
                    if known {
                        let ns = &link[..=link.rfind('/').unwrap()];
                        seed.push(json!({"@id": format!("{ns}seed"), "http://example.org/ns/note": "seen before"}));
                    }
                    fluree
                        .insert(ledger, &json!({"@graph": seed}))
                        .await
                        .expect("seed");
                    let outcome = write_link(
                        &fluree,
                        &ledger_id,
                        &policy(condition, prefix, negated),
                        write,
                        link,
                    )
                    .await;
                    let as_expected = match &outcome {
                        Ok(()) => allowed,
                        Err(e) => !allowed && is_policy_refusal(e),
                    };
                    if !as_expected {
                        let ns = if known { "known-ns" } else { "new-ns" };
                        misses.push(format!(
                            "{label} / {condition:?} condition / {write:?} write / {ns}: expected {}, got {:?}",
                            if allowed { "allowed" } else { "a policy refusal" },
                            outcome.map(|()| "committed")
                        ));
                    }
                }
            }
        }
    }
    assert!(
        misses.is_empty(),
        "{} miss(es):\n{}",
        misses.len(),
        misses.join("\n")
    );
}

/// A modify rule whose target (`f:onProperty`, `f:onClass`) is in a
/// namespace the write introduces applies to that write as it does once the
/// namespace is committed. The policy is built before the write, on a ledger
/// whose namespace table cannot yet name the target. Rules are inline
/// (request options): a deny under default-allow and an allow under
/// default-deny, on a property (`f:modify`) and on a class (`f:create`, the
/// verb a class rule judges a new subject by).
#[tokio::test]
async fn modify_rule_targets_in_a_namespace_the_write_introduces() {
    const VOCAB: &str = "http://new.example/vocab/";
    const SECRET: &str = "http://new.example/vocab/secret";
    const OTHER: &str = "http://new.example/vocab/other";
    const RECORD: &str = "http://new.example/vocab/Record";
    const RDF_TYPE: &str = "http://www.w3.org/1999/02/22-rdf-syntax-ns#type";
    let rule = |action: &str, target: &str, iri: &str, allow: bool| GovernanceOptions {
        policy: Some(json!([
            {
                "@id": "ex:rule",
                "f:action": [{"@id": action}],
                target: [{"@id": iri}],
                "f:allow": allow
            },
            {
                "@id": "ex:viewAll",
                "f:action": [{"@id": "f:view"}],
                "f:allow": true
            }
        ])),
        default_allow: Some(!allow),
        ..Default::default()
    };
    let property_write = (
        json!({"@id": "http://example.org/ns/bm1", SECRET: "x"}),
        format!("<http://example.org/ns/bm1> <{SECRET}> \"x\" ."),
    );
    let class_write = (
        json!({"@id": "http://example.org/ns/r1", "@type": RECORD}),
        format!("<http://example.org/ns/r1> <{RDF_TYPE}> <{RECORD}> ."),
    );
    // A first operation the rule allows, in the same namespace, for the
    // second-operation write.
    let unruled = json!({"@id": "http://example.org/ns/bm2", OTHER: 1});
    let secret = json!({"@id": "http://example.org/ns/bm2", SECRET: "y"});
    let record = json!({"@id": "http://example.org/ns/r0", "@type": RECORD});
    // (label, policy, write, first operation, whether the write is allowed)
    let cases = [
        (
            "deny on a property",
            rule("f:modify", "f:onProperty", SECRET, false),
            &property_write,
            &unruled,
            false,
        ),
        (
            "allow on a property",
            rule("f:modify", "f:onProperty", SECRET, true),
            &property_write,
            &secret,
            true,
        ),
        (
            "deny on a class",
            rule("f:create", "f:onClass", RECORD, false),
            &class_write,
            &unruled,
            false,
        ),
        (
            "allow on a class",
            rule("f:create", "f:onClass", RECORD, true),
            &class_write,
            &record,
            true,
        ),
    ];
    let fluree = FlureeBuilder::memory().build_memory();
    let mut misses: Vec<String> = Vec::new();
    let mut n = 0;
    for (label, opts, (jsonld, triple), first, allowed) in &cases {
        for write in [
            Write::JsonLd,
            Write::SparqlUpdate,
            Write::Turtle,
            Write::Push,
            Write::SecondOperation,
        ] {
            for known in [false, true] {
                n += 1;
                let ledger_id = format!("policy-staged-ns/rule-{n}:main");
                let ledger = genesis_ledger(&fluree, &ledger_id).await;
                let mut seed: Vec<JsonValue> = vec![json!({
                    "@id": "http://example.org/ns/bm1",
                    "http://example.org/ns/note": "a bookmark"
                })];
                if known {
                    seed.push(json!({
                        "@id": format!("{VOCAB}seed"),
                        "http://example.org/ns/note": "seen before"
                    }));
                }
                fluree
                    .insert(ledger, &json!({"@graph": seed}))
                    .await
                    .expect("seed");
                let outcome = write_under(
                    &fluree,
                    &ledger_id,
                    opts,
                    write,
                    jsonld,
                    triple,
                    Some(first),
                )
                .await;
                let as_expected = match &outcome {
                    Ok(()) => *allowed,
                    Err(e) => !*allowed && is_policy_refusal(e),
                };
                if !as_expected {
                    let ns = if known { "known-ns" } else { "new-ns" };
                    misses.push(format!(
                        "{label} / {write:?} write / {ns}: expected {}, got {:?}",
                        if *allowed {
                            "allowed"
                        } else {
                            "a policy refusal"
                        },
                        outcome.map(|()| "committed")
                    ));
                }
            }
        }
    }
    assert!(
        misses.is_empty(),
        "{} miss(es):\n{}",
        misses.len(),
        misses.join("\n")
    );
}

/// A condition reads a bound term's text through `STR()`. A term whose
/// namespace code the condition's snapshot does not hold has no text there:
/// the condition is an error, which fails it closed, in every condition
/// language and for every bound variable; never a judgment over text that
/// stands in for the term. A known term is the control.
#[tokio::test]
async fn condition_on_a_term_its_snapshot_cannot_name_fails_closed() {
    use fluree_db_core::{FlakeValue, Sid};
    use fluree_db_policy::{ConditionState, PolicyQuery, PolicyQueryExecutor, PolicyQueryLanguage};
    use std::collections::HashMap;

    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "policy-staged-ns/unnameable:main";
    let ledger = genesis_ledger(&fluree, ledger_id).await;
    fluree
        .insert(
            ledger,
            &json!({"@id": "http://example.org/ns/bm1", "http://example.org/ns/note": "a"}),
        )
        .await
        .expect("seed");
    let ledger = fluree.ledger(ledger_id).await.expect("ledger");
    let snapshot = &ledger.snapshot;
    let unnameable = (1..u16::MAX)
        .rev()
        .find(|code| {
            !fluree_vocab::namespaces::is_full_iri(*code)
                && !snapshot.namespaces().contains_code(*code)
        })
        .expect("a code the table does not hold");
    let known = snapshot
        .encode_iri_strict("http://example.org/ns/bm1")
        .expect("a known term");
    let executor = fluree_db_query::QueryPolicyExecutor::new(snapshot);
    let blocked = "http://blocked.example/";
    // (label, language, condition, bound variable): each holds for any term
    // whose text does not start with `blocked`.
    let cases = [
        (
            "sparql, $this",
            PolicyQueryLanguage::Sparql,
            format!("ASK {{ FILTER(!STRSTARTS(STR($this), \"{blocked}\")) }}"),
            "?$this",
        ),
        (
            "sparql, $value",
            PolicyQueryLanguage::Sparql,
            format!("ASK {{ FILTER(!STRSTARTS(STR($value), \"{blocked}\")) }}"),
            "?$value",
        ),
        (
            "json-ld, $this",
            PolicyQueryLanguage::JsonLd,
            json!({"where": [["filter", format!("(not (strStarts (str ?$this) \"{blocked}\"))")]]})
                .to_string(),
            "?$this",
        ),
        (
            "json-ld, $value",
            PolicyQueryLanguage::JsonLd,
            json!({"where": [["filter", format!("(not (strStarts (str ?$value) \"{blocked}\"))")]]})
                .to_string(),
            "?$value",
        ),
    ];
    let mut misses = Vec::new();
    for (label, language, source, var) in &cases {
        let query = PolicyQuery {
            source: source.clone(),
            language: *language,
            state: ConditionState::Pre,
        };
        for (term, nameable) in [(Sid::new(unnameable, "page"), false), (known.clone(), true)] {
            let mut bindings: HashMap<String, FlakeValue> = HashMap::new();
            bindings.insert("?$this".to_string(), FlakeValue::Ref(known.clone()));
            bindings.insert((*var).to_string(), FlakeValue::Ref(term));
            let outcome = executor.evaluate_policy_query(&query, &bindings).await;
            let as_expected = match &outcome {
                Ok(holds) => nameable && *holds,
                Err(_) => !nameable,
            };
            if !as_expected {
                misses.push(format!(
                    "{label} / {}: expected {}, got {outcome:?}",
                    if nameable {
                        "known term"
                    } else {
                        "unnameable term"
                    },
                    if nameable { "Ok(true)" } else { "an error" },
                ));
            }
        }
    }
    assert!(
        misses.is_empty(),
        "{} miss(es):\n{}",
        misses.len(),
        misses.join("\n")
    );
}
