//! `?$identity` binds to the identity a request names, whether or not the
//! ledger holds facts about it.
//!
//! The data mentions `ex:bob` only as an object, so before the identity facts
//! are written the ledger holds no triple whose subject is bob; carol and the
//! `did:key` identity appear nowhere. Each condition runs from a JSON-LD and a
//! SPARQL request, and each case states the doc count the rules give for
//! that requester. Anonymous requests and identities that do have facts are
//! the controls.

use crate::support;
use crate::support::{assert_index_defaults, genesis_ledger};
use fluree_db_api::policy_builder;
use fluree_db_api::{FlureeBuilder, GovernanceOptions, LedgerState};
use serde_json::{json, Value as JsonValue};

const EX: &str = "http://example.org/";
const F: &str = "https://ns.flur.ee/db#";
const SPARQL: &str = "https://ns.flur.ee/db#sparql";
const CYPHER: &str = "https://ns.flur.ee/db#cypher";
const BOB: &str = "http://example.org/bob";
const CAROL: &str = "http://example.org/carol";
const DID: &str = "did:key:z6MkIdentityBindingTest";

fn sparql_cond(text: &str) -> JsonValue {
    json!({"@type": SPARQL, "@value": text})
}

fn cypher_cond(text: &str) -> JsonValue {
    json!({"@type": CYPHER, "@value": text})
}

fn jsonld_cond(q: &JsonValue) -> JsonValue {
    JsonValue::String(serde_json::to_string(q).unwrap())
}

/// A view rule on `ex:Doc` in its own policy class.
fn doc_view_rule(id: &str, class: &str, required: bool, condition: JsonValue) -> JsonValue {
    json!({
        "@id": format!("ex:{id}"),
        "@type": ["f:AccessPolicy", format!("ex:{class}")],
        "f:required": required,
        "f:onClass": {"@id": "ex:Doc"},
        "f:action": {"@id": "f:view"},
        "f:query": condition
    })
}

fn seed() -> JsonValue {
    let hidden_jsonld = json!({"where": [["not-exists", {"@id": "?$this",
        "http://example.org/hiddenFrom": {"@id": "?$identity"}}]]});
    let owner_jsonld = json!({"where": {"@id": "?$this",
        "http://example.org/owner": {"@id": "?$identity"}}});
    json!({
        "@context": {"ex": EX, "f": F},
        "@graph": [
            {"@id": "ex:doc1", "@type": "ex:Doc", "ex:owner": {"@id": "ex:bob"}},
            {"@id": "ex:doc2", "@type": "ex:Doc", "ex:owner": {"@id": "ex:alice"}},
            {"@id": "ex:doc3", "@type": "ex:Doc", "ex:owner": {"@id": "ex:alice"},
             "ex:hiddenFrom": {"@id": "ex:bob"}, "ex:lockedFor": {"@id": "ex:bob"}},
            doc_view_rule("ownerSparql", "OwnerSparql", false,
                sparql_cond("ASK { $this <http://example.org/owner> $identity }")),
            doc_view_rule("ownerJsonld", "OwnerJsonld", false, jsonld_cond(&owner_jsonld)),
            doc_view_rule("ownerCypher", "OwnerCypher", false, cypher_cond(
                "MATCH (d)-[:`http://example.org/owner`]->(u) \
                 WHERE id(d) = $this AND id(u) = $identity RETURN d")),
            doc_view_rule("hiddenSparql", "HiddenSparql", true, sparql_cond(
                "ASK { FILTER NOT EXISTS { $this <http://example.org/hiddenFrom> $identity } }")),
            doc_view_rule("hiddenJsonld", "HiddenJsonld", true, jsonld_cond(&hidden_jsonld)),
            doc_view_rule("notBobSparql", "NotBobSparql", true,
                sparql_cond("ASK { FILTER ($identity != <http://example.org/bob>) }")),
            doc_view_rule("notBobCypher", "NotBobCypher", true, cypher_cond(
                "MATCH (d:`http://example.org/Doc`) \
                 WHERE id(d) = $this AND $identity <> 'http://example.org/bob' RETURN d")),
            doc_view_rule("notDid", "NotDid", true,
                sparql_cond("ASK { FILTER ($identity != <did:key:z6MkIdentityBindingTest>) }")),
            {
                "@id": "ex:notDidEdit",
                "@type": ["f:AccessPolicy", "ex:NotDidEdit"],
                "f:required": true,
                "f:onClass": {"@id": "ex:Doc"},
                "f:action": {"@id": "f:modify"},
                "f:query": sparql_cond(
                    "ASK { FILTER ($identity != <did:key:z6MkIdentityBindingTest>) }")
            },
            {
                "@id": "ex:lockedEdit",
                "@type": ["f:AccessPolicy", "ex:LockedEdit"],
                "f:required": true,
                "f:onClass": {"@id": "ex:Doc"},
                "f:action": {"@id": "f:modify"},
                "f:query": sparql_cond(
                    "ASK { FILTER NOT EXISTS { $this <http://example.org/lockedFor> $identity } }")
            }
        ]
    })
}

/// Facts about the identities themselves.
fn identity_facts() -> JsonValue {
    json!({"@context": {"ex": EX}, "@graph": [
        {"@id": "ex:bob", "@type": "ex:Identity"},
        {"@id": DID, "@type": "ex:Identity"}
    ]})
}

/// One read request, expressed for both surfaces.
struct Req {
    identity: Option<&'static str>,
    class: Option<&'static str>,
    default_allow: bool,
    values_identity: Option<&'static str>,
}

const fn named(identity: &'static str, class: &'static str, default_allow: bool) -> Req {
    Req {
        identity: Some(identity),
        class: Some(class),
        default_allow,
        values_identity: None,
    }
}

const fn anonymous(class: &'static str, default_allow: bool) -> Req {
    Req {
        identity: None,
        class: Some(class),
        default_allow,
        values_identity: None,
    }
}

impl Req {
    fn opts(&self) -> JsonValue {
        let mut o = json!({"default-allow": self.default_allow});
        if let Some(i) = self.identity {
            o["identity"] = json!(i);
        }
        if let Some(c) = self.class {
            o["policy-class"] = json!([format!("{EX}{c}")]);
        }
        if let Some(v) = self.values_identity {
            o["policy-values"] = json!({"?$identity": {"@id": v}});
        }
        o
    }

    fn pragmas(&self) -> String {
        let mut p = format!("# PRAGMA default-allow: {}\n", self.default_allow);
        if let Some(i) = self.identity {
            p.push_str(&format!("# PRAGMA identity: <{i}>\n"));
        }
        if let Some(c) = self.class {
            p.push_str(&format!("# PRAGMA policy-class: <{EX}{c}>\n"));
        }
        if let Some(v) = self.values_identity {
            p.push_str(&format!(
                "# PRAGMA policy-values: {{\"?$identity\": {{\"@id\": \"{v}\"}}}}\n"
            ));
        }
        p
    }
}

async fn jsonld_count(
    fluree: &support::MemoryFluree,
    from: &str,
    opts: &JsonValue,
) -> Result<usize, String> {
    let q = json!({
        "@context": {"ex": EX},
        "from": from,
        "opts": opts,
        "select": ["?d"],
        "where": {"@id": "?d", "@type": "ex:Doc"}
    });
    let out = fluree
        .query_from()
        .jsonld(&q)
        .execute_formatted()
        .await
        .map_err(|e| e.to_string())?;
    Ok(out.as_array().expect("rows").len())
}

async fn sparql_count(
    fluree: &support::MemoryFluree,
    from: &str,
    pragmas: &str,
) -> Result<usize, String> {
    let q = format!("{pragmas}PREFIX ex: <{EX}>\nSELECT ?d FROM <{from}> WHERE {{ ?d a ex:Doc }}");
    let out = fluree
        .query_from()
        .sparql(&q)
        .execute_formatted()
        .await
        .map_err(|e| e.to_string())?;
    Ok(out["results"]["bindings"]
        .as_array()
        .expect("bindings")
        .len())
}

type Case = (&'static str, String, Req, usize);

/// Every case on both surfaces; returns one line per case that differs.
async fn differing(fluree: &support::MemoryFluree, cases: &[Case]) -> Vec<String> {
    let mut out = Vec::new();
    for (label, from, req, want) in cases {
        let jsonld = jsonld_count(fluree, from, &req.opts()).await;
        let sparql = sparql_count(fluree, from, &req.pragmas()).await;
        if jsonld.as_ref() != Ok(want) || sparql.as_ref() != Ok(want) {
            out.push(format!(
                "{label}: want {want}, jsonld {jsonld:?}, sparql {sparql:?}"
            ));
        }
    }
    out
}

#[tokio::test]
async fn identity_binding_reads() {
    assert_index_defaults();
    let fluree = FlureeBuilder::memory().build_memory();
    let id = "policy/identity-binding-reads:main";
    let ledger0 = genesis_ledger(&fluree, id).await;
    fluree.insert(ledger0, &seed()).await.expect("seed");
    let head = || id.to_string();

    // t=1: no identity facts yet.
    let mut wrong = differing(
        &fluree,
        &[
            (
                "owner, SPARQL condition, bob",
                head(),
                named(BOB, "OwnerSparql", false),
                1,
            ),
            (
                "owner, JSON-LD condition, bob",
                head(),
                named(BOB, "OwnerJsonld", false),
                1,
            ),
            (
                "owner, Cypher condition, bob",
                head(),
                named(BOB, "OwnerCypher", false),
                1,
            ),
            (
                "hidden-from, SPARQL condition, bob",
                head(),
                named(BOB, "HiddenSparql", true),
                2,
            ),
            (
                "hidden-from, JSON-LD condition, bob",
                head(),
                named(BOB, "HiddenJsonld", true),
                2,
            ),
            (
                "not-bob, SPARQL condition, bob",
                head(),
                named(BOB, "NotBobSparql", true),
                0,
            ),
            (
                "not-bob, Cypher condition, bob",
                head(),
                named(BOB, "NotBobCypher", true),
                0,
            ),
            (
                "not-bob, SPARQL condition, carol",
                head(),
                named(CAROL, "NotBobSparql", true),
                3,
            ),
            (
                "not-bob, Cypher condition, carol",
                head(),
                named(CAROL, "NotBobCypher", true),
                3,
            ),
            (
                "not-DID, DID in a namespace the ledger never saw",
                head(),
                named(DID, "NotDid", true),
                0,
            ),
            (
                "policy-values names bob, no identity",
                head(),
                Req {
                    identity: None,
                    class: Some("HiddenSparql"),
                    default_allow: true,
                    values_identity: Some(BOB),
                },
                2,
            ),
            (
                "identity and policy-values both name bob",
                head(),
                Req {
                    identity: Some(BOB),
                    class: Some("HiddenSparql"),
                    default_allow: true,
                    values_identity: Some(BOB),
                },
                2,
            ),
            // Identity mode: bob has no f:policyClass, so no stored rules;
            // default-allow decides.
            (
                "identity mode, no f:policyClass, default-allow false",
                head(),
                Req {
                    identity: Some(BOB),
                    class: None,
                    default_allow: false,
                    values_identity: None,
                },
                0,
            ),
            (
                "identity mode, no f:policyClass, default-allow true",
                head(),
                Req {
                    identity: Some(BOB),
                    class: None,
                    default_allow: true,
                    values_identity: None,
                },
                3,
            ),
            // Anonymous requests: unchanged.
            (
                "anonymous, owner",
                head(),
                anonymous("OwnerSparql", false),
                0,
            ),
            (
                "anonymous, hidden-from",
                head(),
                anonymous("HiddenSparql", true),
                3,
            ),
            (
                "anonymous, not-bob SPARQL",
                head(),
                anonymous("NotBobSparql", true),
                3,
            ),
            (
                "anonymous, not-bob Cypher",
                head(),
                anonymous("NotBobCypher", true),
                0,
            ),
        ],
    )
    .await;

    // t=2: facts about the identities.
    let ledger1 = fluree.ledger(id).await.expect("ledger at t=1");
    fluree
        .insert(ledger1, &identity_facts())
        .await
        .expect("identity facts");
    let at_t1 = format!("{id}@t:1");
    wrong.extend(
        differing(
            &fluree,
            &[
                // Identities with facts: unchanged.
                (
                    "with facts: owner, SPARQL condition, bob",
                    head(),
                    named(BOB, "OwnerSparql", false),
                    1,
                ),
                (
                    "with facts: owner, Cypher condition, bob",
                    head(),
                    named(BOB, "OwnerCypher", false),
                    1,
                ),
                (
                    "with facts: hidden-from, SPARQL condition, bob",
                    head(),
                    named(BOB, "HiddenSparql", true),
                    2,
                ),
                (
                    "with facts: hidden-from, JSON-LD condition, bob",
                    head(),
                    named(BOB, "HiddenJsonld", true),
                    2,
                ),
                (
                    "with facts: not-bob, SPARQL condition, bob",
                    head(),
                    named(BOB, "NotBobSparql", true),
                    0,
                ),
                (
                    "with facts: not-bob, Cypher condition, bob",
                    head(),
                    named(BOB, "NotBobCypher", true),
                    0,
                ),
                ("with facts: not-DID", head(), named(DID, "NotDid", true), 0),
                // A read pinned before the identity facts were written.
                (
                    "pinned @t:1: owner, bob",
                    at_t1.clone(),
                    named(BOB, "OwnerSparql", false),
                    1,
                ),
                (
                    "pinned @t:1: hidden-from, bob",
                    at_t1.clone(),
                    named(BOB, "HiddenSparql", true),
                    2,
                ),
                (
                    "pinned @t:1: not-bob, bob",
                    at_t1.clone(),
                    named(BOB, "NotBobSparql", true),
                    0,
                ),
            ],
        )
        .await,
    );

    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// An inline `opts.policy` condition, merged into identity mode, binds the
/// named identity too.
#[tokio::test]
async fn identity_binding_inline_policy() {
    assert_index_defaults();
    let fluree = FlureeBuilder::memory().build_memory();
    let id = "policy/identity-binding-inline:main";
    let ledger0 = genesis_ledger(&fluree, id).await;
    fluree.insert(ledger0, &seed()).await.expect("seed");
    let inline = json!([{
        "@id": "http://example.org/inlineHidden",
        "f:required": true,
        "f:onClass": [{"@id": "http://example.org/Doc"}],
        "f:action": "f:view",
        "f:query": serde_json::to_string(&json!({"where": [["not-exists", {"@id": "?$this",
            "http://example.org/hiddenFrom": {"@id": "?$identity"}}]]})).unwrap()
    }]);
    let bob = json!({"identity": BOB, "policy": inline, "default-allow": true});
    let anon = json!({"policy": inline, "default-allow": true});
    assert_eq!(jsonld_count(&fluree, id, &bob).await, Ok(2), "bob");
    assert_eq!(jsonld_count(&fluree, id, &anon).await, Ok(3), "anonymous");
}

/// A condition that reads the identity's facts from a named graph, where
/// the ledger holds no default-graph facts about the identity.
#[tokio::test]
async fn identity_binding_named_graph_condition() {
    assert_index_defaults();
    let fluree = FlureeBuilder::memory().build_memory();
    let id = "policy/identity-binding-acl-graph:main";
    let ledger0 = genesis_ledger(&fluree, id).await;
    let trig = r"
        @prefix ex: <http://example.org/> .
        ex:doc1 a ex:Doc .
        ex:doc2 a ex:Doc .
        GRAPH <http://example.org/acl> {
            ex:bob ex:mayRead ex:doc2 .
        }
    ";
    let out = fluree
        .stage_owned(ledger0)
        .upsert_turtle(trig)
        .execute()
        .await
        .expect("seed trig");
    let acl = json!({"where": [["graph", "http://example.org/acl",
        {"@id": "?$identity", "http://example.org/mayRead": {"@id": "?$this"}}]]});
    let policy = json!({"@context": {"ex": EX, "f": F}, "@graph": [
        doc_view_rule("aclRead", "AclRead", false, jsonld_cond(&acl))
    ]});
    fluree.insert(out.ledger, &policy).await.expect("policy");
    let wrong = differing(
        &fluree,
        &[
            (
                "acl graph, bob",
                id.to_string(),
                named(BOB, "AclRead", false),
                1,
            ),
            (
                "acl graph, carol",
                id.to_string(),
                named(CAROL, "AclRead", false),
                0,
            ),
            (
                "acl graph, anonymous",
                id.to_string(),
                anonymous("AclRead", false),
                0,
            ),
        ],
    )
    .await;
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

async fn write_ctx(
    ledger: &LedgerState,
    identity: &str,
    class: &str,
) -> fluree_db_policy::PolicyContext {
    let opts = GovernanceOptions {
        identity: Some(identity.to_string()),
        policy_class: Some(vec![format!("{EX}{class}")]),
        default_allow: Some(true),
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
    .expect("policy context")
}

/// Add `title` to `doc` as `identity`, from JSON-LD or SPARQL UPDATE.
async fn retitle(
    fluree: &support::MemoryFluree,
    id: &str,
    identity: &str,
    doc: &str,
    title: &str,
    sparql: bool,
) -> Result<(), String> {
    let ledger = fluree.ledger(id).await.expect("ledger");
    let ctx = write_ctx(&ledger, identity, "LockedEdit").await;
    let txn = json!({"@context": {"ex": EX}, "@graph": [{"@id": format!("ex:{doc}"), "ex:title": title}]});
    let update = format!("INSERT DATA {{ <{EX}{doc}> <{EX}title> \"{title}\" }}");
    let graph = fluree.graph(id);
    let builder = graph.transact();
    let builder = if sparql {
        builder.sparql_update(&update)
    } else {
        builder.insert(&txn)
    };
    builder
        .policy(ctx)
        .commit()
        .await
        .map(|_| ())
        .map_err(|e| e.to_string())
}

/// A write under a required `f:modify` condition on the identity.
#[tokio::test]
async fn identity_binding_writes() {
    assert_index_defaults();
    let fluree = FlureeBuilder::memory().build_memory();
    let id = "policy/identity-binding-writes:main";
    let ledger0 = genesis_ledger(&fluree, id).await;
    fluree.insert(ledger0, &seed()).await.expect("seed");

    let mut wrong = Vec::new();
    for phase in ["no identity facts", "with identity facts"] {
        if phase == "with identity facts" {
            let facts = identity_facts();
            fluree
                .graph(id)
                .transact()
                .insert(&facts)
                .commit()
                .await
                .expect("identity facts");
        }
        for sparql in [false, true] {
            let surface = if sparql { "SPARQL" } else { "JSON-LD" };
            let locked = retitle(
                &fluree,
                id,
                BOB,
                "doc3",
                &format!("{phase}, {surface}"),
                sparql,
            )
            .await;
            if locked.is_ok() {
                wrong.push(format!("{phase}, {surface}: bob retitled doc3"));
            }
            let open = retitle(
                &fluree,
                id,
                BOB,
                "doc1",
                &format!("{phase}, {surface}"),
                sparql,
            )
            .await;
            if let Err(e) = open {
                wrong.push(format!(
                    "{phase}, {surface}: bob could not retitle doc1: {e}"
                ));
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// Point `doc`'s `ex:editor` at `editor` as `identity`, from JSON-LD or
/// SPARQL UPDATE, under the policy class `class`.
async fn set_editor(
    fluree: &support::MemoryFluree,
    id: &str,
    identity: &str,
    class: &str,
    doc: &str,
    editor: &str,
    sparql: bool,
) -> Result<(), String> {
    let ledger = fluree.ledger(id).await.expect("ledger");
    let ctx = write_ctx(&ledger, identity, class).await;
    let txn = json!({"@context": {"ex": EX}, "@graph": [
        {"@id": format!("ex:{doc}"), "ex:editor": {"@id": editor}}
    ]});
    let update = format!("INSERT DATA {{ <{EX}{doc}> <{EX}editor> <{editor}> }}");
    let graph = fluree.graph(id);
    let builder = graph.transact();
    let builder = if sparql {
        builder.sparql_update(&update)
    } else {
        builder.insert(&txn)
    };
    builder
        .policy(ctx)
        .commit()
        .await
        .map(|_| ())
        .map_err(|e| e.to_string())
}

/// A write made as an identity whose namespace the ledger has never seen,
/// which registers that namespace itself.
#[tokio::test]
async fn identity_binding_write_registers_identity_namespace() {
    assert_index_defaults();
    let mut wrong = Vec::new();
    for sparql in [false, true] {
        let surface = if sparql { "SPARQL" } else { "JSON-LD" };
        let fluree = FlureeBuilder::memory().build_memory();
        let id = "policy/identity-binding-new-namespace:main";
        let ledger0 = genesis_ledger(&fluree, id).await;
        fluree.insert(ledger0, &seed()).await.expect("seed");
        // Both writes would register the DID's namespace; only the first is
        // made as the DID.
        let as_did = set_editor(&fluree, id, DID, "NotDidEdit", "doc1", DID, sparql).await;
        if as_did.is_ok() {
            wrong.push(format!(
                "{surface}: the not-DID condition let the DID write"
            ));
        }
        let as_carol = set_editor(&fluree, id, CAROL, "NotDidEdit", "doc1", DID, sparql).await;
        if let Err(e) = as_carol {
            wrong.push(format!("{surface}: carol could not write: {e}"));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// The query-result cache keys each named identity separately and every
/// anonymous request as one.
#[tokio::test]
async fn identity_binding_result_cache_key() {
    assert_index_defaults();
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger0 = genesis_ledger(&fluree, "policy/identity-binding-cache-key:main").await;
    let policies = json!({"@context": {"ex": EX, "f": F}, "@graph": [{
        "@id": "ex:docsVisible", "@type": ["f:AccessPolicy", "ex:DocsVisible"],
        "f:onClass": {"@id": "ex:Doc"}, "f:action": {"@id": "f:view"}, "f:allow": true
    }, {"@id": "ex:doc1", "@type": "ex:Doc"}]});
    let ledger = fluree
        .insert(ledger0, &policies)
        .await
        .expect("seed")
        .ledger;

    let anon = cache_key(&ledger, None).await;
    let bob = cache_key(&ledger, Some(BOB)).await;
    assert_eq!(
        anon,
        cache_key(&ledger, None).await,
        "anonymous requests share a key"
    );
    assert_eq!(
        bob,
        cache_key(&ledger, Some(BOB)).await,
        "one identity, one key"
    );
    assert_ne!(bob, cache_key(&ledger, Some(CAROL)).await, "bob and carol");
    assert_ne!(bob, anon, "bob and anonymous");
}

async fn cache_key(ledger: &LedgerState, identity: Option<&str>) -> u64 {
    use std::hash::Hasher;
    let opts = GovernanceOptions {
        identity: identity.map(str::to_string),
        policy_class: Some(vec![format!("{EX}DocsVisible")]),
        default_allow: Some(false),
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
    .expect("policy context");
    let mut h = std::collections::hash_map::DefaultHasher::new();
    assert!(ctx.hash_view_policy(&mut h), "cacheable");
    h.finish()
}
