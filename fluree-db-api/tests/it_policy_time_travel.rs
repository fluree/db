//! Policy + time travel integration tests
//!
//! Ensures view policy enforcement works when `from` includes a `t` time spec
//! (time-travel path in query-connection).

use crate::support::{assert_index_defaults, genesis_ledger};
use fluree_db_api::FlureeBuilder;
use serde_json::{json, Value as JsonValue};

#[tokio::test]
async fn policy_applies_to_time_travel_queries() {
    assert_index_defaults();
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "policy/time-travel:main";

    // t=1
    let ledger0 = genesis_ledger(&fluree, ledger_id).await;
    let tx1 = json!({
        "@context": {"ex":"http://example.org/ns/","schema":"http://schema.org/"},
        "@graph": [{
            "@id": "ex:alice",
            "@type": "ex:User",
            "schema:name": "Alice",
            "schema:ssn": "111-11-1111"
        }]
    });
    let _ = fluree.insert(ledger0, &tx1).await.expect("tx1");

    // t=2 (any second commit so time-travel path is exercised)
    let ledger1 = fluree.ledger(ledger_id).await.expect("ledger at t=1");
    let tx2 = json!({
        "@context": {"ex":"http://example.org/ns/","schema":"http://schema.org/"},
        "@graph": [{
            "@id": "ex:bob",
            "@type": "ex:User",
            "schema:name": "Bob",
            "schema:ssn": "222-22-2222"
        }]
    });
    let _ = fluree.insert(ledger1, &tx2).await.expect("tx2");

    // Baseline (no policy): time-travel at t=1 should see Alice's SSN.
    let q_ssn_t1 = json!({
        "@context": {"ex":"http://example.org/ns/","schema":"http://schema.org/"},
        "from": {"@id": ledger_id, "t": 1},
        "select": "?ssn",
        "where": {"@id":"ex:alice", "schema:ssn":"?ssn"}
    });
    let out = fluree
        .query_connection(&q_ssn_t1)
        .await
        .expect("query ssn t=1 baseline");
    let ledger = fluree.ledger(ledger_id).await.expect("ledger");
    let jsonld = out.to_jsonld(&ledger.snapshot).expect("to_jsonld baseline");
    assert_eq!(jsonld, json!(["111-11-1111"]));

    // Policy: deny schema:ssn but allow everything else.
    let policy = json!([
        {
            "@id": "ex:denySsnPolicy",
            "@type": "f:AccessPolicy",
            "f:action": "f:view",
            "f:onProperty": [{"@id": "http://schema.org/ssn"}],
            "f:allow": false
        },
        {
            "@id": "ex:allowAllPolicy",
            "@type": "f:AccessPolicy",
            "f:action": "f:view",
            "f:allow": true
        }
    ]);

    // With policy: requiring ssn should yield 0 rows at t=1.
    let q_ssn_t1_policy = json!({
        "@context": {"ex":"http://example.org/ns/","schema":"http://schema.org/","f":"https://ns.flur.ee/db#"},
        "from": {"@id": ledger_id, "t": 1},
        "opts": {"policy": policy.clone(), "default-allow": true},
        "select": ["?ssn"],
        "where": {"@id":"ex:alice", "schema:ssn":"?ssn"}
    });
    let out = fluree
        .query_connection(&q_ssn_t1_policy)
        .await
        .expect("query ssn t=1 policy");
    let jsonld = out.to_jsonld(&ledger.snapshot).expect("to_jsonld policy");
    assert_eq!(jsonld, json!([]));

    // With policy: non-ssn fields still visible at t=1.
    let q_name_t1_policy = json!({
        "@context": {"ex":"http://example.org/ns/","schema":"http://schema.org/","f":"https://ns.flur.ee/db#"},
        "from": {"@id": ledger_id, "t": 1},
        "opts": {"policy": policy.clone(), "default-allow": true},
        "select": "?name",
        "where": {"@id":"ex:alice", "schema:name":"?name"}
    });
    let out = fluree
        .query_connection(&q_name_t1_policy)
        .await
        .expect("query name t=1 policy");
    let jsonld = out
        .to_jsonld(&ledger.snapshot)
        .expect("to_jsonld name policy");
    assert_eq!(jsonld, json!(["Alice"]));
}

const EX: &str = "http://example.org/ns/";
/// A namespace the ledger first sees in the policy commit (t=2).
const AUTHZ_READER: &str = "http://example.com/authz/Reader";
/// A namespace the ledger never sees.
const NEVER_SEEN: &str = "http://example.net/never-seen/Reader";
/// A class under a namespace the ledger has at every t, which no policy has.
const NO_MEMBERS: &str = "http://example.org/ns/NoSuchPolicy";

/// Doc count for a JSON-LD read at `from` under one policy class.
async fn jsonld_doc_count(
    fluree: &fluree_db_api::Fluree,
    from: &str,
    class: &str,
    default_allow: bool,
) -> Result<usize, fluree_db_api::ApiError> {
    let q = json!({
        "@context": {"ex": EX},
        "from": from,
        "opts": {"policy-class": [class], "default-allow": default_allow},
        "select": ["?d"],
        "where": {"@id": "?d", "@type": "ex:Doc"}
    });
    let out = fluree.query_from().jsonld(&q).execute_formatted().await?;
    Ok(out.as_array().expect("jsonld rows").len())
}

/// Doc count for the same read in SPARQL, the class given by pragma.
async fn sparql_doc_count(
    fluree: &fluree_db_api::Fluree,
    from: &str,
    class: &str,
    default_allow: bool,
) -> Result<usize, fluree_db_api::ApiError> {
    let q = format!(
        "# PRAGMA policy-class: <{class}>\n\
         # PRAGMA default-allow: {default_allow}\n\
         PREFIX ex: <{EX}>\n\
         SELECT ?d FROM <{from}> WHERE {{ ?d a ex:Doc }}"
    );
    let out = fluree.query_from().sparql(&q).execute_formatted().await?;
    Ok(out["results"]["bindings"]
        .as_array()
        .expect("sparql bindings")
        .len())
}

/// A request policy class whose namespace the ledger has no record of at the
/// read's `t` is refused (400): no policy can have it, so it must not leave
/// the read to `default-allow`. That covers a pinned read from before the
/// class's namespace was first written and a class whose namespace the
/// ledger never saw. A class under a known namespace that no policy has still
/// selects none. None of them may surface as an internal error.
#[tokio::test]
async fn policy_class_in_unseen_namespace_is_refused() {
    assert_index_defaults();
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "policy/time-travel-unseen-class:main";

    // t=1: one document. Nothing uses the authz namespace yet.
    let ledger0 = genesis_ledger(&fluree, ledger_id).await;
    let tx1 = json!({
        "@context": {"ex": EX},
        "@graph": [{"@id": "ex:doc1", "@type": "ex:Doc"}]
    });
    fluree.insert(ledger0, &tx1).await.expect("tx1");

    // t=2: a view grant on ex:Doc, typed with a class in a new namespace.
    let ledger1 = fluree.ledger(ledger_id).await.expect("ledger at t=1");
    let tx2 = json!({
        "@context": {"ex": EX, "f": "https://ns.flur.ee/db#"},
        "@graph": [{
            "@id": "ex:docReader",
            "@type": ["f:AccessPolicy", AUTHZ_READER],
            "f:onClass": {"@id": "ex:Doc"},
            "f:action": {"@id": "f:view"},
            "f:allow": true
        }]
    });
    fluree.insert(ledger1, &tx2).await.expect("tx2");

    // t=3: a second document.
    let ledger2 = fluree.ledger(ledger_id).await.expect("ledger at t=2");
    let tx3 = json!({
        "@context": {"ex": EX},
        "@graph": [{"@id": "ex:doc2", "@type": "ex:Doc"}]
    });
    fluree.insert(ledger2, &tx3).await.expect("tx3");

    let at_t1 = format!("{ledger_id}@t:1");
    // (from, class, default-allow, expected doc count or refusal status)
    let cases: [(&str, &str, bool, Result<usize, u16>); 12] = [
        // Before the class's namespace exists: refused.
        (&at_t1, AUTHZ_READER, false, Err(400)),
        (&at_t1, AUTHZ_READER, true, Err(400)),
        // A class under a known namespace that no policy has: the default decides.
        (&at_t1, NO_MEMBERS, false, Ok(0)),
        (&at_t1, NO_MEMBERS, true, Ok(1)),
        // A namespace the ledger never saw, pinned and at head: refused.
        (&at_t1, NEVER_SEEN, false, Err(400)),
        (&at_t1, NEVER_SEEN, true, Err(400)),
        (ledger_id, NEVER_SEEN, false, Err(400)),
        (ledger_id, NEVER_SEEN, true, Err(400)),
        // Once the class has a member, its grant applies.
        (ledger_id, AUTHZ_READER, false, Ok(2)),
        (ledger_id, AUTHZ_READER, true, Ok(2)),
        (ledger_id, NO_MEMBERS, false, Ok(0)),
        (ledger_id, NO_MEMBERS, true, Ok(2)),
    ];
    // Collect every mismatch on both surfaces before failing.
    let mut mismatches = Vec::new();
    for (from, class, default_allow, expected) in cases {
        let jsonld = jsonld_doc_count(&fluree, from, class, default_allow).await;
        let sparql = sparql_doc_count(&fluree, from, class, default_allow).await;
        for (surface, got) in [("JSON-LD", jsonld), ("SPARQL", sparql)] {
            let got = got.map_err(|e| e.status_code());
            if got != expected {
                mismatches.push(format!(
                    "{surface} from {from} policy-class {class} default-allow \
                     {default_allow}: expected {expected:?}, got {got:?}"
                ));
            }
        }
    }
    assert!(mismatches.is_empty(), "{}", mismatches.join("\n"));
}

/// A blank policy class names no class at all. That is the caller's error
/// (400), not an empty selection and not an internal error.
#[tokio::test]
async fn blank_policy_class_is_a_bad_request() {
    assert_index_defaults();
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "policy/blank-class:main";
    let ledger0 = genesis_ledger(&fluree, ledger_id).await;
    let tx1 = json!({
        "@context": {"ex": EX},
        "@graph": [{"@id": "ex:doc1", "@type": "ex:Doc"}]
    });
    fluree.insert(ledger0, &tx1).await.expect("tx1");

    for class in ["", "   "] {
        for default_allow in [false, true] {
            let err = jsonld_doc_count(&fluree, ledger_id, class, default_allow)
                .await
                .expect_err("a blank policy class must be refused");
            assert_eq!(
                err.status_code(),
                400,
                "policy-class {class:?} default-allow {default_allow}: {err}"
            );
        }
    }
}

/// A policy class with no namespace at all (a bare name, stored under the
/// empty prefix) selects the policies typed with it, as the write path
/// stored them.
#[tokio::test]
async fn bare_name_policy_class_selects_its_policies() {
    assert_index_defaults();
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "policy/bare-name-class:main";
    let ledger0 = genesis_ledger(&fluree, ledger_id).await;
    let tx1 = json!({
        "@context": {"ex": EX, "f": "https://ns.flur.ee/db#"},
        "@graph": [
            {"@id": "ex:doc1", "@type": "ex:Doc"},
            {"@id": "ex:secret1", "@type": "ex:Secret"},
            {
                "@id": "ex:docReader",
                "@type": ["f:AccessPolicy", "BareReader"],
                "f:onClass": {"@id": "ex:Doc"},
                "f:action": {"@id": "f:view"},
                "f:allow": true
            }
        ]
    });
    fluree.insert(ledger0, &tx1).await.expect("tx1");

    let q = |class: &str| {
        json!({
            "@context": {"ex": EX},
            "from": ledger_id,
            "opts": {"policy-class": [class], "default-allow": false},
            "select": ["?d"],
            "where": {"@id": "?d", "@type": "?type"}
        })
    };
    let rows = |q: JsonValue| {
        let fluree = &fluree;
        async move {
            fluree
                .query_from()
                .jsonld(&q)
                .execute_formatted()
                .await
                .map(|v| v.as_array().map(Vec::len))
                .map_err(|e| e.to_string())
        }
    };
    // The grant shows the document and nothing else; skipping the class
    // instead would leave no policies, and default-deny would show nothing.
    assert_eq!(rows(q("BareReader")).await, Ok(Some(1)));
    // A bare name no policy has selects none.
    assert_eq!(rows(q("NoSuchReader")).await, Ok(Some(0)));
}

/// The ledger for the compact-IRI test: two documents, one view grant typed
/// `ex:CorpPolicy`, and an identity assigned that class.
async fn corp_policy_ledger(fluree: &fluree_db_api::Fluree, ledger_id: &str) {
    let ledger0 = genesis_ledger(fluree, ledger_id).await;
    let tx = json!({
        "@context": {"ex": EX, "f": "https://ns.flur.ee/db#"},
        "@graph": [
            {"@id": "ex:doc1", "@type": "ex:Doc"},
            {"@id": "ex:doc2", "@type": "ex:Doc"},
            {
                "@id": "ex:docReader",
                "@type": ["f:AccessPolicy", "ex:CorpPolicy"],
                "f:onClass": {"@id": "ex:Doc"},
                "f:action": {"@id": "f:view"},
                "f:allow": true
            },
            {"@id": "ex:aliceIdentity", "f:policyClass": {"@id": "ex:CorpPolicy"}}
        ]
    });
    fluree.insert(ledger0, &tx).await.expect("seed");
}

/// Doc count for a JSON-LD read with `opts` as given and `ex` in `@context`.
async fn jsonld_count_with_opts(
    fluree: &fluree_db_api::Fluree,
    ledger_id: &str,
    opts: JsonValue,
) -> Result<usize, u16> {
    let q = json!({
        "@context": {"ex": EX},
        "from": ledger_id,
        "opts": opts,
        "select": ["?d"],
        "where": {"@id": "?d", "@type": "ex:Doc"}
    });
    fluree
        .query_from()
        .jsonld(&q)
        .execute_formatted()
        .await
        .map(|out| out.as_array().expect("jsonld rows").len())
        .map_err(|e| e.status_code())
}

/// A policy class written as a compact IRI is resolved or refused, never read
/// as a class with no policies. JSON-LD `opts` take IRIs as written, so one
/// there is refused even when the request's `@context` defines its prefix. A
/// SPARQL pragma's prefixed name expands against the query's `PREFIX`
/// declarations, and is refused when nothing declares it.
#[tokio::test]
async fn a_compact_policy_class_is_resolved_or_refused() {
    assert_index_defaults();
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "policy/compact-opts:main";
    corp_policy_ledger(&fluree, ledger_id).await;

    // (case, opts, expected doc count or refusal status)
    let cases = [
        (
            "full policy-class",
            json!({"policy-class": [format!("{EX}CorpPolicy")], "default-allow": false}),
            Ok(2),
        ),
        (
            "compact policy-class, default-allow false",
            json!({"policy-class": ["ex:CorpPolicy"], "default-allow": false}),
            Err(400),
        ),
        (
            "compact policy-class as a string, default-allow true",
            json!({"policy-class": "ex:CorpPolicy", "default-allow": true}),
            Err(400),
        ),
        (
            "full policy-class with surrounding whitespace",
            json!({"policy-class": [format!("  {EX}CorpPolicy  ")], "default-allow": false}),
            Ok(2),
        ),
        (
            "full identity",
            json!({"identity": format!("{EX}aliceIdentity"), "default-allow": false}),
            Ok(2),
        ),
        (
            "undefined prefix, default-allow false",
            json!({"policy-class": ["nope:CorpPolicy"], "default-allow": false}),
            Err(400),
        ),
        (
            "undefined prefix, default-allow true",
            json!({"policy-class": ["nope:CorpPolicy"], "default-allow": true}),
            Err(400),
        ),
    ];
    let mut mismatches = Vec::new();
    for (case, opts, expected) in cases {
        let got = jsonld_count_with_opts(&fluree, ledger_id, opts).await;
        if got != expected {
            mismatches.push(format!(
                "JSON-LD {case}: expected {expected:?}, got {got:?}"
            ));
        }
    }

    // The SPARQL twin: a declared prefix expands; an undeclared one is refused.
    for (pragma, expected) in [
        ("ex:CorpPolicy", Ok(2)),
        (&format!("<{EX}CorpPolicy>") as &str, Ok(2)),
        ("nope:CorpPolicy", Err(400)),
    ] {
        let q = format!(
            "# PRAGMA policy-class: {pragma}\n\
             # PRAGMA default-allow: true\n\
             PREFIX ex: <{EX}>\n\
             SELECT ?d FROM <{ledger_id}> WHERE {{ ?d a ex:Doc }}"
        );
        let got = fluree
            .query_from()
            .sparql(&q)
            .execute_formatted()
            .await
            .map(|out| {
                out["results"]["bindings"]
                    .as_array()
                    .expect("bindings")
                    .len()
            })
            .map_err(|e| e.status_code());
        if got != expected {
            mismatches.push(format!(
                "SPARQL policy-class {pragma}: expected {expected:?}, got {got:?}"
            ));
        }
    }
    assert!(mismatches.is_empty(), "{}", mismatches.join("\n"));
}
