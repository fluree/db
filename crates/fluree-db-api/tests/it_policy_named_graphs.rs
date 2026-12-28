//! Policy + named graphs integration tests
//!
//! Ensures that view-policy enforcement applies correctly when querying a named graph
//! (graph selection via fragment and structured `from` forms).

#![cfg(feature = "native")]

use fluree_db_api::{FlureeBuilder, LedgerManagerConfig};
use serde_json::json;

use crate::support;
use crate::support::{assert_index_defaults, start_background_indexer_local};

#[tokio::test]
async fn policy_applies_to_named_graph_queries() {
    assert_index_defaults();
    let fluree = FlureeBuilder::memory()
        .with_ledger_cache_config(LedgerManagerConfig::default())
        .build_memory();
    let ledger_id = "policy/named-graphs:main";

    let (local, handle) = start_background_indexer_local(
        fluree.backend().clone(),
        fluree
            .nameservice_mode()
            .publisher_arc()
            .expect("test setup requires ReadWrite nameservice mode"),
        fluree_db_indexer::IndexerConfig::small(),
    );

    local
        .run_until(async move {
            // Seed a named graph via TriG
            let ledger0 = support::genesis_ledger(&fluree, ledger_id).await;
            let trig = r#"
                @prefix ex: <http://example.org/ns/> .
                @prefix schema: <http://schema.org/> .

                GRAPH <http://example.org/graphs/private> {
                    ex:alice schema:ssn "111-11-1111" .
                }

                GRAPH <http://example.org/graphs/public> {
                    ex:alice schema:name "Alice" .
                }
            "#;

            let out1 = fluree
                .stage_owned(ledger0)
                .upsert_turtle(trig)
                .execute()
                .await
                .expect("seed trig");

            let completion = handle.trigger(&fluree_db_api::LedgerId::parse(ledger_id).unwrap(), out1.receipt.t).await;
            match completion.wait().await {
                fluree_db_api::IndexOutcome::Completed { .. } => {}
                other => panic!("indexing failed: {other:?}"),
            }

            let ledger = fluree.ledger(ledger_id).await.expect("load ledger");

            // Policy: deny schema:ssn but allow everything else.
            //
            // We include an explicit allow-all policy so this test
            // doesn't depend on subtle default-allow behavior when policies are present.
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

            // Sanity: each named graph should be queryable without policy.
            let q_private_ssn_no_policy = json!({
                "@context": {"ex": "http://example.org/ns/", "schema":"http://schema.org/"},
                "from": {"@id": ledger_id, "graph": "http://example.org/graphs/private"},
                "select": "?ssn",
                "where": {"@id":"ex:alice", "schema:ssn":"?ssn"}
            });
            let out_private = fluree
                .query_connection(&q_private_ssn_no_policy)
                .await
                .expect("query private ssn (no policy)");
            let jsonld_private = out_private.to_jsonld(&ledger.snapshot).expect("to_jsonld private");
            assert_eq!(jsonld_private, json!(["111-11-1111"]));

            let q_public_name_no_policy = json!({
                "@context": {"ex": "http://example.org/ns/", "schema":"http://schema.org/"},
                "from": {"@id": ledger_id, "graph": "http://example.org/graphs/public"},
                "select": "?name",
                "where": {"@id":"ex:alice", "schema:name":"?name"}
            });
            let out_public = fluree
                .query_connection(&q_public_name_no_policy)
                .await
                .expect("query public name (no policy)");
            let jsonld_public = out_public.to_jsonld(&ledger.snapshot).expect("to_jsonld public");
            assert_eq!(jsonld_public, json!(["Alice"]));

            // 1) Structured from: named graph + denied property
            let q_private_ssn = json!({
                "@context": {"ex": "http://example.org/ns/", "schema":"http://schema.org/", "f":"https://ns.flur.ee/db#"},
                "from": {"@id": ledger_id, "graph": "http://example.org/graphs/private"},
                "opts": {"policy": policy.clone(), "default-allow": true},
                "select": ["?ssn"],
                "where": {"@id":"ex:alice", "schema:ssn":"?ssn"}
            });

            let result = fluree
                .query_connection(&q_private_ssn)
                .await
                .expect("query private ssn");
            let jsonld = result.to_jsonld(&ledger.snapshot).expect("to_jsonld");
            assert_eq!(
                jsonld,
                json!([]),
                "policy should deny schema:ssn within named graph query"
            );

            // 2) Fragment from: public graph, allowed property
            let q_public_name = json!({
                "@context": {"ex": "http://example.org/ns/", "schema":"http://schema.org/", "f":"https://ns.flur.ee/db#"},
                "from": format!("{ledger_id}#http://example.org/graphs/public"),
                "opts": {"policy": policy.clone(), "default-allow": true},
                "select": "?name",
                "where": {"@id":"ex:alice", "schema:name":"?name"}
            });

            let result = fluree
                .query_connection(&q_public_name)
                .await
                .expect("query public name");
            let jsonld = result.to_jsonld(&ledger.snapshot).expect("to_jsonld");
            assert_eq!(jsonld, json!(["Alice"]));

            // 3) Structured from: public graph still returns name with policy (sanity)
            let q_public_name_structured = json!({
                "@context": {"ex": "http://example.org/ns/", "schema":"http://schema.org/", "f":"https://ns.flur.ee/db#"},
                "from": {"@id": ledger_id, "graph": "http://example.org/graphs/public"},
                "opts": {"policy": policy.clone(), "default-allow": true},
                "select": "?name",
                "where": {"@id":"ex:alice", "schema:name":"?name"}
            });

            let result = fluree
                .query_connection(&q_public_name_structured)
                .await
                .expect("query public structured name");
            let jsonld = result.to_jsonld(&ledger.snapshot).expect("to_jsonld");
            assert_eq!(jsonld, json!(["Alice"]));
        })
        .await;
}

const EX: &str = "http://example.org/ns/";
const F: &str = "https://ns.flur.ee/db#";

async fn jsonld_len(fluree: &fluree_db_api::Fluree, q: &serde_json::Value) -> usize {
    let out = fluree
        .query_from()
        .jsonld(q)
        .execute_formatted()
        .await
        .unwrap_or_else(|e| panic!("JSON-LD {q}: {e}"));
    out.as_array().expect("jsonld rows").len()
}

async fn sparql_len(fluree: &fluree_db_api::Fluree, q: &str) -> usize {
    let out = fluree
        .query_from()
        .sparql(q)
        .execute_formatted()
        .await
        .unwrap_or_else(|e| panic!("SPARQL {q}: {e}"));
    out["results"]["bindings"]
        .as_array()
        .expect("sparql bindings")
        .len()
}

/// Rows read under one policy class (`None` reads unrestricted), as
/// `[commits JSON-LD, commits SPARQL, titled JSON-LD, titled SPARQL]`:
/// every commit's `f:t` and `f:time` in `#txn-meta`, and every subject with
/// an `ex:title` in the default graph.
async fn commit_and_title_counts(
    fluree: &fluree_db_api::Fluree,
    ledger_id: &str,
    class: Option<&str>,
) -> [usize; 4] {
    let meta = format!("{ledger_id}#txn-meta");
    let mut commits = json!({
        "@context": {"f": F},
        "from": meta,
        "select": ["?c", "?t", "?time"],
        "where": {"@id": "?c", "f:t": "?t", "f:time": "?time"}
    });
    let mut titled = json!({
        "@context": {"ex": EX},
        "from": ledger_id,
        "select": ["?s"],
        "where": {"@id": "?s", "ex:title": "?title"}
    });
    let mut pragma = String::new();
    if let Some(class) = class {
        let opts = json!({"policy-class": [class], "default-allow": false});
        commits["opts"] = opts.clone();
        titled["opts"] = opts;
        pragma = format!("# PRAGMA policy-class: <{class}>\n# PRAGMA default-allow: false\n");
    }
    let commits_sparql = format!(
        "{pragma}PREFIX f: <{F}>\n\
         SELECT ?c ?t ?time FROM <{meta}> WHERE {{ ?c f:t ?t ; f:time ?time }}"
    );
    let titled_sparql = format!(
        "{pragma}PREFIX ex: <{EX}>\n\
         SELECT ?s FROM <{ledger_id}> WHERE {{ ?s ex:title ?title }}"
    );
    [
        jsonld_len(fluree, &commits).await,
        sparql_len(fluree, &commits_sparql).await,
        jsonld_len(fluree, &titled).await,
        sparql_len(fluree, &titled_sparql).await,
    ]
}

/// `#txn-meta` commit subjects carry no class, so a class grant never reaches
/// them. Pins what `docs/security/policy-in-queries.md` says, on JSON-LD and
/// SPARQL, over nine commits and eight titled subjects (seven `ex:Doc`s and
/// one `ex:Secret`), each set with `default-allow: false`:
/// a class grant alone reads no commits; adding the page's commit-chain
/// grant, stored exactly as the page gives it, reads all nine and leaves the
/// default graph at the class grant's seven; an untargeted view allow reads
/// all nine and opens the default graph to all eight.
#[tokio::test]
async fn txn_meta_under_class_grants() {
    assert_index_defaults();
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "policy/txn-meta-class-grants:main";
    fluree.create_ledger(ledger_id).await.expect("create");

    let ctx = json!({"ex": EX, "f": F});
    // ex:CorpPolicy: the class grant plus the documented commit-chain grant.
    // ex:ClassOnly: the class grant alone.
    // ex:OpenPolicy: the class grant plus an untargeted view allow.
    let commit_chain = support::doc_json_after(
        include_str!("../../../docs/security/policy-in-queries.md"),
        "### Commit metadata (`#txn-meta`)",
    );
    assert_eq!(
        commit_chain["@type"],
        json!(["f:AccessPolicy", "ex:CorpPolicy"])
    );

    let mut txns = vec![json!({"@context": ctx, "@graph": [
        {"@id": "ex:doc1", "@type": "ex:Doc", "ex:title": "Doc 1"},
        {"@id": "ex:secret1", "@type": "ex:Secret", "ex:title": "Secret"}
    ]})];
    for n in 2..=6 {
        txns.push(json!({
            "@context": ctx,
            "@id": format!("ex:doc{n}"),
            "@type": "ex:Doc",
            "ex:title": format!("Doc {n}")
        }));
    }
    txns.push(json!({"@context": ctx, "@id": "ex:doc1", "ex:note": "edited"}));
    txns.push(json!({"@context": ctx, "@graph": [
        {
            "@id": "ex:docReader",
            "@type": ["f:AccessPolicy", "ex:CorpPolicy", "ex:ClassOnly", "ex:OpenPolicy"],
            "f:onClass": {"@id": "ex:Doc"},
            "f:action": {"@id": "f:view"},
            "f:allow": true
        },
        {
            "@id": "ex:openReader",
            "@type": ["f:AccessPolicy", "ex:OpenPolicy"],
            "f:action": {"@id": "f:view"},
            "f:allow": true
        },
        commit_chain
    ]}));
    txns.push(json!({"@context": ctx, "@id": "ex:doc7", "@type": "ex:Doc", "ex:title": "Doc 7"}));
    assert_eq!(txns.len(), 9);
    let graph = fluree.graph(ledger_id);
    for txn in &txns {
        graph.transact().insert(txn).commit().await.expect("commit");
    }

    let class = |local: &str| format!("{EX}{local}");
    assert_eq!(
        commit_and_title_counts(&fluree, ledger_id, None).await,
        [9, 9, 8, 8],
        "unrestricted"
    );
    assert_eq!(
        commit_and_title_counts(&fluree, ledger_id, Some(&class("ClassOnly"))).await,
        [0, 0, 7, 7],
        "a class grant alone reaches no commit subject"
    );
    assert_eq!(
        commit_and_title_counts(&fluree, ledger_id, Some(&class("CorpPolicy"))).await,
        [9, 9, 7, 7],
        "the commit-chain grant reads every commit and nothing more"
    );
    assert_eq!(
        commit_and_title_counts(&fluree, ledger_id, Some(&class("OpenPolicy"))).await,
        [9, 9, 8, 8],
        "an untargeted allow opens the default graph too"
    );
}
