//! Named graph integration tests
//!
//! Tests the full pipeline from TriG/JSON-LD with named graphs → commit → indexing → query.
//!
//! These tests verify that:
//! - Named graphs are parsed correctly from TriG GRAPH blocks
//! - Graph IRIs are encoded in the commit's graph_delta field
//! - Indexed data is queryable via the #<graph-iri> fragment
//!
//! Named graphs use g_id 2+ (0 = default, 1 = txn-meta).

#![cfg(feature = "native")]

use crate::support::{
    self, genesis_ledger, start_background_indexer_local, trigger_index_and_wait,
};
use fluree_db_api::{FlureeBuilder, LedgerManagerConfig};
use fluree_db_transact::Txn;
use serde_json::json;

// =============================================================================
// TriG named graph parsing tests
// =============================================================================

#[tokio::test]
async fn test_trig_named_graph_basic() {
    // Insert TriG with a GRAPH block containing named graph data.
    // Verify that the data is stored in the named graph.
    let fluree = FlureeBuilder::memory()
        .with_ledger_cache_config(LedgerManagerConfig::default())
        .build_memory();
    let ledger_id = "it/named-graph-basic:main";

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
            let ledger = genesis_ledger(&fluree, ledger_id).await;

            // TriG with a named graph block - use upsert_turtle which processes GRAPH blocks
            let trig = r#"
                @prefix ex: <http://example.org/> .
                @prefix schema: <http://schema.org/> .

                # Default graph data
                ex:alice schema:name "Alice" .

                # Named graph data
                GRAPH <http://example.org/graphs/audit> {
                    ex:event1 schema:description "User login" .
                    ex:event1 ex:timestamp "2025-01-01T00:00:00Z" .
                }
            "#;

            let result = fluree
                .stage_owned(ledger)
                .upsert_turtle(trig)
                .execute()
                .await
                .expect("import");
            assert_eq!(result.receipt.t, 1);

            // Trigger indexing and wait
            trigger_index_and_wait(&handle, ledger_id, result.receipt.t).await;

            // Query the default graph - should see Alice
            let query = json!({
                "@context": {"ex": "http://example.org/", "schema": "http://schema.org/"},
                "from": ledger_id,
                "select": "?name",
                "where": {"@id": "ex:alice", "schema:name": "?name"}
            });

            let results = fluree
                .query_connection(&query)
                .await
                .expect("query default");
            let ledger = fluree.ledger(ledger_id).await.expect("load ledger");
            let results = results.to_jsonld(&ledger.snapshot).expect("to_jsonld");
            let arr = results.as_array().expect("array");
            assert!(!arr.is_empty(), "should find Alice in default graph");
            assert_eq!(arr[0], "Alice");

            // Query the named graph via fragment - should see the event
            let named_graph_alias = format!("{ledger_id}#http://example.org/graphs/audit");
            let query = json!({
                "@context": {"ex": "http://example.org/", "schema": "http://schema.org/"},
                "from": &named_graph_alias,
                "select": "?desc",
                "where": {"@id": "ex:event1", "schema:description": "?desc"}
            });

            let results = fluree
                .query_connection(&query)
                .await
                .expect("query named graph");
            let results = results.to_jsonld(&ledger.snapshot).expect("to_jsonld");
            let arr = results.as_array().expect("array");
            assert!(!arr.is_empty(), "should find event in named graph");
            assert_eq!(arr[0], "User login");
        })
        .await;
}

#[tokio::test]
async fn test_trig_compact_named_graph_block() {
    // Issue #1278: the W3C-compliant compact graph block form `<iri> { ... }`
    // (no `GRAPH` keyword) must be accepted and behave identically to the
    // keyword form. Stock RDF tooling (rdflib, Jena, RDF4J) emits this form.
    let fluree = FlureeBuilder::memory()
        .with_ledger_cache_config(LedgerManagerConfig::default())
        .build_memory();
    let ledger_id = "it/trig-compact-graph:main";

    let (local, handle) = start_background_indexer_local(
        fluree.backend().clone(),
        fluree
            .nameservice_mode()
            .as_arc_indexing_nameservice()
            .expect("test fluree has writable nameservice"),
        fluree_db_indexer::IndexerConfig::small(),
    );

    local
        .run_until(async move {
            let ledger = genesis_ledger(&fluree, ledger_id).await;

            // Compact form: graph label `<urn:graph:test>` with NO GRAPH keyword,
            // plus a default-graph triple. This is exactly the payload from the
            // issue's reproducer that rdflib/Jena/RDF4J emit by default.
            let trig = r#"
                @prefix ex: <http://example.org/> .

                ex:alice ex:name "Alice" .

                <urn:graph:test> {
                    ex:event1 ex:description "User login" .
                }
            "#;

            let result = fluree
                .stage_owned(ledger)
                .upsert_turtle(trig)
                .execute()
                .await
                .expect("compact-form TriG should be accepted");
            assert_eq!(result.receipt.t, 1);

            trigger_index_and_wait(&handle, ledger_id, result.receipt.t).await;

            // Default graph triple landed.
            let query = json!({
                "@context": {"ex": "http://example.org/"},
                "from": ledger_id,
                "select": "?name",
                "where": {"@id": "ex:alice", "ex:name": "?name"}
            });
            let results = fluree
                .query_connection(&query)
                .await
                .expect("query default");
            let ledger = fluree.ledger(ledger_id).await.expect("load ledger");
            let results = results.to_jsonld(&ledger.snapshot).expect("to_jsonld");
            let arr = results.as_array().expect("array");
            assert_eq!(arr[0], "Alice", "default-graph triple should be present");

            // Named graph triple landed under the compact label.
            let named_graph_alias = format!("{ledger_id}#urn:graph:test");
            let query = json!({
                "@context": {"ex": "http://example.org/"},
                "from": &named_graph_alias,
                "select": "?desc",
                "where": {"@id": "ex:event1", "ex:description": "?desc"}
            });
            let results = fluree
                .query_connection(&query)
                .await
                .expect("query named graph");
            let results = results.to_jsonld(&ledger.snapshot).expect("to_jsonld");
            let arr = results.as_array().expect("array");
            assert!(
                !arr.is_empty(),
                "compact-form named graph should be queryable"
            );
            assert_eq!(arr[0], "User login");
        })
        .await;
}

/// Helper: run a raw SPARQL UPDATE string through the parse → lower → stage
/// pipeline (the same path the server's `/v1/fluree/update` endpoint uses).
async fn run_sparql_update(
    fluree: &fluree_db_api::Fluree,
    ledger: fluree_db_api::LedgerState,
    sparql: &str,
) -> fluree_db_api::TransactResult {
    run_sparql_update_result(fluree, ledger, sparql)
        .await
        .expect("stage SPARQL UPDATE")
}

/// [`run_sparql_update`], returning a staging error instead of panicking.
async fn run_sparql_update_result(
    fluree: &fluree_db_api::Fluree,
    ledger: fluree_db_api::LedgerState,
    sparql: &str,
) -> fluree_db_api::Result<fluree_db_api::TransactResult> {
    let parsed = fluree_db_sparql::parse_sparql(sparql);
    assert!(
        !parsed.has_errors(),
        "SPARQL parse errors: {:?}",
        parsed.diagnostics
    );
    let ast = parsed.ast.expect("SPARQL AST");
    let mut ns = fluree_db_transact::NamespaceRegistry::from_db(&ledger.snapshot);
    let txn = fluree_db_transact::lower_sparql_update_ast(
        &ast,
        &mut ns,
        fluree_db_transact::TxnOpts::default(),
    )
    .expect("lower SPARQL UPDATE to Txn IR");
    fluree.stage_owned(ledger).txn(txn).execute().await
}

#[tokio::test]
async fn test_sparql_insert_data_named_graph() {
    // Issue #1288: INSERT DATA { GRAPH <g> { ... } } must land triples in the
    // named graph (RDF4J's SPARQLConnection.add(stmts, ctx) emits this).
    let fluree = FlureeBuilder::memory()
        .with_ledger_cache_config(LedgerManagerConfig::default())
        .build_memory();
    let ledger_id = "it/sparql-insert-data-graph:main";

    let (local, handle) = start_background_indexer_local(
        fluree.backend().clone(),
        fluree
            .nameservice_mode()
            .as_arc_indexing_nameservice()
            .expect("test fluree has writable nameservice"),
        fluree_db_indexer::IndexerConfig::small(),
    );

    local
        .run_until(async move {
            let ledger = genesis_ledger(&fluree, ledger_id).await;

            let sparql = r#"
                INSERT DATA {
                    <https://example.org/s/0> <https://example.org/p> "default" .
                    GRAPH <https://example.org/g/1> {
                        <https://example.org/s/1> <https://example.org/p> "v" .
                    }
                }
            "#;
            let result = run_sparql_update(&fluree, ledger, sparql).await;
            assert_eq!(result.receipt.t, 1);

            trigger_index_and_wait(&handle, ledger_id, result.receipt.t).await;

            let ledger = fluree.ledger(ledger_id).await.expect("load ledger");

            // Default-graph triple present.
            let q_default = json!({
                "from": ledger_id,
                "select": "?o",
                "where": {"@id": "https://example.org/s/0", "https://example.org/p": "?o"}
            });
            let results = fluree
                .query_connection(&q_default)
                .await
                .expect("query default");
            let arr = results.to_jsonld(&ledger.snapshot).expect("jsonld");
            let arr = arr.as_array().expect("array");
            assert_eq!(arr[0], "default", "default-graph triple should be present");

            // Named-graph triple queryable via the #<iri> fragment.
            let named_alias = format!("{ledger_id}#https://example.org/g/1");
            let q_named = json!({
                "from": &named_alias,
                "select": "?o",
                "where": {"@id": "https://example.org/s/1", "https://example.org/p": "?o"}
            });
            let results = fluree
                .query_connection(&q_named)
                .await
                .expect("query named graph should resolve");
            let arr = results.to_jsonld(&ledger.snapshot).expect("jsonld");
            let arr = arr.as_array().expect("array");
            assert!(!arr.is_empty(), "named-graph triple should be queryable");
            assert_eq!(arr[0], "v");
        })
        .await;
}

#[tokio::test]
async fn test_sparql_delete_data_named_graph() {
    // Issue #1288 (symmetric): DELETE DATA { GRAPH <g> { ... } } retracts a
    // triple from the named graph and leaves default-graph data untouched.
    let fluree = FlureeBuilder::memory()
        .with_ledger_cache_config(LedgerManagerConfig::default())
        .build_memory();
    let ledger_id = "it/sparql-delete-data-graph:main";

    let (local, handle) = start_background_indexer_local(
        fluree.backend().clone(),
        fluree
            .nameservice_mode()
            .as_arc_indexing_nameservice()
            .expect("test fluree has writable nameservice"),
        fluree_db_indexer::IndexerConfig::small(),
    );

    local
        .run_until(async move {
            let ledger = genesis_ledger(&fluree, ledger_id).await;

            // Default-graph triple + a named-graph triple (distinct subjects).
            let insert = r#"
                INSERT DATA {
                    <https://example.org/s/0> <https://example.org/p> "keep" .
                    GRAPH <https://example.org/g/1> {
                        <https://example.org/s/1> <https://example.org/p> "v" .
                    }
                }
            "#;
            let r1 = run_sparql_update(&fluree, ledger, insert).await;
            trigger_index_and_wait(&handle, ledger_id, r1.receipt.t).await;

            // Delete the named-graph triple.
            let ledger = fluree.ledger(ledger_id).await.expect("reload ledger");
            let delete = r#"
                DELETE DATA {
                    GRAPH <https://example.org/g/1> {
                        <https://example.org/s/1> <https://example.org/p> "v" .
                    }
                }
            "#;
            let r2 = run_sparql_update(&fluree, ledger, delete).await;
            assert!(r2.receipt.t > r1.receipt.t, "delete should bump t");
            trigger_index_and_wait(&handle, ledger_id, r2.receipt.t).await;

            let ledger = fluree.ledger(ledger_id).await.expect("reload ledger");

            // Named graph no longer has the triple.
            let named_alias = format!("{ledger_id}#https://example.org/g/1");
            let q_named = json!({
                "from": &named_alias,
                "select": "?o",
                "where": {"@id": "https://example.org/s/1", "https://example.org/p": "?o"}
            });
            let results = fluree
                .query_connection(&q_named)
                .await
                .expect("query named graph");
            let arr = results.to_jsonld(&ledger.snapshot).expect("jsonld");
            let arr = arr.as_array().expect("array");
            assert!(
                arr.is_empty(),
                "named-graph triple should be deleted, got {arr:?}"
            );

            // Default-graph data is untouched.
            let q_default = json!({
                "from": ledger_id,
                "select": "?o",
                "where": {"@id": "https://example.org/s/0", "https://example.org/p": "?o"}
            });
            let results = fluree
                .query_connection(&q_default)
                .await
                .expect("query default");
            let arr = results.to_jsonld(&ledger.snapshot).expect("jsonld");
            let arr = arr.as_array().expect("array");
            assert_eq!(arr[0], "keep", "default-graph triple should survive");
        })
        .await;
}

#[tokio::test]
async fn test_sparql_delete_where_named_graph_block() {
    // W3C dawg-delete-where-02/04/06 shape: DELETE WHERE { GRAPH <g> { ... } }
    // matches inside the named graph and retracts only there. Routed through
    // the same Modify-with-GRAPH lowering as DELETE/INSERT ... WHERE.
    let fluree = FlureeBuilder::memory()
        .with_ledger_cache_config(LedgerManagerConfig::default())
        .build_memory();
    let ledger_id = "it/sparql-delete-where-graph:main";

    let (local, handle) = start_background_indexer_local(
        fluree.backend().clone(),
        fluree
            .nameservice_mode()
            .as_arc_indexing_nameservice()
            .expect("test fluree has writable nameservice"),
        fluree_db_indexer::IndexerConfig::small(),
    );

    local
        .run_until(async move {
            let ledger = genesis_ledger(&fluree, ledger_id).await;

            // Same subject/predicate in the default graph, g1 (two values),
            // and g2 — only g1's matches may be deleted.
            let insert = r#"
                INSERT DATA {
                    <https://example.org/a> <https://example.org/knows> "default" .
                    GRAPH <https://example.org/g/1> {
                        <https://example.org/a> <https://example.org/knows> "b" .
                        <https://example.org/a> <https://example.org/knows> "c" .
                        <https://example.org/a> <https://example.org/name> "Alice" .
                    }
                    GRAPH <https://example.org/g/2> {
                        <https://example.org/a> <https://example.org/knows> "d" .
                    }
                }
            "#;
            let r1 = run_sparql_update(&fluree, ledger, insert).await;
            trigger_index_and_wait(&handle, ledger_id, r1.receipt.t).await;

            let ledger = fluree.ledger(ledger_id).await.expect("reload ledger");
            let delete = r"
                DELETE WHERE {
                    GRAPH <https://example.org/g/1> {
                        <https://example.org/a> <https://example.org/knows> ?b
                    }
                }
            ";
            let r2 = run_sparql_update(&fluree, ledger, delete).await;
            assert!(r2.receipt.t > r1.receipt.t, "delete should bump t");
            trigger_index_and_wait(&handle, ledger_id, r2.receipt.t).await;

            let ledger = fluree.ledger(ledger_id).await.expect("reload ledger");

            let values = |from: &str, pred: &str| {
                let q = json!({
                    "from": from,
                    "select": "?o",
                    "where": {"@id": "https://example.org/a", pred: "?o"}
                });
                let fluree = &fluree;
                let ledger = &ledger;
                async move {
                    let results = fluree.query_connection(&q).await.expect("query");
                    let arr = results.to_jsonld(&ledger.snapshot).expect("jsonld");
                    arr.as_array().expect("array").clone()
                }
            };

            // g1: both `knows` triples retracted, unrelated predicate kept.
            let g1 = format!("{ledger_id}#https://example.org/g/1");
            let knows_g1 = values(&g1, "https://example.org/knows").await;
            assert!(
                knows_g1.is_empty(),
                "g1 `knows` triples should be deleted, got {knows_g1:?}"
            );
            let name_g1 = values(&g1, "https://example.org/name").await;
            assert_eq!(name_g1, vec!["Alice"], "non-matching g1 triple survives");

            // g2 and the default graph are untouched.
            let g2 = format!("{ledger_id}#https://example.org/g/2");
            let knows_g2 = values(&g2, "https://example.org/knows").await;
            assert_eq!(knows_g2, vec!["d"], "g2 must not be affected");
            let knows_default = values(ledger_id, "https://example.org/knows").await;
            assert_eq!(
                knows_default,
                vec!["default"],
                "default graph must not be affected"
            );
        })
        .await;
}

/// Like [`run_sparql_update`], but returns the staging error instead of
/// panicking on it.
async fn try_sparql_update(
    fluree: &fluree_db_api::Fluree,
    ledger: fluree_db_api::LedgerState,
    sparql: &str,
) -> fluree_db_api::Result<fluree_db_api::TransactResult> {
    let parsed = fluree_db_sparql::parse_sparql(sparql);
    assert!(
        !parsed.has_errors(),
        "SPARQL parse errors: {:?}",
        parsed.diagnostics
    );
    let ast = parsed.ast.expect("SPARQL AST");
    let mut ns = fluree_db_transact::NamespaceRegistry::from_db(&ledger.snapshot);
    let txn = fluree_db_transact::lower_sparql_update_ast(
        &ast,
        &mut ns,
        fluree_db_transact::TxnOpts::default(),
    )
    .expect("lower SPARQL UPDATE to Txn IR");
    fluree.stage_owned(ledger).txn(txn).execute().await
}

/// Objects of `<s> <p> ?o` in one graph (`from` = ledger id, or
/// `<ledger_id>#<graph-iri>` for a named graph), sorted.
async fn graph_values(fluree: &fluree_db_api::Fluree, from: &str, s: &str, p: &str) -> Vec<String> {
    let q = json!({
        "from": from,
        "select": "?o",
        "where": {"@id": s, p: "?o"}
    });
    let ledger_id = from.split('#').next().expect("ledger id");
    let ledger = fluree.ledger(ledger_id).await.expect("load ledger");
    let results = fluree.query_connection(&q).await.expect("query");
    let arr = results.to_jsonld(&ledger.snapshot).expect("jsonld");
    let mut out: Vec<String> = arr
        .as_array()
        .expect("array")
        .iter()
        .map(|v| v.as_str().expect("string value").to_string())
        .collect();
    out.sort();
    out
}

/// User graph IRIs in the ledger's registry, sorted.
async fn user_graph_iris(fluree: &fluree_db_api::Fluree, ledger_id: &str) -> Vec<String> {
    let ledger = fluree.ledger(ledger_id).await.expect("load ledger");
    let mut out: Vec<String> = ledger
        .snapshot
        .graph_registry
        .iter_entries()
        .filter(|(g_id, _)| *g_id >= fluree_db_core::graph_registry::FIRST_USER_GRAPH_ID)
        .map(|(_, iri)| iri.to_string())
        .collect();
    out.sort();
    out
}

/// A `GRAPH ?g` name is an IRI an INSERT template can write as a subject or
/// an object.
#[tokio::test]
async fn test_sparql_update_writes_graph_names_as_terms() {
    let fluree = FlureeBuilder::memory()
        .with_ledger_cache_config(LedgerManagerConfig::default())
        .build_memory();
    let ledger_id = "it/sparql-update-graph-name-terms:main";
    let ledger = genesis_ledger(&fluree, ledger_id).await;
    let ledger = run_sparql_update(
        &fluree,
        ledger,
        r#"INSERT DATA {
            GRAPH <https://example.org/g/1> { <https://example.org/a> <https://example.org/status> "x" . }
            GRAPH <https://example.org/g/2> { <https://example.org/b> <https://example.org/status> "y" . }
        }"#,
    )
    .await
    .ledger;
    run_sparql_update(
        &fluree,
        ledger,
        r"INSERT { ?s <https://example.org/source> ?g . ?g <https://example.org/holds> ?s }
           WHERE { GRAPH ?g { ?s <https://example.org/status> ?o } }",
    )
    .await;
    assert_eq!(
        graph_values(
            &fluree,
            ledger_id,
            "https://example.org/a",
            "https://example.org/source"
        )
        .await,
        vec!["https://example.org/g/1"]
    );
    assert_eq!(
        graph_values(
            &fluree,
            ledger_id,
            "https://example.org/g/2",
            "https://example.org/holds"
        )
        .await,
        vec!["https://example.org/b"]
    );
}

#[tokio::test]
async fn test_sparql_update_graph_variable_rewrites_in_place() {
    // #1513: DELETE/INSERT with `GRAPH ?g` templates rewrites each match in
    // the graph it was found in. The default graph holds the same "old"
    // triple and must be untouched: `GRAPH ?g` ranges over named graphs only,
    // and a default-graph row reaching the templates would register a
    // spurious named graph.
    let fluree = FlureeBuilder::memory()
        .with_ledger_cache_config(LedgerManagerConfig::default())
        .build_memory();
    let ledger_id = "it/sparql-update-graph-var:main";

    let (local, handle) = start_background_indexer_local(
        fluree.backend().clone(),
        fluree
            .nameservice_mode()
            .as_arc_indexing_nameservice()
            .expect("test fluree has writable nameservice"),
        fluree_db_indexer::IndexerConfig::small(),
    );

    local
        .run_until(async move {
            let ledger = genesis_ledger(&fluree, ledger_id).await;
            let insert = r#"
                INSERT DATA {
                    <https://example.org/a> <https://example.org/status> "old" .
                    GRAPH <https://example.org/g/1> {
                        <https://example.org/a> <https://example.org/status> "old" .
                    }
                    GRAPH <https://example.org/g/2> {
                        <https://example.org/b> <https://example.org/status> "old" .
                    }
                    GRAPH <https://example.org/g/3> {
                        <https://example.org/c> <https://example.org/status> "keep" .
                    }
                }
            "#;
            let r1 = run_sparql_update(&fluree, ledger, insert).await;
            trigger_index_and_wait(&handle, ledger_id, r1.receipt.t).await;

            let ledger = fluree.ledger(ledger_id).await.expect("reload ledger");
            let update = r#"
                DELETE { GRAPH ?g { ?s <https://example.org/status> "old" } }
                INSERT { GRAPH ?g { ?s <https://example.org/status> "new" } }
                WHERE  { GRAPH ?g { ?s <https://example.org/status> "old" } }
            "#;
            let r2 = run_sparql_update(&fluree, ledger, update).await;
            assert!(r2.receipt.t > r1.receipt.t, "update should commit");

            let status = "https://example.org/status";
            let g = |n: u8| format!("{ledger_id}#https://example.org/g/{n}");
            assert_eq!(
                graph_values(&fluree, &g(1), "https://example.org/a", status).await,
                vec!["new"]
            );
            assert_eq!(
                graph_values(&fluree, &g(2), "https://example.org/b", status).await,
                vec!["new"]
            );
            assert_eq!(
                graph_values(&fluree, &g(3), "https://example.org/c", status).await,
                vec!["keep"]
            );
            assert_eq!(
                graph_values(&fluree, ledger_id, "https://example.org/a", status).await,
                vec!["old"],
                "default graph must not be rewritten"
            );
            assert_eq!(
                user_graph_iris(&fluree, ledger_id).await,
                vec![
                    "https://example.org/g/1",
                    "https://example.org/g/2",
                    "https://example.org/g/3"
                ],
                "no graph may be registered by the update"
            );

            // Same answers once the update is indexed.
            trigger_index_and_wait(&handle, ledger_id, r2.receipt.t).await;
            assert_eq!(
                graph_values(&fluree, &g(1), "https://example.org/a", status).await,
                vec!["new"]
            );
            assert_eq!(
                graph_values(&fluree, &g(2), "https://example.org/b", status).await,
                vec!["new"]
            );
        })
        .await;
}

#[tokio::test]
async fn test_sparql_update_graph_variable_across_more_graphs_than_envelope_cap() {
    // A commit lists only the graphs it registers, not every graph a
    // `GRAPH ?g` update writes; 300 is past the graph-delta cap commits once
    // had (256).
    const GRAPHS: usize = 300;
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "it/sparql-update-graph-var-wide:main";
    let mut ledger = genesis_ledger(&fluree, ledger_id).await;

    // Seed in two commits so neither registers more graphs than the cap.
    for half in [0..GRAPHS / 2, GRAPHS / 2..GRAPHS] {
        let blocks: String = half
            .map(|i| {
                format!(
                    r#"GRAPH <https://example.org/wide/{i}> {{ <https://example.org/s> <https://example.org/status> "old" }}
"#
                )
            })
            .collect();
        run_sparql_update(&fluree, ledger, &format!("INSERT DATA {{ {blocks} }}")).await;
        ledger = fluree.ledger(ledger_id).await.expect("reload ledger");
    }
    assert_eq!(user_graph_iris(&fluree, ledger_id).await.len(), GRAPHS);

    let update = r#"
        DELETE { GRAPH ?g { ?s <https://example.org/status> "old" } }
        INSERT { GRAPH ?g { ?s <https://example.org/status> "new" } }
        WHERE  { GRAPH ?g { ?s <https://example.org/status> "old" } }
    "#;
    try_sparql_update(&fluree, ledger, update)
        .await
        .expect("an update over more existing graphs than the cap must commit");
    let record = fluree
        .nameservice()
        .lookup(ledger_id)
        .await
        .unwrap()
        .expect("ledger record");
    let store = fluree.content_store(&fluree.storage_namespace(ledger_id).await.unwrap());
    let head = fluree_db_core::load_commit_by_id(&store, record.commit_head_id.as_ref().unwrap())
        .await
        .expect("head commit");
    assert!(
        head.graph_delta.is_empty(),
        "the update registers no graph, so its commit lists none"
    );

    for i in [0, GRAPHS - 1] {
        assert_eq!(
            graph_values(
                &fluree,
                &format!("{ledger_id}#https://example.org/wide/{i}"),
                "https://example.org/s",
                "https://example.org/status"
            )
            .await,
            vec!["new"]
        );
    }
}

#[tokio::test]
async fn test_sparql_insert_graph_variable_registers_new_graphs() {
    // `?g` may name a graph the ledger has never seen; the commit must
    // register it so it is queryable afterwards, including after indexing.
    let fluree = FlureeBuilder::memory()
        .with_ledger_cache_config(LedgerManagerConfig::default())
        .build_memory();
    let ledger_id = "it/sparql-insert-graph-var-new:main";

    let (local, handle) = start_background_indexer_local(
        fluree.backend().clone(),
        fluree
            .nameservice_mode()
            .as_arc_indexing_nameservice()
            .expect("test fluree has writable nameservice"),
        fluree_db_indexer::IndexerConfig::small(),
    );

    local
        .run_until(async move {
            let ledger = genesis_ledger(&fluree, ledger_id).await;
            let seed = r#"
                INSERT DATA {
                    <https://example.org/alice> <https://example.org/name> "alice" .
                    <https://example.org/bob> <https://example.org/name> "bob" .
                }
            "#;
            let r1 = run_sparql_update(&fluree, ledger, seed).await;

            let ledger = fluree.ledger(ledger_id).await.expect("reload ledger");
            let update = r#"
                INSERT { GRAPH ?g { ?s <https://example.org/name> ?n } }
                WHERE {
                    ?s <https://example.org/name> ?n
                    BIND(IRI(CONCAT("https://example.org/people/", ?n)) AS ?g)
                }
            "#;
            let r2 = run_sparql_update(&fluree, ledger, update).await;
            assert!(r2.receipt.t > r1.receipt.t, "update should commit");

            assert_eq!(
                user_graph_iris(&fluree, ledger_id).await,
                vec![
                    "https://example.org/people/alice",
                    "https://example.org/people/bob"
                ]
            );
            let name = "https://example.org/name";
            let alice_g = format!("{ledger_id}#https://example.org/people/alice");
            let bob_g = format!("{ledger_id}#https://example.org/people/bob");
            let check = || async {
                assert_eq!(
                    graph_values(&fluree, &alice_g, "https://example.org/alice", name).await,
                    vec!["alice"]
                );
                assert!(
                    graph_values(&fluree, &alice_g, "https://example.org/bob", name)
                        .await
                        .is_empty(),
                    "bob must not land in alice's graph"
                );
                assert_eq!(
                    graph_values(&fluree, &bob_g, "https://example.org/bob", name).await,
                    vec!["bob"]
                );
            };
            check().await;
            trigger_index_and_wait(&handle, ledger_id, r2.receipt.t).await;
            check().await;
        })
        .await;
}

#[tokio::test]
async fn test_sparql_delete_where_graph_variable() {
    // DELETE WHERE { GRAPH ?g { … } } retracts matches from every named graph
    // and leaves the default graph alone.
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "it/sparql-delete-where-graph-var:main";
    let ledger = genesis_ledger(&fluree, ledger_id).await;
    let insert = r#"
        INSERT DATA {
            <https://example.org/a> <https://example.org/knows> "default" .
            GRAPH <https://example.org/g/1> {
                <https://example.org/a> <https://example.org/knows> "b" .
                <https://example.org/a> <https://example.org/name> "Alice" .
            }
            GRAPH <https://example.org/g/2> {
                <https://example.org/a> <https://example.org/knows> "d" .
            }
        }
    "#;
    run_sparql_update(&fluree, ledger, insert).await;

    let ledger = fluree.ledger(ledger_id).await.expect("reload ledger");
    let delete = r"
        DELETE WHERE {
            GRAPH ?g { <https://example.org/a> <https://example.org/knows> ?o }
        }
    ";
    run_sparql_update(&fluree, ledger, delete).await;

    let knows = "https://example.org/knows";
    let a = "https://example.org/a";
    let g = |n: u8| format!("{ledger_id}#https://example.org/g/{n}");
    assert!(graph_values(&fluree, &g(1), a, knows).await.is_empty());
    assert!(graph_values(&fluree, &g(2), a, knows).await.is_empty());
    assert_eq!(
        graph_values(&fluree, &g(1), a, "https://example.org/name").await,
        vec!["Alice"]
    );
    assert_eq!(
        graph_values(&fluree, ledger_id, a, knows).await,
        vec!["default"]
    );
}

#[tokio::test]
async fn test_sparql_insert_graph_variable_refuses_txn_meta() {
    // A graph variable must not reach `#txn-meta` — the same refusal a
    // literal `GRAPH <…#txn-meta>` target gets.
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "it/sparql-insert-graph-var-txn-meta:main";
    let ledger = genesis_ledger(&fluree, ledger_id).await;
    let txn_meta = fluree_db_core::graph_registry::txn_meta_graph_iri(ledger_id);
    let update = format!(
        r#"INSERT {{ GRAPH ?g {{ <https://example.org/s> <https://example.org/p> "x" }} }}
           WHERE {{ BIND(<{txn_meta}> AS ?g) }}"#
    );
    let err = try_sparql_update(&fluree, ledger, &update)
        .await
        .expect_err("write to #txn-meta through ?g must be refused");
    assert!(
        err.to_string().contains("txn-meta") || err.to_string().contains("reserved"),
        "unexpected error: {err}"
    );
}

#[tokio::test]
async fn test_sparql_update_graph_variable_bound_to_composite_key_writes_that_graph() {
    // A `?g` bound to a graph's composite `<ledger_id>#<graph-iri>` key must
    // write to that graph, as the WHERE read it, not register a second graph
    // named after the key. The ledger id must itself parse as an IRI scheme
    // (`books:`), or the key fails validation and the bug hides behind a 400.
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "books:main";
    let ledger = genesis_ledger(&fluree, ledger_id).await;
    run_sparql_update(
        &fluree,
        ledger,
        r#"INSERT DATA { GRAPH <https://example.org/g/1> { <https://example.org/a> <https://example.org/p> "x" } }"#,
    )
    .await;

    let ledger = fluree.ledger(ledger_id).await.expect("reload ledger");
    run_sparql_update(
        &fluree,
        ledger,
        &format!(
            r"INSERT {{ GRAPH ?g {{ <https://example.org/a> <https://example.org/copied> ?o }} }}
               WHERE {{ VALUES ?g {{ <{ledger_id}#https://example.org/g/1> }}
                        GRAPH ?g {{ <https://example.org/a> <https://example.org/p> ?o }} }}"
        ),
    )
    .await;

    assert_eq!(
        user_graph_iris(&fluree, ledger_id).await,
        vec!["https://example.org/g/1"]
    );
    assert_eq!(
        graph_values(
            &fluree,
            &format!("{ledger_id}#https://example.org/g/1"),
            "https://example.org/a",
            "https://example.org/copied"
        )
        .await,
        vec!["x"]
    );
}

#[tokio::test]
async fn test_sparql_insert_graph_variable_refuses_txn_meta_composite_key() {
    // `#txn-meta`'s composite key is a name for `#txn-meta`, so it gets the
    // same refusal as the IRI itself.
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "books:main";
    let ledger = genesis_ledger(&fluree, ledger_id).await;
    let txn_meta = fluree_db_core::graph_registry::txn_meta_graph_iri(ledger_id);
    let update = format!(
        r#"INSERT {{ GRAPH ?g {{ <https://example.org/s> <https://example.org/p> "x" }} }}
           WHERE {{ BIND(<{ledger_id}#{txn_meta}> AS ?g) }}"#
    );
    let err = try_sparql_update(&fluree, ledger, &update)
        .await
        .expect_err("write to #txn-meta through its composite key must be refused");
    assert!(
        err.to_string().contains("txn-meta") || err.to_string().contains("reserved"),
        "unexpected error: {err}"
    );
}

#[tokio::test]
async fn test_sparql_insert_graph_variable_literal_is_error() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "it/sparql-insert-graph-var-literal:main";
    let ledger = genesis_ledger(&fluree, ledger_id).await;
    let update = r#"
        INSERT { GRAPH ?g { <https://example.org/s> <https://example.org/p> "x" } }
        WHERE { BIND("not-an-iri" AS ?g) }
    "#;
    let err = try_sparql_update(&fluree, ledger, update)
        .await
        .expect_err("a literal graph name must be refused");
    assert!(
        err.to_string().contains("GRAPH name must be an IRI"),
        "unexpected error: {err}"
    );
}

#[tokio::test]
async fn test_sparql_update_where_graph_variable_enumerates_user_graphs_once() {
    // An update's WHERE registers each named graph under its IRI and under
    // the composite `<ledger_id>#<iri>` key, and sees the reserved system
    // graphs. `GRAPH ?g` must bind each user graph once, by IRI: a second
    // binding doubles every solution (visible here as a second fresh blank
    // node per match), and a composite or reserved binding would send a
    // `GRAPH ?g` template to the wrong graph.
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "it/sparql-update-graph-var-enum:main";
    let ledger = genesis_ledger(&fluree, ledger_id).await;
    run_sparql_update(
        &fluree,
        ledger,
        r#"INSERT DATA {
            <https://example.org/a> <https://example.org/p> "default" .
            GRAPH <https://example.org/g/1> { <https://example.org/a> <https://example.org/p> "x" }
        }"#,
    )
    .await;

    let ledger = fluree.ledger(ledger_id).await.expect("reload ledger");
    run_sparql_update(
        &fluree,
        ledger,
        r"INSERT { _:m <https://example.org/matchedIn> ?s }
           WHERE { GRAPH ?g { ?s ?p ?o } }",
    )
    .await;
    let q = json!({
        "from": ledger_id,
        "select": "?m",
        "where": {"@id": "?m", "https://example.org/matchedIn": "?s"}
    });
    let ledger = fluree.ledger(ledger_id).await.expect("reload ledger");
    let rows = fluree
        .query_connection(&q)
        .await
        .expect("query")
        .to_jsonld(&ledger.snapshot)
        .expect("jsonld");
    assert_eq!(
        rows.as_array().expect("array").len(),
        1,
        "one match in one user graph must yield one solution: {rows}"
    );

    let ledger = fluree.ledger(ledger_id).await.expect("reload ledger");
    run_sparql_update(
        &fluree,
        ledger,
        r#"INSERT { GRAPH ?g { <https://example.org/probe> <https://example.org/p> "seen" } }
           WHERE { GRAPH ?g { ?s ?p ?o } }"#,
    )
    .await;
    assert_eq!(
        user_graph_iris(&fluree, ledger_id).await,
        vec!["https://example.org/g/1"],
        "no graph may be registered under an alias"
    );
    assert_eq!(
        graph_values(
            &fluree,
            &format!("{ledger_id}#https://example.org/g/1"),
            "https://example.org/probe",
            "https://example.org/p"
        )
        .await,
        vec!["seen"]
    );
}

#[tokio::test]
async fn test_jsonld_update_where_graph_variable_enumerates_user_graphs_once() {
    // JSON-LD twin of the SPARQL enumeration test: both surfaces share the
    // update WHERE dataset, so a `["graph", "?g", …]` match must also bind
    // each user graph once.
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "it/jsonld-update-graph-var-enum:main";
    let ledger = genesis_ledger(&fluree, ledger_id).await;
    run_sparql_update(
        &fluree,
        ledger,
        r#"INSERT DATA {
            <https://example.org/a> <https://example.org/p> "default" .
            GRAPH <https://example.org/g/1> { <https://example.org/a> <https://example.org/p> "x" }
        }"#,
    )
    .await;

    let ledger = fluree.ledger(ledger_id).await.expect("reload ledger");
    let update = json!({
        "where": [["graph", "?g", {"@id": "?s", "https://example.org/p": "?o"}]],
        "insert": {"@id": "_:m", "https://example.org/matchedIn": {"@id": "?s"}}
    });
    fluree
        .update(ledger, &update)
        .await
        .expect("JSON-LD update with a graph variable");

    let q = json!({
        "from": ledger_id,
        "select": "?m",
        "where": {"@id": "?m", "https://example.org/matchedIn": "?s"}
    });
    let ledger = fluree.ledger(ledger_id).await.expect("reload ledger");
    let rows = fluree
        .query_connection(&q)
        .await
        .expect("query")
        .to_jsonld(&ledger.snapshot)
        .expect("jsonld");
    assert_eq!(
        rows.as_array().expect("array").len(),
        1,
        "one match in one user graph must yield one solution: {rows}"
    );
}

#[tokio::test]
async fn test_sparql_update_where_addresses_graph_by_composite_key_and_config_iri() {
    // Names that `GRAPH ?g` does not enumerate stay addressable by
    // `GRAPH <name>`: the composite key, and `#config` as in the documented
    // config-maintenance update (docs/ledger-config/writing-config.md).
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "it/sparql-update-where-aliases:main";
    let config = fluree_db_core::graph_registry::config_graph_iri(ledger_id);
    let ledger = genesis_ledger(&fluree, ledger_id).await;
    run_sparql_update(
        &fluree,
        ledger,
        &format!(
            r#"INSERT DATA {{
                GRAPH <https://example.org/g/1> {{ <https://example.org/a> <https://example.org/p> "x" }}
                GRAPH <{config}> {{ <https://example.org/setting> <https://example.org/enabled> "no" }}
            }}"#
        ),
    )
    .await;

    let ledger = fluree.ledger(ledger_id).await.expect("reload ledger");
    run_sparql_update(
        &fluree,
        ledger,
        &format!(
            r"INSERT {{ <https://example.org/a> <https://example.org/copied> ?o }}
               WHERE {{ GRAPH <{ledger_id}#https://example.org/g/1> {{ <https://example.org/a> <https://example.org/p> ?o }} }}"
        ),
    )
    .await;
    assert_eq!(
        graph_values(
            &fluree,
            ledger_id,
            "https://example.org/a",
            "https://example.org/copied"
        )
        .await,
        vec!["x"]
    );

    let ledger = fluree.ledger(ledger_id).await.expect("reload ledger");
    run_sparql_update(
        &fluree,
        ledger,
        &format!(
            r#"DELETE {{ GRAPH <{config}> {{ ?s <https://example.org/enabled> "no" }} }}
               INSERT {{ GRAPH <{config}> {{ ?s <https://example.org/enabled> "yes" }} }}
               WHERE  {{ GRAPH <{config}> {{ ?s <https://example.org/enabled> "no" }} }}"#
        ),
    )
    .await;
    assert_eq!(
        graph_values(
            &fluree,
            &format!("{ledger_id}#{config}"),
            "https://example.org/setting",
            "https://example.org/enabled"
        )
        .await,
        vec!["yes"]
    );
}

#[tokio::test]
async fn test_jsonld_delete_where_named_graph_scoped() {
    // JSON-LD parity for DELETE WHERE { GRAPH <g> { ... } } (three-surface
    // rule: the graph-scoped delete-where capability must be expressible and
    // guarded on the JSON-LD surface too). Top-level "graph" scopes both the
    // WHERE match and the delete template to the named graph.
    let fluree = FlureeBuilder::memory()
        .with_ledger_cache_config(LedgerManagerConfig::default())
        .build_memory();
    let ledger_id = "it/jsonld-delete-where-graph:main";

    let (local, handle) = start_background_indexer_local(
        fluree.backend().clone(),
        fluree
            .nameservice_mode()
            .as_arc_indexing_nameservice()
            .expect("test fluree has writable nameservice"),
        fluree_db_indexer::IndexerConfig::small(),
    );

    local
        .run_until(async move {
            let ledger = genesis_ledger(&fluree, ledger_id).await;

            let insert = r#"
                INSERT DATA {
                    <https://example.org/a> <https://example.org/knows> "default" .
                    GRAPH <https://example.org/g/1> {
                        <https://example.org/a> <https://example.org/knows> "b" .
                        <https://example.org/a> <https://example.org/knows> "c" .
                    }
                    GRAPH <https://example.org/g/2> {
                        <https://example.org/a> <https://example.org/knows> "d" .
                    }
                }
            "#;
            let r1 = run_sparql_update(&fluree, ledger, insert).await;
            trigger_index_and_wait(&handle, ledger_id, r1.receipt.t).await;

            // JSON-LD analogue of DELETE WHERE { GRAPH <g1> { :a :knows ?b } }.
            let ledger = fluree.ledger(ledger_id).await.expect("reload ledger");
            let update = json!({
                "graph": "https://example.org/g/1",
                "where": { "@id": "https://example.org/a", "https://example.org/knows": "?b" },
                "delete": { "@id": "https://example.org/a", "https://example.org/knows": "?b" }
            });
            let r2 = fluree
                .update(ledger, &update)
                .await
                .expect("graph-scoped JSON-LD delete");
            assert!(r2.receipt.t > r1.receipt.t, "delete should bump t");
            trigger_index_and_wait(&handle, ledger_id, r2.receipt.t).await;

            let ledger = fluree.ledger(ledger_id).await.expect("reload ledger");

            let values = |from: &str| {
                let q = json!({
                    "from": from,
                    "select": "?o",
                    "where": {"@id": "https://example.org/a", "https://example.org/knows": "?o"}
                });
                let fluree = &fluree;
                let ledger = &ledger;
                async move {
                    let results = fluree.query_connection(&q).await.expect("query");
                    let arr = results.to_jsonld(&ledger.snapshot).expect("jsonld");
                    arr.as_array().expect("array").clone()
                }
            };

            let g1 = format!("{ledger_id}#https://example.org/g/1");
            let knows_g1 = values(&g1).await;
            assert!(
                knows_g1.is_empty(),
                "g1 `knows` triples should be deleted, got {knows_g1:?}"
            );
            let g2 = format!("{ledger_id}#https://example.org/g/2");
            assert_eq!(values(&g2).await, vec!["d"], "g2 must not be affected");
            assert_eq!(
                values(ledger_id).await,
                vec!["default"],
                "default graph must not be affected"
            );
        })
        .await;
}

#[tokio::test]
async fn test_insert_data_same_triple_default_and_named_one_txn() {
    // Graph-scoping regression: the SAME (s,p,o) asserted in both the default
    // graph and a named graph within ONE transaction must produce TWO distinct
    // flakes. Previously the graph-blind FlakeAccumulator collapsed them.
    let fluree = FlureeBuilder::memory()
        .with_ledger_cache_config(LedgerManagerConfig::default())
        .build_memory();
    let ledger_id = "it/repro-same-triple-one-txn:main";

    let (local, handle) = start_background_indexer_local(
        fluree.backend().clone(),
        fluree
            .nameservice_mode()
            .as_arc_indexing_nameservice()
            .expect("test fluree has writable nameservice"),
        fluree_db_indexer::IndexerConfig::small(),
    );

    local
        .run_until(async move {
            let ledger = genesis_ledger(&fluree, ledger_id).await;
            let sparql = r#"
                INSERT DATA {
                    <https://example.org/s/1> <https://example.org/p> "v" .
                    GRAPH <https://example.org/g/1> {
                        <https://example.org/s/1> <https://example.org/p> "v" .
                    }
                }
            "#;
            let r = run_sparql_update(&fluree, ledger, sparql).await;
            trigger_index_and_wait(&handle, ledger_id, r.receipt.t).await;
            let ledger = fluree.ledger(ledger_id).await.expect("load ledger");

            let q_default = json!({
                "from": ledger_id,
                "select": "?o",
                "where": {"@id": "https://example.org/s/1", "https://example.org/p": "?o"}
            });
            let d = fluree
                .query_connection(&q_default)
                .await
                .expect("q default");
            let d = d.to_jsonld(&ledger.snapshot).expect("jsonld");
            let d = d.as_array().expect("array");

            let named_alias = format!("{ledger_id}#https://example.org/g/1");
            let q_named = json!({
                "from": &named_alias,
                "select": "?o",
                "where": {"@id": "https://example.org/s/1", "https://example.org/p": "?o"}
            });
            let n = fluree.query_connection(&q_named).await.expect("q named");
            let n = n.to_jsonld(&ledger.snapshot).expect("jsonld");
            let n = n.as_array().expect("array");

            assert_eq!(
                d.first(),
                Some(&json!("v")),
                "default-graph copy must exist"
            );
            assert_eq!(n.first(), Some(&json!("v")), "named-graph copy must exist");
        })
        .await;
}

#[tokio::test]
async fn test_delete_data_graph_scoped_with_indexed_default_copy() {
    // Graph-scoping regression (across transactions): default copy and named
    // copy committed+indexed separately; DELETE DATA { GRAPH <g> { .. } } must
    // remove ONLY the named copy.
    let fluree = FlureeBuilder::memory()
        .with_ledger_cache_config(LedgerManagerConfig::default())
        .build_memory();
    let ledger_id = "it/repro-delete-indexed-default:main";

    let (local, handle) = start_background_indexer_local(
        fluree.backend().clone(),
        fluree
            .nameservice_mode()
            .as_arc_indexing_nameservice()
            .expect("test fluree has writable nameservice"),
        fluree_db_indexer::IndexerConfig::small(),
    );

    local
        .run_until(async move {
            let ledger = genesis_ledger(&fluree, ledger_id).await;

            // txn1: default copy
            let r1 = run_sparql_update(
                &fluree,
                ledger,
                r#"INSERT DATA { <https://example.org/s/1> <https://example.org/p> "v" }"#,
            )
            .await;
            trigger_index_and_wait(&handle, ledger_id, r1.receipt.t).await;

            // txn2: named copy
            let ledger = fluree.ledger(ledger_id).await.expect("reload");
            let r2 = run_sparql_update(
                &fluree,
                ledger,
                r#"INSERT DATA { GRAPH <https://example.org/g/1> { <https://example.org/s/1> <https://example.org/p> "v" } }"#,
            )
            .await;
            trigger_index_and_wait(&handle, ledger_id, r2.receipt.t).await;

            // txn3: delete only the named copy
            let ledger = fluree.ledger(ledger_id).await.expect("reload");
            let r3 = run_sparql_update(
                &fluree,
                ledger,
                r#"DELETE DATA { GRAPH <https://example.org/g/1> { <https://example.org/s/1> <https://example.org/p> "v" } }"#,
            )
            .await;
            trigger_index_and_wait(&handle, ledger_id, r3.receipt.t).await;

            let ledger = fluree.ledger(ledger_id).await.expect("reload");
            let named_alias = format!("{ledger_id}#https://example.org/g/1");
            let n = fluree
                .query_connection(&json!({
                    "from": &named_alias,
                    "select": "?o",
                    "where": {"@id": "https://example.org/s/1", "https://example.org/p": "?o"}
                }))
                .await
                .expect("q named");
            let n = n.to_jsonld(&ledger.snapshot).expect("jsonld");
            let n = n.as_array().expect("array");

            let d = fluree
                .query_connection(&json!({
                    "from": ledger_id,
                    "select": "?o",
                    "where": {"@id": "https://example.org/s/1", "https://example.org/p": "?o"}
                }))
                .await
                .expect("q default");
            let d = d.to_jsonld(&ledger.snapshot).expect("jsonld");
            let d = d.as_array().expect("array");

            assert!(n.is_empty(), "named-graph copy must be deleted, got {n:?}");
            assert_eq!(d.first(), Some(&json!("v")), "default-graph copy must survive");
        })
        .await;
}

#[tokio::test]
async fn test_delete_data_same_triple_two_graphs_one_txn() {
    // Graph-scoping regression (DELETE side, within one transaction): a single
    // DELETE DATA retracting the SAME (s,p,o) from both the default graph and a
    // named graph must remove BOTH. Previously the two retractions collapsed in
    // the graph-blind FlakeAccumulator and only one graph was retracted.
    let fluree = FlureeBuilder::memory()
        .with_ledger_cache_config(LedgerManagerConfig::default())
        .build_memory();
    let ledger_id = "it/delete-same-triple-two-graphs:main";

    let (local, handle) = start_background_indexer_local(
        fluree.backend().clone(),
        fluree
            .nameservice_mode()
            .as_arc_indexing_nameservice()
            .expect("test fluree has writable nameservice"),
        fluree_db_indexer::IndexerConfig::small(),
    );

    local
        .run_until(async move {
            let ledger = genesis_ledger(&fluree, ledger_id).await;

            // Seed the same triple in both graphs (one txn; relies on the
            // INSERT-side fix to keep both copies).
            let r1 = run_sparql_update(
                &fluree,
                ledger,
                r#"INSERT DATA {
                    <https://example.org/s/1> <https://example.org/p> "v" .
                    GRAPH <https://example.org/g/1> {
                        <https://example.org/s/1> <https://example.org/p> "v" .
                    }
                }"#,
            )
            .await;
            trigger_index_and_wait(&handle, ledger_id, r1.receipt.t).await;

            // One DELETE DATA retracting the triple from BOTH graphs.
            let ledger = fluree.ledger(ledger_id).await.expect("reload");
            let r2 = run_sparql_update(
                &fluree,
                ledger,
                r#"DELETE DATA {
                    <https://example.org/s/1> <https://example.org/p> "v" .
                    GRAPH <https://example.org/g/1> {
                        <https://example.org/s/1> <https://example.org/p> "v" .
                    }
                }"#,
            )
            .await;
            trigger_index_and_wait(&handle, ledger_id, r2.receipt.t).await;

            let ledger = fluree.ledger(ledger_id).await.expect("reload");

            let d = fluree
                .query_connection(&json!({
                    "from": ledger_id,
                    "select": "?o",
                    "where": {"@id": "https://example.org/s/1", "https://example.org/p": "?o"}
                }))
                .await
                .expect("q default");
            let d = d.to_jsonld(&ledger.snapshot).expect("jsonld");
            let d = d.as_array().expect("array");

            let named_alias = format!("{ledger_id}#https://example.org/g/1");
            let n = fluree
                .query_connection(&json!({
                    "from": &named_alias,
                    "select": "?o",
                    "where": {"@id": "https://example.org/s/1", "https://example.org/p": "?o"}
                }))
                .await
                .expect("q named");
            let n = n.to_jsonld(&ledger.snapshot).expect("jsonld");
            let n = n.as_array().expect("array");

            assert!(
                d.is_empty(),
                "default-graph copy must be deleted, got {d:?}"
            );
            assert!(n.is_empty(), "named-graph copy must be deleted, got {n:?}");
        })
        .await;
}

#[tokio::test]
async fn test_trig_named_graph_typed_literal_without_prefix_errors() {
    let fluree = FlureeBuilder::memory()
        .with_ledger_cache_config(LedgerManagerConfig::default())
        .build_memory();
    let ledger = genesis_ledger(&fluree, "it/named-graph-missing-dt-prefix:main").await;

    let trig = r#"
        @prefix ex: <http://example.org/> .

        GRAPH <http://example.org/graphs/audit> {
            ex:event1 ex:label "User login"^^xsd:string .
        }
    "#;

    let err = fluree
        .stage_owned(ledger)
        .upsert_turtle(trig)
        .execute()
        .await
        .expect_err("TriG typed literal without xsd prefix should fail");

    let msg = err.to_string();
    assert!(
        msg.contains("Undefined prefix: xsd") || msg.contains("undefined prefix: xsd"),
        "unexpected error: {msg}"
    );
}

#[tokio::test]
async fn test_trig_multiple_named_graphs() {
    // Insert TriG with multiple GRAPH blocks.
    // Verify each graph is isolated and queryable.
    let fluree = FlureeBuilder::memory()
        .with_ledger_cache_config(LedgerManagerConfig::default())
        .build_memory();
    let ledger_id = "it/named-graph-multi:main";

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
            let ledger = genesis_ledger(&fluree, ledger_id).await;

            // TriG with multiple named graphs
            let trig = r#"
                @prefix ex: <http://example.org/> .
                @prefix schema: <http://schema.org/> .

                GRAPH <http://example.org/graphs/users> {
                    ex:alice schema:name "Alice" .
                    ex:bob schema:name "Bob" .
                }

                GRAPH <http://example.org/graphs/products> {
                    ex:prod1 schema:name "Widget" .
                    ex:prod1 ex:price 99 .
                }
            "#;

            let result = fluree
                .stage_owned(ledger)
                .upsert_turtle(trig)
                .execute()
                .await
                .expect("import");

            // Trigger indexing
            trigger_index_and_wait(&handle, ledger_id, result.receipt.t).await;

            let ledger = fluree.ledger(ledger_id).await.expect("load ledger");

            // Query users graph
            let users_alias = format!("{ledger_id}#http://example.org/graphs/users");
            let query = json!({
                "@context": {"ex": "http://example.org/", "schema": "http://schema.org/"},
                "from": &users_alias,
                "select": ["?s", "?name"],
                "where": {"@id": "?s", "schema:name": "?name"}
            });

            let results = fluree.query_connection(&query).await.expect("query users");
            let results = results.to_jsonld(&ledger.snapshot).expect("to_jsonld");
            let arr = results.as_array().expect("array");
            // Should have 2 names (Alice, Bob)
            assert_eq!(arr.len(), 2, "should find 2 users: {arr:?}");

            // Query products graph
            let products_alias = format!("{ledger_id}#http://example.org/graphs/products");
            let query = json!({
                "@context": {"ex": "http://example.org/", "schema": "http://schema.org/"},
                "from": &products_alias,
                "select": "?name",
                "where": {"@id": "ex:prod1", "schema:name": "?name"}
            });

            let results = fluree
                .query_connection(&query)
                .await
                .expect("query products");
            let results = results.to_jsonld(&ledger.snapshot).expect("to_jsonld");
            let arr = results.as_array().expect("array");
            assert!(!arr.is_empty(), "should find product");
            assert_eq!(arr[0], "Widget");
        })
        .await;
}

#[tokio::test]
async fn test_unknown_named_graph_error() {
    // Attempting to query a non-existent named graph should error.
    let fluree = FlureeBuilder::memory()
        .with_ledger_cache_config(LedgerManagerConfig::default())
        .build_memory();
    let ledger_id = "it/named-graph-unknown:main";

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
            let ledger = genesis_ledger(&fluree, ledger_id).await;

            // Just insert some data
            let tx = json!({
                "@context": {"ex": "http://example.org/"},
                "insert": [{"@id": "ex:alice", "ex:name": "Alice"}]
            });
            let result = fluree.update(ledger, &tx).await.expect("update");

            // Trigger indexing
            trigger_index_and_wait(&handle, ledger_id, result.receipt.t).await;

            // Query a non-existent named graph - should error
            let unknown_alias = format!("{ledger_id}#http://example.org/nonexistent");
            let query = json!({
                "@context": {"ex": "http://example.org/"},
                "from": &unknown_alias,
                "select": ["?s"],
                "where": {"@id": "?s", "ex:name": "?name"}
            });

            let err = fluree
                .query_connection(&query)
                .await
                .expect_err("should error on unknown named graph");
            assert!(
                matches!(err, fluree_db_api::ApiError::GraphNotFound(_)),
                "error should be GraphNotFound: {err}"
            );
            // A graph the ledger does not have is the caller's to fix: a 404
            // naming the graph, not an internal error.
            let err_msg = err.to_string();
            assert!(
                err_msg.contains("Graph not found")
                    && err_msg.contains("http://example.org/nonexistent"),
                "error should name the unknown graph: {err_msg}"
            );
            assert_eq!(err.status_code(), 404, "{err}");
        })
        .await;
}

#[tokio::test]
async fn test_update_default_graph_and_template_graph_sugar() {
    // JSON-LD update graph scoping:
    // - top-level "graph" scopes default-graph WHERE patterns and template triples
    // - insert/delete allow ["graph", <graph-iri>, <pattern>] template sugar
    let fluree = FlureeBuilder::memory()
        .with_ledger_cache_config(LedgerManagerConfig::default())
        .build_memory();
    let ledger_id = "it/update-graph-scope:main";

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
            let ledger = genesis_ledger(&fluree, ledger_id).await;

            // Seed "old" into a named graph using template sugar.
            let seed = json!({
                "@context": {
                    "ex": "http://example.org/",
                    "schema": "http://schema.org/"
                },
                "insert": [[
                    "graph",
                    "http://example.org/graphs/audit",
                    { "@id": "ex:event1", "schema:description": "old" }
                ]]
            });

            let result = fluree.update(ledger, &seed).await.expect("seed update");
            trigger_index_and_wait(&handle, ledger_id, result.receipt.t).await;

            // Now UPDATE with a transaction-level default graph.
            // The WHERE has no explicit graph wrapper, so it should be scoped to the named graph.
            let update = json!({
                "@context": {
                    "ex": "http://example.org/",
                    "schema": "http://schema.org/"
                },
                "graph": "http://example.org/graphs/audit",
                "where": { "@id": "ex:event1", "schema:description": "?old" },
                "delete": { "@id": "ex:event1", "schema:description": "?old" },
                "insert": { "@id": "ex:event1", "schema:description": "new" }
            });

            let ledger = fluree.ledger(ledger_id).await.expect("load ledger");
            let result = fluree.update(ledger, &update).await.expect("scoped update");
            trigger_index_and_wait(&handle, ledger_id, result.receipt.t).await;

            // Query the named graph - should see "new"
            let named_graph_alias = format!("{ledger_id}#http://example.org/graphs/audit");
            let query = json!({
                "@context": {"ex": "http://example.org/", "schema": "http://schema.org/"},
                "from": &named_graph_alias,
                "select": "?desc",
                "where": { "@id": "ex:event1", "schema:description": "?desc" }
            });

            let results = fluree
                .query_connection(&query)
                .await
                .expect("query named graph");
            let ledger = fluree.ledger(ledger_id).await.expect("load ledger");
            let results = results.to_jsonld(&ledger.snapshot).expect("to_jsonld");
            let arr = results.as_array().expect("array");
            assert_eq!(arr.len(), 1, "expected single description: {arr:?}");
            assert_eq!(arr[0], "new");

            // Query default graph - should not see the event (it lives in the named graph)
            let query = json!({
                "@context": {"ex": "http://example.org/", "schema": "http://schema.org/"},
                "from": ledger_id,
                "select": "?desc",
                "where": { "@id": "ex:event1", "schema:description": "?desc" }
            });

            let results = fluree
                .query_connection(&query)
                .await
                .expect("query default graph");
            let results = results.to_jsonld(&ledger.snapshot).expect("to_jsonld");
            let arr = results.as_array().expect("array");
            assert!(arr.is_empty(), "expected no default-graph results: {arr:?}");
        })
        .await;
}

#[tokio::test]
async fn test_update_from_scopes_where_default_graph() {
    // `from.graph` scopes WHERE evaluation to a named graph (USING equivalent),
    // while `graph` (top-level) controls the default target graph for templates (WITH equivalent).
    let fluree = FlureeBuilder::memory()
        .with_ledger_cache_config(LedgerManagerConfig::default())
        .build_memory();
    let ledger_id = "it/update-from-scopes-where:main";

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
            let ledger = genesis_ledger(&fluree, ledger_id).await;

            // Seed a value in g1, and ensure g2 is initially empty for the copied predicate.
            let seed = json!({
                "@context": { "ex": "http://example.org/", "schema": "http://schema.org/" },
                "insert": [
                    ["graph", "http://example.org/g1", { "@id": "ex:s", "schema:description": "g1-old" }]
                ]
            });
            let result = fluree.update(ledger, &seed).await.expect("seed");
            trigger_index_and_wait(&handle, ledger_id, result.receipt.t).await;

            // Read from g1 (WHERE scoped by from.graph) and write to g2 (templates defaulted by graph).
            let ledger = fluree.ledger(ledger_id).await.expect("load ledger");
            let update = json!({
                "@context": { "ex": "http://example.org/", "schema": "http://schema.org/" },
                "graph": "http://example.org/g2",
                "from": { "graph": "http://example.org/g1" },
                "where": { "@id": "ex:s", "schema:description": "?d" },
                "insert": [
                    { "@id": "ex:s", "schema:copyFromG1": "?d" }
                ]
            });
            let result = fluree.update(ledger, &update).await.expect("update");
            trigger_index_and_wait(&handle, ledger_id, result.receipt.t).await;

            let named_g2 = format!("{ledger_id}#http://example.org/g2");
            let query = json!({
                "@context": { "ex": "http://example.org/", "schema": "http://schema.org/" },
                "from": &named_g2,
                "select": "?d",
                "where": { "@id": "ex:s", "schema:copyFromG1": "?d" }
            });
            let results = fluree.query_connection(&query).await.expect("query g2 copy");
            let ledger = fluree.ledger(ledger_id).await.expect("load ledger");
            let results = results.to_jsonld(&ledger.snapshot).expect("to_jsonld");
            let arr = results.as_array().expect("array");
            assert_eq!(arr, &vec![json!("g1-old")]);
        })
        .await;
}

#[tokio::test]
async fn test_update_from_multiple_default_graphs_merge_where() {
    // JSON-LD update `from` can specify multiple default graphs. Default-graph WHERE patterns
    // see a merged graph (USING multiple graphs equivalent).
    let fluree = FlureeBuilder::memory()
        .with_ledger_cache_config(LedgerManagerConfig::default())
        .build_memory();
    let ledger_id = "it/update-from-multiple-default-graphs:main";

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
            let ledger = genesis_ledger(&fluree, ledger_id).await;

            // Seed ex:a in g1 with ex:p "1" and in g2 with ex:q "2".
            let seed = json!({
                "@context": { "ex": "http://example.org/" },
                "insert": [
                    ["graph", "http://example.org/g1", { "@id": "ex:a", "ex:p": "1" }],
                    ["graph", "http://example.org/g2", { "@id": "ex:a", "ex:q": "2" }]
                ]
            });
            let result = fluree.update(ledger, &seed).await.expect("seed");
            trigger_index_and_wait(&handle, ledger_id, result.receipt.t).await;

            // WHERE needs to see both triples, but they live in different graphs; `from: [g1,g2]`
            // makes them visible as one merged default graph.
            let ledger = fluree.ledger(ledger_id).await.expect("load ledger");
            let update = json!({
                "@context": { "ex": "http://example.org/" },
                "graph": "http://example.org/g1",
                "from": ["http://example.org/g1", "http://example.org/g2"],
                "where": [
                    { "@id": "ex:a", "ex:p": "1" },
                    { "@id": "ex:a", "ex:q": "2" }
                ],
                "insert": [
                    { "@id": "ex:a", "ex:marker": "ok" }
                ]
            });
            let result = fluree.update(ledger, &update).await.expect("update");
            trigger_index_and_wait(&handle, ledger_id, result.receipt.t).await;

            let named_g1 = format!("{ledger_id}#http://example.org/g1");
            let query = json!({
                "@context": { "ex": "http://example.org/" },
                "from": &named_g1,
                "select": "?m",
                "where": { "@id": "ex:a", "ex:marker": "?m" }
            });
            let results = fluree
                .query_connection(&query)
                .await
                .expect("query g1 marker");
            let ledger = fluree.ledger(ledger_id).await.expect("load ledger");
            let results = results.to_jsonld(&ledger.snapshot).expect("to_jsonld");
            let arr = results.as_array().expect("array");
            assert_eq!(arr, &vec![json!("ok")]);
        })
        .await;
}

/// Count the (s, p, o) triples visible in a single named graph, addressed by
/// its composite `<ledger_id>#<graph-iri>` key. Borrows `fluree` so it can be
/// called repeatedly between updates without moving it out of the test scope.
async fn count_named_graph_triples(
    fluree: &fluree_db_api::Fluree,
    ledger_id: &str,
    named_graph_from: &str,
) -> usize {
    let query = json!({
        "@context": { "ex": "http://example.org/", "schema": "http://schema.org/" },
        "from": named_graph_from,
        "select": ["?s", "?p", "?o"],
        "where": { "@id": "?s", "?p": "?o" }
    });
    let results = fluree
        .query_connection(&query)
        .await
        .expect("named-graph count query");
    let ledger = fluree.ledger(ledger_id).await.expect("load ledger");
    let results = results.to_jsonld(&ledger.snapshot).expect("to_jsonld");
    results.as_array().expect("array").len()
}

#[tokio::test]
async fn test_update_delete_where_graph_block_restricted_to_from_named() {
    // JSON-LD parity for the SPARQL USING + explicit-GRAPH over-delete fix
    // (W3C dawg-delete-using-02a/06a, #1441). `fromNamed` is the JSON-LD
    // `USING NAMED` equivalent: it defines the set of named graphs visible to
    // WHERE evaluation exactly. An explicit `["graph", <g>, ...]` block in the
    // WHERE must therefore match nothing when `<g>` is NOT in `fromNamed` — it
    // must not "override" the dataset scoping and over-reach into `<g>`. This
    // exercises the same shared runtime-dataset named-graph restriction in
    // `stream_where_into_accumulator` that SPARQL `USING` now routes through.
    let fluree = FlureeBuilder::memory()
        .with_ledger_cache_config(LedgerManagerConfig::default())
        .build_memory();
    let ledger_id = "it/update-delete-where-graph-restricted:main";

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
            let ledger = genesis_ledger(&fluree, ledger_id).await;

            // g2 holds Chris (name + email) and Eve (name); g3 holds Dan.
            let seed = json!({
                "@context": { "ex": "http://example.org/", "schema": "http://schema.org/" },
                "insert": [
                    ["graph", "http://example.org/g2", { "@id": "ex:c", "schema:name": "Chris" }],
                    ["graph", "http://example.org/g2", { "@id": "ex:c", "schema:email": "chris@example.org" }],
                    ["graph", "http://example.org/g2", { "@id": "ex:e", "schema:name": "Eve" }],
                    ["graph", "http://example.org/g3", { "@id": "ex:d", "schema:name": "Dan" }]
                ]
            });
            let result = fluree.update(ledger, &seed).await.expect("seed");
            trigger_index_and_wait(&handle, ledger_id, result.receipt.t).await;

            // Count the triples currently in g2 (queried via the composite key).
            let named_g2 = format!("{ledger_id}#http://example.org/g2");

            assert_eq!(
                count_named_graph_triples(&fluree, ledger_id, &named_g2).await,
                3,
                "g2 should start with 3 triples (Chris name+email, Eve name)"
            );

            // Restricted case: fromNamed lists ONLY g3, so the explicit
            // `["graph", g2, ...]` WHERE block must match nothing even though g2
            // physically contains a matching `schema:name "Chris"` row. Nothing
            // is deleted — the graph block does not override the fromNamed scope.
            let ledger = fluree.ledger(ledger_id).await.expect("load ledger");
            let restricted = json!({
                "@context": { "ex": "http://example.org/", "schema": "http://schema.org/" },
                "fromNamed": [ { "graph": "http://example.org/g3" } ],
                "delete": [ ["graph", "http://example.org/g2", { "@id": "?s", "?p": "?o" }] ],
                "where":  [ ["graph", "http://example.org/g2", { "@id": "?s", "schema:name": "Chris", "?p": "?o" }] ]
            });
            let result = fluree
                .update(ledger, &restricted)
                .await
                .expect("restricted delete-where");
            trigger_index_and_wait(&handle, ledger_id, result.receipt.t).await;

            assert_eq!(
                count_named_graph_triples(&fluree, ledger_id, &named_g2).await,
                3,
                "g2 must be UNCHANGED: the graph-scoped WHERE block on g2 was \
                 scoped out by fromNamed=[g3] and must not over-delete"
            );

            // Positive control: with g2 IN fromNamed, the identical delete-where
            // now sees g2 and removes exactly Chris's two triples, leaving Eve.
            let ledger = fluree.ledger(ledger_id).await.expect("load ledger");
            let in_scope = json!({
                "@context": { "ex": "http://example.org/", "schema": "http://schema.org/" },
                "fromNamed": [ { "graph": "http://example.org/g2" } ],
                "delete": [ ["graph", "http://example.org/g2", { "@id": "?s", "?p": "?o" }] ],
                "where":  [ ["graph", "http://example.org/g2", { "@id": "?s", "schema:name": "Chris", "?p": "?o" }] ]
            });
            let result = fluree
                .update(ledger, &in_scope)
                .await
                .expect("in-scope delete-where");
            trigger_index_and_wait(&handle, ledger_id, result.receipt.t).await;

            assert_eq!(
                count_named_graph_triples(&fluree, ledger_id, &named_g2).await,
                1,
                "with g2 in fromNamed the delete-where fires: Chris's name+email \
                 are removed, leaving only Eve's name"
            );
        })
        .await;
}

#[tokio::test]
async fn test_update_from_named_alias_usable_in_templates() {
    // Ensure `fromNamed.alias` can be used consistently in UPDATE templates
    // (not just in WHERE graph patterns).
    let fluree = FlureeBuilder::memory()
        .with_ledger_cache_config(LedgerManagerConfig::default())
        .build_memory();
    let ledger_id = "it/update-from-named-alias-templates:main";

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
            let ledger = genesis_ledger(&fluree, ledger_id).await;

            // Insert into g2 using the fromNamed alias as the template graph selector.
            let insert = json!({
                "@context": { "ex": "http://example.org/", "schema": "http://schema.org/" },
                "fromNamed": [
                    { "alias": "g2", "graph": "http://example.org/g2" }
                ],
                "values": ["?x", [1]],
                "insert": [
                    ["graph", "g2", { "@id": "ex:s", "schema:description": "via-alias" }]
                ]
            });
            let result = fluree
                .update(ledger, &insert)
                .await
                .expect("insert via alias");
            trigger_index_and_wait(&handle, ledger_id, result.receipt.t).await;

            let named_g2 = format!("{ledger_id}#http://example.org/g2");
            let query = json!({
                "@context": { "ex": "http://example.org/", "schema": "http://schema.org/" },
                "from": &named_g2,
                "select": "?d",
                "where": { "@id": "ex:s", "schema:description": "?d" }
            });
            let results = fluree.query_connection(&query).await.expect("query g2");
            let ledger = fluree.ledger(ledger_id).await.expect("load ledger");
            assert!(
                ledger
                    .snapshot
                    .graph_registry
                    .assigned_graph_id("http://example.org/g2")
                    .is_some(),
                "expected g2 IRI to be registered in graph_registry"
            );
            let results = results.to_jsonld(&ledger.snapshot).expect("to_jsonld");
            let arr = results.as_array().expect("array");
            assert_eq!(arr, &vec![json!("via-alias")]);
        })
        .await;
}

#[tokio::test]
async fn test_default_graph_isolation() {
    // Data in named graphs should not appear in default graph queries.
    let fluree = FlureeBuilder::memory()
        .with_ledger_cache_config(LedgerManagerConfig::default())
        .build_memory();
    let ledger_id = "it/named-graph-isolation:main";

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
            let ledger = genesis_ledger(&fluree, ledger_id).await;

            // TriG with data only in a named graph
            let trig = r#"
                @prefix ex: <http://example.org/> .
                @prefix schema: <http://schema.org/> .

                GRAPH <http://example.org/graphs/private> {
                    ex:secret schema:value "confidential" .
                }
            "#;

            let result = fluree
                .stage_owned(ledger)
                .upsert_turtle(trig)
                .execute()
                .await
                .expect("import");

            // Trigger indexing
            trigger_index_and_wait(&handle, ledger_id, result.receipt.t).await;

            let ledger = fluree.ledger(ledger_id).await.expect("load ledger");

            // Query default graph - should NOT find the secret
            let query = json!({
                "@context": {"ex": "http://example.org/", "schema": "http://schema.org/"},
                "from": ledger_id,
                "select": "?val",
                "where": {"@id": "ex:secret", "schema:value": "?val"}
            });

            let results = fluree
                .query_connection(&query)
                .await
                .expect("query default");
            let results = results.to_jsonld(&ledger.snapshot).expect("to_jsonld");
            let arr = results.as_array().expect("array");
            assert!(
                arr.is_empty(),
                "default graph should not contain named graph data: {arr:?}"
            );

            // Query named graph - should find the secret
            let private_alias = format!("{ledger_id}#http://example.org/graphs/private");
            let query = json!({
                "@context": {"ex": "http://example.org/", "schema": "http://schema.org/"},
                "from": &private_alias,
                "select": "?val",
                "where": {"@id": "ex:secret", "schema:value": "?val"}
            });

            let results = fluree
                .query_connection(&query)
                .await
                .expect("query private");
            let results = results.to_jsonld(&ledger.snapshot).expect("to_jsonld");
            let arr = results.as_array().expect("array");
            assert!(!arr.is_empty(), "should find secret in named graph");
            assert_eq!(arr[0], "confidential");
        })
        .await;
}

#[tokio::test]
async fn test_txn_meta_and_named_graph_coexist() {
    // TriG can have both txn-meta GRAPH and user named graphs.
    let fluree = FlureeBuilder::memory()
        .with_ledger_cache_config(LedgerManagerConfig::default())
        .build_memory();
    let ledger_id = "it/named-graph-coexist:main";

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
            let ledger = genesis_ledger(&fluree, ledger_id).await;

            // TriG with txn-meta and a user named graph
            let trig = r#"
                @prefix ex: <http://example.org/> .
                @prefix schema: <http://schema.org/> .

                # Default graph
                ex:alice schema:name "Alice" .

                # txn-meta graph
                GRAPH <#txn-meta> {
                    <fluree:commit:this> ex:batchId "batch-123" .
                }

                # User named graph
                GRAPH <http://example.org/graphs/audit> {
                    ex:log1 ex:action "user created" .
                }
            "#;

            let result = fluree
                .stage_owned(ledger)
                .upsert_turtle(trig)
                .execute()
                .await
                .expect("import");

            // Trigger indexing
            trigger_index_and_wait(&handle, ledger_id, result.receipt.t).await;

            let ledger = fluree.ledger(ledger_id).await.expect("load ledger");

            // Query default graph
            let query = json!({
                "@context": {"ex": "http://example.org/", "schema": "http://schema.org/"},
                "from": ledger_id,
                "select": "?name",
                "where": {"@id": "ex:alice", "schema:name": "?name"}
            });

            let results = fluree
                .query_connection(&query)
                .await
                .expect("query default");
            let results = results.to_jsonld(&ledger.snapshot).expect("to_jsonld");
            let arr = results.as_array().expect("array");
            assert!(!arr.is_empty(), "should find Alice in default graph");
            assert_eq!(arr[0], "Alice");

            // Query txn-meta graph
            let meta_alias = format!("{ledger_id}#txn-meta");
            let query = json!({
                "@context": {"ex": "http://example.org/"},
                "from": &meta_alias,
                "select": "?batch",
                "where": {"@id": "?commit", "ex:batchId": "?batch"}
            });

            let results = fluree
                .query_connection(&query)
                .await
                .expect("query txn-meta");
            let results = results.to_jsonld(&ledger.snapshot).expect("to_jsonld");
            let arr = results.as_array().expect("array");
            assert!(!arr.is_empty(), "should find batch in txn-meta");
            assert_eq!(arr[0], "batch-123");

            // Query audit graph
            let audit_alias = format!("{ledger_id}#http://example.org/graphs/audit");
            let query = json!({
                "@context": {"ex": "http://example.org/"},
                "from": &audit_alias,
                "select": "?action",
                "where": {"@id": "ex:log1", "ex:action": "?action"}
            });

            let results = fluree.query_connection(&query).await.expect("query audit");
            let results = results.to_jsonld(&ledger.snapshot).expect("to_jsonld");
            let arr = results.as_array().expect("array");
            assert!(!arr.is_empty(), "should find action in audit graph");
            assert_eq!(arr[0], "user created");
        })
        .await;
}

// =============================================================================
// Named graph update + time travel tests
// =============================================================================
//
// These tests cover multi-transaction correctness, time travel, and JSON-LD
// `@graph`-scoped deletes for named graphs.

#[tokio::test]
async fn test_named_graph_update_and_query_current() {
    // Test multiple updates to a named graph and querying current state.
    let fluree = FlureeBuilder::memory()
        .with_ledger_cache_config(LedgerManagerConfig::default())
        .build_memory();
    let ledger_id = "it/named-graph-update:main";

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
            let ledger = genesis_ledger(&fluree, ledger_id).await;

            // Transaction 1: Initial data in named graph
            let trig1 = r"
                @prefix ex: <http://example.org/> .
                @prefix schema: <http://schema.org/> .

                GRAPH <http://example.org/graphs/inventory> {
                    ex:widget ex:stock 100 .
                    ex:gadget ex:stock 50 .
                }
            ";

            let result1 = fluree
                .stage_owned(ledger)
                .upsert_turtle(trig1)
                .execute()
                .await
                .expect("tx1");
            assert_eq!(result1.receipt.t, 1);

            // Index transaction 1
            trigger_index_and_wait(&handle, ledger_id, result1.receipt.t).await;

            // Transaction 2: Update stock levels using graph().transact() API
            let trig2 = r"
                @prefix ex: <http://example.org/> .

                GRAPH <http://example.org/graphs/inventory> {
                    ex:widget ex:stock 75 .
                    ex:gadget ex:stock 60 .
                    ex:gizmo ex:stock 25 .
                }
            ";

            let result2 = fluree
                .graph(ledger_id)
                .transact()
                .upsert_turtle(trig2)
                .commit()
                .await
                .expect("tx2");
            assert_eq!(result2.receipt.t, 2);

            // Index transaction 2
            trigger_index_and_wait(&handle, ledger_id, result2.receipt.t).await;

            // Query current state (t=2) - should see updated values
            let inv_alias = format!("{ledger_id}#http://example.org/graphs/inventory");
            let ledger = fluree.ledger(ledger_id).await.expect("load ledger");

            let query = json!({
                "@context": {"ex": "http://example.org/"},
                "from": &inv_alias,
                "select": ["?item", "?stock"],
                "where": {"@id": "?item", "ex:stock": "?stock"},
                "orderBy": "?item"
            });

            let results = fluree
                .query_connection(&query)
                .await
                .expect("query current");
            let results = results.to_jsonld(&ledger.snapshot).expect("to_jsonld");
            let arr = results.as_array().expect("array");

            // Should have 3 items with updated stock
            assert_eq!(arr.len(), 3, "should have 3 items: {arr:?}");

            // Check widget has updated stock (75, not 100)
            let widget_row = arr.iter().find(|r| {
                r.as_array()
                    .map(|a| {
                        let s = a.first().and_then(|v| v.as_str()).unwrap_or("");
                        s == "http://example.org/widget" || s == "ex:widget"
                    })
                    .unwrap_or(false)
            });
            assert!(widget_row.is_some(), "should find widget");
            let widget_stock = widget_row
                .unwrap()
                .as_array()
                .and_then(|a| a.get(1))
                .and_then(serde_json::Value::as_i64);
            assert_eq!(widget_stock, Some(75), "widget should have updated stock");

            // Check gizmo exists (added in tx2)
            let gizmo_row = arr.iter().find(|r| {
                r.as_array()
                    .map(|a| a.first().and_then(|v| v.as_str()) == Some("http://example.org/gizmo"))
                    .unwrap_or(false)
            });
            let gizmo_row = gizmo_row.or_else(|| {
                arr.iter().find(|r| {
                    r.as_array()
                        .map(|a| a.first().and_then(|v| v.as_str()) == Some("ex:gizmo"))
                        .unwrap_or(false)
                })
            });
            assert!(gizmo_row.is_some(), "should find gizmo (added in tx2)");
        })
        .await;
}

#[tokio::test]
async fn test_named_graph_time_travel() {
    // Test time travel queries on named graphs.
    let fluree = FlureeBuilder::memory()
        .with_ledger_cache_config(LedgerManagerConfig::default())
        .build_memory();
    let ledger_id = "it/named-graph-time-travel:main";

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
            let ledger = genesis_ledger(&fluree, ledger_id).await;

            // Transaction 1: Initial prices
            let trig1 = r"
                @prefix ex: <http://example.org/> .

                GRAPH <http://example.org/graphs/pricing> {
                    ex:product1 ex:price 100 .
                    ex:product2 ex:price 200 .
                }
            ";

            let result1 = fluree
                .stage_owned(ledger)
                .upsert_turtle(trig1)
                .execute()
                .await
                .expect("tx1");
            assert_eq!(result1.receipt.t, 1);

            trigger_index_and_wait(&handle, ledger_id, result1.receipt.t).await;

            // Transaction 2: Price updates using graph().transact() API
            let trig2 = r"
                @prefix ex: <http://example.org/> .

                GRAPH <http://example.org/graphs/pricing> {
                    ex:product1 ex:price 150 .
                    ex:product2 ex:price 175 .
                }
            ";

            let result2 = fluree
                .graph(ledger_id)
                .transact()
                .upsert_turtle(trig2)
                .commit()
                .await
                .expect("tx2");
            assert_eq!(result2.receipt.t, 2);
            eprintln!("DEBUG tx2 flake_count: {}", result2.receipt.flake_count);

            trigger_index_and_wait(&handle, ledger_id, result2.receipt.t).await;

            let ledger = fluree.ledger(ledger_id).await.expect("load ledger");

            // Debug: Query current state via graph fragment syntax
            let query_debug = json!({
                "@context": {"ex": "http://example.org/"},
                "from": format!("{}#http://example.org/graphs/pricing", ledger_id),
                "select": ["?product", "?price"],
                "where": {"@id": "?product", "ex:price": "?price"},
                "orderBy": "?product"
            });
            let results_debug = fluree
                .query_connection(&query_debug)
                .await
                .expect("query debug");
            let results_debug = results_debug
                .to_jsonld(&ledger.snapshot)
                .expect("to_jsonld debug");
            eprintln!(
                "DEBUG current via fragment: {}",
                serde_json::to_string_pretty(&results_debug).unwrap()
            );

            // Debug: Query current state via structured from (no t)
            let query_debug2 = json!({
                "@context": {"ex": "http://example.org/"},
                "from": {"@id": ledger_id, "graph": "http://example.org/graphs/pricing"},
                "select": ["?product", "?price"],
                "where": {"@id": "?product", "ex:price": "?price"},
                "orderBy": "?product"
            });
            let results_debug2 = fluree
                .query_connection(&query_debug2)
                .await
                .expect("query debug2");
            let results_debug2 = results_debug2
                .to_jsonld(&ledger.snapshot)
                .expect("to_jsonld debug2");
            eprintln!(
                "DEBUG current via structured: {}",
                serde_json::to_string_pretty(&results_debug2).unwrap()
            );

            // Query at t=1 (original prices) using structured from object
            let query_t1 = json!({
                "@context": {"ex": "http://example.org/"},
                "from": {
                    "@id": ledger_id,
                    "t": 1,
                    "graph": "http://example.org/graphs/pricing"
                },
                "select": ["?product", "?price"],
                "where": {"@id": "?product", "ex:price": "?price"},
                "orderBy": "?product"
            });

            let results = fluree.query_connection(&query_t1).await.expect("query t=1");
            let results = results.to_jsonld(&ledger.snapshot).expect("to_jsonld");
            let arr = results.as_array().expect("array");

            assert_eq!(arr.len(), 2, "should have 2 products at t=1");

            // product1 should have original price 100
            // Note: results may use prefixed form "ex:product1" due to @context in query
            let p1_row = arr.iter().find(|r| {
                r.as_array()
                    .map(|a| {
                        let s = a.first().and_then(|v| v.as_str()).unwrap_or("");
                        s == "http://example.org/product1" || s == "ex:product1"
                    })
                    .unwrap_or(false)
            });
            let p1_price = p1_row
                .and_then(|r| r.as_array())
                .and_then(|a| a.get(1))
                .and_then(serde_json::Value::as_i64);
            assert_eq!(p1_price, Some(100), "product1 at t=1 should be 100");

            // Query at t=2 (updated prices)
            let query_t2 = json!({
                "@context": {"ex": "http://example.org/"},
                "from": {
                    "@id": ledger_id,
                    "t": 2,
                    "graph": "http://example.org/graphs/pricing"
                },
                "select": ["?product", "?price"],
                "where": {"@id": "?product", "ex:price": "?price"},
                "orderBy": "?product"
            });

            let results = fluree.query_connection(&query_t2).await.expect("query t=2");
            let results = results.to_jsonld(&ledger.snapshot).expect("to_jsonld");
            eprintln!(
                "DEBUG query_t2 results: {}",
                serde_json::to_string_pretty(&results).unwrap()
            );
            let arr = results.as_array().expect("array");

            // product1 should have updated price 150
            let p1_row = arr.iter().find(|r| {
                r.as_array()
                    .map(|a| {
                        let s = a.first().and_then(|v| v.as_str()).unwrap_or("");
                        s == "http://example.org/product1" || s == "ex:product1"
                    })
                    .unwrap_or(false)
            });
            let p1_price = p1_row
                .and_then(|r| r.as_array())
                .and_then(|a| a.get(1))
                .and_then(serde_json::Value::as_i64);
            assert_eq!(p1_price, Some(150), "product1 at t=2 should be 150");

            // Query current (should match t=2)
            let query_current = json!({
                "@context": {"ex": "http://example.org/"},
                "from": {
                    "@id": ledger_id,
                    "graph": "http://example.org/graphs/pricing"
                },
                "select": ["?product", "?price"],
                "where": {"@id": "?product", "ex:price": "?price"},
                "orderBy": "?product"
            });

            let results = fluree
                .query_connection(&query_current)
                .await
                .expect("query current");
            let results = results.to_jsonld(&ledger.snapshot).expect("to_jsonld");
            eprintln!(
                "DEBUG query_current results: {}",
                serde_json::to_string_pretty(&results).unwrap()
            );
            let arr = results.as_array().expect("array");

            let p1_row = arr.iter().find(|r| {
                r.as_array()
                    .map(|a| {
                        let s = a.first().and_then(|v| v.as_str()).unwrap_or("");
                        s == "http://example.org/product1" || s == "ex:product1"
                    })
                    .unwrap_or(false)
            });
            let p1_price = p1_row
                .and_then(|r| r.as_array())
                .and_then(|a| a.get(1))
                .and_then(serde_json::Value::as_i64);
            assert_eq!(p1_price, Some(150), "current product1 should be 150");
        })
        .await;
}

#[tokio::test]
async fn test_named_graph_retraction() {
    // Test that retractions work correctly in named graphs.
    let fluree = FlureeBuilder::memory()
        .with_ledger_cache_config(LedgerManagerConfig::default())
        .build_memory();
    let ledger_id = "it/named-graph-retract:main";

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
            let ledger = genesis_ledger(&fluree, ledger_id).await;

            // Transaction 1: Add data to named graph
            let trig1 = r"
                @prefix ex: <http://example.org/> .

                GRAPH <http://example.org/graphs/users> {
                    ex:alice ex:active true .
                    ex:bob ex:active true .
                    ex:carol ex:active true .
                }
            ";

            let result1 = fluree
                .stage_owned(ledger)
                .upsert_turtle(trig1)
                .execute()
                .await
                .expect("tx1");

            trigger_index_and_wait(&handle, ledger_id, result1.receipt.t).await;

            // Transaction 2: Delete bob from the named graph
            // Use JSON-LD delete with graph selector
            let delete_tx = json!({
                "@context": {"ex": "http://example.org/"},
                "delete": [{
                    "@id": "ex:bob",
                    "@graph": "http://example.org/graphs/users",
                    "ex:active": true
                }]
            });

            let ledger = fluree.ledger(ledger_id).await.expect("load ledger");
            let result2 = fluree.update(ledger, &delete_tx).await.expect("tx2");
            assert_eq!(result2.receipt.t, 2);

            trigger_index_and_wait(&handle, ledger_id, result2.receipt.t).await;

            let ledger = fluree.ledger(ledger_id).await.expect("load ledger");

            // Query current - should have alice and carol, but NOT bob
            let users_alias = format!("{ledger_id}#http://example.org/graphs/users");
            let query = json!({
                "@context": {"ex": "http://example.org/"},
                "from": &users_alias,
                "select": "?user",
                "where": {"@id": "?user", "ex:active": true},
                "orderBy": "?user"
            });

            let results = fluree
                .query_connection(&query)
                .await
                .expect("query current");
            let results = results.to_jsonld(&ledger.snapshot).expect("to_jsonld");
            let arr = results.as_array().expect("array");

            assert_eq!(
                arr.len(),
                2,
                "should have 2 active users after retraction: {arr:?}"
            );

            let user_ids: Vec<&str> = arr.iter().filter_map(|v| v.as_str()).collect();
            let has_user = |full: &str, prefixed: &str| {
                user_ids.contains(&full) || user_ids.contains(&prefixed)
            };
            assert!(
                has_user("http://example.org/alice", "ex:alice"),
                "alice should be active"
            );
            assert!(
                has_user("http://example.org/carol", "ex:carol"),
                "carol should be active"
            );
            assert!(
                !has_user("http://example.org/bob", "ex:bob"),
                "bob should NOT be active"
            );

            // Query at t=1 - should have all three
            let query_t1 = json!({
                "@context": {"ex": "http://example.org/"},
                "from": {
                    "@id": ledger_id,
                    "t": 1,
                    "graph": "http://example.org/graphs/users"
                },
                "select": "?user",
                "where": {"@id": "?user", "ex:active": true}
            });

            let results = fluree.query_connection(&query_t1).await.expect("query t=1");
            let results = results.to_jsonld(&ledger.snapshot).expect("to_jsonld");
            let arr = results.as_array().expect("array");

            assert_eq!(arr.len(), 3, "should have 3 active users at t=1: {arr:?}");
        })
        .await;
}

// =============================================================================
// PR-U3 — graph-management query-surface parity (transact builder / Txn IR)
// =============================================================================

/// Count the triples currently visible in named graph `iri` of `ledger`.
async fn count_in_graph(
    fluree: &fluree_db_api::Fluree,
    ledger: &fluree_db_api::LedgerState,
    iri: &str,
) -> usize {
    let sparql = format!("SELECT ?s ?p ?o WHERE {{ GRAPH <{iri}> {{ ?s ?p ?o }} }}");
    let result = support::query_sparql(fluree, ledger, &sparql)
        .await
        .expect("graph count query");
    let v = result.to_jsonld(&ledger.snapshot).expect("to_jsonld");
    match v.as_array() {
        Some(rows) => rows.len(),
        None => 0,
    }
}

/// PR-U3 query-surface parity (compliance case 2): the SPARQL 1.1 Update
/// graph-management verbs are a genuinely new *capability* (retract-all /
/// copy a whole graph), so they are exposed on the non-SPARQL transact surface
/// too — `Txn::clear_graph`/`drop_graph`/`copy_graph` (shared by the JSON-LD
/// and FQL transact paths, since all lower to the one `Txn` IR + staging).
/// This test drives that builder API directly (no SPARQL text) and asserts the
/// outcome is identical to the equivalent SPARQL `CLEAR`/`COPY GRAPH`.
#[tokio::test]
async fn test_graph_mgmt_transact_builder_parity() {
    let fluree = FlureeBuilder::memory().build_memory();
    let g1 = "http://example.org/g1";
    let g2 = "http://example.org/g2";
    let g3 = "http://example.org/g3";

    let seed = format!(
        r#"INSERT DATA {{
            GRAPH <{g1}> {{ <http://example.org/s1> <http://example.org/p> "in-g1" }}
            GRAPH <{g2}> {{ <http://example.org/s2> <http://example.org/p> "in-g2" }}
        }}"#
    );

    // --- Builder-API path: clear_graph + copy_graph via the Txn IR ---
    let ledger = genesis_ledger(&fluree, "it/graph-mgmt-parity-builder:main").await;
    let ledger = run_sparql_update(&fluree, ledger, &seed).await.ledger;
    assert_eq!(count_in_graph(&fluree, &ledger, g1).await, 1);
    assert_eq!(count_in_graph(&fluree, &ledger, g2).await, 1);

    // copy_graph(g1 -> g3): g3 gains g1's content.
    let ledger = fluree
        .stage_owned(ledger)
        .txn(Txn::copy_graph(g1, g3))
        .execute()
        .await
        .expect("Txn::copy_graph")
        .ledger;
    assert_eq!(
        count_in_graph(&fluree, &ledger, g3).await,
        1,
        "copy_graph copied g1 into g3"
    );

    // clear_graph(g1): g1 emptied, g2 and the g3 copy untouched.
    let ledger = fluree
        .stage_owned(ledger)
        .txn(Txn::clear_graph(g1))
        .execute()
        .await
        .expect("Txn::clear_graph")
        .ledger;
    assert_eq!(
        count_in_graph(&fluree, &ledger, g1).await,
        0,
        "clear_graph emptied g1"
    );
    assert_eq!(
        count_in_graph(&fluree, &ledger, g2).await,
        1,
        "g2 untouched"
    );
    assert_eq!(
        count_in_graph(&fluree, &ledger, g3).await,
        1,
        "g3 copy kept"
    );

    // --- SPARQL path: identical outcome for CLEAR GRAPH (parity) ---
    let ledger_s = genesis_ledger(&fluree, "it/graph-mgmt-parity-sparql:main").await;
    let ledger_s = run_sparql_update(&fluree, ledger_s, &seed).await.ledger;
    let ledger_s = run_sparql_update(&fluree, ledger_s, &format!("CLEAR GRAPH <{g1}>"))
        .await
        .ledger;
    assert_eq!(
        count_in_graph(&fluree, &ledger_s, g1).await,
        0,
        "SPARQL CLEAR GRAPH matches the builder clear_graph"
    );
    assert_eq!(count_in_graph(&fluree, &ledger_s, g2).await, 1);
}

/// Like [`run_sparql_update`] but returns the staging `Result` (mapped to its
/// error string) instead of `expect`-ing success — for negative tests that
/// assert an operation is *rejected*.
async fn try_run_sparql_update(
    fluree: &fluree_db_api::Fluree,
    ledger: fluree_db_api::LedgerState,
    sparql: &str,
) -> std::result::Result<(), String> {
    let parsed = fluree_db_sparql::parse_sparql(sparql);
    assert!(
        !parsed.has_errors(),
        "SPARQL parse errors: {:?}",
        parsed.diagnostics
    );
    let ast = parsed.ast.expect("SPARQL AST");
    let mut ns = fluree_db_transact::NamespaceRegistry::from_db(&ledger.snapshot);
    let txn = fluree_db_transact::lower_sparql_update_ast(
        &ast,
        &mut ns,
        fluree_db_transact::TxnOpts::default(),
    )
    .expect("lower SPARQL UPDATE to Txn IR");
    fluree
        .stage_owned(ledger)
        .txn(txn)
        .execute()
        .await
        .map(|_| ())
        .map_err(|e| e.to_string())
}

/// B2: graph-management (CLEAR/DROP/COPY/MOVE/ADD) must reject the reserved
/// system graphs — `#config` (g_id 2, seeds SHACL/uniqueness governance and
/// cross-ledger rules) and `#txn-meta` (g_id 1, commit metadata) — by IRI, the
/// same way the `Named`/`All` scope already filters them out by g_id. On
/// `burndown/wave-3` these operations silently retract governance / shred
/// commit metadata (CLEAR/DROP) or inject flakes into them (COPY/MOVE/ADD dest);
/// here every one must error. (Remove the guards and this test fails: the ops
/// succeed and mutate the reserved graphs.)
#[tokio::test]
async fn test_graph_mgmt_rejects_reserved_graph_targets() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "it/graph-mgmt-reserved:main";
    let config_iri = fluree_db_core::config_graph_iri(ledger_id);
    let txn_meta_iri = fluree_db_core::txn_meta_graph_iri(ledger_id);
    let g1 = "http://example.org/g1";

    // Seed one user graph so COPY/MOVE/ADD have a valid non-reserved end.
    let ledger = genesis_ledger(&fluree, ledger_id).await;
    let seed = format!(
        r#"INSERT DATA {{ GRAPH <{g1}> {{ <http://example.org/s> <http://example.org/p> "v" }} }}"#
    );
    let ledger = run_sparql_update(&fluree, ledger, &seed).await.ledger;

    // Reserved graph as CLEAR/DROP target, and as COPY/MOVE/ADD source AND
    // destination — every one must be refused. (`ledger.clone()` is a cheap
    // Arc bump; `stage_owned` consumes it, so each attempt gets its own.)
    let reserved_cases = [
        format!("CLEAR GRAPH <{config_iri}>"),
        format!("DROP GRAPH <{config_iri}>"),
        format!("CLEAR GRAPH <{txn_meta_iri}>"),
        format!("DROP GRAPH <{txn_meta_iri}>"),
        format!("COPY <{g1}> TO <{config_iri}>"), // reserved destination
        format!("MOVE <{g1}> TO <{txn_meta_iri}>"), // reserved destination
        format!("COPY <{config_iri}> TO <{g1}>"), // reserved source
        format!("ADD <{txn_meta_iri}> TO <{g1}>"), // reserved source
    ];
    for sparql in reserved_cases {
        let err = try_run_sparql_update(&fluree, ledger.clone(), &sparql)
            .await
            .expect_err(&format!("reserved-graph op must be rejected: {sparql}"));
        assert!(
            err.contains("reserved system graph"),
            "expected a reserved-graph rejection for `{sparql}`, got: {err}"
        );
    }

    // Control: the same verbs against a normal user graph still succeed, so the
    // guard rejects the reserved graphs specifically, not graph-management.
    try_run_sparql_update(&fluree, ledger.clone(), &format!("CLEAR GRAPH <{g1}>"))
        .await
        .expect("CLEAR of a user graph must still succeed");
}

/// O5 (#1467): COPY/MOVE/ADD of a graph containing edge annotations
/// (`f:reifies*` flakes) now re-homes the `f:reifiesGraph` anchor instead of
/// rejecting the transfer. This is the **default→named** case — the only one
/// SPARQL UPDATE can seed (`{| |}` annotation tails inside a `GRAPH` block are
/// rejected pre-expansion, so named-source annotations live in
/// `it_edge_annotations.rs`). A default-graph annotation carries NO anchor
/// flake, so the fix SYNTHESIZES one pointing at the dest graph; without it,
/// `EdgeKey::from_reifies_facts` would decode `g == None != flake-level g` and
/// both readers (JSON-LD hydration + attachment indexer) would silently drop
/// the annotation. (On `burndown/wave-3` this errored with "edge annotations".)
#[tokio::test]
async fn test_graph_mgmt_transfers_default_annotation_to_named() {
    let fluree = FlureeBuilder::memory().build_memory();
    let g2 = "http://example.org/g2";
    let seed = r#"PREFIX ex: <http://example.org/>
INSERT DATA {
  ex:alice ex:worksFor ex:acme {| ex:role "Engineer" |} .
}"#;

    // Each verb gets a fresh ledger (MOVE is destructive on the source).
    for (verb, source_kept) in [("COPY", true), ("ADD", true), ("MOVE", false)] {
        let ledger_id = format!("it/graph-mgmt-xfer-{}:main", verb.to_lowercase());
        let ledger = genesis_ledger(&fluree, &ledger_id).await;
        let ledger = run_sparql_update(&fluree, ledger, seed).await.ledger;

        let sparql = format!("{verb} DEFAULT TO <{g2}>");
        let ledger = run_sparql_update(&fluree, ledger, &sparql).await.ledger;

        // Rigorous correctness gate: the dest bundle must decode via the exact
        // reader path (`from_reifies_facts`) with the synthesized anchor
        // resolving `g == dest`. A GraphMismatch here is the silent-drop bug.
        let g2_id = ledger
            .snapshot
            .graph_registry
            .assigned_graph_id(g2)
            .expect("dest graph registered after transfer");
        let dest_keys =
            support::decode_annotations_for_subject(&ledger, g2_id, "http://example.org/alice")
                .await;
        assert_eq!(
            dest_keys.len(),
            1,
            "{verb}: exactly one re-homed annotation in dest graph"
        );
        let g2_sid = ledger
            .snapshot
            .encode_iri(g2)
            .expect("encode dest graph IRI");
        assert_eq!(
            dest_keys[0].g,
            Some(g2_sid),
            "{verb}: decoded f:reifiesGraph anchor must name the dest graph"
        );

        // User-facing surface parity: SPARQL annotation-tail scoped to <g2>.
        assert_eq!(
            sparql_annotation_role(&fluree, &ledger, Some(g2))
                .await
                .as_deref(),
            Some("Engineer"),
            "{verb}: annotation must be queryable in dest graph <{g2}>"
        );

        // Source (default graph): kept for COPY/ADD, gone for MOVE.
        let src_keys =
            support::decode_annotations_for_subject(&ledger, 0, "http://example.org/alice").await;
        if source_kept {
            assert_eq!(src_keys.len(), 1, "{verb}: source annotation must remain");
            assert_eq!(
                src_keys[0].g, None,
                "{verb}: source stays in the default graph"
            );
            assert_eq!(
                sparql_annotation_role(&fluree, &ledger, None)
                    .await
                    .as_deref(),
                Some("Engineer"),
                "{verb}: source annotation stays queryable"
            );
        } else {
            assert!(
                src_keys.is_empty(),
                "MOVE must remove the source annotation"
            );
        }
    }

    // Control: COPY of an annotation-free graph still succeeds.
    let ledger_id = "it/graph-mgmt-xfer-control:main";
    let ledger = genesis_ledger(&fluree, ledger_id).await;
    let plain_iri = "http://example.org/plain";
    let plain = format!(
        r#"INSERT DATA {{ GRAPH <{plain_iri}> {{ <http://example.org/s> <http://example.org/p> "v" }} }}"#
    );
    let ledger = run_sparql_update(&fluree, ledger, &plain).await.ledger;
    try_run_sparql_update(
        &fluree,
        ledger.clone(),
        &format!("COPY <{plain_iri}> TO <http://example.org/plain-copy>"),
    )
    .await
    .expect("COPY of an annotation-free graph must still succeed");
}

/// The `ex:role` of the annotation on `ex:alice ex:worksFor ex:acme`, queried
/// through the SPARQL annotation-tail surface. `graph_iri = None` targets the
/// default graph; `Some(iri)` wraps the pattern in a `GRAPH` block.
async fn sparql_annotation_role(
    fluree: &fluree_db_api::Fluree,
    ledger: &fluree_db_api::LedgerState,
    graph_iri: Option<&str>,
) -> Option<String> {
    let inner = "ex:alice ex:worksFor ex:acme {| ex:role ?role |}";
    let sparql = match graph_iri {
        Some(g) => format!(
            "PREFIX ex: <http://example.org/> SELECT ?role WHERE {{ GRAPH <{g}> {{ {inner} }} }}"
        ),
        None => {
            format!("PREFIX ex: <http://example.org/> SELECT ?role WHERE {{ {inner} }}")
        }
    };
    let result = support::query_sparql(fluree, ledger, &sparql)
        .await
        .expect("annotation-tail query");
    let json = result
        .to_sparql_json(&ledger.snapshot)
        .expect("sparql json");
    json["results"]["bindings"]
        .as_array()
        .and_then(|b| b.first())
        .and_then(|row| row["role"]["value"].as_str())
        .map(String::from)
}

/// Graph management runs the SAME enforce_modify_policies as any other
/// transaction — the policy is NOT bypassed on the whole-graph scan/re-home
/// path (stage.rs:1270-1275, a reviewer-praised load-bearing invariant).
/// Regression-lock for the new path: no prior test exercised a graph-mgmt verb
/// under a modify PolicyContext (it_policy_named_graphs covers only query/insert).
/// Passes on both wave-3 and this branch (the gate already exists); this pins it.
#[tokio::test]
async fn test_graph_mgmt_honors_modify_policy() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "it/graph-mgmt-policy:main";
    let ledger = genesis_ledger(&fluree, ledger_id).await;

    // One plain triple in the default graph (a schema triple is judged alike:
    // `test_clear_default_schema_flakes_follow_modify_policy`).
    let ledger = run_sparql_update(
        &fluree,
        ledger,
        r#"INSERT DATA { <http://example.org/s> <http://example.org/p> "v" }"#,
    )
    .await
    .ledger;

    // View-only, default-deny policy: modifying any flake is forbidden.
    let policy = json!([{
        "@id": "ex:viewOnly",
        "f:action": [{"@id": "f:view"}],
        "f:allow": true
    }]);
    let qc_opts = fluree_db_api::GovernanceOptions {
        policy: Some(policy),
        default_allow: Some(false),
        ..Default::default()
    };
    let policy_ctx = fluree_db_api::policy_builder::build_policy_context_from_opts(
        &ledger.snapshot,
        ledger.novelty.as_ref(),
        Some(ledger.novelty.as_ref()),
        ledger.t(),
        &qc_opts,
        &[0],
    )
    .await
    .expect("build policy context");

    // CLEAR DEFAULT retracts the seeded flake; enforce_modify_policies must
    // REJECT it under the view-only policy (policy not bypassed on graph-mgmt).
    let result = fluree
        .stage_owned(ledger.clone())
        .txn(Txn::clear_default_graph())
        .policy(policy_ctx)
        .execute()
        .await;
    assert!(
        result.is_err(),
        "CLEAR under a view-only modify policy must be rejected, not bypassed"
    );

    // The rejected CLEAR did not commit — the flake is intact.
    let survived = support::query_sparql(
        &fluree,
        &ledger,
        "SELECT ?p WHERE { <http://example.org/s> ?p ?o }",
    )
    .await
    .expect("post-clear query")
    .to_jsonld(&ledger.snapshot)
    .expect("to_jsonld");
    let surviving_rows = match survived.as_array() {
        Some(rows) => rows.len(),
        None => 0,
    };
    assert_eq!(
        surviving_rows, 1,
        "policy-rejected CLEAR must leave the flake intact, got: {survived:?}"
    );
}

/// O3: a graph-management transfer (ADD/COPY/MOVE) whose SOURCE graph was never
/// registered — a typo'd or never-written IRI — must error (SPARQL 1.1 Update
/// §3.2), not silently empty the destination. On `burndown/wave-3` the missing
/// source resolves to `None`, scans as empty, and COPY/MOVE clear the entire
/// destination and copy nothing back in, so `COPY <typo> TO <important>`
/// silently destroys `<important>` (data loss). Here every non-SILENT transfer
/// from a missing source is refused and the destination is preserved.
///
/// The additive-only registry (roadmap D-6) keeps a never-registered source
/// (`None` → error) distinguishable from an emptied-but-registered source
/// (`Some(g_id)` → a legitimate empty source that proceeds); the control at the
/// end pins that distinction, so the guard rejects typos specifically, not
/// every empty source.
///
/// (Remove the source-resolution guard and this test fails: the non-SILENT
/// COPY/MOVE/ADD succeed and the destination is emptied — the wave-3 bug.)
#[tokio::test]
async fn test_graph_mgmt_missing_source_errors() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "it/graph-mgmt-missing-source:main";
    let dest = "http://example.org/important";
    let missing = "http://example.org/typo"; // never registered

    // Seed only the destination; the source IRI is never written, so it is
    // never entered into the graph registry (resolves to `None` at staging).
    let ledger = genesis_ledger(&fluree, ledger_id).await;
    let seed = format!(
        r#"INSERT DATA {{ GRAPH <{dest}> {{
            <http://example.org/s1> <http://example.org/p> "a" .
            <http://example.org/s2> <http://example.org/p> "b"
        }} }}"#
    );
    let ledger = run_sparql_update(&fluree, ledger, &seed).await.ledger;
    let before = count_in_graph(&fluree, &ledger, dest).await;
    assert_eq!(before, 2, "destination seeded with two triples");

    // Every non-SILENT transfer verb from the missing source must error, and
    // the destination must be left intact — the rejected txn never commits, so
    // the pre-txn snapshot still holds the data. (`ledger.clone()` is a cheap
    // Arc bump; `stage_owned` consumes it, so each attempt gets its own.)
    for verb in ["COPY", "MOVE", "ADD"] {
        let sparql = format!("{verb} <{missing}> TO <{dest}>");
        let err = try_run_sparql_update(&fluree, ledger.clone(), &sparql)
            .await
            .expect_err(&format!("{verb} from a missing source must be rejected"));
        assert!(
            err.contains("does not exist"),
            "expected a missing-source rejection for `{sparql}`, got: {err}"
        );
        assert_eq!(
            count_in_graph(&fluree, &ledger, dest).await,
            before,
            "destination must be preserved after the rejected `{sparql}`"
        );
    }

    // SILENT opts into the clear-and-copy-nothing behavior: no error, and the
    // destination is emptied (COPY overwrites it with the missing source's
    // empty contents). The user asked to ignore the missing source.
    let ledger_silent = run_sparql_update(
        &fluree,
        ledger.clone(),
        &format!("COPY SILENT <{missing}> TO <{dest}>"),
    )
    .await
    .ledger;
    assert_eq!(
        count_in_graph(&fluree, &ledger_silent, dest).await,
        0,
        "COPY SILENT from a missing source clears the destination (opted in)"
    );

    // Control: a source graph that WAS registered and then emptied (CLEAR keeps
    // it in the additive-only registry, D-6) is a legitimate empty source, so
    // COPY from it must NOT error — distinguishing it from the never-registered
    // case above and proving the guard rejects typos specifically, not every
    // empty source. Uses an independent ledger so the committed SILENT case
    // above does not advance this scenario's head.
    let src = "http://example.org/src";
    let ledger_ctl = genesis_ledger(&fluree, "it/graph-mgmt-empty-source:main").await;
    let seed_ctl = format!(
        r#"INSERT DATA {{
            GRAPH <{src}> {{ <http://example.org/x> <http://example.org/p> "seed" }}
            GRAPH <{dest}> {{ <http://example.org/s1> <http://example.org/p> "a" }}
        }}"#
    );
    let ledger_ctl = run_sparql_update(&fluree, ledger_ctl, &seed_ctl)
        .await
        .ledger;
    // Empty the source but keep it registered.
    let ledger_ctl = run_sparql_update(&fluree, ledger_ctl, &format!("CLEAR GRAPH <{src}>"))
        .await
        .ledger;
    assert_eq!(
        count_in_graph(&fluree, &ledger_ctl, src).await,
        0,
        "source graph emptied but still registered"
    );
    // Registered-but-empty source: COPY proceeds without error (run_sparql_update
    // `expect`s staging success, so a spurious rejection would panic here) and
    // overwrites the destination with the empty source (dest: 1 -> 0).
    let ledger_ctl = run_sparql_update(&fluree, ledger_ctl, &format!("COPY <{src}> TO <{dest}>"))
        .await
        .ledger;
    assert_eq!(
        count_in_graph(&fluree, &ledger_ctl, dest).await,
        0,
        "COPY from a legitimately empty (registered) source clears the destination without error"
    );
}

/// Count the DEFAULT-graph triples visible to a plain (ambient) query.
async fn count_in_default(
    fluree: &fluree_db_api::Fluree,
    ledger: &fluree_db_api::LedgerState,
) -> usize {
    let result = support::query_sparql(fluree, ledger, "SELECT ?s ?p ?o WHERE { ?s ?p ?o }")
        .await
        .expect("default-graph count query");
    let v = result.to_jsonld(&ledger.snapshot).expect("to_jsonld");
    match v.as_array() {
        Some(rows) => rows.len(),
        None => 0,
    }
}

/// SPARQL 1.1 §13.2.1 (via Update §3.1.3): `USING NAMED` without a plain
/// `USING` gives the WHERE dataset an EMPTY default graph — a default-scoped
/// WHERE pattern binds nothing. Before the fix, default-graph selection fell
/// through to the ledger's real default graph, so
/// `DELETE { ?s ?p ?o } USING NAMED <h> WHERE { ?s ?p ?o }` deleted the whole
/// default graph (the same over-reach class as #1441, one clause over).
/// (Remove the `where_default_is_empty` arm in stage.rs and the first
/// assertion fails: the default graph is emptied.)
#[tokio::test]
async fn test_using_named_only_where_default_graph_is_empty() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "it/using-named-only:main";
    let h = "http://example.org/h";
    let ledger = genesis_ledger(&fluree, ledger_id).await;
    let seed = format!(
        r#"INSERT DATA {{
            <http://example.org/s1> <http://example.org/p> "a" .
            <http://example.org/s2> <http://example.org/p> "b" .
            GRAPH <{h}> {{ <http://example.org/s3> <http://example.org/p> "c" }}
        }}"#
    );
    let ledger = run_sparql_update(&fluree, ledger, &seed).await.ledger;
    assert_eq!(count_in_default(&fluree, &ledger).await, 2);
    assert_eq!(count_in_graph(&fluree, &ledger, h).await, 1);

    // USING NAMED only + default-scoped WHERE: binds nothing, deletes nothing.
    let ledger = run_sparql_update(
        &fluree,
        ledger,
        &format!("DELETE {{ ?s ?p ?o }} USING NAMED <{h}> WHERE {{ ?s ?p ?o }}"),
    )
    .await
    .ledger;
    assert_eq!(
        count_in_default(&fluree, &ledger).await,
        2,
        "USING NAMED-only WHERE must see an EMPTY default graph, not the real one"
    );
    assert_eq!(count_in_graph(&fluree, &ledger, h).await, 1);

    // The named set is still visible: an explicit GRAPH block over the USING
    // NAMED graph matches and deletes from it.
    let ledger = run_sparql_update(
        &fluree,
        ledger,
        &format!(
            "DELETE {{ GRAPH <{h}> {{ ?s ?p ?o }} }} USING NAMED <{h}> \
             WHERE {{ GRAPH <{h}> {{ ?s ?p ?o }} }}"
        ),
    )
    .await
    .ledger;
    assert_eq!(count_in_graph(&fluree, &ledger, h).await, 0);
    assert_eq!(count_in_default(&fluree, &ledger).await, 2);

    // Control: the no-USING ambient path is untouched — a plain DELETE WHERE
    // over the default graph still matches it.
    let ledger = run_sparql_update(&fluree, ledger, "DELETE { ?s ?p ?o } WHERE { ?s ?p ?o }")
        .await
        .ledger;
    assert_eq!(count_in_default(&fluree, &ledger).await, 0);
}

/// An update's WHERE reads a `USING NAMED` (JSON-LD `fromNamed`) graph by any
/// name a graph position of the ledger gives it, as a WHERE with no dataset
/// does: `L#<g>` in any spelling of `L` is `<g>`, and `L` is `L:main`, the
/// default graph. Spelled differently from the dataset, the `GRAPH` block
/// matched nothing, silently. A graph outside the dataset stays outside it.
#[tokio::test]
async fn test_where_dataset_reads_a_named_graph_by_any_of_its_names() {
    let fluree = FlureeBuilder::memory().build_memory();
    let l = "it/where-dataset-names";
    let ledger_id = format!("{l}:main");
    let g = "http://example.org/g";
    let seed = format!(
        r#"PREFIX ex: <http://example.org/>
           INSERT DATA {{ ex:s1 ex:p "default" . GRAPH <{g}> {{ ex:s2 ex:p "in g" }} }}"#
    );
    let mut ledger = run_sparql_update(&fluree, genesis_ledger(&fluree, &ledger_id).await, &seed)
        .await
        .ledger;

    let cases: Vec<(String, String, Vec<&str>)> = vec![
        (format!("{l}:main#{g}"), g.to_string(), vec!["in g"]),
        (
            format!("{l}#{g}"),
            format!("urn:fluree:{l}:main#{g}"),
            vec!["in g"],
        ),
        (g.to_string(), format!("{l}#{g}"), vec!["in g"]),
        (format!("{l}:main"), l.to_string(), vec!["default"]),
        (l.to_string(), format!("{l}:main"), vec!["default"]),
        (g.to_string(), l.to_string(), vec![]),
        (format!("{l}:main"), format!("{l}#{g}"), vec![]),
    ];
    for (i, (named, graph, expected)) in cases.iter().enumerate() {
        let sparql = format!(
            "PREFIX ex: <http://example.org/> INSERT {{ ex:hit{i} ex:found ?o }} \
             USING NAMED <{named}> WHERE {{ GRAPH <{graph}> {{ ?s ex:p ?o }} }}"
        );
        ledger = run_sparql_update(&fluree, ledger, &sparql).await.ledger;
        let jsonld = json!({
            "@context": {"ex": "http://example.org/"},
            "fromNamed": [named],
            "where": [["graph", graph, {"@id": "?s", "ex:p": "?o"}]],
            "insert": {"@id": format!("ex:jsonld-hit{i}"), "ex:found": "?o"}
        });
        ledger = fluree
            .update(ledger, &jsonld)
            .await
            .unwrap_or_else(|e| panic!("{jsonld}: {e}"))
            .ledger;
        for hit in [format!("hit{i}"), format!("jsonld-hit{i}")] {
            let found = format!(
                "PREFIX ex: <http://example.org/> SELECT ?o WHERE {{ ex:{hit} ex:found ?o }}"
            );
            let rows = support::query_sparql(&fluree, &ledger, &found)
                .await
                .expect("read the update's writes")
                .to_jsonld(&ledger.snapshot)
                .expect("jsonld");
            let got: Vec<&str> = rows
                .as_array()
                .expect("rows")
                .iter()
                .map(|row| {
                    let v = row.as_array().and_then(|r| r.first()).unwrap_or(row);
                    v.as_str().unwrap_or_else(|| panic!("{hit}: {rows}"))
                })
                .collect();
            assert_eq!(
                &got, expected,
                "{hit}: USING NAMED <{named}> WHERE GRAPH <{graph}>"
            );
        }
    }
}

/// An update's WHERE dataset that lists one graph twice, by two of its names
/// (`USING NAMED <g> USING NAMED <L:main#g>`, or the JSON-LD `fromNamed`
/// twin), holds it once: `GRAPH ?g` binds each solution once, under the first
/// name, where it used to bind it under both.
#[tokio::test]
async fn test_where_dataset_holds_a_graph_listed_twice_once() {
    let fluree = FlureeBuilder::memory().build_memory();
    let l = "wdtwice";
    let g = "http://example.org/g";
    let seed = format!(
        r#"PREFIX ex: <http://example.org/>
           INSERT DATA {{ ex:s1 ex:p "default" . GRAPH <{g}> {{ ex:s2 ex:p "in g" }} }}"#
    );
    let mut ledger = run_sparql_update(
        &fluree,
        genesis_ledger(&fluree, &format!("{l}:main")).await,
        &seed,
    )
    .await
    .ledger;
    let cases = [
        (g.to_string(), format!("{l}:main#{g}")),
        (format!("{l}#{g}"), g.to_string()),
        (format!("{l}:main"), l.to_string()),
    ];
    for (i, (first, second)) in cases.iter().enumerate() {
        let sparql = format!(
            "PREFIX ex: <http://example.org/> INSERT {{ ex:hit{i} ex:graph ?name }} \
             USING NAMED <{first}> USING NAMED <{second}> \
             WHERE {{ GRAPH ?g {{ ?s ex:p ?o }} BIND(STR(?g) AS ?name) }}"
        );
        ledger = run_sparql_update(&fluree, ledger, &sparql).await.ledger;
        let jsonld = json!({
            "@context": {"ex": "http://example.org/"},
            "fromNamed": [first, second],
            "where": [
                ["graph", "?g", {"@id": "?s", "ex:p": "?o"}],
                ["bind", "?name", "(str ?g)"]
            ],
            "insert": {"@id": format!("ex:jsonld-hit{i}"), "ex:graph": "?name"}
        });
        ledger = fluree
            .update(ledger, &jsonld)
            .await
            .unwrap_or_else(|e| panic!("{jsonld}: {e}"))
            .ledger;
        for hit in [format!("hit{i}"), format!("jsonld-hit{i}")] {
            let found = format!(
                "SELECT ?g WHERE {{ <http://example.org/{hit}> <http://example.org/graph> ?g }}"
            );
            let rows = support::query_sparql(&fluree, &ledger, &found)
                .await
                .expect("read the update's writes")
                .to_jsonld(&ledger.snapshot)
                .expect("jsonld");
            let got: Vec<String> = rows
                .as_array()
                .expect("rows")
                .iter()
                .map(|row| {
                    let v = row.as_array().and_then(|r| r.first()).unwrap_or(row);
                    v.as_str()
                        .or_else(|| v["@id"].as_str())
                        .unwrap_or_else(|| panic!("{hit}: {rows}"))
                        .to_string()
                })
                .collect();
            assert_eq!(
                got,
                std::slice::from_ref(first),
                "{hit}: USING NAMED <{first}> USING NAMED <{second}> binds ?g once"
            );
        }
    }
}

/// A JSON-LD update's `fromNamed` alias that a graph position of the ledger
/// reads as another listed graph is refused: `GRAPH <alias>` would read the
/// aliased graph while every other name of that graph reads the listed one.
/// An alias that names its own graph in another spelling, or a graph outside
/// the list, names one graph and is kept.
#[tokio::test]
async fn test_where_dataset_alias_naming_another_listed_graph_is_refused() {
    let fluree = FlureeBuilder::memory().build_memory();
    let l = "wdalias";
    let g1 = "http://example.org/g1";
    let g2 = "http://example.org/g2";
    let seed = format!(
        r#"PREFIX ex: <http://example.org/>
           INSERT DATA {{ GRAPH <{g1}> {{ ex:a ex:p "in g1" }} GRAPH <{g2}> {{ ex:b ex:p "in g2" }} }}"#
    );
    let mut ledger = run_sparql_update(
        &fluree,
        genesis_ledger(&fluree, &format!("{l}:main")).await,
        &seed,
    )
    .await
    .ledger;

    for alias in [format!("{l}:main#{g2}"), format!("urn:fluree:{l}#{g2}")] {
        let txn = json!({
            "@context": {"ex": "http://example.org/"},
            "fromNamed": [{"graph": g1, "alias": alias}, g2],
            "where": [["graph", alias, {"@id": "?s", "ex:p": "?o"}]],
            "insert": {"@id": "ex:out", "ex:saw": "?o"}
        });
        let err = fluree
            .update(ledger.clone(), &txn)
            .await
            .expect_err(&txn.to_string());
        assert_eq!(err.status_code(), 400, "{txn}: {err}");
        assert!(
            err.to_string().contains(&format!(
                "alias \"{alias}\" of <{g1}> is another name of <{g2}>"
            )),
            "{txn}: {err}"
        );
    }

    for (i, (alias, listed, expected)) in [
        (format!("{l}#{g1}"), vec![g2], "in g1"),
        (format!("{l}:main#{g2}"), vec![], "in g1"),
    ]
    .into_iter()
    .enumerate()
    {
        let mut from_named = vec![json!({"graph": g1, "alias": alias})];
        from_named.extend(listed.into_iter().map(|g| json!(g)));
        let txn = json!({
            "@context": {"ex": "http://example.org/"},
            "fromNamed": from_named,
            "where": [["graph", alias, {"@id": "?s", "ex:p": "?o"}]],
            "insert": {"@id": format!("ex:out{i}"), "ex:saw": "?o"}
        });
        ledger = fluree
            .update(ledger, &txn)
            .await
            .unwrap_or_else(|e| panic!("{txn}: {e}"))
            .ledger;
        let found =
            format!("PREFIX ex: <http://example.org/> SELECT ?o WHERE {{ ex:out{i} ex:saw ?o }}");
        let rows = support::query_sparql(&fluree, &ledger, &found)
            .await
            .expect("read the update's writes")
            .to_jsonld(&ledger.snapshot)
            .expect("jsonld");
        assert_eq!(rows, json!([[expected]]), "{txn}");
    }
}

const UNKNOWN_CASE_G1: &str = "http://example.org/g1";
const UNKNOWN_CASE_NEWG: &str = "http://example.org/newg";

/// Default graph `ex:a ex:v "d1" . ex:b ex:v "d2"`; `<g1>` holds `ex:c ex:v "g1"`.
fn unknown_graph_seed() -> String {
    format!(
        r#"PREFIX ex: <http://example.org/>
           INSERT DATA {{
               ex:a ex:v "d1" . ex:b ex:v "d2" .
               GRAPH <{UNKNOWN_CASE_G1}> {{ ex:c ex:v "g1" }}
           }}"#
    )
}

/// Where the triples are: default-graph `ex:v` and `ex:w`, `<g1>`, `<newg>`
/// and `#config`; and whether a named graph is registered under the ledger's
/// own address. A query's `GRAPH ?g` does not list a graph named by the
/// canonical ledger id, so the registry is the witness.
async fn unknown_graph_state(
    fluree: &fluree_db_api::Fluree,
    ledger: &fluree_db_api::LedgerState,
    ledger_id: &str,
) -> ([usize; 5], bool) {
    let rows = |sparql: String| async move {
        let result = support::query_sparql(fluree, ledger, &sparql)
            .await
            .expect("count query");
        let v = result.to_jsonld(&ledger.snapshot).expect("to_jsonld");
        v.as_array().map_or(0, Vec::len)
    };
    let ex = "PREFIX ex: <http://example.org/> ";
    let config = fluree_db_core::config_graph_iri(ledger_id);
    let counts = [
        rows(format!("{ex}SELECT ?s ?o WHERE {{ ?s ex:v ?o }}")).await,
        rows(format!("{ex}SELECT ?s ?o WHERE {{ ?s ex:w ?o }}")).await,
        count_in_graph(fluree, ledger, UNKNOWN_CASE_G1).await,
        count_in_graph(fluree, ledger, UNKNOWN_CASE_NEWG).await,
        rows(format!(
            "SELECT ?s ?p ?o FROM <{config}> WHERE {{ ?s ?p ?o }}"
        ))
        .await,
    ];
    let address = [ledger_id.to_string(), format!("urn:fluree:{ledger_id}")];
    let registered = ledger
        .snapshot
        .graph_registry
        .iter_entries()
        .any(|(_, iri)| address.iter().any(|a| a == iri));
    (counts, registered)
}

/// SPARQL 1.1 Update §3.1.3 with Query §13.2: a lone `USING <g>` or `WITH <g>`
/// naming a graph this ledger does not have gives the WHERE an EMPTY default
/// graph. It fell back to g_id 0, so the WHERE read, and a DELETE emptied, the
/// ledger's real default graph. Controls: two unknown `USING` graphs (already
/// an empty union), a registered `USING` graph, and the ledger's own id, which
/// names its default graph (the within-ledger `FROM` convention, D-3).
///
/// `WITH <LEDGER>` names the default graph for the templates as well as for
/// the WHERE: it reads and writes the ledger's default graph, and no named
/// graph is registered under the address. `WITH` of a `#config` fragment is
/// not the address and writes the config graph. Each case runs on its own
/// indexed ledger, so the WHERE reads through the binary index.
#[tokio::test]
async fn test_using_or_with_an_unknown_graph_reads_an_empty_default_graph() {
    let fluree = FlureeBuilder::memory()
        .with_ledger_cache_config(LedgerManagerConfig::default())
        .build_memory();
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
            let ex = "PREFIX ex: <http://example.org/> ";
            let (g1, newg) = (UNKNOWN_CASE_G1, UNKNOWN_CASE_NEWG);
            // (case, update, expected (default ex:v, default ex:w, g1, newg,
            // #config) triples after it). `LEDGER` stands for the case's own
            // ledger id.
            let cases = [
                (
                    "USING an unknown graph",
                    format!(
                        "{ex}DELETE {{ ?s ex:v ?o }} USING <http://example.org/typo> \
                         WHERE {{ ?s ex:v ?o }}"
                    ),
                    [2, 0, 1, 0, 0],
                ),
                (
                    "WITH an unknown graph",
                    format!("{ex}WITH <{newg}> INSERT {{ ?s ex:copy ?o }} WHERE {{ ?s ex:v ?o }}"),
                    [2, 0, 1, 0, 0],
                ),
                (
                    "WITH this ledger's id",
                    format!(
                        "{ex}WITH <LEDGER> DELETE {{ ?s ex:v ?o }} INSERT {{ ?s ex:w ?o }} \
                         WHERE {{ ?s ex:v ?o }}"
                    ),
                    [0, 2, 1, 0, 0],
                ),
                (
                    "WITH this ledger's urn:fluree: address",
                    format!(
                        "{ex}WITH <urn:fluree:LEDGER> DELETE {{ ?s ex:v ?o }} \
                         INSERT {{ ?s ex:w ?o }} WHERE {{ ?s ex:v ?o }}"
                    ),
                    [0, 2, 1, 0, 0],
                ),
                (
                    "control: USING two unknown graphs",
                    format!(
                        "{ex}DELETE {{ ?s ex:v ?o }} USING <http://example.org/t1> \
                         USING <http://example.org/t2> WHERE {{ ?s ex:v ?o }}"
                    ),
                    [2, 0, 1, 0, 0],
                ),
                (
                    "control: USING a registered graph",
                    format!(
                        "{ex}DELETE {{ GRAPH <{g1}> {{ ?s ex:v ?o }} }} USING <{g1}> \
                         WHERE {{ ?s ex:v ?o }}"
                    ),
                    [2, 0, 0, 0, 0],
                ),
                (
                    "control: USING this ledger's id (D-3)",
                    format!("{ex}DELETE {{ ?s ex:v ?o }} USING <LEDGER> WHERE {{ ?s ex:v ?o }}"),
                    [0, 0, 1, 0, 0],
                ),
                (
                    "control: WITH a #config fragment is not the ledger's address",
                    format!(
                        "{ex}WITH <urn:fluree:LEDGER#config> \
                         INSERT {{ ex:c ex:note \"cfg\" }} WHERE {{ }}"
                    ),
                    [2, 0, 1, 0, 1],
                ),
            ];

            let mut failures = Vec::new();
            for (i, (case, update, expected)) in cases.into_iter().enumerate() {
                let ledger_id = format!("it/using-unknown-graph-{i}:main");
                let seeded = run_sparql_update(
                    &fluree,
                    genesis_ledger(&fluree, &ledger_id).await,
                    &unknown_graph_seed(),
                )
                .await;
                trigger_index_and_wait(&handle, &ledger_id, seeded.receipt.t).await;
                let ledger = fluree
                    .ledger(&ledger_id)
                    .await
                    .expect("load indexed ledger");
                let update = update.replace("LEDGER", &ledger_id);
                let ledger = match run_sparql_update_result(&fluree, ledger, &update).await {
                    Ok(result) => result.ledger,
                    Err(e) => {
                        failures.push(format!("{case}: update failed: {e}"));
                        continue;
                    }
                };
                let (got, registered) = unknown_graph_state(&fluree, &ledger, &ledger_id).await;
                if got != expected {
                    failures.push(format!(
                        "{case}: (default ex:v, default ex:w, g1, newg, #config) = {got:?}, \
                         expected {expected:?}"
                    ));
                }
                if registered {
                    failures.push(format!(
                        "{case}: a named graph was registered under the ledger's address"
                    ));
                }
            }
            assert!(failures.is_empty(), "\n{}", failures.join("\n"));
        })
        .await;
}

/// JSON-LD twin: `from` (the `USING` equivalent) or a top-level `graph` (the
/// `WITH` equivalent) naming a graph this ledger does not have gives the WHERE
/// an empty default graph. A registered `from` graph and this ledger's own
/// address still resolve, and a `graph` naming the ledger's address writes
/// its default graph. A `#config` fragment is not the address.
#[tokio::test]
async fn test_jsonld_update_from_an_unknown_graph_reads_an_empty_default_graph() {
    let fluree = FlureeBuilder::memory().build_memory();
    let (g1, newg) = (UNKNOWN_CASE_G1, UNKNOWN_CASE_NEWG);
    let v = json!({"@id": "?s", "ex:v": "?o"});
    let w = json!({"@id": "?s", "ex:w": "?o"});
    let copy = json!({"@id": "?s", "ex:copy": "?o"});
    // (case, update, expected (default ex:v, default ex:w, g1, newg, #config)
    // triples after it). `LEDGER` stands for the case's own ledger id.
    let cases = [
        (
            "from an unknown graph",
            json!({"from": "http://example.org/typo2", "where": v, "delete": v}),
            [2, 0, 1, 0, 0],
        ),
        (
            "graph an unknown graph",
            json!({"graph": newg, "where": v, "insert": copy}),
            [2, 0, 1, 0, 0],
        ),
        (
            "graph this ledger's address",
            json!({"graph": "urn:fluree:LEDGER", "where": v, "delete": v, "insert": w}),
            [0, 2, 1, 0, 0],
        ),
        (
            "control: from two unknown graphs",
            json!({"from": ["http://example.org/t1", "http://example.org/t2"], "where": v, "delete": v}),
            [2, 0, 1, 0, 0],
        ),
        (
            "control: from a registered graph",
            json!({"from": g1, "graph": g1, "where": v, "delete": v}),
            [2, 0, 0, 0, 0],
        ),
        (
            "control: from this ledger's address (D-3)",
            json!({"from": "urn:fluree:LEDGER", "where": v, "delete": v}),
            [0, 0, 1, 0, 0],
        ),
        (
            "control: graph a #config fragment",
            json!({"graph": "urn:fluree:LEDGER#config", "insert": {"@id": "ex:c", "ex:note": "cfg"}}),
            [2, 0, 1, 0, 1],
        ),
    ];

    let mut failures = Vec::new();
    for (i, (case, update, expected)) in cases.into_iter().enumerate() {
        let ledger_id = format!("it/jsonld-from-unknown-graph-{i}:main");
        let ledger = run_sparql_update(
            &fluree,
            genesis_ledger(&fluree, &ledger_id).await,
            &unknown_graph_seed(),
        )
        .await
        .ledger;
        let mut update: serde_json::Value =
            serde_json::from_str(&update.to_string().replace("LEDGER", &ledger_id))
                .expect("update json");
        update["@context"] = json!({"ex": "http://example.org/"});
        let ledger = match fluree.update(ledger, &update).await {
            Ok(result) => result.ledger,
            Err(e) => {
                failures.push(format!("{case}: update failed: {e}"));
                continue;
            }
        };
        let (got, registered) = unknown_graph_state(&fluree, &ledger, &ledger_id).await;
        if got != expected {
            failures.push(format!(
                "{case}: (default ex:v, default ex:w, g1, newg, #config) = {got:?}, \
                 expected {expected:?}"
            ));
        }
        if registered {
            failures.push(format!(
                "{case}: a named graph was registered under the ledger's address"
            ));
        }
    }
    assert!(failures.is_empty(), "\n{}", failures.join("\n"));
}

/// Whether selecting the named graph registered under exactly `graph` is
/// refused because the graph was dropped (a dropped graph no longer exists).
async fn graph_is_dropped(fluree: &fluree_db_api::Fluree, ledger_id: &str, graph: &str) -> bool {
    let query = json!({
        "@context": {"ex": "http://example.org/"},
        "from": {"@id": ledger_id, "graph": graph},
        "select": ["?o"],
        "where": [{"@id": "?s", "ex:v": "?o"}]
    });
    match fluree.query_from().jsonld(&query).execute_formatted().await {
        Ok(_) => false,
        Err(e) => e.to_string().contains("was dropped"),
    }
}

/// The `ex:v` values in one graph of `ledger_id`, sorted: its default graph,
/// or the named graph registered under exactly `graph`. The dataset `from`
/// selects a named graph by registry lookup, so it reaches a graph registered
/// under the ledger's own id, which a query's `GRAPH <iri>` does not.
async fn ex_v_values(
    fluree: &fluree_db_api::Fluree,
    ledger_id: &str,
    graph: Option<&str>,
) -> Vec<String> {
    let from = match graph {
        Some(graph) => json!({"@id": ledger_id, "graph": graph}),
        None => json!(ledger_id),
    };
    let query = json!({
        "@context": {"ex": "http://example.org/"},
        "from": from,
        "select": ["?o"],
        "where": [{"@id": "?s", "ex:v": "?o"}]
    });
    let rows = fluree
        .query_from()
        .jsonld(&query)
        .execute_formatted()
        .await
        .unwrap_or_else(|e| panic!("query {from}: {e}"));
    let mut values: Vec<String> = rows
        .as_array()
        .map(|rows| {
            rows.iter()
                .filter_map(|row| row.as_array().and_then(|r| r.first()).or(Some(row)))
                .filter_map(|v| v.as_str().map(str::to_string))
                .collect()
        })
        .unwrap_or_default();
    values.sort();
    values
}

/// A ledger branch `<name>:dev` whose registry holds a graph under the
/// branch's own address, written as `spelling` + the address: the legacy
/// shape an update can no longer create. It is built the one way still open:
/// `main` writes a graph named by the branch's address (on `main` that is just
/// a graph IRI), and the branch inherits it. The default graph holds `ex:v`
/// "same" and "default only"; the legacy graph "same" and "legacy only".
/// Returns the branch's id and the address its legacy graph is registered
/// under.
async fn legacy_address_branch(
    fluree: &fluree_db_api::Fluree,
    name: &str,
    spelling: &str,
) -> (String, String) {
    let main = format!("{name}:main");
    let branch = format!("{name}:dev");
    let address = format!("{spelling}{branch}");
    fluree
        .stage_owned(genesis_ledger(fluree, &main).await)
        .upsert_turtle(&format!(
            "@prefix ex: <http://example.org/> .\n\
             ex:a ex:v \"same\" .\n\
             ex:b ex:v \"default only\" .\n\
             GRAPH <{address}> {{ ex:a ex:v \"same\" . ex:c ex:v \"legacy only\" . }}\n"
        ))
        .execute()
        .await
        .expect("fixture upsert");
    fluree
        .create_branch(name, "dev", None, None)
        .await
        .expect("create the branch");
    (branch, address)
}

/// The graph IRIs of `ledger_id`'s registry that name that ledger (any
/// spelling, with or without a graph), sorted.
async fn address_named_graphs(fluree: &fluree_db_api::Fluree, ledger_id: &str) -> Vec<String> {
    let id = fluree_db_core::LedgerId::parse(ledger_id).expect("ledger id");
    let none = |_: &str| None;
    let this_ledger = fluree_db_core::TargetLedger::new(&id, &none);
    user_graph_iris(fluree, ledger_id)
        .await
        .into_iter()
        .filter(|iri| this_ledger.names_this_ledger(iri))
        .collect()
}

/// Every graph position of an update reads a graph named by the ledger's own
/// address through one table: the address, in any spelling, is the default
/// graph, and `L#<g>` is the graph `<g>`. A graph registered under the
/// address before that rule (built here on a branch, see
/// [`legacy_address_branch`]) stays reachable as `L#<address>`, which is also
/// the name `GRAPH ?g` binds for it, so a `?g` template writes the graph its
/// WHERE read.
///
/// - `GRAPH ?g` (no `USING`): reads and deletes the legacy graph by its
///   listed name;
/// - `GRAPH <address>`, `WITH <address>`, JSON-LD `["graph", address, …]`
///   and top-level `graph`: read and delete the default graph;
/// - `USING NAMED <address>` with `GRAPH ?g`: the member is the default graph,
///   so its `?g` template deletes from the default graph (it used to delete
///   the default graph's matches from the legacy graph);
/// - `GRAPH <L#address>`, SPARQL and JSON-LD: read and delete the legacy
///   graph.
///
/// Both spellings of the address; each case runs on its own branch, checks its
/// fixture first, and must register no graph under the address.
#[tokio::test]
async fn test_updates_on_a_graph_registered_under_the_ledger_address() {
    enum Update {
        Sparql(String),
        JsonLd(serde_json::Value),
    }
    /// `ADDR` in `update` stands for the address and `LGRAPH` for
    /// `<branch>#<address>`; `default_after` and `legacy_after` are the
    /// default-graph and legacy-graph `ex:v` values the update must leave.
    struct Case {
        name: &'static str,
        spelling: &'static str,
        update: Update,
        default_after: &'static [&'static str],
        legacy_after: &'static [&'static str],
    }
    const DEFAULT_VALUES: &[&str] = &["default only", "same"];
    const LEGACY_VALUES: &[&str] = &["legacy only", "same"];
    let fluree = FlureeBuilder::memory().build_memory();
    let ex = "PREFIX ex: <http://example.org/> ";
    let v = json!({"@id": "?s", "ex:v": "?o"});
    let mut cases = Vec::new();
    for spelling in ["", "urn:fluree:"] {
        cases.push(Case {
            name: "DELETE { GRAPH ?g {..} } WHERE { GRAPH ?g {..} }",
            spelling,
            update: Update::Sparql(format!(
                "{ex}DELETE {{ GRAPH ?g {{ ?s ex:v ?o }} }} WHERE {{ GRAPH ?g {{ ?s ex:v ?o }} }}"
            )),
            default_after: DEFAULT_VALUES,
            legacy_after: &[],
        });
        cases.push(Case {
            name: "DELETE { GRAPH <ADDR> {..} } WHERE { GRAPH <ADDR> {..} }",
            spelling,
            update: Update::Sparql(format!(
                "{ex}DELETE {{ GRAPH <ADDR> {{ ?s ex:v ?o }} }} \
                 WHERE {{ GRAPH <ADDR> {{ ?s ex:v ?o }} }}"
            )),
            default_after: &[],
            legacy_after: LEGACY_VALUES,
        });
        cases.push(Case {
            name: "DELETE { GRAPH <LGRAPH> {..} } WHERE { GRAPH <LGRAPH> {..} }",
            spelling,
            update: Update::Sparql(format!(
                "{ex}DELETE {{ GRAPH <LGRAPH> {{ ?s ex:v ?o }} }} \
                 WHERE {{ GRAPH <LGRAPH> {{ ?s ex:v ?o }} }}"
            )),
            default_after: DEFAULT_VALUES,
            legacy_after: &[],
        });
        cases.push(Case {
            name: "WITH <ADDR> DELETE {..} WHERE {..}",
            spelling,
            update: Update::Sparql(format!(
                "{ex}WITH <ADDR> DELETE {{ ?s ex:v ?o }} WHERE {{ ?s ex:v ?o }}"
            )),
            default_after: &[],
            legacy_after: LEGACY_VALUES,
        });
        cases.push(Case {
            name: "DELETE { GRAPH ?g {..} } USING NAMED <ADDR> WHERE { GRAPH ?g {..} }",
            spelling,
            update: Update::Sparql(format!(
                "{ex}DELETE {{ GRAPH ?g {{ ?s ex:v ?o }} }} USING NAMED <ADDR> \
                 WHERE {{ GRAPH ?g {{ ?s ex:v ?o }} }}"
            )),
            default_after: &[],
            legacy_after: LEGACY_VALUES,
        });
    }
    cases.push(Case {
        name: "JSON-LD [\"graph\", ADDR, ..] in where and delete",
        spelling: "urn:fluree:",
        update: Update::JsonLd(json!({
            "where": [["graph", "ADDR", v]],
            "delete": [["graph", "ADDR", v]]
        })),
        default_after: &[],
        legacy_after: LEGACY_VALUES,
    });
    cases.push(Case {
        name: "JSON-LD [\"graph\", LGRAPH, ..] in where and delete",
        spelling: "urn:fluree:",
        update: Update::JsonLd(json!({
            "where": [["graph", "LGRAPH", v]],
            "delete": [["graph", "LGRAPH", v]]
        })),
        default_after: DEFAULT_VALUES,
        legacy_after: &[],
    });
    cases.push(Case {
        name: "JSON-LD top-level graph ADDR",
        spelling: "urn:fluree:",
        update: Update::JsonLd(json!({"graph": "ADDR", "where": v, "delete": v})),
        default_after: &[],
        legacy_after: LEGACY_VALUES,
    });

    let mut failures = Vec::new();
    for (i, case) in cases.into_iter().enumerate() {
        let (branch, address) =
            legacy_address_branch(&fluree, &format!("legacy-address-{i}"), case.spelling).await;
        let legacy = format!("{branch}#{address}");
        let name = format!("{} [{address}]", case.name);
        let before = (
            ex_v_values(&fluree, &branch, None).await,
            ex_v_values(&fluree, &branch, Some(&address)).await,
        );
        if before != (strings(DEFAULT_VALUES), strings(LEGACY_VALUES)) {
            failures.push(format!("{name}: fixture is {before:?}"));
            continue;
        }
        let registered_before = address_named_graphs(&fluree, &branch).await;
        let ledger = fluree.ledger(&branch).await.expect("load the branch");
        let fill = |text: &str| text.replace("LGRAPH", &legacy).replace("ADDR", &address);
        let result = match case.update {
            Update::Sparql(sparql) => run_sparql_update_result(&fluree, ledger, &fill(&sparql))
                .await
                .map(|_| ()),
            Update::JsonLd(update) => {
                let mut update: serde_json::Value =
                    serde_json::from_str(&fill(&update.to_string())).expect("update json");
                update["@context"] = json!({"ex": "http://example.org/"});
                fluree.update(ledger, &update).await.map(|_| ())
            }
        };
        if let Err(e) = result {
            failures.push(format!("{name}: update failed: {e}"));
            continue;
        }
        let after = (
            ex_v_values(&fluree, &branch, None).await,
            ex_v_values(&fluree, &branch, Some(&address)).await,
        );
        let expected = (strings(case.default_after), strings(case.legacy_after));
        if after != expected {
            failures.push(format!(
                "{name}: (default graph, legacy graph) = {after:?}, expected {expected:?}"
            ));
        }
        let registered_after = address_named_graphs(&fluree, &branch).await;
        if registered_after != registered_before {
            failures.push(format!(
                "{name}: graphs under the address went from {registered_before:?} to \
                 {registered_after:?}"
            ));
        }
    }
    assert!(failures.is_empty(), "\n{}", failures.join("\n"));
}

/// No update registers a graph under the ledger's own address, and a graph
/// named `L#<g>` is the graph `<g>` in every write position: a data quad, a
/// template, a TriG block and a JSON-LD `@graph`. The address itself writes
/// the default graph, a `GRAPH ?g` bound to it through `USING NAMED` included
/// (it used to register a graph named after the address), and graph
/// management cannot create a graph there either.
#[tokio::test]
async fn test_writes_through_the_ledger_address_name_the_default_graph() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "gp:main";
    let ex = "PREFIX ex: <http://example.org/> ";
    let ledger = run_sparql_update(
        &fluree,
        genesis_ledger(&fluree, ledger_id).await,
        &format!(
            "{ex}INSERT DATA {{ ex:s ex:title \"in default\" . \
             GRAPH <http://example.org/g> {{ ex:s ex:title \"in g\" }} }}"
        ),
    )
    .await
    .ledger;

    // The address, and `L#<g>`, in data quads.
    let ledger = run_sparql_update(
        &fluree,
        ledger,
        &format!(
            "{ex}INSERT DATA {{ GRAPH <{ledger_id}> {{ ex:s ex:quad \"default\" }} \
             GRAPH <urn:fluree:{ledger_id}> {{ ex:s ex:quad \"urn default\" }} \
             GRAPH <{ledger_id}#http://example.org/g2> {{ ex:s ex:quad \"g2\" }} }}"
        ),
    )
    .await
    .ledger;
    // `GRAPH ?g` bound to the address through `USING NAMED` (#1972's review
    // probe): the WHERE read the default graph, and the template writes it.
    let ledger = run_sparql_update(
        &fluree,
        ledger,
        &format!(
            "{ex}INSERT {{ GRAPH ?g {{ ?s ex:copy ?t }} }} USING NAMED <{ledger_id}> \
             WHERE {{ GRAPH ?g {{ ?s ex:title ?t }} }}"
        ),
    )
    .await
    .ledger;
    // A TriG block.
    let ledger = fluree
        .stage_owned(ledger)
        .insert_turtle(&format!(
            "@prefix ex: <http://example.org/> .\n\
             ex:s ex:trig \"default graph triple\" .\n\
             GRAPH <{ledger_id}> {{ ex:s ex:trig \"address block\" . }}\n\
             GRAPH <{ledger_id}#http://example.org/g3> {{ ex:s ex:trig \"g3\" . }}\n"
        ))
        .execute()
        .await
        .expect("TriG insert")
        .ledger;
    // A JSON-LD node `@graph`, and the top-level `graph` spelled as the
    // address the way `from` accepts it, under strict compact-IRI checking.
    let ledger = fluree
        .insert(
            ledger,
            &json!({
                "@context": {"ex": "http://example.org/"},
                "@graph": [
                    {"@id": "ex:s", "@graph": format!("urn:fluree:{ledger_id}#http://example.org/g4"), "ex:jsonld": "g4"},
                    {"@id": "ex:s", "@graph": format!("urn:fluree:{ledger_id}"), "ex:jsonld": "default"}
                ]
            }),
        )
        .await
        .expect("JSON-LD insert")
        .ledger;
    fluree
        .update(
            ledger,
            &json!({
                "@context": {"ex": "http://example.org/"},
                "graph": ledger_id,
                "insert": {"@id": "ex:s", "ex:top": "default"}
            }),
        )
        .await
        .expect("JSON-LD update with graph spelled as the address");

    let values = |graph: Option<&'static str>, p: &'static str| {
        let fluree = &fluree;
        async move {
            let from = match graph {
                Some(g) => format!("{ledger_id}#{g}"),
                None => ledger_id.to_string(),
            };
            graph_values(fluree, &from, "http://example.org/s", p).await
        }
    };
    assert_eq!(
        values(None, "http://example.org/quad").await,
        ["default", "urn default"]
    );
    assert_eq!(
        values(Some("http://example.org/g2"), "http://example.org/quad").await,
        ["g2"]
    );
    assert_eq!(
        values(None, "http://example.org/copy").await,
        ["in default"]
    );
    assert_eq!(
        values(None, "http://example.org/trig").await,
        ["address block", "default graph triple"]
    );
    assert_eq!(
        values(Some("http://example.org/g3"), "http://example.org/trig").await,
        ["g3"]
    );
    assert_eq!(
        values(Some("http://example.org/g4"), "http://example.org/jsonld").await,
        ["g4"]
    );
    assert_eq!(values(None, "http://example.org/jsonld").await, ["default"]);
    assert_eq!(values(None, "http://example.org/top").await, ["default"]);
    assert_eq!(
        user_graph_iris(&fluree, ledger_id).await,
        [
            "http://example.org/g",
            "http://example.org/g2",
            "http://example.org/g3",
            "http://example.org/g4"
        ],
        "nothing registered under the address"
    );

    // What cannot name a graph to write: the address at a time, `L#<L>` with
    // no such graph, a strict-mode compact IRI that is no address of this
    // ledger, and a graph-management destination at the address.
    for (update, needle) in [
        (
            format!("{ex}INSERT DATA {{ GRAPH <{ledger_id}@t:1> {{ ex:s ex:p 1 }} }}"),
            "names no graph a write can go to",
        ),
        (
            format!("{ex}INSERT DATA {{ GRAPH <{ledger_id}#{ledger_id}> {{ ex:s ex:p 1 }} }}"),
            "names no graph a write can go to",
        ),
        (
            format!("COPY DEFAULT TO <{ledger_id}>"),
            "is an address of this ledger, not a graph to create",
        ),
    ] {
        let ledger = fluree.ledger(ledger_id).await.expect("reload");
        let err = try_sparql_update(&fluree, ledger, &update)
            .await
            .expect_err(&update);
        assert_eq!(err.status_code(), 400, "{update}: {err}");
        assert!(err.to_string().contains(needle), "{update}: {err}");
    }
    // A node's `@graph`, which no dataset key reads, and the top-level `graph`,
    // which is also the update's WHERE dataset.
    let ledger = fluree.ledger(ledger_id).await.expect("reload");
    let err = fluree
        .insert(
            ledger,
            &json!({
                "@context": {"ex": "http://example.org/"},
                "@graph": [{"@id": "ex:s", "@graph": "exx:g", "ex:p": 1}]
            }),
        )
        .await
        .expect_err("a node @graph with an undefined prefix, no address of this ledger");
    assert!(
        err.to_string().contains("prefix 'exx' is not defined"),
        "{err}"
    );
    let ledger = fluree.ledger(ledger_id).await.expect("reload");
    let err = fluree
        .update(
            ledger,
            &json!({
                "@context": {"ex": "http://example.org/"},
                "graph": "exx:g",
                "insert": {"@id": "ex:s", "ex:p": 1}
            }),
        )
        .await
        .expect_err("an undefined prefix that is no address of this ledger");
    assert!(
        err.to_string().contains("prefix 'exx' is not defined"),
        "{err}"
    );
    // The JSON-LD twins of the SPARQL refusals above: the parser keeps this
    // ledger's address as written, and staging's graph-position table refuses
    // the address at a time and `L#<L>` with no such graph, in every position.
    for name in [
        format!("{ledger_id}@t:1"),
        format!("{ledger_id}#{ledger_id}"),
    ] {
        for (position, update) in [
            (
                "the graph key",
                json!({"@context": {"ex": "http://example.org/"}, "graph": name, "insert": {"@id": "ex:s", "ex:p": 1}}),
            ),
            (
                "a [\"graph\", …] item",
                json!({"@context": {"ex": "http://example.org/"}, "insert": [["graph", name, {"@id": "ex:s", "ex:p": 1}]]}),
            ),
        ] {
            let ledger = fluree.ledger(ledger_id).await.expect("reload");
            let err = fluree
                .update(ledger, &update)
                .await
                .expect_err(&format!("{name} in {position}"));
            assert!(
                err.to_string().contains("names no graph a write can go to"),
                "{name} in {position}: {err}"
            );
        }
    }
    // `CREATE GRAPH` at the address is the default graph, which exists.
    let ledger = fluree.ledger(ledger_id).await.expect("reload");
    run_sparql_update(&fluree, ledger, &format!("CREATE GRAPH <{ledger_id}>")).await;
    assert_eq!(
        user_graph_iris(&fluree, ledger_id).await.len(),
        4,
        "CREATE GRAPH at the address registers nothing"
    );
}

/// A graph registered under the ledger's own address moves into the default
/// graph with the graph-management verbs, which name registered graphs
/// exactly: `ADD GRAPH <address> TO DEFAULT; DROP GRAPH <address>`.
#[tokio::test]
async fn test_a_graph_registered_under_the_address_migrates_to_the_default_graph() {
    let fluree = FlureeBuilder::memory().build_memory();
    for (i, spelling) in ["", "urn:fluree:"].into_iter().enumerate() {
        let (branch, address) =
            legacy_address_branch(&fluree, &format!("legacy-migrate-{i}"), spelling).await;
        fluree
            .graph(&branch)
            .transact()
            .sparql_update(&format!(
                "ADD GRAPH <{address}> TO DEFAULT ; DROP GRAPH <{address}>"
            ))
            .commit()
            .await
            .unwrap_or_else(|e| panic!("migrate [{address}]: {e}"));
        assert_eq!(
            ex_v_values(&fluree, &branch, None).await,
            ["default only", "legacy only", "same"],
            "[{address}] the default graph holds the legacy graph's data"
        );
        assert!(
            graph_is_dropped(&fluree, &branch, &address).await,
            "[{address}] the legacy graph is gone"
        );
    }
}

/// The union default graph reads the graphs `GRAPH ?g` lists, so it reads a
/// graph registered under the ledger's address (listed as `L#<address>`), in
/// either spelling of the address; a triple both graphs hold reads once.
#[tokio::test]
async fn test_the_union_default_graph_reads_the_address_graph() {
    let fluree = FlureeBuilder::memory().build_memory();
    for (i, spelling) in ["", "urn:fluree:"].into_iter().enumerate() {
        let (branch, address) =
            legacy_address_branch(&fluree, &format!("legacy-union-{i}"), spelling).await;
        let ledger = fluree.ledger(&branch).await.expect("load the branch");
        let sparql = "# PRAGMA union-default-graph: true\n\
                      PREFIX ex: <http://example.org/>\n\
                      SELECT ?o WHERE { ?s ex:v ?o }";
        let result = crate::support::query_sparql(&fluree, &ledger, sparql)
            .await
            .unwrap_or_else(|e| panic!("[{address}] union query: {e}"));
        let json = result.to_jsonld(&ledger.snapshot).expect("jsonld");
        let mut values: Vec<String> = json
            .as_array()
            .expect("rows")
            .iter()
            .filter_map(|row| {
                let cell = row.as_array().and_then(|r| r.first()).unwrap_or(row);
                cell.as_str().map(str::to_string)
            })
            .collect();
        values.sort();
        assert_eq!(
            values,
            ["default only", "legacy only", "same"],
            "[{address}] the union reads the default graph and the address graph"
        );
    }
}

/// A query and an update read a graph position the same way: `GRAPH ?g`
/// lists a graph registered under the ledger's address as `L#<address>` on
/// both, that name reads it back on both, and the address itself reads the
/// default graph, in any spelling.
#[tokio::test]
async fn test_query_and_update_list_the_address_graph_under_one_name() {
    let fluree = FlureeBuilder::memory().build_memory();
    let (branch, address) = legacy_address_branch(&fluree, "legacy-list", "").await;
    let legacy = format!("{branch}#{address}");
    let ledger = fluree.ledger(&branch).await.expect("load the branch");
    let names = |sparql: String| {
        let (fluree, ledger) = (&fluree, &ledger);
        async move {
            let result = crate::support::query_sparql(fluree, ledger, &sparql)
                .await
                .unwrap_or_else(|e| panic!("{sparql}: {e}"));
            let json = result.to_jsonld(&ledger.snapshot).expect("jsonld");
            let mut out: Vec<String> = json
                .as_array()
                .expect("rows")
                .iter()
                .map(|row| {
                    let cell = row.as_array().and_then(|r| r.first()).unwrap_or(row);
                    cell.as_str()
                        .or_else(|| cell.get("@id").and_then(|v| v.as_str()))
                        .map(str::to_string)
                        .unwrap_or_else(|| cell.to_string())
                })
                .collect();
            out.sort();
            out.dedup();
            out
        }
    };
    let ex = "PREFIX ex: <http://example.org/> ";
    // The query lists the graph under the name that reads it back.
    assert_eq!(
        names(format!(
            "{ex}SELECT ?g WHERE {{ GRAPH ?g {{ ?s ex:v ?o }} }}"
        ))
        .await,
        std::slice::from_ref(&legacy)
    );
    assert_eq!(
        names(format!(
            "{ex}SELECT ?o WHERE {{ GRAPH <{legacy}> {{ ?s ex:v ?o }} }}"
        ))
        .await,
        ["legacy only", "same"]
    );
    for spelling in [
        address.clone(),
        format!("urn:fluree:{branch}"),
        "legacy-list:dev#default".to_string(),
    ] {
        assert_eq!(
            names(format!(
                "{ex}SELECT ?o WHERE {{ GRAPH <{spelling}> {{ ?s ex:v ?o }} }}"
            ))
            .await,
            ["default only", "same"],
            "GRAPH <{spelling}> is the default graph"
        );
    }
    // The update's WHERE binds the same name, and a `?g` template writes the
    // graph that name reads.
    run_sparql_update(
        &fluree,
        ledger.clone(),
        &format!(
            "{ex}INSERT {{ GRAPH ?g {{ ex:seen ex:marker \"listed\" }} }} \
             WHERE {{ GRAPH ?g {{ ?s ex:v ?o }} }}"
        ),
    )
    .await;
    let ledger = fluree.ledger(&branch).await.expect("reload");
    run_sparql_update(
        &fluree,
        ledger,
        &format!(
            "{ex}INSERT {{ GRAPH ?g {{ ex:seen ex:marker \"named\" }} }} \
             WHERE {{ VALUES ?g {{ <{legacy}> }} GRAPH ?g {{ ?s ex:v ?o }} }}"
        ),
    )
    .await;
    let ledger = fluree.ledger(&branch).await.expect("reload");
    let rows = |sparql: String| {
        let (fluree, ledger) = (&fluree, &ledger);
        async move {
            let result = crate::support::query_sparql(fluree, ledger, &sparql)
                .await
                .unwrap_or_else(|e| panic!("{sparql}: {e}"));
            support::normalize_rows(&result.to_jsonld(&ledger.snapshot).expect("jsonld"))
        }
    };
    assert_eq!(
        rows(format!(
            "{ex}SELECT ?m WHERE {{ GRAPH <{legacy}> {{ ex:seen ex:marker ?m }} }}"
        ))
        .await,
        support::normalize_rows(&json!([["listed"], ["named"]])),
        "each ?g template wrote the graph its WHERE read under that name"
    );
    assert_eq!(
        rows(format!("{ex}SELECT ?m WHERE {{ ex:seen ex:marker ?m }}")).await,
        support::normalize_rows(&json!([])),
        "not the default graph"
    );
    assert_eq!(
        address_named_graphs(&fluree, &branch).await,
        [address],
        "and no new graph under the address"
    );
}

/// The ledger's own address with a reserved keyword (`L#config`,
/// `L#txn-meta`) names that reserved graph in every position, reads and
/// writes alike, as its `urn:fluree:` form does: writes to `L#config` go to
/// the config graph and register nothing, writes to `L#txn-meta` are refused
/// as `#txn-meta` writes are, graph management refuses both, and an update's
/// WHERE and a query's FROM read the config graph through it.
#[tokio::test]
async fn test_an_address_with_a_reserved_keyword_names_the_reserved_graph() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "rk:main";
    let ex = "PREFIX ex: <http://example.org/> ";
    let ctx = json!({"ex": "http://example.org/"});
    let mut ledger = run_sparql_update(
        &fluree,
        genesis_ledger(&fluree, ledger_id).await,
        &format!("{ex}INSERT DATA {{ ex:s ex:v \"default\" }}"),
    )
    .await
    .ledger;

    // Writes, in each graph position and each spelling of the address.
    for sparql in [
        format!("{ex}INSERT DATA {{ GRAPH <{ledger_id}#config> {{ ex:c ex:p \"quad\" }} }}"),
        format!("{ex}INSERT {{ GRAPH <rk#config> {{ ex:c ex:p \"template\" }} }} WHERE {{ }}"),
        format!("{ex}WITH <urn:fluree:rk#config> INSERT {{ ex:c ex:p \"with\" }} WHERE {{ }}"),
        format!("CREATE GRAPH <{ledger_id}#config>"),
    ] {
        ledger = run_sparql_update(&fluree, ledger, &sparql).await.ledger;
    }
    for update in [
        json!({"@context": ctx, "graph": "rk:main#config",
               "insert": {"@id": "ex:c", "ex:p": "top-level graph"}}),
        json!({"@context": ctx, "insert": {"@id": "ex:c", "@graph": "rk#config", "ex:p": "node graph"}}),
        json!({"@context": ctx, "insert": [["graph", "rk:main#config", {"@id": "ex:c", "ex:p": "graph form"}]]}),
    ] {
        ledger = fluree
            .update(ledger, &update)
            .await
            .unwrap_or_else(|e| panic!("{update}: {e}"))
            .ledger;
    }
    let written = [
        "graph form",
        "node graph",
        "quad",
        "template",
        "top-level graph",
        "with",
    ];
    assert_eq!(
        graph_values(
            &fluree,
            "rk:main#config",
            "http://example.org/c",
            "http://example.org/p"
        )
        .await,
        written
    );
    assert!(
        user_graph_iris(&fluree, ledger_id).await.is_empty(),
        "nothing registered under the keyword addresses"
    );

    // An update's WHERE reads the config graph through the address.
    let ledger = run_sparql_update(
        &fluree,
        ledger,
        &format!(
            "{ex}INSERT {{ ex:copy ex:p ?o }} WHERE {{ GRAPH <{ledger_id}#config> {{ ex:c ex:p ?o }} }}"
        ),
    )
    .await
    .ledger;
    let ledger = fluree
        .update(
            ledger,
            &json!({"@context": ctx,
                    "where": [["graph", "rk#config", {"@id": "ex:c", "ex:p": "?o"}]],
                    "insert": {"@id": "ex:copy-jsonld", "ex:p": "?o"}}),
        )
        .await
        .expect("JSON-LD WHERE through the keyword address")
        .ledger;
    for copy in ["http://example.org/copy", "http://example.org/copy-jsonld"] {
        assert_eq!(
            graph_values(&fluree, ledger_id, copy, "http://example.org/p").await,
            written,
            "{copy}"
        );
    }

    // `#txn-meta` writes are refused, and graph management refuses both.
    for sparql in [
        format!("{ex}INSERT DATA {{ GRAPH <{ledger_id}#txn-meta> {{ ex:t ex:p 1 }} }}"),
        format!("{ex}INSERT {{ GRAPH <rk#txn-meta> {{ ex:t ex:p 1 }} }} WHERE {{ }}"),
        format!("CREATE GRAPH <{ledger_id}#txn-meta>"),
        format!("ADD DEFAULT TO <{ledger_id}#config>"),
        "COPY DEFAULT TO <rk#txn-meta>".to_string(),
        format!("CLEAR GRAPH <{ledger_id}#config>"),
    ] {
        let err = try_sparql_update(&fluree, ledger.clone(), &sparql)
            .await
            .expect_err(&sparql);
        assert_eq!(err.status_code(), 400, "{sparql}: {err}");
        assert!(err.to_string().contains("reserved"), "{sparql}: {err}");
    }
    for update in [
        json!({"@context": ctx, "insert": {"@id": "ex:t", "@graph": "rk:main#txn-meta", "ex:p": 1}}),
        json!({"@context": ctx, "graph": "rk#txn-meta", "insert": {"@id": "ex:t", "ex:p": 1}}),
    ] {
        let err = fluree
            .update(ledger.clone(), &update)
            .await
            .expect_err(&update.to_string());
        assert_eq!(err.status_code(), 400, "{update}: {err}");
        assert!(err.to_string().contains("reserved"), "{update}: {err}");
    }
    assert!(user_graph_iris(&fluree, ledger_id).await.is_empty());
}

/// On a branch made from an indexed ledger, the reserved slots hold the
/// source's `urn:fluree:` IRIs, which the branch inherits. The branch's own
/// address with `#config`, in any spelling, names the graph at the config slot
/// in a write as in a read: the write lands in the graph `FROM
/// <L:feature#config>` reads, and nothing is registered under the branch's
/// own `urn:fluree:` IRI. Looked up by that IRI, the write registered a new
/// graph the read never reached.
#[tokio::test]
async fn a_branch_of_an_indexed_ledger_writes_its_config_address_to_the_config_slot() {
    use fluree_db_core::graph_registry::CONFIG_GRAPH_ID;
    let dir = tempfile::tempdir().expect("tempdir");
    let fluree = FlureeBuilder::file(dir.path().to_string_lossy().to_string())
        .build()
        .expect("build");
    let ex = "PREFIX ex: <http://example.org/> ";
    let ledger = fluree.create_ledger("rkb").await.expect("create");
    fluree
        .stage_owned(ledger)
        .upsert_turtle(
            r#"@prefix ex: <http://example.org/> .
               ex:s ex:v "default" .
               GRAPH <urn:fluree:rkb:main#config> { ex:c ex:p "main config" . }"#,
        )
        .execute()
        .await
        .expect("seed main");
    fluree
        .reindex("rkb:main", fluree_db_api::ReindexOptions::default())
        .await
        .expect("index main");
    fluree
        .create_branch("rkb", "feature", None, None)
        .await
        .expect("branch");
    let mut branch = fluree.ledger("rkb:feature").await.expect("load the branch");
    assert_eq!(
        branch
            .snapshot
            .graph_registry
            .iri_for_graph_id(CONFIG_GRAPH_ID),
        Some("urn:fluree:rkb:main#config"),
        "the fixture: the branch's config slot holds its source's IRI"
    );

    for sparql in [
        format!(r#"{ex}INSERT DATA {{ GRAPH <rkb:feature#config> {{ ex:c ex:p "quad" }} }}"#),
        format!(
            r#"{ex}INSERT {{ GRAPH <urn:fluree:rkb:feature#config> {{ ex:c ex:p "template" }} }} WHERE {{ }}"#
        ),
    ] {
        branch = run_sparql_update(&fluree, branch, &sparql).await.ledger;
    }
    fluree
        .update(
            branch,
            &json!({"@context": {"ex": "http://example.org/"}, "graph": "rkb:feature#config",
                    "insert": {"@id": "ex:c", "ex:p": "top-level graph"}}),
        )
        .await
        .expect("JSON-LD write through the config address");

    assert_eq!(
        graph_values(
            &fluree,
            "rkb:feature#config",
            "http://example.org/c",
            "http://example.org/p"
        )
        .await,
        ["main config", "quad", "template", "top-level graph"]
    );
    assert!(
        user_graph_iris(&fluree, "rkb:feature").await.is_empty(),
        "nothing registered under the branch's own config IRI"
    );
}

/// A graph an earlier version registered under the address with a reserved
/// keyword stays reachable, and is listed, as `L#<address>#config`, while the
/// address itself names the config graph in a query's `GRAPH` and `FROM`. As
/// in [`legacy_address_branch`], the graph is built on a branch whose source
/// wrote it under the branch's address.
#[tokio::test]
async fn test_a_graph_registered_under_a_reserved_keyword_address_is_reached_through_it() {
    let fluree = FlureeBuilder::memory().build_memory();
    fluree
        .stage_owned(genesis_ledger(&fluree, "rkl:main").await)
        .upsert_turtle(
            "@prefix ex: <http://example.org/> .\n\
             ex:a ex:v \"default\" .\n\
             GRAPH <rkl:dev#config> { ex:a ex:v \"legacy\" . }\n",
        )
        .execute()
        .await
        .expect("fixture upsert");
    fluree
        .create_branch("rkl", "dev", None, None)
        .await
        .expect("create the branch");
    let ledger = fluree.ledger("rkl:dev").await.expect("load the branch");
    let values = |sparql: String| {
        let (fluree, ledger) = (&fluree, &ledger);
        async move {
            let result = crate::support::query_sparql(fluree, ledger, &sparql)
                .await
                .unwrap_or_else(|e| panic!("{sparql}: {e}"));
            let json = result.to_jsonld(&ledger.snapshot).expect("jsonld");
            let mut out: Vec<String> = json
                .as_array()
                .expect("rows")
                .iter()
                .map(|row| {
                    let cell = row.as_array().and_then(|r| r.first()).unwrap_or(row);
                    cell.as_str()
                        .or_else(|| cell.get("@id").and_then(|v| v.as_str()))
                        .map(str::to_string)
                        .unwrap_or_else(|| cell.to_string())
                })
                .collect();
            out.sort();
            out
        }
    };
    let ex = "PREFIX ex: <http://example.org/> ";
    assert_eq!(
        values(format!(
            "{ex}SELECT ?o WHERE {{ GRAPH <rkl:dev#rkl:dev#config> {{ ?s ex:v ?o }} }}"
        ))
        .await,
        ["legacy"]
    );
    assert_eq!(
        values(format!(
            "{ex}SELECT ?g WHERE {{ GRAPH ?g {{ ?s ex:v ?o }} }}"
        ))
        .await,
        ["rkl:dev#rkl:dev#config"]
    );
    for sparql in [
        format!("{ex}SELECT ?o WHERE {{ GRAPH <rkl:dev#config> {{ ?s ex:v ?o }} }}"),
        format!("{ex}SELECT ?o FROM <rkl:dev#config> WHERE {{ ?s ex:v ?o }}"),
    ] {
        assert!(
            !values(sparql.clone()).await.contains(&"legacy".to_string()),
            "{sparql} read the graph registered under the literal text"
        );
    }
}

/// The graph-management verbs read a graph named through the ledger's address,
/// `L#<g>`, as the graph `<g>`, so `ADD`, `COPY`, `MOVE` and `DROP` act on a
/// graph an earlier version registered under `L#config` or `L#txn-meta`
/// (built here, as in [`legacy_address_branch`], on a branch whose source
/// wrote it under the branch's address), as a source and as a destination.
/// `DROP GRAPH <L>` still names the graph registered under the address itself
/// and leaves the default graph alone.
#[tokio::test]
async fn test_graph_management_reads_a_graph_named_through_the_address() {
    let branch = "rkm:dev";
    let copy = "http://example.org/copy";
    let moved = "http://example.org/moved";
    for keyword in ["config", "txn-meta"] {
        let fluree = FlureeBuilder::memory().build_memory();
        fluree
            .stage_owned(genesis_ledger(&fluree, "rkm:main").await)
            .upsert_turtle(&format!(
                "@prefix ex: <http://example.org/> .\n\
                 ex:a ex:v \"default\" .\n\
                 GRAPH <rkm:dev#{keyword}> {{ ex:a ex:v \"legacy\" . }}\n\
                 GRAPH <rkm:dev> {{ ex:a ex:v \"legacy address\" . }}\n"
            ))
            .execute()
            .await
            .expect("fixture upsert");
        fluree
            .create_branch("rkm", "dev", None, None)
            .await
            .expect("create the branch");
        let legacy = format!("{branch}#{keyword}");
        let update = |sparql: String| commit_sparql(&fluree, branch, sparql);
        let values = |graph: Option<&str>| {
            let graph = graph.map(str::to_string);
            let fluree = &fluree;
            async move { ex_v_values(fluree, branch, graph.as_deref()).await }
        };
        assert_eq!(values(Some(&legacy)).await, ["legacy"]);
        assert_eq!(values(Some(branch)).await, ["legacy address"]);

        update(format!("ADD GRAPH <{branch}#{legacy}> TO DEFAULT")).await;
        assert_eq!(values(None).await, ["default", "legacy"], "{keyword}: ADD");
        update(format!(
            "COPY GRAPH <{branch}#{legacy}> TO <{branch}#{copy}>"
        ))
        .await;
        assert_eq!(values(Some(copy)).await, ["legacy"], "{keyword}: COPY");
        update(format!("MOVE GRAPH <{branch}#{legacy}> TO <{moved}>")).await;
        assert_eq!(values(Some(moved)).await, ["legacy"], "{keyword}: MOVE");
        let dropped = |graph: &str| {
            let graph = graph.to_string();
            let fluree = &fluree;
            async move { graph_is_dropped(fluree, branch, &graph).await }
        };
        assert!(dropped(&legacy).await, "{keyword}: MOVE drops its source");
        // Back in, naming the legacy graph as the destination.
        update(format!("MOVE GRAPH <{moved}> TO <{branch}#{legacy}>")).await;
        assert_eq!(
            values(Some(&legacy)).await,
            ["legacy"],
            "{keyword}: MOVE TO"
        );

        update(format!("DROP GRAPH <{branch}#{legacy}>")).await;
        assert!(dropped(&legacy).await, "{keyword}: DROP");
        update(format!("DROP GRAPH <{branch}#{copy}>")).await;
        assert!(dropped(copy).await, "{keyword}: DROP");
        // The address alone: the graph registered under it, not the default graph.
        update(format!("DROP GRAPH <{branch}>")).await;
        assert!(dropped(branch).await, "{keyword}: DROP");
        assert_eq!(values(None).await, ["default", "legacy"], "{keyword}");
    }
}

/// Commit one SPARQL update on `ledger_id`, panicking with the update's text
/// on an error.
async fn commit_sparql(fluree: &fluree_db_api::Fluree, ledger_id: &str, sparql: String) {
    fluree
        .graph(ledger_id)
        .transact()
        .sparql_update(&sparql)
        .commit()
        .await
        .unwrap_or_else(|e| panic!("{sparql}: {e}"));
}

fn strings(values: &[&str]) -> Vec<String> {
    values.iter().map(|v| (*v).to_string()).collect()
}

/// Builder↔SPARQL parity for the two transfer verbs the builder previously
/// lacked: `Txn::move_graph` ≡ `MOVE <from> TO <to>` (source retracted) and
/// `Txn::add_graph` ≡ `ADD <from> TO <to>` (destination contents kept).
#[tokio::test]
async fn test_graph_mgmt_builder_move_add_parity() {
    let fluree = FlureeBuilder::memory().build_memory();
    let g1 = "http://example.org/g1";
    let g2 = "http://example.org/g2";
    let seed = format!(
        r#"INSERT DATA {{
            GRAPH <{g1}> {{ <http://example.org/s1> <http://example.org/p> "in-g1" }}
            GRAPH <{g2}> {{ <http://example.org/s2> <http://example.org/p> "in-g2" }}
        }}"#
    );

    // --- Builder path ---
    let ledger = genesis_ledger(&fluree, "it/graph-mgmt-moveadd-builder:main").await;
    let ledger = run_sparql_update(&fluree, ledger, &seed).await.ledger;

    // add_graph(g1 -> g2): g2 keeps its own triple AND gains g1's; g1 intact.
    let ledger = fluree
        .stage_owned(ledger)
        .txn(Txn::add_graph(g1, g2))
        .execute()
        .await
        .expect("Txn::add_graph")
        .ledger;
    assert_eq!(
        count_in_graph(&fluree, &ledger, g1).await,
        1,
        "ADD keeps source"
    );
    assert_eq!(
        count_in_graph(&fluree, &ledger, g2).await,
        2,
        "ADD merges into dest"
    );

    // move_graph(g1 -> g2): dest replaced by source; source gone.
    let ledger = fluree
        .stage_owned(ledger)
        .txn(Txn::move_graph(g1, g2))
        .execute()
        .await
        .expect("Txn::move_graph")
        .ledger;
    assert_eq!(
        count_in_graph(&fluree, &ledger, g1).await,
        0,
        "MOVE retracts source"
    );
    assert_eq!(
        count_in_graph(&fluree, &ledger, g2).await,
        1,
        "MOVE replaces dest"
    );

    // --- SPARQL path: identical outcomes ---
    let ledger_s = genesis_ledger(&fluree, "it/graph-mgmt-moveadd-sparql:main").await;
    let ledger_s = run_sparql_update(&fluree, ledger_s, &seed).await.ledger;
    let ledger_s = run_sparql_update(&fluree, ledger_s, &format!("ADD <{g1}> TO <{g2}>"))
        .await
        .ledger;
    assert_eq!(count_in_graph(&fluree, &ledger_s, g1).await, 1);
    assert_eq!(count_in_graph(&fluree, &ledger_s, g2).await, 2);
    let ledger_s = run_sparql_update(&fluree, ledger_s, &format!("MOVE <{g1}> TO <{g2}>"))
        .await
        .ledger;
    assert_eq!(count_in_graph(&fluree, &ledger_s, g1).await, 0);
    assert_eq!(count_in_graph(&fluree, &ledger_s, g2).await, 1);
}

/// SPARQL 1.1 §3.2.3-3.2.5: COPY/MOVE/ADD of a graph onto itself is a no-op —
/// "no operation will be performed and the data will be left as it was." The
/// guard (`from == to` short-circuit in stage_graph_mgmt) is the only thing
/// between a refactor and MOVE's clear_dest destroying the graph, so pin it
/// for all three verbs on both the SPARQL and builder surfaces.
#[tokio::test]
async fn test_graph_mgmt_same_graph_transfer_is_noop() {
    let fluree = FlureeBuilder::memory().build_memory();
    let g = "http://example.org/g";
    let ledger = genesis_ledger(&fluree, "it/graph-mgmt-same-graph:main").await;
    let seed = format!(
        r#"INSERT DATA {{ GRAPH <{g}> {{
            <http://example.org/s1> <http://example.org/p> "a" .
            <http://example.org/s2> <http://example.org/p> "b"
        }} }}"#
    );
    let mut ledger = run_sparql_update(&fluree, ledger, &seed).await.ledger;
    assert_eq!(count_in_graph(&fluree, &ledger, g).await, 2);

    for verb in ["COPY", "MOVE", "ADD"] {
        ledger = run_sparql_update(&fluree, ledger.clone(), &format!("{verb} <{g}> TO <{g}>"))
            .await
            .ledger;
        assert_eq!(
            count_in_graph(&fluree, &ledger, g).await,
            2,
            "{verb} <g> TO <g> must leave the graph exactly as it was"
        );
    }

    // Builder surface too (same Txn IR, same guard).
    for txn in [
        Txn::copy_graph(g, g),
        Txn::move_graph(g, g),
        Txn::add_graph(g, g),
    ] {
        ledger = fluree
            .stage_owned(ledger.clone())
            .txn(txn)
            .execute()
            .await
            .expect("same-graph builder transfer is a no-op, not an error")
            .ledger;
        assert_eq!(count_in_graph(&fluree, &ledger, g).await, 2);
    }

    // A reserved system graph is refused even in the same-graph shape — the
    // no-op must not read as accepting `#config` as a transfer target.
    let config_iri = fluree_db_core::config_graph_iri("it/graph-mgmt-same-graph:main");
    let err = try_run_sparql_update(
        &fluree,
        ledger.clone(),
        &format!("COPY <{config_iri}> TO <{config_iri}>"),
    )
    .await
    .expect_err("same-graph COPY of a reserved graph must be refused");
    assert!(
        err.contains("reserved system graph"),
        "expected the reserved-graph rejection, got: {err}"
    );
}

/// A multi-operation request mixing a DATA op with a graph-management op:
/// each op stages sequentially in ONE atomic commit (§3.1 / D-10), so the
/// COPY/CLEAR must observe the graph its predecessor just created — including
/// the g_id registered earlier in the SAME request (the sequential-staging
/// novelty view + provisional graph registration working together).
#[tokio::test]
async fn test_multi_op_update_mixes_data_and_graph_mgmt() {
    let fluree = FlureeBuilder::memory().build_memory();
    fluree
        .create_ledger("it/multiop-graph-mgmt:main")
        .await
        .expect("create ledger");
    let g = "http://example.org/g";
    let h = "http://example.org/h";

    // Op 1 creates <g>; op 2 copies the just-created graph into <h>.
    let insert_then_copy = format!(
        r#"INSERT DATA {{ GRAPH <{g}> {{ <http://example.org/s> <http://example.org/p> "v" }} }} ;
           COPY <{g}> TO <{h}>"#
    );
    fluree
        .graph("it/multiop-graph-mgmt:main")
        .transact()
        .sparql_update(&insert_then_copy)
        .commit()
        .await
        .expect("INSERT DATA ; COPY executes as one atomic commit");
    let ledger = fluree
        .ledger("it/multiop-graph-mgmt:main")
        .await
        .expect("ledger");
    assert_eq!(
        count_in_graph(&fluree, &ledger, g).await,
        1,
        "op 1's graph survives (COPY keeps its source)"
    );
    assert_eq!(
        count_in_graph(&fluree, &ledger, h).await,
        1,
        "COPY must see the graph op 1 created in the same request"
    );

    // Insert-then-CLEAR of the same graph in one request nets to empty —
    // CLEAR sees the same-request insert through the sequential novelty view.
    let g2 = "http://example.org/g2";
    let insert_then_clear = format!(
        r#"INSERT DATA {{ GRAPH <{g2}> {{ <http://example.org/s2> <http://example.org/p> "w" }} }} ;
           CLEAR GRAPH <{g2}>"#
    );
    fluree
        .graph("it/multiop-graph-mgmt:main")
        .transact()
        .sparql_update(&insert_then_clear)
        .commit()
        .await
        .expect("INSERT DATA ; CLEAR executes as one atomic commit");
    let ledger = fluree
        .ledger("it/multiop-graph-mgmt:main")
        .await
        .expect("ledger");
    assert_eq!(
        count_in_graph(&fluree, &ledger, g2).await,
        0,
        "CLEAR must retract the same-request insert"
    );
}

/// CLEAR of an annotation-bearing graph retracts the whole reification bundle
/// (base edge + f:reifies* anchors) cleanly: the graph reads empty, and
/// re-inserting the SAME annotated edge afterwards succeeds — a leftover
/// (orphaned) anchor would collide with the re-insert's bundle instead.
#[tokio::test]
async fn test_clear_of_annotation_bearing_graph_is_clean() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "it/clear-annotations:main";
    let ledger = genesis_ledger(&fluree, ledger_id).await;
    let seed = r#"PREFIX ex: <http://example.org/>
INSERT DATA { ex:alice ex:worksFor ex:acme {| ex:role "Engineer" |} . }"#;
    let ledger = run_sparql_update(&fluree, ledger, seed).await.ledger;
    assert!(
        count_in_default(&fluree, &ledger).await >= 1,
        "annotated edge seeded"
    );

    // CLEAR DEFAULT retracts base edge AND annotation bundle.
    let ledger = run_sparql_update(&fluree, ledger, "CLEAR DEFAULT")
        .await
        .ledger;
    assert_eq!(
        count_in_default(&fluree, &ledger).await,
        0,
        "CLEAR DEFAULT must leave nothing behind (no orphaned anchors)"
    );

    // Re-inserting the identical annotated edge succeeds cleanly — a leftover
    // anchor from an incomplete retraction would corrupt this bundle.
    let ledger = run_sparql_update(&fluree, ledger, seed).await.ledger;
    assert!(
        count_in_default(&fluree, &ledger).await >= 1,
        "re-insert after CLEAR must succeed with a clean bundle"
    );
}

/// CREATE registers the graph in the additive registry, so a subsequent
/// non-SILENT COPY/MOVE/ADD from it is a legitimate EMPTY source — not the O3
/// "source graph does not exist" error, which contradicted CREATE's reported
/// success. Covers both the cross-request and the same-request (multi-op)
/// flow; the never-CREATEd control still errors.
#[tokio::test]
async fn test_create_registers_graph_as_transfer_source() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "it/create-registers:main";
    let dest = "http://example.org/dest";
    let fresh = "http://example.org/fresh";
    let ledger = genesis_ledger(&fluree, ledger_id).await;
    let seed = format!(
        r#"INSERT DATA {{ GRAPH <{dest}> {{ <http://example.org/s> <http://example.org/p> "v" }} }}"#
    );
    let ledger = run_sparql_update(&fluree, ledger, &seed).await.ledger;

    // Cross-request: CREATE then COPY. The COPY must succeed (empty source
    // overwrites dest → dest emptied), not raise SourceGraphNotFound.
    let ledger = run_sparql_update(&fluree, ledger, &format!("CREATE GRAPH <{fresh}>"))
        .await
        .ledger;
    let ledger = run_sparql_update(&fluree, ledger, &format!("COPY <{fresh}> TO <{dest}>"))
        .await
        .ledger;
    assert_eq!(
        count_in_graph(&fluree, &ledger, dest).await,
        0,
        "COPY from a CREATEd (registered, empty) source must proceed"
    );

    // Control: a never-CREATEd source still errors non-SILENTLY.
    let err = try_run_sparql_update(
        &fluree,
        ledger.clone(),
        &format!("COPY <http://example.org/never> TO <{dest}>"),
    )
    .await
    .expect_err("COPY from a never-registered source must still error");
    assert!(err.contains("does not exist"), "got: {err}");

    // Same-request (multi-op): CREATE ; ADD in one atomic commit — the second
    // op must see the first's provisional registration.
    fluree
        .create_ledger("it/create-registers-multi:main")
        .await
        .expect("create ledger");
    fluree
        .graph("it/create-registers-multi:main")
        .transact()
        .sparql_update(
            "CREATE GRAPH <http://example.org/g1> ; \
             ADD <http://example.org/g1> TO <http://example.org/g2>",
        )
        .commit()
        .await
        .expect("CREATE ; ADD must commit (registered empty source)");
}

/// O7 (transact-template twin): an anonymous `[]` in an INSERT template mints
/// a non-lexable `_:[]{n}` label, so it can never collide with a hand-written
/// `_:bN` in the same template. Before the fix the first anon minted `_:b0`,
/// fusing with a user's `_:b0` into ONE node per solution.
#[tokio::test]
async fn test_insert_template_anon_blank_never_merges_with_labeled() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "it/template-anon-blanks:main";
    let ledger = genesis_ledger(&fluree, ledger_id).await;
    let seed = r#"INSERT DATA { <http://example.org/s> <http://example.org/handle> "h1" }"#;
    let ledger = run_sparql_update(&fluree, ledger, seed).await.ledger;

    // One solution row; the template mints `[]` AND user-labeled `_:b0` —
    // they must become TWO distinct blank nodes.
    let ledger = run_sparql_update(
        &fluree,
        ledger,
        r"PREFIX ex: <http://example.org/>
INSERT { [] ex:tagQ ?h . _:b0 ex:tagP ?h }
WHERE { ?s ex:handle ?h }",
    )
    .await
    .ledger;

    // No single subject may carry BOTH tag predicates (the fusion signature).
    let fused = support::query_sparql(
        &fluree,
        &ledger,
        "PREFIX ex: <http://example.org/> \
         SELECT ?b WHERE { ?b ex:tagQ ?h . ?b ex:tagP ?h }",
    )
    .await
    .expect("fusion probe")
    .to_jsonld(&ledger.snapshot)
    .expect("to_jsonld");
    assert_eq!(
        fused.as_array().map(Vec::len).unwrap_or(0),
        0,
        "anon [] and user _:b0 template blanks fused into one node: {fused}"
    );

    // And both tags landed (two distinct blank subjects exist).
    for tag in ["tagQ", "tagP"] {
        let rows = support::query_sparql(
            &fluree,
            &ledger,
            &format!("PREFIX ex: <http://example.org/> SELECT ?b WHERE {{ ?b ex:{tag} ?h }}"),
        )
        .await
        .expect("tag probe")
        .to_jsonld(&ledger.snapshot)
        .expect("to_jsonld");
        assert_eq!(
            rows.as_array().map(Vec::len).unwrap_or(0),
            1,
            "expected exactly one {tag} subject: {rows}"
        );
    }
}

/// Schema flakes (rdfs:Class / rdfs:subClassOf …) are judged by modify
/// policy like any other, so a view-only, default-deny identity cannot
/// `CLEAR DEFAULT` a schema-only default graph, as the companion test above
/// shows it cannot clear a plain triple. Writing the hierarchy widens what
/// policies on its classes and properties allow, so it is not exempt.
#[tokio::test]
async fn test_clear_default_schema_flakes_follow_modify_policy() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "it/graph-mgmt-schema-policy:main";
    let ledger = genesis_ledger(&fluree, ledger_id).await;

    // Schema-only default graph: one class declaration.
    let ledger = run_sparql_update(
        &fluree,
        ledger,
        r"PREFIX rdfs: <http://www.w3.org/2000/01/rdf-schema#>
INSERT DATA { <http://example.org/MyClass> a rdfs:Class }",
    )
    .await
    .ledger;
    assert_eq!(count_in_default(&fluree, &ledger).await, 1);

    // Same view-only, default-deny policy the non-schema test uses.
    let policy = json!([{
        "@id": "ex:viewOnly",
        "f:action": [{"@id": "f:view"}],
        "f:allow": true
    }]);
    let qc_opts = fluree_db_api::GovernanceOptions {
        policy: Some(policy),
        default_allow: Some(false),
        ..Default::default()
    };
    let policy_ctx = fluree_db_api::policy_builder::build_policy_context_from_opts(
        &ledger.snapshot,
        ledger.novelty.as_ref(),
        Some(ledger.novelty.as_ref()),
        ledger.t(),
        &qc_opts,
        &[0],
    )
    .await
    .expect("build policy context");

    let err = fluree
        .stage_owned(ledger.clone())
        .txn(Txn::clear_default_graph())
        .policy(policy_ctx)
        .execute()
        .await
        .map(|_| ())
        .expect_err("a view-only identity cleared the ontology");
    assert_eq!(err.status_code(), 403, "{err}");
    assert!(
        err.to_string()
            .contains("Policy enforcement prevents modification"),
        "{err}"
    );
    assert_eq!(
        count_in_default(&fluree, &ledger).await,
        1,
        "the class declaration survives"
    );
}

/// §13.2 on the UPDATE-WHERE path (#1483 review): `USING <g1> USING <g2>`
/// forms a default-graph UNION whose members must set-merge — a triple present
/// in both graphs binds ONE WHERE solution. Observable through per-solution
/// INSERT-template blank minting: a bag WHERE minted TWO fresh blanks for the
/// shared triple, a set mints one.
#[tokio::test]
async fn test_using_multi_default_union_is_a_set() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "it/using-set-merge:main";
    let g1 = "http://example.org/g1";
    let g2 = "http://example.org/g2";
    let ledger = genesis_ledger(&fluree, ledger_id).await;
    // The SAME triple in both graphs.
    let seed = format!(
        r#"INSERT DATA {{
            GRAPH <{g1}> {{ <http://example.org/s> <http://example.org/p> "shared" }}
            GRAPH <{g2}> {{ <http://example.org/s> <http://example.org/p> "shared" }}
        }}"#
    );
    let ledger = run_sparql_update(&fluree, ledger, &seed).await.ledger;

    // One WHERE solution → one minted template blank carrying ex:saw.
    let ledger = run_sparql_update(
        &fluree,
        ledger,
        &format!(
            "PREFIX ex: <http://example.org/> \
             INSERT {{ [] ex:saw ?o }} USING <{g1}> USING <{g2}> \
             WHERE {{ ?s ex:p ?o }}"
        ),
    )
    .await
    .ledger;

    let rows = support::query_sparql(
        &fluree,
        &ledger,
        "PREFIX ex: <http://example.org/> SELECT ?b WHERE { ?b ex:saw ?o }",
    )
    .await
    .expect("blank probe")
    .to_jsonld(&ledger.snapshot)
    .expect("to_jsonld");
    assert_eq!(
        rows.as_array().map(Vec::len).unwrap_or(0),
        1,
        "the shared triple must bind ONE set-merged WHERE solution (one minted \
         blank), not one per USING member: {rows}"
    );
}

#[tokio::test]
async fn the_config_graph_is_addressable_by_its_full_iri() {
    // `#config` is reserved the way `#txn-meta` is, but only `txn-meta` had an
    // arm — so `#config` fell through to an exact-IRI lookup for the bare
    // fragment, which cannot match: the graph is registered under its full
    // `urn:fluree:<ledger>#config` IRI. Every `FROM <…#config>` in the docs
    // failed with "Unknown named graph '#config'".
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "it/named-graphs:config-addressable";

    let committed = fluree
        .insert(
            genesis_ledger(&fluree, ledger_id).await,
            &json!({
                "@context": {"ex": "http://example.org/"},
                "@id": "ex:alice",
                "ex:knows": {"@id": "ex:bob"}
            }),
        )
        .await
        .expect("seed");
    assert!(committed.ledger.t() > 0);

    // Addressing the config graph resolves rather than erroring. It may hold
    // nothing on a ledger that was never configured; what is pinned here is
    // that the reference resolves to the reserved graph at all.
    let view = fluree
        .db(&format!("urn:fluree:{ledger_id}#config"))
        .await
        .expect("the config graph must be addressable by its full IRI");
    assert_eq!(view.graph_id, fluree_db_core::CONFIG_GRAPH_ID);

    // The alias form resolves to the same graph.
    let aliased = fluree
        .db(&format!("{ledger_id}#config"))
        .await
        .expect("the alias form resolves too");
    assert_eq!(aliased.graph_id, fluree_db_core::CONFIG_GRAPH_ID);
}

/// `graph()` takes every address `db()` takes (#1961): a graph selector
/// (`ledger#txn-meta`, `ledger#<graph IRI>`), the `urn:fluree:` spelling and a
/// time pin, alone or together with `graph_at`. A write applies to the whole
/// ledger at HEAD, so a handle that names a graph or a past state refuses it.
#[tokio::test]
async fn graph_handles_take_the_addresses_db_takes() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "it/graph-handle-addresses:main";
    let audit = "http://example.org/graphs/audit";
    let ledger = genesis_ledger(&fluree, ledger_id).await;
    let trig = format!(
        r#"
        @prefix ex: <http://example.org/> .
        ex:alice ex:name "Alice" .
        GRAPH <{audit}> {{ ex:event1 ex:desc "login" . }}
        "#
    );
    let first = fluree
        .stage_owned(ledger)
        .upsert_turtle(&trig)
        .execute()
        .await
        .expect("t1");
    fluree
        .insert(
            first.ledger,
            &json!({"@context": {"ex": "http://example.org/"}, "@id": "ex:bob", "ex:name": "Bob"}),
        )
        .await
        .expect("t2");

    let ctx = json!({"ex": "http://example.org/", "f": "https://ns.flur.ee/db#"});
    let names = json!({"@context": ctx, "select": "?n",
                       "where": {"@id": "?s", "ex:name": "?n"}, "orderBy": "?n"});
    let descs = json!({"@context": ctx, "select": "?d", "where": {"@id": "?s", "ex:desc": "?d"}});
    let commits = json!({"@context": ctx, "select": "?t",
                         "where": {"@id": "?c", "f:t": "?t"}, "orderBy": "?t"});
    async fn run(
        graph: fluree_db_api::Graph<'_>,
        q: &serde_json::Value,
    ) -> fluree_db_api::Result<serde_json::Value> {
        graph.query().jsonld(q).execute_formatted().await
    }

    let both = json!(["Alice", "Bob"]);
    let alice = json!(["Alice"]);
    for (address, query, expected) in [
        (ledger_id.to_string(), &names, &both),
        (format!("urn:fluree:{ledger_id}"), &names, &both),
        (format!("{ledger_id}@t:1"), &names, &alice),
        (format!("{ledger_id}#{audit}"), &descs, &json!(["login"])),
        (format!("{ledger_id}#{audit}"), &names, &json!([])),
    ] {
        let rows = run(fluree.graph(&address), query)
            .await
            .unwrap_or_else(|e| panic!("graph({address}): {e}"));
        assert_eq!(&rows, expected, "graph({address})");
    }

    // The reserved txn-meta graph, as the connection route reads it.
    let txn_meta = format!("{ledger_id}#txn-meta");
    let via_handle = run(fluree.graph(&txn_meta), &commits)
        .await
        .expect("graph(ledger#txn-meta)");
    let mut from = commits.clone();
    from["from"] = json!(txn_meta);
    let via_from = fluree
        .query_from()
        .jsonld(&from)
        .execute_formatted()
        .await
        .expect("from ledger#txn-meta");
    assert_eq!(via_handle, via_from);
    assert_eq!(via_handle.as_array().map(Vec::len), Some(2), "{via_handle}");

    // A pin in the address and one from graph_at: equal is fine, different is refused.
    let at_one = format!("{ledger_id}@t:1");
    let rows = run(
        fluree.graph_at(&at_one, fluree_db_api::TimeSpec::AtT(1)),
        &names,
    )
    .await
    .expect("same pin twice");
    assert_eq!(rows, alice);
    let err = run(
        fluree.graph_at(&at_one, fluree_db_api::TimeSpec::AtT(2)),
        &names,
    )
    .await
    .expect_err("two different pins");
    assert_eq!(err.status_code(), 400, "{err}");

    // db() honors a pin too.
    let view = fluree.db(&at_one).await.expect("db(ledger@t:1)");
    let rows = fluree
        .query(&view, &names)
        .await
        .expect("query the pinned view")
        .to_jsonld(view.snapshot.as_ref())
        .expect("to_jsonld");
    assert_eq!(rows, alice);

    // Writes: the whole ledger at HEAD, in any spelling of its address.
    let data =
        json!({"@context": {"ex": "http://example.org/"}, "@id": "ex:carol", "ex:name": "Carol"});
    for (address, refusal) in [
        (format!("{ledger_id}#{audit}"), "graph-qualified"),
        (format!("{ledger_id}#txn-meta"), "graph-qualified"),
        (at_one.clone(), "time-pinned"),
    ] {
        let err = fluree
            .graph(&address)
            .transact()
            .insert(&data)
            .commit()
            .await
            .err()
            .unwrap_or_else(|| panic!("transact through {address} must be refused"));
        assert_eq!(err.status_code(), 400, "{address}: {err}");
        assert!(err.to_string().contains(refusal), "{address}: {err}");
        let err = fluree
            .graph(&address)
            .transact()
            .insert(&data)
            .stage()
            .await
            .err()
            .unwrap_or_else(|| panic!("stage through {address} must be refused"));
        assert!(err.to_string().contains(refusal), "{address}: {err}");
    }
    let out = fluree
        .graph(&format!("urn:fluree:{ledger_id}"))
        .transact()
        .insert(&data)
        .commit()
        .await
        .expect("transact through the URN spelling");
    assert_eq!(out.receipt.t, 3);
}

/// A well-formed id that names no ledger stays a not-found error whose text
/// says so, through every address entry point (callers match on it), and
/// `refresh` reports nothing to refresh.
#[tokio::test]
async fn a_missing_ledger_reads_as_not_found_at_every_entry_point() {
    let fluree = FlureeBuilder::memory()
        .with_ledger_cache_config(LedgerManagerConfig::default())
        .build_memory();
    let missing = "it/no-such-ledger:main";
    let query = json!({"select": ["?s"], "where": {"@id": "?s", "?p": "?o"}});

    let mut errors = vec![
        (
            "ledger_cached",
            fluree
                .ledger_cached(missing)
                .await
                .err()
                .map(|e| e.to_string()),
        ),
        (
            "ledger_info",
            fluree
                .ledger_info(missing)
                .execute()
                .await
                .err()
                .map(|e| e.to_string()),
        ),
        ("db", fluree.db(missing).await.err().map(|e| e.to_string())),
        (
            "graph().query()",
            fluree
                .graph(missing)
                .query()
                .jsonld(&query)
                .execute()
                .await
                .err()
                .map(|e| e.to_string()),
        ),
    ];
    errors.retain(|(_, e)| {
        !e.as_deref()
            .is_some_and(|e| e.to_lowercase().contains("not found"))
    });
    assert!(errors.is_empty(), "{errors:?}");
    assert!(fluree
        .refresh(missing, Default::default())
        .await
        .expect("refresh")
        .is_none());
}

const W_G1: &str = "http://example.org/w/g1";
const W_NEWG: &str = "http://example.org/w/newg";

/// Default graph `ex:a ex:v "d1" . ex:b ex:v "d2"`; `<g1>` holds `ex:c ex:v "g1"`.
fn where_dataset_seed() -> String {
    format!(
        r#"PREFIX ex: <http://example.org/>
           INSERT DATA {{
               ex:a ex:v "d1" . ex:b ex:v "d2" .
               GRAPH <{W_G1}> {{ ex:c ex:v "g1" }}
           }}"#
    )
}

/// What one update case should leave behind.
enum WhereExpect {
    /// Triples in (the default graph, `<g1>`, `<newg>`).
    Counts([usize; 3]),
    /// The update is refused, with this in the message, and nothing changes.
    Refused(&'static str),
}

/// Run one update case on a fresh seeded ledger. `LEDGER`, `SHORT` and `URN`
/// in the update stand for the ledger's id, its name without the branch, and
/// its `urn:fluree:` spelling.
async fn run_where_dataset_case(
    fluree: &fluree_db_api::Fluree,
    ledger_id: &str,
    update: WhereUpdate<'_>,
) -> std::result::Result<[usize; 3], String> {
    let short = ledger_id.strip_suffix(":main").expect(":main ledger id");
    let fill = |text: &str| {
        text.replace("URN", &format!("urn:fluree:{ledger_id}"))
            .replace("LEDGER", ledger_id)
            .replace("SHORT", short)
    };
    let ledger = run_sparql_update(
        fluree,
        genesis_ledger(fluree, ledger_id).await,
        &where_dataset_seed(),
    )
    .await
    .ledger;
    let outcome = match update {
        WhereUpdate::Sparql(text) => try_sparql_update(fluree, ledger, &fill(text)).await,
        WhereUpdate::JsonLd(json) => {
            let mut json: serde_json::Value =
                serde_json::from_str(&fill(&json.to_string())).expect("update json");
            json["@context"] = json!({"ex": "http://example.org/"});
            fluree.update(ledger, &json).await
        }
    };
    let ledger = outcome.map_err(|e| e.to_string())?.ledger;
    Ok([
        count_in_default(fluree, &ledger).await,
        count_in_graph(fluree, &ledger, W_G1).await,
        count_in_graph(fluree, &ledger, W_NEWG).await,
    ])
}

enum WhereUpdate<'a> {
    Sparql(&'a str),
    JsonLd(&'a serde_json::Value),
}

/// An update's WHERE-dataset references (`USING`, `USING NAMED`, `WITH`,
/// JSON-LD `from` / `graph`) resolve in the transaction's ledger through the
/// table a query's FROM uses. The ledger's own address names its default graph
/// in every spelling and in both branches, `L#config` names the config graph,
/// and a graph the ledger does not have names an empty graph, so the WHERE
/// binds nothing (SPARQL 1.1 Update §3.1.3, Query §13.2). An unknown graph
/// used to read the real default graph, so a DELETE emptied it; a
/// multi-`USING` dropped the ledger's address; JSON-LD refused
/// `"from": "L:main"` as an undefined prefix. An IRI that also reads as
/// another ledger's address (`urn:g1`, `ex:g`, `w-other-ledger:main`) is a
/// graph IRI too, one the ledger has no graph under, so it contributes
/// nothing, as a SPARQL `USING` of it did on `main`. An address that can only
/// name another ledger (`w-other-ledger`), or a pinned address, is refused.
#[tokio::test]
async fn update_where_dataset_references_resolve_in_the_transactions_ledger() {
    use WhereExpect::{Counts, Refused};

    let fluree = FlureeBuilder::memory().build_memory();
    let ex = "PREFIX ex: <http://example.org/> ";
    let (g1, newg) = (W_G1, W_NEWG);
    let delete_using =
        |using: &str| format!("{ex}DELETE {{ ?s ex:v ?o }} {using} WHERE {{ ?s ex:v ?o }}");
    let sparql: Vec<(&str, String, WhereExpect)> = vec![
        ("USING an unknown graph", delete_using("USING <http://example.org/typo>"), Counts([2, 1, 0])),
        (
            "WITH a new graph",
            format!("{ex}WITH <{newg}> INSERT {{ ?s ex:copy ?o }} WHERE {{ ?s ex:v ?o }}"),
            Counts([2, 1, 0]),
        ),
        ("USING the ledger's id", delete_using("USING <LEDGER>"), Counts([0, 1, 0])),
        (
            "USING two unknown graphs",
            delete_using("USING <http://example.org/t1> USING <http://example.org/t2>"),
            Counts([2, 1, 0]),
        ),
        ("USING <g1>, default-graph template", delete_using(&format!("USING <{g1}>")), Counts([2, 1, 0])),
        (
            "USING <g1>, GRAPH <g1> template",
            format!("{ex}DELETE {{ GRAPH <{g1}> {{ ?s ex:v ?o }} }} USING <{g1}> WHERE {{ ?s ex:v ?o }}"),
            Counts([2, 0, 0]),
        ),
        ("USING the ledger's id and <g1>", delete_using(&format!("USING <LEDGER> USING <{g1}>")), Counts([0, 1, 0])),
        ("USING the ledger's name", delete_using("USING <SHORT>"), Counts([0, 1, 0])),
        ("USING the ledger's URN", delete_using("USING <URN>"), Counts([0, 1, 0])),
        ("USING <L#config>", delete_using("USING <LEDGER#config>"), Counts([2, 1, 0])),
        ("USING the config URN", delete_using("USING <URN#config>"), Counts([2, 1, 0])),
        ("another ledger", delete_using("USING <w-other-ledger>"), Refused("names ledger")),
        ("a pinned address", delete_using("USING <LEDGER@t:1>"), Refused("pins a time")),
        (
            "USING NAMED another ledger",
            delete_using("USING NAMED <w-other-ledger>"),
            Refused("names ledger"),
        ),
        ("USING <urn:g1>, a graph the ledger lacks", delete_using("USING <urn:g1>"), Counts([2, 1, 0])),
        (
            "USING an IRI that also reads as another ledger",
            delete_using("USING <w-other-ledger:main>"),
            Counts([2, 1, 0]),
        ),
        (
            "USING NAMED <eg:g>, a graph the ledger lacks",
            format!(
                "{ex}DELETE {{ ?s ex:v ?o }} USING NAMED <eg:g> \
                 WHERE {{ GRAPH <eg:g> {{ ?s ex:v ?o }} }}"
            ),
            Counts([2, 1, 0]),
        ),
        (
            "USING NAMED an IRI that also reads as another ledger",
            delete_using("USING NAMED <w-other-ledger:main>"),
            Counts([2, 1, 0]),
        ),
    ];
    let v = json!({"@id": "?s", "ex:v": "?o"});
    let copy = json!({"@id": "?s", "ex:copy": "?o"});
    let jsonld: Vec<(&str, serde_json::Value, WhereExpect)> = vec![
        (
            "from an unknown graph",
            json!({"from": "http://example.org/typo2", "where": v, "delete": v}),
            Counts([2, 1, 0]),
        ),
        (
            "graph: a new graph",
            json!({"graph": newg, "where": v, "insert": copy}),
            Counts([2, 1, 0]),
        ),
        (
            "from the ledger's id",
            json!({"from": "LEDGER", "where": v, "delete": v}),
            Counts([0, 1, 0]),
        ),
        (
            "from the ledger's name",
            json!({"from": "SHORT", "where": v, "delete": v}),
            Counts([0, 1, 0]),
        ),
        (
            "from the ledger's URN",
            json!({"from": "URN", "where": v, "delete": v}),
            Counts([0, 1, 0]),
        ),
        (
            "from the ledger's id and <g1>",
            json!({"from": ["LEDGER", g1], "where": v, "delete": v}),
            Counts([0, 1, 0]),
        ),
        (
            "from L#config",
            json!({"from": "LEDGER#config", "where": v, "delete": v}),
            Counts([2, 1, 0]),
        ),
        (
            "another ledger",
            json!({"from": "w-other-ledger", "where": v, "delete": v}),
            Refused("names ledger"),
        ),
        (
            "a pinned address",
            json!({"from": "LEDGER@t:1", "where": v, "delete": v}),
            Refused("pins a time"),
        ),
        (
            "from <urn:g1>, a graph the ledger lacks",
            json!({"from": "urn:g1", "where": v, "delete": v}),
            Counts([2, 1, 0]),
        ),
        (
            "from an IRI that also reads as another ledger",
            json!({"from": "w-other-ledger:main", "where": v, "delete": v}),
            Counts([2, 1, 0]),
        ),
        (
            "fromNamed <urn:g1>, a graph the ledger lacks",
            json!({"fromNamed": ["urn:g1"], "where": [["graph", "urn:g1", v]], "delete": v}),
            Counts([2, 1, 0]),
        ),
    ];

    let mut failures = Vec::new();
    let cases = sparql
        .iter()
        .map(|(case, text, expect)| (format!("SPARQL {case}"), WhereUpdate::Sparql(text), expect))
        .chain(jsonld.iter().map(|(case, json, expect)| {
            (format!("JSON-LD {case}"), WhereUpdate::JsonLd(json), expect)
        }));
    for (i, (case, update, expect)) in cases.enumerate() {
        let ledger_id = format!("it/where-dataset-{i}:main");
        let got = run_where_dataset_case(&fluree, &ledger_id, update).await;
        match (expect, &got) {
            (Counts(want), Ok(counts)) if counts == want => {}
            (Refused(text), Err(e)) if e.contains(text) => {}
            _ => failures.push(format!("{case}: got {got:?}")),
        }
    }
    assert!(failures.is_empty(), "\n{}", failures.join("\n"));
}

/// A `?g` bound to the ledger's own address before `GRAPH ?g` names the
/// ledger's default graph in an update's WHERE, as `GRAPH <address>` does: a
/// JSON-LD top-level `values`, a `where` `["values", …]`, and the SPARQL
/// `VALUES` twin, in either spelling of the address, each delete the default
/// graph's match and leave `G1` alone. The top-level `values` cell is encoded
/// with a namespace code the update allocates (no `urn:fluree:` IRI is stored
/// yet), which the WHERE still reads.
#[tokio::test]
async fn an_update_reads_a_graph_variable_bound_to_the_ledger_address() {
    const G1: &str = "http://example.org/g1";
    let fluree = FlureeBuilder::memory().build_memory();
    let ctx = json!({"ex": "http://example.org/"});
    let forms = [
        "JSON-LD top-level values",
        "JSON-LD where values",
        "SPARQL VALUES",
        "SPARQL VALUES, short id",
    ];
    let mut failures = Vec::new();
    for (i, form) in forms.into_iter().enumerate() {
        let ledger_id = format!("addrg{i}:main");
        let urn = format!("urn:fluree:{ledger_id}");
        let ledger = fluree
            .stage_owned(genesis_ledger(&fluree, &ledger_id).await)
            .upsert_turtle(&format!(
                "@prefix ex: <http://example.org/> .\n\
                 ex:a ex:v \"default\" .\n\
                 GRAPH <{G1}> {{ ex:b ex:v \"g1\" . }}\n"
            ))
            .execute()
            .await
            .expect("seed")
            .ledger;
        let jsonld = |body: serde_json::Value| {
            let (fluree, ledger) = (&fluree, ledger.clone());
            async move {
                fluree
                    .stage_owned(ledger)
                    .update(&body)
                    .execute()
                    .await
                    .map(|r| r.ledger)
                    .map_err(|e| e.to_string())
            }
        };
        let sparql = |binding: String| {
            let (fluree, ledger) = (&fluree, ledger.clone());
            async move {
                run_sparql_update_result(
                    fluree,
                    ledger,
                    &format!(
                        "PREFIX ex: <http://example.org/> \
                         DELETE {{ ?s ex:v ?o }} WHERE {{ {binding} GRAPH ?g {{ ?s ex:v ?o }} }}"
                    ),
                )
                .await
                .map(|r| r.ledger)
                .map_err(|e| e.to_string())
            }
        };
        let staged = match form {
            "JSON-LD top-level values" => {
                jsonld(json!({
                    "@context": ctx,
                    "values": ["?g", [{"@id": urn}]],
                    "where": [["graph", "?g", {"@id": "?s", "ex:v": "?o"}]],
                    "delete": {"@id": "?s", "ex:v": "?o"}
                }))
                .await
            }
            "JSON-LD where values" => {
                jsonld(json!({
                    "@context": ctx,
                    "where": [
                        ["values", ["?g", [{"@id": urn}]]],
                        ["graph", "?g", {"@id": "?s", "ex:v": "?o"}]
                    ],
                    "delete": {"@id": "?s", "ex:v": "?o"}
                }))
                .await
            }
            "SPARQL VALUES" => sparql(format!("VALUES ?g {{ <{urn}> }}")).await,
            _ => sparql(format!("VALUES ?g {{ <addrg{i}> }}")).await,
        };
        let ledger = match staged {
            Ok(ledger) => ledger,
            Err(e) => {
                failures.push(format!("{form}: {e}"));
                continue;
            }
        };
        let read = |query: String| {
            let (fluree, ledger) = (&fluree, &ledger);
            async move {
                crate::support::query_sparql(fluree, ledger, &query)
                    .await
                    .unwrap_or_else(|e| panic!("{query}: {e}"))
                    .to_jsonld(&ledger.snapshot)
                    .expect("jsonld")
            }
        };
        let default =
            read("PREFIX ex: <http://example.org/> SELECT ?o WHERE { ?s ex:v ?o }".to_string())
                .await;
        let g1 = read(format!(
            "PREFIX ex: <http://example.org/> SELECT ?o WHERE {{ GRAPH <{G1}> {{ ?s ex:v ?o }} }}"
        ))
        .await;
        if default != json!([]) || g1 != json!([["g1"]]) {
            failures.push(format!("{form}: default {default}, g1 {g1}"));
        }
    }
    assert!(failures.is_empty(), "\n{}", failures.join("\n"));
}

/// A top-level `values` IRI in a namespace the ledger does not have yet still
/// writes as that IRI: a template inserting it reads back by the IRI.
#[tokio::test]
async fn a_top_level_values_iri_in_a_new_namespace_writes_and_reads_as_itself() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger = fluree
        .stage_owned(genesis_ledger(&fluree, "values-new-ns:main").await)
        .upsert_turtle("@prefix ex: <http://example.org/> .\nex:a ex:v \"default\" .\n")
        .execute()
        .await
        .expect("seed")
        .ledger;
    let ledger = fluree
        .stage_owned(ledger)
        .update(&json!({
            "@context": {"ex": "http://example.org/"},
            "values": [["?s", "?o"], [[{"@id": "urn:brandnew:x"}, "v"]]],
            "insert": {"@id": "?s", "ex:p": "?o"}
        }))
        .execute()
        .await
        .expect("insert through values")
        .ledger;
    let rows = crate::support::query_sparql(
        &fluree,
        &ledger,
        "PREFIX ex: <http://example.org/> SELECT ?o WHERE { <urn:brandnew:x> ex:p ?o }",
    )
    .await
    .expect("query")
    .to_jsonld(&ledger.snapshot)
    .expect("jsonld");
    assert_eq!(rows, json!([["v"]]));
}

/// A join inside a graph the index has no branch for: a named graph first
/// written after the last index, and the default graph of a ledger whose
/// indexed facts are all in named graphs. The join probes that graph by
/// subject, and the graph holds nothing for the probe, so it answers with no
/// rows. `ex:sel` is read from novelty, and `ex:v` is known to the index only
/// from g1, where it has enough rows that the join reads `ex:sel` first.
///
/// The per-row path answers the same rows, so the default-graph and `GRAPH`
/// spellings are pinned to the batched subject probe, the read that needs the
/// graph's branch. `FROM <urn:g3>` reads g3 as a dataset, where the probe lane
/// declines today, so only its rows are checked.
#[tokio::test(flavor = "current_thread")]
async fn a_join_in_a_graph_written_after_the_index_probes_it_and_finds_nothing() {
    let id = "probe-branchless-graph:main";
    let fluree = FlureeBuilder::memory().without_indexing().build_memory();
    let ledger = fluree.create_ledger(id).await.expect("create");
    fluree
        .stage_owned(ledger)
        .insert_turtle(
            "@prefix ex: <http://example.org/> .\n\
             GRAPH <urn:g1> {\n\
               ex:s ex:sel ex:y0 .\n\
               ex:y0 ex:v \"x\" . ex:y1 ex:v \"x\" . ex:y2 ex:v \"x\" . ex:y3 ex:v \"x\" .\n\
               ex:y4 ex:v \"x\" . ex:y5 ex:v \"x\" . ex:y6 ex:v \"x\" . ex:y7 ex:v \"x\" .\n\
             }",
        )
        .execute()
        .await
        .expect("seed g1");
    fluree
        .reindex(id, fluree_db_api::ReindexOptions::default())
        .await
        .expect("index");
    let ledger = fluree.ledger(id).await.expect("load");
    let ledger = fluree
        .stage_owned(ledger)
        .insert_turtle(
            "@prefix ex: <http://example.org/> .\n\
             ex:a ex:sel ex:y0 .\n\
             GRAPH <urn:g3> { ex:b ex:sel ex:y0 . }",
        )
        .execute()
        .await
        .expect("write the default graph and g3")
        .ledger;

    let join = "?x ex:sel ?y . ?y ex:v ?o";
    let sparql = |dataset: &str, body: &str| {
        format!("PREFIX ex: <http://example.org/>\nSELECT ?x ?o {dataset} WHERE {{ {body} }}")
    };
    let default_graph = sparql("", join);
    let from_g3 = sparql("FROM <urn:g3>", join);
    let graph_g3 = sparql("", &format!("GRAPH <urn:g3> {{ {join} }}"));
    let graph_g1 = sparql("", &format!("GRAPH <urn:g1> {{ {join} }}"));
    let jsonld_graph_g3 = json!({
        "@context": {"ex": "http://example.org/"},
        "select": ["?x", "?o"],
        "where": [["graph", "urn:g3", {"@id": "?x", "ex:sel": "?y"}, {"@id": "?y", "ex:v": "?o"}]]
    });
    // (spelling, query, rows, pinned to the batched subject probe)
    let cases: [(&str, fluree_db_api::QueryInput<'_>, usize, bool); 5] = [
        ("default graph", default_graph.as_str().into(), 0, true),
        ("FROM <urn:g3>", from_g3.as_str().into(), 0, false),
        ("GRAPH <urn:g3>", graph_g3.as_str().into(), 0, true),
        ("JSON-LD graph urn:g3", (&jsonld_graph_g3).into(), 0, true),
        ("GRAPH <urn:g1>", graph_g1.as_str().into(), 1, true),
    ];

    let db = support::graphdb_from_ledger(&ledger);
    let (store, guard) = support::span_capture::init_test_tracing();

    let mut failures = Vec::new();
    for (label, query, rows, pinned) in cases {
        let before = store.find_events("nested loop join runtime path").len();
        let result = match fluree.query(&db, query).await {
            Ok(result) => result,
            Err(err) => {
                failures.push(format!("{label}: {err}"));
                continue;
            }
        };
        // (use_batched, batched_eligible, batched_object_eligible), read
        // before formatting, which runs queries of its own.
        let routes: Vec<[String; 3]> = store.find_events("nested loop join runtime path")[before..]
            .iter()
            .map(|e| {
                ["use_batched", "batched_eligible", "batched_object_eligible"]
                    .map(|f| e.fields.get(f).cloned().unwrap_or_default())
            })
            .collect();
        let answer = result
            .to_jsonld_async(db.as_graph_db_ref())
            .await
            .expect("format");
        if answer.as_array().map(Vec::len) != Some(rows) {
            failures.push(format!("{label}: expected {rows} rows, got {answer}"));
        }
        let subject_probe = ["true", "true", "false"].map(String::from);
        if pinned && !routes.contains(&subject_probe) {
            failures.push(format!(
                "{label}: must take the batched subject probe, took {routes:?}"
            ));
        }
    }
    drop(guard);
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}
