//! Integration tests for the bulk import pipeline (Tier 2: spool/merge/remap).
//!
//! These tests exercise the full `fluree.create("db").import(path).execute()` path
//! end-to-end: write TTL → import → query the resulting indexed ledger.

#![cfg(feature = "native")]

use crate::support;
use fluree_db_api::FlureeBuilder;
use fluree_db_core::{LedgerSnapshot, Sid};
use serde_json::json;
use std::io::Write;

/// Write a TTL string to a temp file and return the path.
fn write_ttl(dir: &std::path::Path, name: &str, content: &str) -> std::path::PathBuf {
    let path = dir.join(name);
    let mut f = std::fs::File::create(&path).expect("create ttl file");
    f.write_all(content.as_bytes()).expect("write ttl");
    path
}

/// Helper: extract a sorted list of string values from a single-column JSON-LD query result.
fn extract_sorted_strings(v: &serde_json::Value) -> Vec<String> {
    let mut out: Vec<String> = v
        .as_array()
        .expect("expected array")
        .iter()
        .map(|row| {
            if let Some(arr) = row.as_array() {
                arr.first()
                    .and_then(|v| v.as_str())
                    .expect("expected string in first column")
                    .to_string()
            } else {
                row.as_str().expect("expected string row").to_string()
            }
        })
        .collect();
    out.sort();
    out
}

/// Extract column `n` (0-based) from each row of a multi-column JSON-LD result,
/// keeping only string values, sorted.
fn extract_nth_column(v: &serde_json::Value, n: usize) -> Vec<String> {
    let mut out: Vec<String> = v
        .as_array()
        .expect("expected array")
        .iter()
        .filter_map(|row| row.as_array().and_then(|cols| cols.get(n)))
        .filter_map(|c| c.as_str().map(str::to_string))
        .collect();
    out.sort();
    out
}

// ============================================================================
// Single-file import (streaming split)
// ============================================================================

#[tokio::test]
async fn import_single_ttl_file_then_query() {
    let db_dir = tempfile::tempdir().expect("db tmpdir");
    let data_dir = tempfile::tempdir().expect("data tmpdir");

    let ttl = r#"
@prefix ex: <http://example.org/ns/> .
@prefix schema: <http://schema.org/> .
@prefix xsd: <http://www.w3.org/2001/XMLSchema#> .

ex:alice a ex:User ;
    schema:name "Alice" ;
    schema:age 42 .

ex:bob a ex:User ;
    schema:name "Bob" ;
    schema:age 22 .

ex:cam a ex:User ;
    schema:name "Cam" ;
    schema:age 34 ;
    ex:friend ex:alice, ex:bob .
"#;

    let ttl_path = write_ttl(data_dir.path(), "people.ttl", ttl);

    let fluree = FlureeBuilder::file(db_dir.path().to_string_lossy().to_string())
        .build()
        .expect("build file-backed Fluree");

    let result = fluree
        .create("test/import-single:main")
        .import(&ttl_path)
        .threads(2)
        .memory_budget_mb(256)
        .cleanup(false)
        .execute()
        .await
        .expect("import should succeed");

    assert!(result.t > 0, "should have at least one commit");
    assert!(result.flake_count > 0, "should have flakes");
    assert!(result.root_id.is_some(), "index should have been built");

    // Load the ledger and query it
    let ledger = fluree
        .ledger("test/import-single:main")
        .await
        .expect("load ledger after import");

    let query = json!({
        "@context": {
            "ex": "http://example.org/ns/",
            "schema": "http://schema.org/"
        },
        "select": ["?name"],
        "where": { "schema:name": "?name" }
    });

    let qr = support::query_jsonld(&fluree, &ledger, &query)
        .await
        .expect("query after import");
    let json = qr.to_jsonld(&ledger.snapshot).expect("format jsonld");
    let names = extract_sorted_strings(&json);

    assert_eq!(names, vec!["Alice", "Bob", "Cam"]);
}

// ============================================================================
// Pre-split chunk files import
// ============================================================================

#[tokio::test]
async fn import_pre_split_chunks_then_query() {
    let db_dir = tempfile::tempdir().expect("db tmpdir");
    let chunks_dir = tempfile::tempdir().expect("chunks tmpdir");

    let prefix = r"@prefix ex: <http://example.org/ns/> .
@prefix schema: <http://schema.org/> .
@prefix xsd: <http://www.w3.org/2001/XMLSchema#> .
";

    // Chunk 0: two people
    let chunk0 = format!(
        "{prefix}\n\
        ex:alice a ex:User ;\n\
            schema:name \"Alice\" ;\n\
            schema:age 42 .\n\
        \n\
        ex:bob a ex:User ;\n\
            schema:name \"Bob\" ;\n\
            schema:age 22 .\n"
    );

    // Chunk 1: two more people with refs to chunk 0 entities
    let chunk1 = format!(
        "{prefix}\n\
        ex:cam a ex:User ;\n\
            schema:name \"Cam\" ;\n\
            schema:age 34 ;\n\
            ex:friend ex:alice, ex:bob .\n\
        \n\
        ex:dave a ex:User ;\n\
            schema:name \"Dave\" ;\n\
            schema:age 28 .\n"
    );

    write_ttl(chunks_dir.path(), "chunk_0000.ttl", &chunk0);
    write_ttl(chunks_dir.path(), "chunk_0001.ttl", &chunk1);

    let fluree = FlureeBuilder::file(db_dir.path().to_string_lossy().to_string())
        .build()
        .expect("build file-backed Fluree");

    let result = fluree
        .create("test/import-chunks:main")
        .import(chunks_dir.path())
        .threads(2)
        .memory_budget_mb(256)
        .cleanup(false)
        .execute()
        .await
        .expect("import should succeed");

    assert_eq!(result.t, 2, "two chunks => t=2");
    assert!(result.flake_count > 0);
    assert!(result.root_id.is_some());

    // Load and query
    let ledger = fluree
        .ledger("test/import-chunks:main")
        .await
        .expect("load ledger");

    // Query all names
    let query_names = json!({
        "@context": {
            "ex": "http://example.org/ns/",
            "schema": "http://schema.org/"
        },
        "select": ["?name"],
        "where": { "schema:name": "?name" }
    });

    let qr = support::query_jsonld(&fluree, &ledger, &query_names)
        .await
        .expect("query names");
    let json = qr.to_jsonld(&ledger.snapshot).expect("format jsonld");
    let names = extract_sorted_strings(&json);
    assert_eq!(names, vec!["Alice", "Bob", "Cam", "Dave"]);

    // Query cross-chunk refs: who are Cam's friends?
    let query_friends = json!({
        "@context": {
            "ex": "http://example.org/ns/",
            "schema": "http://schema.org/"
        },
        "select": ["?friendName"],
        "where": [
            { "@id": "ex:cam", "ex:friend": "?friend" },
            { "@id": "?friend", "schema:name": "?friendName" }
        ]
    });

    let qr2 = support::query_jsonld(&fluree, &ledger, &query_friends)
        .await
        .expect("query friends");
    let json2 = qr2.to_jsonld(&ledger.snapshot).expect("format jsonld");
    let friends = extract_sorted_strings(&json2);
    assert_eq!(friends, vec!["Alice", "Bob"]);
}

// ============================================================================
// Stats helpers
// ============================================================================

/// Look up the count for a property IRI in the snapshot's stats.
fn property_count(snapshot: &LedgerSnapshot, iri: &str) -> Option<u64> {
    let stats = snapshot.stats.as_ref()?;
    let props = stats.properties.as_ref()?;
    for p in props {
        let sid = Sid::new(p.sid.0, &p.sid.1);
        if let Some(full) = snapshot.decode_sid(&sid) {
            if full == iri {
                return Some(p.count);
            }
        }
    }
    None
}

// ============================================================================
// Import with stats collection
// ============================================================================

#[tokio::test]
async fn import_collects_stats() {
    let db_dir = tempfile::tempdir().expect("db tmpdir");
    let data_dir = tempfile::tempdir().expect("data tmpdir");

    let ttl = r#"
@prefix ex: <http://example.org/ns/> .
@prefix schema: <http://schema.org/> .

ex:alice a ex:User ;
    schema:name "Alice" ;
    schema:age 42 .

ex:bob a ex:User ;
    schema:name "Bob" ;
    schema:age 22 .
"#;

    let ttl_path = write_ttl(data_dir.path(), "stats_test.ttl", ttl);

    let fluree = FlureeBuilder::file(db_dir.path().to_string_lossy().to_string())
        .build()
        .expect("build");

    let result = fluree
        .create("test/import-stats:main")
        .import(&ttl_path)
        .threads(1)
        .memory_budget_mb(256)
        .collect_id_stats(true)
        .cleanup(false)
        .execute()
        .await
        .expect("import with stats");

    assert!(result.t > 0);
    assert!(result.flake_count > 0);
    assert!(result.root_id.is_some());

    // Load and verify stats are populated
    let ledger = fluree.ledger("test/import-stats:main").await.expect("load");

    // Stats should be present in the loaded LedgerSnapshot
    assert!(
        ledger.snapshot.stats.is_some(),
        "stats should be populated after import with collect_id_stats=true"
    );
    let stats = ledger.snapshot.stats.as_ref().unwrap();
    assert!(stats.flakes > 0, "should have flake count in stats");

    // Regression: `stats.size` and per-graph `graphs[*].size` must be wired
    // from the IndexRoot's `total_commit_size`. Without the
    // `distribute_total_size_by_flakes` call in the import path, both
    // surface as 0 in `info` even though the commit blobs do have bytes.
    assert!(
        stats.size > 0,
        "stats.size should reflect total commit blob bytes, got 0"
    );
    let graphs = stats.graphs.as_ref().expect("graphs should be present");
    let default_graph_size = graphs
        .iter()
        .find(|g| g.g_id == 0)
        .map(|g| g.size)
        .unwrap_or(0);
    assert!(
        default_graph_size > 0,
        "default graph (g_id=0) size should be > 0"
    );

    // Property stats: schema:name should have count=2 (Alice, Bob)
    let name_count = property_count(&ledger.snapshot, "http://schema.org/name");
    assert_eq!(name_count, Some(2), "schema:name should have count=2");

    // Property stats: schema:age should have count=2
    let age_count = property_count(&ledger.snapshot, "http://schema.org/age");
    assert_eq!(age_count, Some(2), "schema:age should have count=2");

    // Class stats: currently disabled (see build_and_upload `if true` guard).
    // When re-enabled, ex:User should have count=2.
    // let user_count = class_count(&ledger.snapshot, "http://example.org/ns/User");
    // assert_eq!(user_count, Some(2), "ex:User class should have count=2");

    // Basic query still works
    let query = json!({
        "@context": {
            "ex": "http://example.org/ns/",
            "schema": "http://schema.org/"
        },
        "select": ["?name"],
        "where": { "schema:name": "?name" }
    });

    let qr = support::query_jsonld(&fluree, &ledger, &query)
        .await
        .expect("query");
    let json = qr.to_jsonld(&ledger.snapshot).expect("jsonld");
    let names = extract_sorted_strings(&json);
    assert_eq!(names, vec!["Alice", "Bob"]);
}

// ============================================================================
// Import with multiple data types
// ============================================================================

#[tokio::test]
async fn import_handles_diverse_datatypes() {
    let db_dir = tempfile::tempdir().expect("db tmpdir");
    let data_dir = tempfile::tempdir().expect("data tmpdir");

    let ttl = r#"
@prefix ex: <http://example.org/ns/> .
@prefix schema: <http://schema.org/> .
@prefix xsd: <http://www.w3.org/2001/XMLSchema#> .

ex:alice a ex:User ;
    schema:name "Alice" ;
    schema:age 42 ;
    schema:birthDate "1982-03-15"^^xsd:date ;
    ex:score 98.5 ;
    ex:active true .

ex:bob a ex:User ;
    schema:name "Bob" ;
    schema:age 22 ;
    schema:birthDate "2002-07-04"^^xsd:date ;
    ex:score 75.0 ;
    ex:active false .
"#;

    let ttl_path = write_ttl(data_dir.path(), "datatypes.ttl", ttl);

    let fluree = FlureeBuilder::file(db_dir.path().to_string_lossy().to_string())
        .build()
        .expect("build");

    let result = fluree
        .create("test/import-datatypes:main")
        .import(&ttl_path)
        .threads(1)
        .memory_budget_mb(256)
        .cleanup(false)
        .execute()
        .await
        .expect("import diverse datatypes");

    assert!(result.t > 0);
    assert!(result.root_id.is_some());

    let ledger = fluree
        .ledger("test/import-datatypes:main")
        .await
        .expect("load");

    // Query names (string property)
    let query_names = json!({
        "@context": {
            "ex": "http://example.org/ns/",
            "schema": "http://schema.org/"
        },
        "select": ["?name"],
        "where": { "schema:name": "?name" }
    });

    let qr = support::query_jsonld(&fluree, &ledger, &query_names)
        .await
        .expect("query names");
    let json = qr.to_jsonld(&ledger.snapshot).expect("jsonld");
    let names = extract_sorted_strings(&json);
    assert_eq!(names, vec!["Alice", "Bob"]);

    // Query integer filter: people older than 30
    let query_age_filter = json!({
        "@context": {
            "ex": "http://example.org/ns/",
            "schema": "http://schema.org/"
        },
        "select": ["?name"],
        "where": [
            { "schema:name": "?name", "schema:age": "?age" },
            ["filter", "(> ?age 30)"]
        ]
    });

    let qr2 = support::query_jsonld(&fluree, &ledger, &query_age_filter)
        .await
        .expect("query age filter");
    let json2 = qr2.to_jsonld(&ledger.snapshot).expect("jsonld");
    let older = extract_sorted_strings(&json2);
    assert_eq!(older, vec!["Alice"], "only Alice is older than 30");

    // Query boolean: active users
    let query_active = json!({
        "@context": {
            "ex": "http://example.org/ns/",
            "schema": "http://schema.org/"
        },
        "select": ["?name"],
        "where": [
            { "schema:name": "?name", "ex:active": "?a" },
            ["filter", "(= ?a true)"]
        ]
    });

    let qr3 = support::query_jsonld(&fluree, &ledger, &query_active)
        .await
        .expect("query active");
    let json3 = qr3.to_jsonld(&ledger.snapshot).expect("jsonld");
    let active = extract_sorted_strings(&json3);
    assert_eq!(active, vec!["Alice"], "only Alice is active");

    // Query float comparison: high scorers (> 80)
    let query_score = json!({
        "@context": {
            "ex": "http://example.org/ns/",
            "schema": "http://schema.org/"
        },
        "select": ["?name"],
        "where": [
            { "schema:name": "?name", "ex:score": "?s" },
            ["filter", "(> ?s 80)"]
        ]
    });

    let qr4 = support::query_jsonld(&fluree, &ledger, &query_score)
        .await
        .expect("query score");
    let json4 = qr4.to_jsonld(&ledger.snapshot).expect("jsonld");
    let high_scorers = extract_sorted_strings(&json4);
    assert_eq!(high_scorers, vec!["Alice"], "only Alice scores above 80");
}

// ============================================================================
// txn-meta graph queries after import
// ============================================================================

#[tokio::test]
async fn import_txn_meta_queryable() {
    // After bulk import, the txn-meta graph (g_id=1) should contain
    // commit metadata: db:address, db:time, db:t, db:size, db:asserts, db:retracts.
    let db_dir = tempfile::tempdir().expect("db tmpdir");
    let data_dir = tempfile::tempdir().expect("data tmpdir");

    let ttl = r#"
@prefix ex: <http://example.org/ns/> .
@prefix schema: <http://schema.org/> .

ex:alice a ex:User ;
    schema:name "Alice" .

ex:bob a ex:User ;
    schema:name "Bob" .
"#;

    let ttl_path = write_ttl(data_dir.path(), "people.ttl", ttl);

    let fluree = FlureeBuilder::file(db_dir.path().to_string_lossy().to_string())
        .build()
        .expect("build file-backed Fluree");

    let result = fluree
        .create("test/import-txn-meta:main")
        .import(&ttl_path)
        .threads(2)
        .memory_budget_mb(256)
        .cleanup(false)
        .execute()
        .await
        .expect("import should succeed");

    assert!(result.t > 0, "should have at least one commit");
    assert!(result.root_id.is_some(), "index should have been built");

    // Query the txn-meta graph via db (same path as CLI: fluree.db("alias#txn-meta"))
    let view = fluree
        .db("test/import-txn-meta:main#txn-meta")
        .await
        .expect("load txn-meta view");

    assert_eq!(view.graph_id, 1, "txn-meta should use g_id=1");
    assert!(
        view.binary_store().is_some(),
        "binary store should be loaded"
    );

    // Query all triples in the txn-meta graph
    let sparql = "SELECT ?s ?p ?o WHERE { ?s ?p ?o }";
    let qr = fluree.query(&view, sparql).await.expect("query txn-meta");

    assert!(
        qr.row_count() > 0,
        "txn-meta graph should have commit metadata rows, got 0"
    );

    // Each chunk produces one commit subject with db:t, db:address, etc.
    // Small TTL = 1 chunk = at least 6 properties (db:t, db:address, db:time, db:size, db:asserts, db:retracts)
    assert!(
        qr.row_count() >= 6,
        "expected >= 6 txn-meta triples, got {}",
        qr.row_count()
    );
}

// ============================================================================
// Directory import without chunk_ prefix
// ============================================================================

#[tokio::test]
async fn import_directory_without_chunk_prefix() {
    let db_dir = tempfile::tempdir().expect("db tmpdir");
    let data_dir = tempfile::tempdir().expect("data tmpdir");

    let prefix = "@prefix ex: <http://example.org/ns/> .\n\
                  @prefix schema: <http://schema.org/> .\n";

    let file_a = format!(
        "{prefix}\n\
         ex:alice a ex:User ;\n\
             schema:name \"Alice\" .\n"
    );
    let file_b = format!(
        "{prefix}\n\
         ex:bob a ex:User ;\n\
             schema:name \"Bob\" .\n"
    );

    write_ttl(data_dir.path(), "a_people.ttl", &file_a);
    write_ttl(data_dir.path(), "b_people.ttl", &file_b);

    let fluree = FlureeBuilder::file(db_dir.path().to_string_lossy().to_string())
        .build()
        .expect("build file-backed Fluree");

    let result = fluree
        .create("test/import-noprefix:main")
        .import(data_dir.path())
        .threads(2)
        .memory_budget_mb(256)
        .cleanup(false)
        .execute()
        .await
        .expect("import should succeed without chunk_ prefix");

    assert_eq!(result.t, 2, "two files => t=2");
    assert!(result.flake_count > 0);

    let ledger = fluree
        .ledger("test/import-noprefix:main")
        .await
        .expect("load ledger");

    let query = json!({
        "@context": {
            "ex": "http://example.org/ns/",
            "schema": "http://schema.org/"
        },
        "select": ["?name"],
        "where": { "schema:name": "?name" }
    });

    let qr = support::query_jsonld(&fluree, &ledger, &query)
        .await
        .expect("query after import");
    let json = qr.to_jsonld(&ledger.snapshot).expect("format jsonld");
    let names = extract_sorted_strings(&json);

    assert_eq!(names, vec!["Alice", "Bob"]);
}

// ============================================================================
// JSON-LD import tests
// ============================================================================

#[tokio::test]
async fn import_jsonld_directory_then_query() {
    let db_dir = tempfile::tempdir().expect("db tmpdir");
    let data_dir = tempfile::tempdir().expect("data tmpdir");

    std::fs::write(
        data_dir.path().join("01_alice.jsonld"),
        r#"{
            "@context": {
                "ex": "http://example.org/ns/",
                "schema": "http://schema.org/",
                "name": "schema:name",
                "field": {"@id": "urn:field", "@prefix": true}
            },
            "@id": "ex:alice",
            "@type": "ex:Person",
            "name": "Alice",
            "field:x": 1
        }"#,
    )
    .unwrap();
    std::fs::write(
        data_dir.path().join("02_bob.jsonld"),
        r#"{
            "@context": {"ex": "http://example.org/ns/", "schema": "http://schema.org/"},
            "@id": "ex:bob",
            "@type": "ex:Person",
            "schema:name": "Bob"
        }"#,
    )
    .unwrap();

    let fluree = FlureeBuilder::file(db_dir.path().to_string_lossy().to_string())
        .build()
        .expect("build file-backed Fluree");

    let result = fluree
        .create("test/import-jsonld-dir:main")
        .import(data_dir.path())
        .cleanup(false)
        .execute()
        .await
        .expect("JSON-LD directory import should succeed");

    assert_eq!(result.t, 2, "two .jsonld files => t=2");
    assert!(result.flake_count > 0, "expected flakes, got 0");

    let ledger = fluree
        .ledger("test/import-jsonld-dir:main")
        .await
        .expect("load ledger");

    let defaults = fluree
        .get_default_context("test/import-jsonld-dir:main")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(defaults["field"], json!({"@id":"urn:field","@prefix":true}));
    assert!(
        defaults.get("name").is_none(),
        "an exact term was persisted as a prefix"
    );

    let query = json!({
        "@context": {
            "ex": "http://example.org/ns/",
            "schema": "http://schema.org/"
        },
        "select": ["?name"],
        "where": { "schema:name": "?name" }
    });

    let qr = support::query_jsonld(&fluree, &ledger, &query)
        .await
        .expect("query after JSON-LD import");
    let json = qr.to_jsonld(&ledger.snapshot).expect("format jsonld");
    let names = extract_sorted_strings(&json);

    assert_eq!(names, vec!["Alice", "Bob"]);
}

#[tokio::test]
async fn import_single_jsonld_file_then_query() {
    let db_dir = tempfile::tempdir().expect("db tmpdir");
    let data_dir = tempfile::tempdir().expect("data tmpdir");

    let file_path = data_dir.path().join("people.jsonld");
    std::fs::write(
        &file_path,
        r#"{
            "@context": {"ex": "http://example.org/ns/", "schema": "http://schema.org/"},
            "@graph": [
                {"@id": "ex:carol", "@type": "ex:Person", "schema:name": "Carol"},
                {"@id": "ex:dave", "@type": "ex:Person", "schema:name": "Dave"}
            ]
        }"#,
    )
    .unwrap();

    let fluree = FlureeBuilder::file(db_dir.path().to_string_lossy().to_string())
        .build()
        .expect("build file-backed Fluree");

    let result = fluree
        .create("test/import-jsonld-single:main")
        .import(&file_path)
        .cleanup(false)
        .execute()
        .await
        .expect("single JSON-LD file import should succeed");

    assert_eq!(result.t, 1, "single file => t=1");
    assert!(result.flake_count > 0);

    let ledger = fluree
        .ledger("test/import-jsonld-single:main")
        .await
        .expect("load ledger");

    let query = json!({
        "@context": {
            "ex": "http://example.org/ns/",
            "schema": "http://schema.org/"
        },
        "select": ["?name"],
        "where": { "schema:name": "?name" }
    });

    let qr = support::query_jsonld(&fluree, &ledger, &query)
        .await
        .expect("query after single JSON-LD import");
    let json = qr.to_jsonld(&ledger.snapshot).expect("format jsonld");
    let names = extract_sorted_strings(&json);

    assert_eq!(names, vec!["Carol", "Dave"]);
}

/// Regression: serial Turtle path (threads=0) must produce queryable results.
#[tokio::test]
async fn import_serial_turtle_then_query() {
    let db_dir = tempfile::tempdir().expect("db");
    let data_dir = tempfile::tempdir().expect("data");

    write_ttl(
        data_dir.path(),
        "a.ttl",
        "@prefix ex: <http://example.org/ns/> .\n@prefix schema: <http://schema.org/> .\nex:alice a ex:Person ; schema:name \"Alice\" .\n",
    );

    let fluree = FlureeBuilder::file(db_dir.path().to_string_lossy().to_string())
        .build()
        .expect("build");

    let result = fluree
        .create("test/serial-ttl:main")
        .import(data_dir.path())
        .threads(0) // Force serial path
        .cleanup(false)
        .execute()
        .await
        .expect("import");

    assert_eq!(result.t, 1);
    assert!(result.flake_count > 0);

    let ledger = fluree.ledger("test/serial-ttl:main").await.expect("load");
    let query = json!({
        "@context": { "schema": "http://schema.org/" },
        "select": ["?name"],
        "where": { "schema:name": "?name" }
    });
    let qr = support::query_jsonld(&fluree, &ledger, &query)
        .await
        .expect("query");
    let json_result = qr.to_jsonld(&ledger.snapshot).expect("format");
    let names = extract_sorted_strings(&json_result);
    assert_eq!(names, vec!["Alice"]);
}

/// Regression: after directory import, a subsequent insert with a custom namespace
/// predicate must be queryable by full IRI in SPARQL. Previously, the predicate
/// filter was silently dropped (acting as a wildcard) because the overlay-only
/// bounds code used `store.sid_to_p_id()` which only checks the persisted index,
/// returning None for novelty-only predicates and widening the scan to all p_ids.
#[tokio::test]
async fn import_then_insert_custom_ns_predicate_matches_sparql() {
    let db_dir = tempfile::tempdir().expect("db tmpdir");
    let data_dir = tempfile::tempdir().expect("data tmpdir");

    // Phase 1: Create import data with a custom namespace
    std::fs::write(
        data_dir.path().join("01_schema.jsonld"),
        r#"{
            "@context": {
                "skos": "http://www.w3.org/2004/02/skos/core#",
                "sh": "http://www.w3.org/ns/shacl#",
                "cust": "https://taxo.cbcrc.ca/ns/"
            },
            "@graph": [
                {
                    "@id": "cust:shape/ConceptShape",
                    "@type": "sh:NodeShape",
                    "sh:targetClass": {"@id": "skos:Concept"}
                }
            ]
        }"#,
    )
    .unwrap();
    std::fs::write(
        data_dir.path().join("02_data.jsonld"),
        r#"{
            "@context": {"skos": "http://www.w3.org/2004/02/skos/core#"},
            "@graph": [
                {"@id": "http://example.org/c1", "@type": "skos:Concept", "skos:prefLabel": "One"},
                {"@id": "http://example.org/c2", "@type": "skos:Concept", "skos:prefLabel": "Two"}
            ]
        }"#,
    )
    .unwrap();

    let fluree = FlureeBuilder::file(db_dir.path().to_string_lossy().to_string())
        .build()
        .expect("build file-backed Fluree");

    // Phase 2: Import directory
    let import_result = fluree
        .create("test/import-ns-bug:main")
        .import(data_dir.path())
        .cleanup(false)
        .execute()
        .await
        .expect("directory import should succeed");

    assert!(import_result.flake_count > 0);

    // Phase 3: Insert data with a custom namespace predicate
    let ledger = fluree
        .ledger("test/import-ns-bug:main")
        .await
        .expect("load ledger after import");

    let insert_data = json!({
        "@context": {"cust": "https://taxo.cbcrc.ca/ns/"},
        "@id": "http://example.org/assoc1",
        "@type": "cust:CoveragePackage",
        "cust:packageType": "test-pkg"
    });
    let insert_result = fluree.insert(ledger, &insert_data).await.expect("insert");
    assert!(insert_result.receipt.flake_count > 0);

    // Phase 4: Reload ledger and query with SPARQL using the full predicate IRI.
    // The predicate <https://taxo.cbcrc.ca/ns/packageType> must match ONLY the
    // packageType triple, not all triples for the subject.
    let ledger = fluree
        .ledger("test/import-ns-bug:main")
        .await
        .expect("reload ledger");

    let sparql = r"SELECT ?o WHERE {
        <http://example.org/assoc1> <https://taxo.cbcrc.ca/ns/packageType> ?o
    }";

    let qr = support::query_sparql(&fluree, &ledger, sparql)
        .await
        .expect("SPARQL query with custom namespace predicate");

    let json = qr.to_sparql_json(&ledger.snapshot).expect("format json");
    let bindings = json["results"]["bindings"]
        .as_array()
        .expect("bindings array");

    // Must return exactly 1 row (the packageType triple), not all triples for the subject
    assert_eq!(
        bindings.len(),
        1,
        "Expected 1 binding for packageType, got {}: {:?}",
        bindings.len(),
        bindings
    );

    let value = bindings[0]["o"]["value"]
        .as_str()
        .expect("binding value string");
    assert_eq!(value, "test-pkg");
}

// ============================================================================
// Negative: malformed JSON-LD in directory import
// ============================================================================

/// A directory containing a valid `.jsonld` alongside a malformed one must
/// fail with a clear error rather than silently skipping or panicking.
#[tokio::test]
async fn import_jsonld_directory_with_malformed_file_errors() {
    let db_dir = tempfile::tempdir().expect("db tmpdir");
    let data_dir = tempfile::tempdir().expect("data tmpdir");

    // Valid file
    std::fs::write(
        data_dir.path().join("01_valid.jsonld"),
        r#"{
            "@context": {"ex": "http://example.org/ns/", "schema": "http://schema.org/"},
            "@id": "ex:alice",
            "@type": "ex:Person",
            "schema:name": "Alice"
        }"#,
    )
    .unwrap();

    // Malformed: not valid JSON at all
    std::fs::write(
        data_dir.path().join("02_bad.jsonld"),
        r"{ this is not valid json @@@ ",
    )
    .unwrap();

    let fluree = FlureeBuilder::file(db_dir.path().to_string_lossy().to_string())
        .build()
        .expect("build file-backed Fluree");

    let err = fluree
        .create("test/import-jsonld-bad:main")
        .import(data_dir.path())
        .cleanup(false)
        .execute()
        .await
        .expect_err("import of directory with malformed JSON-LD should fail");

    let msg = err.to_string();
    assert!(
        msg.contains("transact")
            || msg.contains("parse")
            || msg.contains("JSON")
            || msg.contains("json"),
        "expected a parse/transact error for malformed JSON-LD, got: {msg}"
    );
}

/// A single malformed `.jsonld` file (not in a directory) must also fail cleanly.
#[tokio::test]
async fn import_single_malformed_jsonld_file_errors() {
    let db_dir = tempfile::tempdir().expect("db tmpdir");
    let data_dir = tempfile::tempdir().expect("data tmpdir");

    let bad_path = data_dir.path().join("bad.jsonld");
    std::fs::write(&bad_path, r"{ not json !!!").unwrap();

    let fluree = FlureeBuilder::file(db_dir.path().to_string_lossy().to_string())
        .build()
        .expect("build file-backed Fluree");

    let err = fluree
        .create("test/import-jsonld-single-bad:main")
        .import(&bad_path)
        .cleanup(false)
        .execute()
        .await
        .expect_err("import of malformed single JSON-LD file should fail");

    let msg = err.to_string();
    assert!(
        msg.contains("transact")
            || msg.contains("parse")
            || msg.contains("JSON")
            || msg.contains("json"),
        "expected a parse/transact error for malformed JSON-LD, got: {msg}"
    );
}

// ============================================================================
// Annotation arena sealing on bulk import
// ============================================================================

/// Bulk import of a dataset containing `f:reifies*` predicates flips
/// `ImportResult.has_annotations` to `true`. Pins the upstream signal
/// the CLI uses to auto-seal the annotation arena after import.
#[tokio::test]
async fn import_with_f_reifies_predicates_sets_has_annotations() {
    let db_dir = tempfile::tempdir().expect("db tmpdir");
    let data_dir = tempfile::tempdir().expect("data tmpdir");

    // A minimal `f:reifies*` bundle: one anonymous annotation
    // (`_:ann1`) reifying `ex:alice ex:worksFor ex:acme`. The bundle
    // alone, without the base edge, is sufficient to push
    // `f:reifies*` SIDs into the imported ledger's predicate
    // dictionary — which is what
    // `has_annotations`/`import_has_annotations` detection scans.
    let ttl = r"
@prefix ex: <http://example.org/> .
@prefix f:  <https://ns.flur.ee/db#> .

ex:alice ex:worksFor ex:acme .

_:ann1 f:reifiesSubject   ex:alice ;
       f:reifiesPredicate ex:worksFor ;
       f:reifiesObject    ex:acme .
";
    let ttl_path = write_ttl(data_dir.path(), "annotated.ttl", ttl);

    let fluree = FlureeBuilder::file(db_dir.path().to_string_lossy().to_string())
        .build()
        .expect("build file-backed Fluree");

    let result = fluree
        .create("test/import-annotations:main")
        .import(&ttl_path)
        .cleanup(false)
        .execute()
        .await
        .expect("annotation-bearing import should succeed");

    assert!(result.root_id.is_some(), "index should have been built");
    assert!(
        result.has_annotations,
        "import that includes f:reifies* predicates must flip \
         has_annotations on, so the CLI knows to auto-seal the arena"
    );
}

/// Sibling test for the non-annotation path: when the imported TTL
/// carries no `f:reifies*` predicates, `has_annotations` must stay
/// `false` so the CLI doesn't pay for a pointless reindex.
#[tokio::test]
async fn import_without_f_reifies_predicates_leaves_has_annotations_false() {
    let db_dir = tempfile::tempdir().expect("db tmpdir");
    let data_dir = tempfile::tempdir().expect("data tmpdir");

    let ttl = r"
@prefix ex: <http://example.org/> .
ex:alice ex:worksFor ex:acme .
ex:bob   ex:worksFor ex:acme .
";
    let ttl_path = write_ttl(data_dir.path(), "plain.ttl", ttl);

    let fluree = FlureeBuilder::file(db_dir.path().to_string_lossy().to_string())
        .build()
        .expect("build file-backed Fluree");

    let result = fluree
        .create("test/import-no-annotations:main")
        .import(&ttl_path)
        .cleanup(false)
        .execute()
        .await
        .expect("plain import should succeed");

    assert!(result.root_id.is_some());
    assert!(
        !result.has_annotations,
        "non-annotation import must NOT flip has_annotations on"
    );
}

/// A bulk import with no RDF collections anywhere must record
/// `IndexRoot.has_list_meta = Some(false)` — an exact observation, not
/// `None`. That is what lets filtered-DELETE staging skip list-meta
/// hydration on bulk-imported ledgers, which are the large ones.
#[tokio::test]
async fn import_without_lists_records_has_list_meta_false() {
    let db_dir = tempfile::tempdir().expect("db tmpdir");
    let data_dir = tempfile::tempdir().expect("data tmpdir");

    let ttl = r"
@prefix ex: <http://example.org/> .
ex:alice ex:worksFor ex:acme ; ex:name 'Alice' .
ex:bob   ex:worksFor ex:acme ; ex:name 'Bob' .
";
    let ttl_path = write_ttl(data_dir.path(), "plain.ttl", ttl);

    let fluree = FlureeBuilder::file(db_dir.path().to_string_lossy().to_string())
        .with_ledger_cache_config(fluree_db_api::LedgerManagerConfig::default())
        .build()
        .expect("build file-backed Fluree");

    let ledger_id = "test/import-no-lists:main";
    let result = fluree
        .create(ledger_id)
        .import(&ttl_path)
        .cleanup(false)
        .execute()
        .await
        .expect("plain import should succeed");
    assert!(result.root_id.is_some(), "index should have been built");

    let ledger = fluree
        .ledger(ledger_id)
        .await
        .expect("load imported ledger");
    assert_eq!(
        ledger.snapshot.has_list_meta,
        Some(false),
        "bulk import observed no list positions and must say so exactly"
    );
}

/// The load-bearing half: one RDF collection anywhere in the import must
/// record `Some(true)`. A wrongly-`false` root would let staging skip
/// position hydration, and the list retraction below would silently do
/// nothing — so the flag is asserted AND exercised.
#[tokio::test]
async fn import_with_list_records_has_list_meta_true_and_still_retracts() {
    let db_dir = tempfile::tempdir().expect("db tmpdir");
    let data_dir = tempfile::tempdir().expect("data tmpdir");

    // `ex:bob` carries no collection; `ex:alice`'s is the only one in the
    // dataset, so the bit has to survive being OR'd across chunks.
    let ttl = r"
@prefix ex: <http://example.org/> .
ex:bob   ex:name 'Bob' .
ex:alice ex:items ( 'a' 'b' 'c' ) .
";
    let ttl_path = write_ttl(data_dir.path(), "listed.ttl", ttl);

    let fluree = FlureeBuilder::file(db_dir.path().to_string_lossy().to_string())
        .with_ledger_cache_config(fluree_db_api::LedgerManagerConfig::default())
        .build()
        .expect("build file-backed Fluree");

    let ledger_id = "test/import-with-lists:main";
    let result = fluree
        .create(ledger_id)
        .import(&ttl_path)
        .cleanup(false)
        .execute()
        .await
        .expect("list-bearing import should succeed");
    assert!(result.root_id.is_some(), "index should have been built");

    let ledger = fluree
        .ledger(ledger_id)
        .await
        .expect("load imported ledger");
    assert_eq!(
        ledger.snapshot.has_list_meta,
        Some(true),
        "one collection in the import must flip the flag on"
    );

    // And it is not merely reported: a filtered DELETE of one entry has to
    // land, which needs hydration to have run.
    let ctx = json!({"ex": "http://example.org/"});
    // The projection writes the list as an `@list` object.
    let items = |v: &serde_json::Value| -> Vec<String> {
        v.as_array()
            .and_then(|a| a.first())
            .and_then(|node| node.get("ex:items"))
            .and_then(|v| v.get("@list"))
            .and_then(|list| list.as_array())
            .map(|a| {
                a.iter()
                    .filter_map(|x| x.as_str().map(str::to_string))
                    .collect()
            })
            .unwrap_or_default()
    };
    let read = json!({
        "@context": ctx,
        "select": {"?s": ["ex:items"]},
        "where": {"@id": "?s"},
        "values": ["?s", [{"@id": "ex:alice"}]]
    });

    let before = support::query_jsonld_formatted(&fluree, &ledger, &read)
        .await
        .expect("list query");
    assert_eq!(items(&before), vec!["a", "b", "c"]);

    let del = json!({
        "@context": ctx,
        "where": [{"@id": "?s", "ex:items": "b"}],
        "delete": [{"@id": "?s", "ex:items": "b"}]
    });
    let r = fluree
        .update_with_opts(
            ledger,
            &del,
            fluree_db_api::TxnOpts::default(),
            fluree_db_api::CommitOpts::default(),
            // Unreachable thresholds: the delete must not trigger a rebuild
            // that would re-derive the flag and mask a wrong root.
            &fluree_db_api::IndexConfig {
                reindex_min_bytes: 1 << 40,
                reindex_max_bytes: 1 << 41,
            },
        )
        .await
        .expect("filtered delete");
    assert_eq!(r.receipt.flake_count, 1);

    let ledger = fluree.ledger(ledger_id).await.expect("reload");
    let after = support::query_jsonld_formatted(&fluree, &ledger, &read)
        .await
        .expect("list query");
    assert_eq!(items(&after), vec!["a", "c"], "the entry must actually go");
}

/// Firewall regression: a JSON-LD bulk import that hand-writes a
/// fully-expanded `https://ns.flur.ee/db#reifies*` IRI must be rejected,
/// exactly as the transact path rejects it. The expanded form carries none
/// of the `@annotation` / `@edge` / `@reifies` keywords, so a presence gate
/// scoped to those keywords would skip the firewall and let the import
/// inject raw system facts. The firewall gate is deliberately broader.
#[tokio::test]
async fn import_jsonld_user_authored_expanded_reifies_iri_is_rejected() {
    let db_dir = tempfile::tempdir().expect("db tmpdir");
    let data_dir = tempfile::tempdir().expect("data tmpdir");

    // No `@annotation`/`@edge`/`@reifies` anywhere — only the expanded IRI.
    let file_path = data_dir.path().join("evil.jsonld");
    std::fs::write(
        &file_path,
        r#"{
            "@context": {"ex": "http://example.org/ns/"},
            "@id": "ex:alice",
            "https://ns.flur.ee/db#reifiesSubject": {"@id": "ex:alice"}
        }"#,
    )
    .unwrap();

    let fluree = FlureeBuilder::file(db_dir.path().to_string_lossy().to_string())
        .build()
        .expect("build file-backed Fluree");

    let err = fluree
        .create("test/import-expanded-reifies:main")
        .import(&file_path)
        .cleanup(false)
        .execute()
        .await
        .expect_err("import of a user-authored f:reifies* IRI must be rejected");

    let msg = err.to_string();
    assert!(
        msg.contains("system-controlled") || msg.contains("reifies"),
        "expected a firewall rejection, got: {msg}"
    );
}

/// Import `contents` as `file_name` into a new ledger, expecting a refusal:
/// its message.
async fn refused_import(file_name: &str, contents: &str) -> String {
    let db_dir = tempfile::tempdir().expect("db tmpdir");
    let data_dir = tempfile::tempdir().expect("data tmpdir");
    let file_path = data_dir.path().join(file_name);
    std::fs::write(&file_path, contents).unwrap();
    let fluree = FlureeBuilder::file(db_dir.path().to_string_lossy().to_string())
        .build()
        .expect("build file-backed Fluree");
    fluree
        .create("test/import-reserved:main")
        .import(&file_path)
        .cleanup(false)
        .execute()
        .await
        .expect_err("an import naming an f:reifies* predicate must be refused")
        .to_string()
}

/// A reserved predicate the file never spells out is refused by the IRI the
/// expander resolves: an `f:reifies*` slot or `rdf:reifies` assembled from a
/// prefix, and a slot an NDJSON file's shared context defines as a term. No
/// file contains the text `reifies`.
#[tokio::test]
async fn import_refuses_a_reserved_predicate_however_it_is_spelled() {
    let assembled = refused_import(
        "prefix.jsonld",
        r#"{
            "@context": {"fx": {"@id": "https://ns.flur.ee/db#rei", "@prefix": true}},
            "@id": "http://example.org/ns/alice",
            "fx:fiesSubject": {"@id": "http://example.org/ns/bob"}
        }"#,
    )
    .await;
    assert!(assembled.contains("system-controlled"), "{assembled}");

    let link = refused_import(
        "link.jsonld",
        r#"{
            "@context": {"rx": {"@id": "http://www.w3.org/1999/02/22-rdf-syntax-ns#rei", "@prefix": true}},
            "@id": "http://example.org/ns/r",
            "rx:fies": {"@id": "http://example.org/ns/bob"}
        }"#,
    )
    .await;
    assert!(link.contains("system-controlled"), "{link}");

    let ndjson = concat!(
        "{\"@context\":{\"fx\":{\"@id\":\"https://ns.flur.ee/db#rei\",\"@prefix\":true},\"x\":\"fx:fiesSubject\"}}\n",
        "{\"@id\":\"http://example.org/ns/alice\",\"x\":{\"@id\":\"http://example.org/ns/bob\"}}\n",
    );
    let scoped = refused_import("shared.jsonl", ndjson).await;
    assert!(scoped.contains("system-controlled"), "{scoped}");
}

/// An export written before links carries each annotation as `f:reifies*`
/// triples; importing it stores the annotation's `rdf:reifies` link and not
/// the slots.
#[tokio::test]
async fn import_of_reifies_slots_writes_the_link() {
    let db_dir = tempfile::tempdir().expect("db tmpdir");
    let data_dir = tempfile::tempdir().expect("data tmpdir");

    let ttl = r#"
@prefix ex: <http://example.org/> .
@prefix f:  <https://ns.flur.ee/db#> .

ex:alice ex:worksFor ex:acme .

ex:ann1 f:reifiesSubject   ex:alice ;
        f:reifiesPredicate ex:worksFor ;
        f:reifiesObject    ex:acme ;
        ex:role            "Engineer" .
"#;
    let ttl_path = write_ttl(data_dir.path(), "annotated.ttl", ttl);

    let fluree = FlureeBuilder::file(db_dir.path().to_string_lossy().to_string())
        .build()
        .expect("build file-backed Fluree");

    let ledger_id = "test/import-reifies-slots:main";
    let result = fluree
        .create(ledger_id)
        .import(&ttl_path)
        .cleanup(false)
        .execute()
        .await
        .expect("import should succeed");
    assert!(result.has_annotations, "annotation import must signal");

    let ledger = fluree.ledger(ledger_id).await.expect("reload");
    let sparql = "PREFIX ex: <http://example.org/>\n\
                  PREFIX rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#>\n\
                  SELECT ?r ?o ?role WHERE { ?r rdf:reifies <<( ex:alice ex:worksFor ?o )>> ; ex:role ?role }";
    let json = support::query_sparql(&fluree, &ledger, sparql)
        .await
        .expect("link query")
        .to_sparql_json(&ledger.snapshot)
        .expect("sparql json");
    let bindings = json["results"]["bindings"].as_array().expect("bindings");
    assert_eq!(bindings.len(), 1, "{json:#}");
    assert_eq!(bindings[0]["r"]["value"], "http://example.org/ann1");
    assert_eq!(bindings[0]["o"]["value"], "http://example.org/acme");
    assert_eq!(bindings[0]["role"]["value"], "Engineer");

    let slots = fluree_db_core::range_with_overlay(
        &ledger.snapshot,
        0,
        ledger.novelty.as_ref(),
        fluree_db_core::comparator::IndexType::Spot,
        fluree_db_core::range::RangeTest::Eq,
        fluree_db_core::range::RangeMatch::subject(
            ledger
                .snapshot
                .encode_iri("http://example.org/ann1")
                .expect("ann1"),
        ),
        fluree_db_core::range::RangeOptions::new().with_to_t(ledger.t()),
    )
    .await
    .expect("scan ann1");
    assert!(
        !slots
            .iter()
            .any(|f| fluree_db_core::is_reserved_reifies_predicate(&f.p)),
        "the slots are not stored: {slots:#?}"
    );
}

// N-Triples (.nt) import tests
//
// N-Triples is a strict subset of Turtle, so `.nt` files dispatch to the same
// Turtle parser. These verify the import pipeline discovers and parses `.nt`
// for both single-file and directory imports.
// ============================================================================

/// Write a string to a temp file with the given name and return the path.
fn write_data(dir: &std::path::Path, name: &str, content: &str) -> std::path::PathBuf {
    let path = dir.join(name);
    let mut f = std::fs::File::create(&path).expect("create data file");
    f.write_all(content.as_bytes()).expect("write data");
    path
}

#[tokio::test]
async fn import_single_nt_file_then_query() {
    let db_dir = tempfile::tempdir().expect("db tmpdir");
    let data_dir = tempfile::tempdir().expect("data tmpdir");

    // N-Triples: full IRIs, one triple per line.
    let nt = "\
<http://example.org/ns/alice> <http://www.w3.org/1999/02/22-rdf-syntax-ns#type> <http://example.org/ns/User> .
<http://example.org/ns/alice> <http://schema.org/name> \"Alice\" .
<http://example.org/ns/bob> <http://www.w3.org/1999/02/22-rdf-syntax-ns#type> <http://example.org/ns/User> .
<http://example.org/ns/bob> <http://schema.org/name> \"Bob\" .
";

    let nt_path = write_data(data_dir.path(), "people.nt", nt);

    let fluree = FlureeBuilder::file(db_dir.path().to_string_lossy().to_string())
        .build()
        .expect("build file-backed Fluree");

    let result = fluree
        .create("test/import-nt-single:main")
        .import(&nt_path)
        .threads(2)
        .memory_budget_mb(256)
        .cleanup(false)
        .execute()
        .await
        .expect("single .nt import should succeed");

    assert!(result.flake_count > 0, "should have flakes");
    assert!(result.root_id.is_some(), "index should have been built");

    let ledger = fluree
        .ledger("test/import-nt-single:main")
        .await
        .expect("load ledger after .nt import");

    let query = json!({
        "@context": { "schema": "http://schema.org/" },
        "select": ["?name"],
        "where": { "schema:name": "?name" }
    });

    let qr = support::query_jsonld(&fluree, &ledger, &query)
        .await
        .expect("query after .nt import");
    let json = qr.to_jsonld(&ledger.snapshot).expect("format jsonld");
    let names = extract_sorted_strings(&json);

    assert_eq!(names, vec!["Alice", "Bob"]);
}

#[tokio::test]
async fn import_nt_directory_then_query() {
    let db_dir = tempfile::tempdir().expect("db tmpdir");
    let data_dir = tempfile::tempdir().expect("data tmpdir");

    // Two .nt files with disjoint subjects. Directory discovery must recognize
    // the `.nt` extension (previously only .ttl/.trig/.jsonld were discovered).
    write_data(
        data_dir.path(),
        "a_people.nt",
        "<http://example.org/ns/alice> <http://schema.org/name> \"Alice\" .\n",
    );
    write_data(
        data_dir.path(),
        "b_people.nt",
        "<http://example.org/ns/bob> <http://schema.org/name> \"Bob\" .\n",
    );

    let fluree = FlureeBuilder::file(db_dir.path().to_string_lossy().to_string())
        .build()
        .expect("build file-backed Fluree");

    let result = fluree
        .create("test/import-nt-dir:main")
        .import(data_dir.path())
        .threads(2)
        .memory_budget_mb(256)
        .cleanup(false)
        .execute()
        .await
        .expect("directory .nt import should succeed");

    assert_eq!(result.t, 2, "two .nt files => t=2");
    assert!(result.flake_count > 0);

    let ledger = fluree
        .ledger("test/import-nt-dir:main")
        .await
        .expect("load ledger");

    let query = json!({
        "@context": { "schema": "http://schema.org/" },
        "select": ["?name"],
        "where": { "schema:name": "?name" }
    });

    let qr = support::query_jsonld(&fluree, &ledger, &query)
        .await
        .expect("query after .nt directory import");
    let json = qr.to_jsonld(&ledger.snapshot).expect("format jsonld");
    let names = extract_sorted_strings(&json);

    assert_eq!(names, vec!["Alice", "Bob"]);
}

// ============================================================================
// TriG named-graph bulk import
//
// Verifies that named-graph (GRAPH block) data imported via the *bulk* path
// (create().import(.trig)) is spooled into the Tier-2 index and is queryable
// via the `#<graph-iri>` fragment — not just default-graph triples.
// ============================================================================

#[tokio::test]
async fn import_trig_named_graph_is_queryable() {
    let db_dir = tempfile::tempdir().expect("db tmpdir");
    let data_dir = tempfile::tempdir().expect("data tmpdir");

    let trig = r#"@prefix ex: <http://example.org/> .
@prefix schema: <http://schema.org/> .

ex:alice schema:name "Alice" .

GRAPH <http://example.org/graphs/audit> {
    ex:event1 schema:description "User login" .
    ex:event2 schema:description "User logout" .
}
"#;

    let path = data_dir.path().join("data.trig");
    {
        let mut f = std::fs::File::create(&path).expect("create trig");
        f.write_all(trig.as_bytes()).expect("write trig");
    }

    let fluree = FlureeBuilder::file(db_dir.path().to_string_lossy().to_string())
        .build()
        .expect("build file-backed Fluree");

    let result = fluree
        .create("test/trig-named:main")
        .import(&path)
        .threads(1)
        .memory_budget_mb(256)
        .cleanup(false)
        .execute()
        .await
        .expect("trig import should succeed");
    assert!(result.flake_count >= 3, "default + 2 named-graph flakes");

    let ledger = fluree
        .ledger("test/trig-named:main")
        .await
        .expect("load ledger");

    // Default graph: broad triple scan must include Alice's name.
    let q_default = json!({
        "select": ["?s", "?p", "?o"],
        "where": {"@id": "?s", "?p": "?o"}
    });
    let qr = support::query_jsonld(&fluree, &ledger, &q_default)
        .await
        .expect("default-graph query");
    let json_default = qr.to_jsonld(&ledger.snapshot).expect("jsonld");
    let default_objs = extract_nth_column(&json_default, 2);
    assert!(
        default_objs.contains(&"Alice".to_string()),
        "default graph must contain Alice; got {json_default}"
    );

    // Named graph: the audit events are queryable via the #<iri> fragment.
    // This is the behavior the fix enables — previously this errored with
    // "Unknown named graph" because named-graph flakes never reached the index.
    let named_alias = "test/trig-named:main#http://example.org/graphs/audit";
    let q_named = json!({
        "from": named_alias,
        "select": ["?s", "?p", "?o"],
        "where": {"@id": "?s", "?p": "?o"}
    });
    let qr = fluree
        .query_connection(&q_named)
        .await
        .expect("named-graph query should resolve and return data");
    let json_named = qr.to_jsonld(&ledger.snapshot).expect("jsonld");
    let named_objs = extract_nth_column(&json_named, 2);
    assert_eq!(
        named_objs,
        vec!["User login", "User logout"],
        "named-graph data must be indexed and queryable after bulk import; got {json_named}"
    );
}

/// Bulk import reads a `.trig` file with graph blocks through TriG phase 1,
/// which rebuilt the default graph with every directive first and expanded
/// every block with the file's final prefix map. A redefined `@prefix` must
/// apply only to what follows it, in the default graph and in the blocks.
#[tokio::test]
async fn import_trig_applies_a_redefined_prefix_only_after_it() {
    let db_dir = tempfile::tempdir().expect("db tmpdir");
    let data_dir = tempfile::tempdir().expect("data tmpdir");
    let trig = "@prefix ex: <http://a.org/> .\n\
                ex:x ex:p \"d1\" .\n\
                GRAPH <http://example.org/g1> { ex:y ex:p \"g1\" . }\n\
                @prefix ex: <http://b.org/> .\n\
                ex:z ex:p \"d2\" .\n\
                GRAPH <http://example.org/g2> { ex:w ex:p \"g2\" . }\n";
    let path = data_dir.path().join("data.trig");
    std::fs::write(&path, trig).expect("write trig");

    let fluree = FlureeBuilder::file(db_dir.path().to_string_lossy().to_string())
        .build()
        .expect("build file-backed Fluree");
    fluree
        .create("test/trig-directives:main")
        .import(&path)
        .threads(1)
        .memory_budget_mb(256)
        .cleanup(false)
        .execute()
        .await
        .expect("trig import should succeed");
    let ledger = fluree
        .ledger("test/trig-directives:main")
        .await
        .expect("load ledger");

    let rows = |sparql: &'static str| {
        let (fluree, ledger) = (&fluree, &ledger);
        async move {
            let result = support::query_sparql(fluree, ledger, sparql)
                .await
                .expect("query");
            let json = result.to_jsonld(&ledger.snapshot).expect("jsonld");
            let cell = |c: &serde_json::Value| {
                c.as_str()
                    .or_else(|| c.get("@id").and_then(|v| v.as_str()))
                    .or_else(|| c.get("@value").and_then(|v| v.as_str()))
                    .map(str::to_string)
                    .unwrap_or_else(|| c.to_string())
            };
            let mut rows: Vec<String> = json
                .as_array()
                .expect("rows")
                .iter()
                .map(|r| {
                    r.as_array()
                        .expect("row")
                        .iter()
                        .map(cell)
                        .collect::<Vec<_>>()
                        .join(" ")
                })
                .collect();
            rows.sort();
            rows
        }
    };
    assert_eq!(
        rows("SELECT ?s ?p ?o WHERE { ?s ?p ?o }").await,
        [
            "http://a.org/x http://a.org/p d1",
            "http://b.org/z http://b.org/p d2",
        ],
        "default graph"
    );
    assert_eq!(
        rows("SELECT ?g ?s ?p ?o WHERE { GRAPH ?g { ?s ?p ?o } }").await,
        [
            "http://example.org/g1 http://a.org/y http://a.org/p g1",
            "http://example.org/g2 http://b.org/w http://b.org/p g2",
        ],
        "graph blocks"
    );
}

/// TriG-star inside a `GRAPH` block on the bulk-import path: the reifier
/// bundle is spooled into the named graph's index and the annotation is
/// visible to a named-graph-scoped query.
#[tokio::test]
async fn import_trig_star_named_graph_annotation_is_queryable() {
    let db_dir = tempfile::tempdir().expect("db tmpdir");
    let data_dir = tempfile::tempdir().expect("data tmpdir");

    let trig = r#"@prefix ex: <http://example.org/> .
@prefix schema: <http://schema.org/> .

ex:alice schema:name "Alice" .

GRAPH <http://example.org/graphs/audit> {
    ex:event1 schema:actor ex:alice {| ex:confidence "high" |} .
    ex:event2 schema:actor ex:alice ~ ex:claim2 {| ex:confidence "low"@en |} .
    ex:claim2 ex:source ex:sensor .
}
"#;

    let path = data_dir.path().join("data.trig");
    {
        let mut f = std::fs::File::create(&path).expect("create trig");
        f.write_all(trig.as_bytes()).expect("write trig");
    }

    let fluree = FlureeBuilder::file(db_dir.path().to_string_lossy().to_string())
        .build()
        .expect("build file-backed Fluree");

    fluree
        .create("test/trig-star:main")
        .import(&path)
        .threads(1)
        .memory_budget_mb(256)
        .cleanup(false)
        .execute()
        .await
        .expect("trig-star import should succeed");

    let ledger = fluree
        .ledger("test/trig-star:main")
        .await
        .expect("load ledger");

    let named_alias = "test/trig-star:main#http://example.org/graphs/audit";
    let q = json!({
        "@context": {"ex": "http://example.org/", "schema": "http://schema.org/"},
        "from": named_alias,
        "select": ["?e", "?c"],
        "where": {
            "@id": "?e",
            "schema:actor": {"@id": "ex:alice", "@annotation": {"ex:confidence": "?c"}}
        }
    });
    let qr = fluree
        .query_connection(&q)
        .await
        .expect("named-graph annotation query");
    let json = qr.to_jsonld(&ledger.snapshot).expect("jsonld");
    let mut rows = json.as_array().expect("array").clone();
    rows.sort_by_key(std::string::ToString::to_string);
    assert_eq!(
        rows,
        vec![
            json!(["ex:event1", "high"]),
            json!(["ex:event2", {"@value": "low", "@language": "en"}]),
        ],
        "both annotated edges hydrate in the named graph, lang tag intact; got {json}"
    );

    // The named reifier is an ordinary node in the same graph.
    let q2 = json!({
        "@context": {"ex": "http://example.org/"},
        "from": named_alias,
        "select": ["?src"],
        "where": {"@id": "ex:claim2", "ex:source": "?src"}
    });
    let qr = fluree.query_connection(&q2).await.expect("reifier query");
    let json = qr.to_jsonld(&ledger.snapshot).expect("jsonld");
    assert_eq!(
        extract_nth_column(&json, 0),
        vec!["ex:sensor"],
        "got {json}"
    );
}

#[tokio::test]
async fn import_trig_compact_named_graph_is_queryable() {
    // Issue #1278: the compact W3C TriG form `<iri> { ... }` (no GRAPH keyword)
    // must import through the bulk path too, which reads TriG with
    // `parse_trig_phase1`.
    let db_dir = tempfile::tempdir().expect("db tmpdir");
    let data_dir = tempfile::tempdir().expect("data tmpdir");

    let trig = r#"@prefix ex: <http://example.org/> .
@prefix schema: <http://schema.org/> .

ex:alice schema:name "Alice" .

<http://example.org/graphs/audit> {
    ex:event1 schema:description "User login" .
    ex:event2 schema:description "User logout" .
}
"#;

    let path = data_dir.path().join("data.trig");
    {
        let mut f = std::fs::File::create(&path).expect("create trig");
        f.write_all(trig.as_bytes()).expect("write trig");
    }

    let fluree = FlureeBuilder::file(db_dir.path().to_string_lossy().to_string())
        .build()
        .expect("build file-backed Fluree");

    let result = fluree
        .create("test/trig-compact:main")
        .import(&path)
        .threads(1)
        .memory_budget_mb(256)
        .cleanup(false)
        .execute()
        .await
        .expect("compact-form trig import should succeed");
    assert!(result.flake_count >= 3, "default + 2 named-graph flakes");

    let ledger = fluree
        .ledger("test/trig-compact:main")
        .await
        .expect("load ledger");

    let named_alias = "test/trig-compact:main#http://example.org/graphs/audit";
    let q_named = json!({
        "from": named_alias,
        "select": ["?s", "?p", "?o"],
        "where": {"@id": "?s", "?p": "?o"}
    });
    let qr = fluree
        .query_connection(&q_named)
        .await
        .expect("named-graph query should resolve and return data");
    let json_named = qr.to_jsonld(&ledger.snapshot).expect("jsonld");
    let named_objs = extract_nth_column(&json_named, 2);
    assert_eq!(
        named_objs,
        vec!["User login", "User logout"],
        "compact-form named-graph data must be indexed and queryable; got {json_named}"
    );
}

// TriG scopes blank-node labels to the whole document: a label shared between
// the default graph and a GRAPH block must skolemize to ONE node, and the same
// label in a different document (file/commit) must stay a DIFFERENT node.
// Regression: named-graph blanks used to mint from the bare label (`fdb-b0`) —
// diverging from the default graph within one document AND colliding across
// every document in the ledger.
#[tokio::test]
async fn import_trig_blank_label_document_scoped() {
    let db_dir = tempfile::tempdir().expect("db tmpdir");
    let data_dir = tempfile::tempdir().expect("data tmpdir");

    // File 1: `_:shared` referenced from the default graph AND a GRAPH block.
    let trig1 = r#"@prefix ex: <http://example.org/> .
@prefix schema: <http://schema.org/> .

ex:alice ex:knows _:shared .
_:shared schema:name "Document-scoped node" .

GRAPH <http://example.org/graphs/g1> {
    ex:bob ex:knows _:shared .
}
"#;
    // File 2: the same label in another document's GRAPH block.
    let trig2 = r"@prefix ex: <http://example.org/> .

GRAPH <http://example.org/graphs/g2> {
    ex:carol ex:knows _:shared .
}
";
    std::fs::write(data_dir.path().join("a.trig"), trig1).expect("write trig1");
    std::fs::write(data_dir.path().join("b.trig"), trig2).expect("write trig2");

    let fluree = FlureeBuilder::file(db_dir.path().to_string_lossy().to_string())
        .build()
        .expect("build file-backed Fluree");

    fluree
        .create("test/trig-bnode-scope:main")
        .import(data_dir.path())
        .threads(1)
        .memory_budget_mb(256)
        .cleanup(false)
        .execute()
        .await
        .expect("trig import should succeed");

    let ledger = fluree
        .ledger("test/trig-bnode-scope:main")
        .await
        .expect("load ledger");

    // Scans with a variable predicate and picks out the blank-node ref, so
    // the assertions stay focused on node identity rather than predicate
    // resolution (covered by import_trig_bound_predicate_queryable).
    let knows_object = |json: &serde_json::Value, subject: &str| -> String {
        let rows = json.as_array().expect("array result");
        let refs: Vec<String> = rows
            .iter()
            .map(|r| r.as_array().expect("row"))
            .filter(|r| r[0].as_str() == Some(subject))
            .filter_map(|r| r[2].as_str())
            .filter(|o| o.starts_with("_:fdb-"))
            .map(str::to_string)
            .collect();
        assert_eq!(
            refs.len(),
            1,
            "expected one _:fdb- ref for {subject}: {json}"
        );
        refs.into_iter().next().unwrap()
    };

    // Default graph: the node alice knows.
    let qr = support::query_jsonld(
        &fluree,
        &ledger,
        &json!({
            "select": ["?s", "?p", "?o"],
            "where": {"@id": "?s", "?p": "?o"}
        }),
    )
    .await
    .expect("default-graph query");
    let default_node = knows_object(
        &qr.to_jsonld(&ledger.snapshot).expect("jsonld"),
        "http://example.org/alice",
    );

    // Named graph g1 (same document): must be the SAME node.
    let qr = fluree
        .query_connection(&json!({
            "from": "test/trig-bnode-scope:main#http://example.org/graphs/g1",
            "select": ["?s", "?p", "?o"],
            "where": {"@id": "?s", "?p": "?o"}
        }))
        .await
        .expect("g1 query");
    let g1_node = knows_object(
        &qr.to_jsonld(&ledger.snapshot).expect("jsonld"),
        "http://example.org/bob",
    );
    assert_eq!(
        g1_node, default_node,
        "TriG label scope spans default graph and GRAPH blocks of one document"
    );

    // Named graph g2 (different document): must be a DIFFERENT node.
    let qr = fluree
        .query_connection(&json!({
            "from": "test/trig-bnode-scope:main#http://example.org/graphs/g2",
            "select": ["?s", "?p", "?o"],
            "where": {"@id": "?s", "?p": "?o"}
        }))
        .await
        .expect("g2 query");
    let g2_node = knows_object(
        &qr.to_jsonld(&ledger.snapshot).expect("jsonld"),
        "http://example.org/carol",
    );
    assert_ne!(
        g2_node, default_node,
        "the same label in a different document must stay a distinct node"
    );
}

// ============================================================================
// Turtle blank-node label scoping across CHUNK boundaries
//
// Same contract as the TriG test above, applied to the chunked bulk-import
// path: bulk import cuts one Turtle document into many chunks (one commit
// each), so a labeled blank node must still resolve to ONE subject across all
// of them, and must stay distinct between input files.
// ============================================================================

/// Build a Turtle document large enough to be split across import chunks, with
/// `_:shared` referenced in the FIRST statement and again in the LAST.
///
/// `marker` distinguishes documents; the filler is sized so a 1 MB chunk cannot
/// hold the whole file.
fn multi_chunk_ttl(marker: &str, filler_triples: usize) -> String {
    use std::fmt::Write as _;
    let mut s = String::with_capacity(filler_triples * 128 + 256);
    s.push_str("@prefix ex: <http://example.org/> .\n");
    s.push_str("@prefix schema: <http://schema.org/> .\n\n");
    let _ = writeln!(s, "_:shared schema:name \"{marker}\" .");
    for i in 0..filler_triples {
        let _ = writeln!(
            s,
            "ex:{marker}-filler{i} schema:description \"padding that pushes the two _:shared statements into different import chunks\" ."
        );
    }
    let _ = writeln!(s, "_:shared schema:jobTitle \"{marker}\" .");
    s
}

/// Like [`multi_chunk_ttl`], but the first and last statements each contain an
/// ANONYMOUS blank node (`[ … ]`) rather than a labeled one.
///
/// Both land at the same ordinal within their respective chunks (the filler
/// mints none), which is exactly the case where a per-chunk mint counter under
/// a document-shared skolem base collides.
fn multi_chunk_anon_ttl(filler_triples: usize) -> String {
    use std::fmt::Write as _;
    let mut s = String::with_capacity(filler_triples * 128 + 256);
    s.push_str("@prefix ex: <http://example.org/> .\n");
    s.push_str("@prefix schema: <http://schema.org/> .\n\n");
    s.push_str("ex:doc ex:first [ schema:name \"anon-first\" ] .\n");
    for i in 0..filler_triples {
        let _ = writeln!(
            s,
            "ex:anon-filler{i} schema:description \"padding that pushes the two anonymous nodes into different import chunks\" ."
        );
    }
    s.push_str("ex:doc ex:last [ schema:name \"anon-last\" ] .\n");
    s
}

/// Resolve the single subject carrying `predicate` = `marker`.
async fn sole_subject_for(
    fluree: &fluree_db_api::Fluree,
    ledger: &fluree_db_api::LedgerState,
    predicate: &str,
    marker: &str,
) -> String {
    let qr = support::query_jsonld(
        fluree,
        ledger,
        &json!({"select": ["?s"], "where": {"@id": "?s", predicate: marker}}),
    )
    .await
    .expect("subject query");
    let rows = qr.to_jsonld(&ledger.snapshot).expect("jsonld");
    let subjects: Vec<String> = rows
        .as_array()
        .expect("array result")
        .iter()
        .filter_map(|r| match r {
            serde_json::Value::Array(cols) => cols[0].as_str(),
            other => other.as_str(),
        })
        .map(str::to_string)
        .collect();
    assert_eq!(
        subjects.len(),
        1,
        "expected exactly one subject for {predicate} = {marker}: {rows}"
    );
    let subject = subjects.into_iter().next().unwrap();
    assert!(
        subject.starts_with("_:fdb-"),
        "expected a skolemized blank node, got {subject}"
    );
    subject
}

// Regression: `parse_chunk` used to derive the skolemization key from the
// per-chunk commit `t`, so `_:shared` in chunk 0 and `_:shared` in chunk 1 of
// ONE file became two different subjects — the chunked-Turtle sibling of the
// TriG bug fixed in #1432. Runs with 2 parse threads: the two occurrences are
// skolemized on different workers with no shared state between them.
#[tokio::test]
async fn import_ttl_blank_label_scoped_across_chunks() {
    let db_dir = tempfile::tempdir().expect("db tmpdir");
    let data_dir = tempfile::tempdir().expect("data tmpdir");

    // ~1.5 MB against a 1 MB chunk size — at least two chunks.
    let ttl = multi_chunk_ttl("solo", 12_000);
    assert!(ttl.len() > 1024 * 1024, "fixture must exceed one chunk");
    let path = write_ttl(data_dir.path(), "big.ttl", &ttl);

    let fluree = FlureeBuilder::file(db_dir.path().to_string_lossy().to_string())
        .build()
        .expect("build file-backed Fluree");

    let result = fluree
        .create("test/ttl-bnode-chunks:main")
        .import(&path)
        .threads(2)
        .chunk_size_mb(1)
        .memory_budget_mb(256)
        .cleanup(false)
        .execute()
        .await
        .expect("chunked import should succeed");
    assert!(
        result.t > 1,
        "test is vacuous unless the file was split: {} chunk(s)",
        result.t
    );

    let ledger = fluree
        .ledger("test/ttl-bnode-chunks:main")
        .await
        .expect("load ledger");

    let first = sole_subject_for(&fluree, &ledger, "http://schema.org/name", "solo").await;
    let last = sole_subject_for(&fluree, &ledger, "http://schema.org/jobTitle", "solo").await;
    assert_eq!(
        first, last,
        "a labeled blank node is scoped to its document, not to the chunk it lands in"
    );
}

// The counterpart constraint, and the one a document-scoped skolem base can
// easily break: ANONYMOUS nodes carry no label to unify on, so two of them must
// stay distinct even when they sit at the same ordinal in different chunks of
// one document. The mint counter is per-sink (per chunk), so it only separates
// them if the minted label also carries something chunk-unique.
#[tokio::test]
async fn import_ttl_anonymous_nodes_distinct_across_chunks() {
    let db_dir = tempfile::tempdir().expect("db tmpdir");
    let data_dir = tempfile::tempdir().expect("data tmpdir");

    let ttl = multi_chunk_anon_ttl(12_000);
    assert!(ttl.len() > 1024 * 1024, "fixture must exceed one chunk");
    let path = write_ttl(data_dir.path(), "anon.ttl", &ttl);

    let fluree = FlureeBuilder::file(db_dir.path().to_string_lossy().to_string())
        .build()
        .expect("build file-backed Fluree");

    let result = fluree
        .create("test/ttl-anon-chunks:main")
        .import(&path)
        .threads(2)
        .chunk_size_mb(1)
        .memory_budget_mb(256)
        .cleanup(false)
        .execute()
        .await
        .expect("chunked import should succeed");
    assert!(
        result.t > 1,
        "test is vacuous unless the file was split: {} chunk(s)",
        result.t
    );

    let ledger = fluree
        .ledger("test/ttl-anon-chunks:main")
        .await
        .expect("load ledger");

    let first = sole_subject_for(&fluree, &ledger, "http://schema.org/name", "anon-first").await;
    let last = sole_subject_for(&fluree, &ledger, "http://schema.org/name", "anon-last").await;
    assert_ne!(
        first, last,
        "two anonymous nodes are two nodes, however the chunker happens to cut the file"
    );
}

// The other half of the contract: chunk boundaries must not merge labels
// ACROSS files. Two multi-chunk files in one directory take the local-rechunk
// arm, so each is sub-split *and* interleaved with the other in the same
// import session.
#[tokio::test]
async fn import_ttl_blank_labels_distinct_across_files() {
    let db_dir = tempfile::tempdir().expect("db tmpdir");
    let data_dir = tempfile::tempdir().expect("data tmpdir");

    write_ttl(data_dir.path(), "a.ttl", &multi_chunk_ttl("alpha", 12_000));
    write_ttl(data_dir.path(), "b.ttl", &multi_chunk_ttl("beta", 12_000));

    let fluree = FlureeBuilder::file(db_dir.path().to_string_lossy().to_string())
        .build()
        .expect("build file-backed Fluree");

    let result = fluree
        .create("test/ttl-bnode-files:main")
        .import(data_dir.path())
        .threads(2)
        .chunk_size_mb(1)
        .memory_budget_mb(256)
        .cleanup(false)
        .execute()
        .await
        .expect("directory import should succeed");
    assert!(
        result.t > 2,
        "test is vacuous unless both files were split: {} chunk(s)",
        result.t
    );

    let ledger = fluree
        .ledger("test/ttl-bnode-files:main")
        .await
        .expect("load ledger");

    let alpha_first = sole_subject_for(&fluree, &ledger, "http://schema.org/name", "alpha").await;
    let alpha_last =
        sole_subject_for(&fluree, &ledger, "http://schema.org/jobTitle", "alpha").await;
    let beta_first = sole_subject_for(&fluree, &ledger, "http://schema.org/name", "beta").await;
    let beta_last = sole_subject_for(&fluree, &ledger, "http://schema.org/jobTitle", "beta").await;

    assert_eq!(
        alpha_first, alpha_last,
        "a.ttl's label spans its own chunks"
    );
    assert_eq!(beta_first, beta_last, "b.ttl's label spans its own chunks");
    assert_ne!(
        alpha_first, beta_first,
        "the same label in two files denotes two different nodes"
    );
}

// Small files never reach the splitter, but they can be *coalesced* into one
// chunk — which would merge their labels just as wrongly. `coalesce_unsafe`
// refuses to coalesce any file containing `_:`; this pins that guarantee.
#[tokio::test]
async fn import_ttl_blank_labels_distinct_across_small_files() {
    let db_dir = tempfile::tempdir().expect("db tmpdir");
    let data_dir = tempfile::tempdir().expect("data tmpdir");

    let doc = |marker: &str| {
        format!("@prefix schema: <http://schema.org/> .\n\n_:shared schema:name \"{marker}\" .\n")
    };
    write_ttl(data_dir.path(), "a.ttl", &doc("small-a"));
    write_ttl(data_dir.path(), "b.ttl", &doc("small-b"));

    let fluree = FlureeBuilder::file(db_dir.path().to_string_lossy().to_string())
        .build()
        .expect("build file-backed Fluree");

    fluree
        .create("test/ttl-bnode-small:main")
        .import(data_dir.path())
        .threads(1)
        // Coalescing only engages above this threshold, and the default (64)
        // would leave two files well under it — the test would pass without
        // ever reaching the code path it exists to cover.
        .coalesce_small_files_threshold(1)
        .memory_budget_mb(256)
        .cleanup(false)
        .execute()
        .await
        .expect("directory import should succeed");

    let ledger = fluree
        .ledger("test/ttl-bnode-small:main")
        .await
        .expect("load ledger");

    let a = sole_subject_for(&fluree, &ledger, "http://schema.org/name", "small-a").await;
    let b = sole_subject_for(&fluree, &ledger, "http://schema.org/name", "small-b").await;
    assert_ne!(a, b, "each file is its own document");
}

// ============================================================================
// N-Quads (.nq) import
//
// N-Quads is converted to TriG and dispatched through the named-graph-aware
// TriG path. Default-graph quads and named-graph (4th-term) quads must both
// import and be queryable.
// ============================================================================

#[tokio::test]
async fn import_nquads_default_and_named_graph() {
    let db_dir = tempfile::tempdir().expect("db tmpdir");
    let data_dir = tempfile::tempdir().expect("data tmpdir");

    // N-Quads: 3-term lines = default graph; 4-term lines = named graph.
    let nq = "\
<http://example.org/alice> <http://schema.org/name> \"Alice\" .
<http://example.org/event1> <http://schema.org/description> \"User login\" <http://example.org/graphs/audit> .
<http://example.org/event2> <http://schema.org/description> \"User logout\" <http://example.org/graphs/audit> .
";

    let nq_path = write_data(data_dir.path(), "data.nq", nq);

    let fluree = FlureeBuilder::file(db_dir.path().to_string_lossy().to_string())
        .build()
        .expect("build file-backed Fluree");

    let result = fluree
        .create("test/nq:main")
        .import(&nq_path)
        .threads(1)
        .memory_budget_mb(256)
        .cleanup(false)
        .execute()
        .await
        .expect("single .nq import should succeed");
    assert!(result.flake_count >= 3, "1 default + 2 named-graph quads");

    let ledger = fluree.ledger("test/nq:main").await.expect("load ledger");

    // Default graph contains Alice.
    let q_default = json!({
        "select": ["?s", "?p", "?o"],
        "where": {"@id": "?s", "?p": "?o"}
    });
    let qr = support::query_jsonld(&fluree, &ledger, &q_default)
        .await
        .expect("default-graph query");
    assert!(
        extract_nth_column(&qr.to_jsonld(&ledger.snapshot).unwrap(), 2)
            .contains(&"Alice".to_string()),
        "default graph must contain Alice"
    );

    // Named graph (the 4th-term graph label) is queryable via the #<iri> fragment.
    let named_alias = "test/nq:main#http://example.org/graphs/audit";
    let q_named = json!({
        "from": named_alias,
        "select": ["?s", "?p", "?o"],
        "where": {"@id": "?s", "?p": "?o"}
    });
    let qr = fluree
        .query_connection(&q_named)
        .await
        .expect("named-graph query should resolve and return data");
    assert_eq!(
        extract_nth_column(&qr.to_jsonld(&ledger.snapshot).unwrap(), 2),
        vec!["User login", "User logout"],
        "N-Quads named-graph data must be indexed and queryable"
    );
}

// ============================================================================
// Compressed inputs (.gz / .zst)
//
// Transparent decompression for `.ttl.gz`, `.nt.gz`, `.nq.gz`, `.ttl.zst`, etc.
// The streaming-split path is exercised by the large-file test; small files
// run through the `Files` single-chunk path.
// ============================================================================

fn write_gzipped(dir: &std::path::Path, name: &str, content: &[u8]) -> std::path::PathBuf {
    use flate2::write::GzEncoder;
    use flate2::Compression;
    let path = dir.join(name);
    let f = std::fs::File::create(&path).expect("create gz file");
    let mut enc = GzEncoder::new(f, Compression::default());
    std::io::Write::write_all(&mut enc, content).expect("gz encode");
    enc.finish().expect("gz finish");
    path
}

fn write_zstd(dir: &std::path::Path, name: &str, content: &[u8]) -> std::path::PathBuf {
    let path = dir.join(name);
    let mut f = std::fs::File::create(&path).expect("create zst file");
    zstd::stream::copy_encode(content, &mut f, 3).expect("zstd encode");
    path
}

#[tokio::test]
async fn import_gzipped_ttl_small_file() {
    let db_dir = tempfile::tempdir().expect("db tmpdir");
    let data_dir = tempfile::tempdir().expect("data tmpdir");

    let ttl = b"@prefix ex: <http://example.org/ns/> .\n\
                @prefix schema: <http://schema.org/> .\n\
                ex:alice schema:name \"Alice\" .\n\
                ex:bob schema:name \"Bob\" .\n";

    let gz_path = write_gzipped(data_dir.path(), "people.ttl.gz", ttl);

    let fluree = FlureeBuilder::file(db_dir.path().to_string_lossy().to_string())
        .build()
        .expect("build file-backed Fluree");

    let result = fluree
        .create("test/ttl-gz:main")
        .import(&gz_path)
        .threads(1)
        .memory_budget_mb(256)
        .cleanup(false)
        .execute()
        .await
        .expect(".ttl.gz import should succeed");
    assert!(result.flake_count >= 2);

    let ledger = fluree
        .ledger("test/ttl-gz:main")
        .await
        .expect("load ledger");
    let qr = support::query_jsonld(
        &fluree,
        &ledger,
        &json!({"select": ["?s", "?p", "?o"], "where": {"@id": "?s", "?p": "?o"}}),
    )
    .await
    .expect("query");
    let objs = extract_nth_column(&qr.to_jsonld(&ledger.snapshot).unwrap(), 2);
    assert!(objs.contains(&"Alice".to_string()));
    assert!(objs.contains(&"Bob".to_string()));
}

#[tokio::test]
async fn import_gzipped_nt_directory() {
    let db_dir = tempfile::tempdir().expect("db tmpdir");
    let data_dir = tempfile::tempdir().expect("data tmpdir");

    // Directory of `.nt.gz` files — discovery must accept the compressed
    // extension via `effective_extension`.
    write_gzipped(
        data_dir.path(),
        "a.nt.gz",
        b"<http://example.org/alice> <http://schema.org/name> \"Alice\" .\n",
    );
    write_gzipped(
        data_dir.path(),
        "b.nt.gz",
        b"<http://example.org/bob> <http://schema.org/name> \"Bob\" .\n",
    );

    let fluree = FlureeBuilder::file(db_dir.path().to_string_lossy().to_string())
        .build()
        .expect("build");

    let result = fluree
        .create("test/nt-gz-dir:main")
        .import(data_dir.path())
        .threads(2)
        .memory_budget_mb(256)
        .cleanup(false)
        .execute()
        .await
        .expect("directory .nt.gz import should succeed");
    assert_eq!(result.t, 2, "two .nt.gz files => t=2");

    let ledger = fluree
        .ledger("test/nt-gz-dir:main")
        .await
        .expect("load ledger");
    let qr = support::query_jsonld(
        &fluree,
        &ledger,
        &json!({"select": ["?s", "?p", "?o"], "where": {"@id": "?s", "?p": "?o"}}),
    )
    .await
    .expect("query");
    let objs = extract_nth_column(&qr.to_jsonld(&ledger.snapshot).unwrap(), 2);
    assert!(objs.contains(&"Alice".to_string()) && objs.contains(&"Bob".to_string()));
}

#[tokio::test]
async fn import_zstd_ttl_small_file() {
    let db_dir = tempfile::tempdir().expect("db tmpdir");
    let data_dir = tempfile::tempdir().expect("data tmpdir");

    let ttl = b"@prefix ex: <http://example.org/ns/> .\n\
                @prefix schema: <http://schema.org/> .\n\
                ex:carol schema:name \"Carol\" .\n";

    let zst_path = write_zstd(data_dir.path(), "people.ttl.zst", ttl);

    let fluree = FlureeBuilder::file(db_dir.path().to_string_lossy().to_string())
        .build()
        .expect("build");

    let result = fluree
        .create("test/ttl-zst:main")
        .import(&zst_path)
        .threads(1)
        .memory_budget_mb(256)
        .cleanup(false)
        .execute()
        .await
        .expect(".ttl.zst import should succeed");
    assert!(result.flake_count >= 1);

    let ledger = fluree.ledger("test/ttl-zst:main").await.expect("load");
    let qr = support::query_jsonld(
        &fluree,
        &ledger,
        &json!({"select": ["?s", "?p", "?o"], "where": {"@id": "?s", "?p": "?o"}}),
    )
    .await
    .expect("query");
    let objs = extract_nth_column(&qr.to_jsonld(&ledger.snapshot).unwrap(), 2);
    assert!(objs.contains(&"Carol".to_string()));
}

#[tokio::test]
async fn import_gzipped_ttl_streaming_split() {
    // Force the streaming (large-file) path: write enough TTL that the
    // compressed file exceeds the chunk threshold so the splitter activates.
    let db_dir = tempfile::tempdir().expect("db tmpdir");
    let data_dir = tempfile::tempdir().expect("data tmpdir");

    let mut ttl = String::from(
        "@prefix ex: <http://example.org/ns/> .\n\
         @prefix schema: <http://schema.org/> .\n",
    );
    // ~5 MB of synthetic triples — comfortably above the 1 MB chunk threshold
    // we configure below, even after compression.
    for i in 0..40_000 {
        use std::fmt::Write as _;
        writeln!(ttl, "ex:s{i} schema:name \"name-{i}\" .").unwrap();
    }
    let gz_path = write_gzipped(data_dir.path(), "big.ttl.gz", ttl.as_bytes());

    let fluree = FlureeBuilder::file(db_dir.path().to_string_lossy().to_string())
        .build()
        .expect("build");

    let result = fluree
        .create("test/ttl-gz-stream:main")
        .import(&gz_path)
        .threads(2)
        .chunk_size_mb(1)
        .memory_budget_mb(256)
        .cleanup(false)
        .execute()
        .await
        .expect("streaming .ttl.gz import should succeed");
    assert!(result.flake_count as usize >= 40_000);

    let ledger = fluree
        .ledger("test/ttl-gz-stream:main")
        .await
        .expect("load");
    let qr = support::query_jsonld(
        &fluree,
        &ledger,
        &json!({"select": ["?s", "?p", "?o"], "where": {"@id": "?s", "?p": "?o"}}),
    )
    .await
    .expect("query");
    let objs = extract_nth_column(&qr.to_jsonld(&ledger.snapshot).unwrap(), 2);
    // Spot-check a handful of values are queryable post-index.
    assert!(objs.contains(&"name-0".to_string()));
    assert!(objs.contains(&"name-39999".to_string()));
}

#[tokio::test]
async fn import_nt_streaming_split() {
    // Force a large *plain* `.nt` file through the streaming-split path (the
    // path that overflowed u32 token offsets on >4 GiB inputs). We can't write
    // 4 GiB in a test, but a chunk_size_mb(1) threshold over a multi-MB file
    // exercises the same StreamingTurtleReader chunking and per-chunk parse the
    // big file uses, with every offset relative to a small per-chunk string.
    let db_dir = tempfile::tempdir().expect("db tmpdir");
    let data_dir = tempfile::tempdir().expect("data tmpdir");

    // ~5 MB of N-Triples: full IRIs, one triple per line, no prelude.
    let mut nt = String::new();
    for i in 0..40_000 {
        use std::fmt::Write as _;
        writeln!(
            nt,
            "<http://example.org/ns/s{i}> <http://schema.org/name> \"name-{i}\" ."
        )
        .unwrap();
    }
    let nt_path = write_data(data_dir.path(), "big.nt", &nt);

    let fluree = FlureeBuilder::file(db_dir.path().to_string_lossy().to_string())
        .build()
        .expect("build");

    let result = fluree
        .create("test/nt-stream:main")
        .import(&nt_path)
        .threads(2)
        .chunk_size_mb(1)
        .memory_budget_mb(256)
        .cleanup(false)
        .execute()
        .await
        .expect("streaming .nt import should succeed");
    assert!(result.flake_count as usize >= 40_000);

    let ledger = fluree.ledger("test/nt-stream:main").await.expect("load");
    let qr = support::query_jsonld(
        &fluree,
        &ledger,
        &json!({"select": ["?s", "?p", "?o"], "where": {"@id": "?s", "?p": "?o"}}),
    )
    .await
    .expect("query");
    let objs = extract_nth_column(&qr.to_jsonld(&ledger.snapshot).unwrap(), 2);
    // Boundary values across the chunk splits must all be queryable post-index.
    assert!(objs.contains(&"name-0".to_string()));
    assert!(objs.contains(&"name-39999".to_string()));
}

// ============================================================================
// Local directory rechunk producer (split large + coalesce small)
// ============================================================================

/// A directory of many tiny `.ttl` files should be COALESCED into far fewer
/// chunks (bounding `t` / commit count / run files), while every triple
/// remains queryable. Without coalescing this would produce one commit per
/// file (t == file count).
#[tokio::test]
async fn import_directory_coalesces_small_files() {
    let db_dir = tempfile::tempdir().expect("db tmpdir");
    let data_dir = tempfile::tempdir().expect("data tmpdir");

    // 120 tiny files, each its own self-contained Turtle doc (with @prefix).
    // 120 > the default coalesce threshold (64), so coalescing engages.
    const N: usize = 120;
    for i in 0..N {
        let ttl = format!(
            "@prefix ex: <http://example.org/ns/> .\n\
             @prefix schema: <http://schema.org/> .\n\
             ex:s{i} a ex:Thing ; schema:name \"name-{i}\" .\n"
        );
        // Zero-padded names so lexicographic discovery order is stable.
        write_ttl(data_dir.path(), &format!("part_{i:04}.ttl"), &ttl);
    }

    let fluree = FlureeBuilder::file(db_dir.path().to_string_lossy().to_string())
        .build()
        .expect("build");

    let result = fluree
        .create("test/coalesce:main")
        .import(data_dir.path())
        .threads(4)
        // Large chunk target so all 120 tiny files collapse into a single chunk.
        .memory_budget_mb(256)
        .cleanup(false)
        .execute()
        .await
        .expect("coalesced directory import should succeed");

    // Coalescing must bound the chunk count well below the file count.
    assert!(
        result.t < N as i64,
        "coalescing should produce fewer commits than files: t={} files={N}",
        result.t
    );
    assert!(result.flake_count as usize >= N, "all triples imported");

    // Every file's data must be queryable.
    let ledger = fluree.ledger("test/coalesce:main").await.expect("load");
    let qr = support::query_jsonld(
        &fluree,
        &ledger,
        &json!({
            "@context": {"schema": "http://schema.org/"},
            "select": ["?name"],
            "where": {"schema:name": "?name"}
        }),
    )
    .await
    .expect("query names");
    let names = extract_sorted_strings(&qr.to_jsonld(&ledger.snapshot).unwrap());
    assert_eq!(names.len(), N, "all {N} names queryable");
    assert!(names.contains(&"name-0".to_string()));
    assert!(names.contains(&"name-119".to_string()));
}

/// A directory containing one large file (over chunk_size) must be SUB-SPLIT
/// at statement boundaries — producing multiple commits from a single file —
/// not read whole. Boundary triples must survive the splits.
#[tokio::test]
async fn import_directory_splits_large_file() {
    let db_dir = tempfile::tempdir().expect("db tmpdir");
    let data_dir = tempfile::tempdir().expect("data tmpdir");

    // One ~5 MB file plus a couple of tiny ones in the same directory.
    let mut big = String::from("@prefix ex: <http://example.org/ns/> .\n");
    {
        use std::fmt::Write as _;
        for i in 0..40_000 {
            writeln!(big, "ex:s{i} <http://schema.org/name> \"name-{i}\" .").unwrap();
        }
    }
    write_ttl(data_dir.path(), "big.ttl", &big);
    write_ttl(
        data_dir.path(),
        "small.ttl",
        "@prefix ex: <http://example.org/ns/> .\n\
         ex:extra <http://schema.org/name> \"extra\" .\n",
    );

    let fluree = FlureeBuilder::file(db_dir.path().to_string_lossy().to_string())
        .build()
        .expect("build");

    let result = fluree
        .create("test/split-dir:main")
        .import(data_dir.path())
        .threads(2)
        // 1 MB chunk over a ~5 MB file forces several sub-chunks.
        .chunk_size_mb(1)
        .memory_budget_mb(256)
        .cleanup(false)
        .execute()
        .await
        .expect("directory with large file should import");

    // The big file alone must split into multiple chunks → t > 1.
    assert!(
        result.t > 1,
        "large file in directory should sub-split: t={}",
        result.t
    );
    assert!(result.flake_count as usize >= 40_001);

    let ledger = fluree.ledger("test/split-dir:main").await.expect("load");
    let qr = support::query_jsonld(
        &fluree,
        &ledger,
        &json!({"select": ["?o"], "where": {"@id": "?s", "http://schema.org/name": "?o"}}),
    )
    .await
    .expect("query");
    let objs = extract_nth_column(&qr.to_jsonld(&ledger.snapshot).unwrap(), 0);
    assert!(objs.contains(&"name-0".to_string()));
    assert!(objs.contains(&"name-39999".to_string()));
    assert!(
        objs.contains(&"extra".to_string()),
        "small file also imported"
    );
}

/// Files containing labeled blank nodes must NOT be coalesced — each file is a
/// distinct RDF document scope, so `_:b` in different files are different nodes.
/// They pass through as their own chunks and must not be merged into one node.
#[tokio::test]
async fn import_directory_blank_nodes_not_coalesced() {
    let db_dir = tempfile::tempdir().expect("db tmpdir");
    let data_dir = tempfile::tempdir().expect("data tmpdir");

    // Many small files, each using the SAME blank-node label `_:b1` for a
    // distinct subject. If coalescing merged these into one parse, the `_:b1`s
    // would collapse into one node and one of the names would be lost.
    const N: usize = 80; // > default threshold (64) so coalescing would engage if allowed.
    for i in 0..N {
        let ttl = format!(
            "@prefix schema: <http://schema.org/> .\n\
             _:b1 schema:name \"blank-{i}\" .\n"
        );
        write_ttl(data_dir.path(), &format!("bn_{i:04}.ttl"), &ttl);
    }

    let fluree = FlureeBuilder::file(db_dir.path().to_string_lossy().to_string())
        .build()
        .expect("build");

    let result = fluree
        .create("test/bn-passthrough:main")
        .import(data_dir.path())
        .threads(4)
        .memory_budget_mb(256)
        .cleanup(false)
        .execute()
        .await
        .expect("blank-node directory import should succeed");

    assert!(result.flake_count as usize >= N);

    // Each file's blank node must remain distinct → all N names present.
    let ledger = fluree
        .ledger("test/bn-passthrough:main")
        .await
        .expect("load");
    let qr = support::query_jsonld(
        &fluree,
        &ledger,
        &json!({
            "@context": {"schema": "http://schema.org/"},
            "select": ["?s", "?name"],
            "where": {"@id": "?s", "schema:name": "?name"}
        }),
    )
    .await
    .expect("query names");
    let rows = qr.to_jsonld(&ledger.snapshot).expect("jsonld");
    let rows = rows.as_array().expect("array result");

    // Distinct SUBJECTS is the assertion that actually pins `coalesce_unsafe`.
    // Counting names does not: if two files' `_:b1` merged, the merged subject
    // would simply carry both names and the name count would be unchanged.
    let subjects: std::collections::BTreeSet<&str> = rows
        .iter()
        .filter_map(|r| r.as_array().and_then(|row| row[0].as_str()))
        .collect();
    assert_eq!(
        subjects.len(),
        N,
        "every file's blank node must stay distinct (no cross-file merge)"
    );

    let names: std::collections::BTreeSet<&str> = rows
        .iter()
        .filter_map(|r| r.as_array().and_then(|row| row[1].as_str()))
        .collect();
    assert_eq!(names.len(), N, "no name may be lost");
    assert!(names.contains("blank-0"));
    assert!(names.contains("blank-79"));
}

/// `coalesce_small_files_threshold(0)` disables coalescing: every small file
/// becomes its own chunk (legacy behavior), so t == file count.
#[tokio::test]
async fn import_directory_coalesce_disabled() {
    let db_dir = tempfile::tempdir().expect("db tmpdir");
    let data_dir = tempfile::tempdir().expect("data tmpdir");

    const N: usize = 5;
    for i in 0..N {
        let ttl = format!(
            "@prefix ex: <http://example.org/ns/> .\n\
             @prefix schema: <http://schema.org/> .\n\
             ex:s{i} schema:name \"name-{i}\" .\n"
        );
        write_ttl(data_dir.path(), &format!("part_{i:04}.ttl"), &ttl);
    }

    let fluree = FlureeBuilder::file(db_dir.path().to_string_lossy().to_string())
        .build()
        .expect("build");

    let result = fluree
        .create("test/coalesce-off:main")
        .import(data_dir.path())
        .threads(2)
        .memory_budget_mb(256)
        .coalesce_small_files_threshold(0)
        .cleanup(false)
        .execute()
        .await
        .expect("import with coalescing disabled should succeed");

    assert_eq!(
        result.t, N as i64,
        "with coalescing disabled, each file is its own commit"
    );
    assert!(result.flake_count as usize >= N);

    let ledger = fluree.ledger("test/coalesce-off:main").await.expect("load");
    let qr = support::query_jsonld(
        &fluree,
        &ledger,
        &json!({
            "@context": {"schema": "http://schema.org/"},
            "select": ["?name"],
            "where": {"schema:name": "?name"}
        }),
    )
    .await
    .expect("query");
    let names = extract_sorted_strings(&qr.to_jsonld(&ledger.snapshot).unwrap());
    assert_eq!(names.len(), N);
}

/// A small-on-disk compressed file in a directory whose DECODED size exceeds
/// chunk_size must be sub-split (not materialized whole) — guarding against the
/// `omid_url.ttl.gz` (438 MB → ~4 GB) memory blowup. Highly-compressible text
/// keeps the on-disk size well under chunk_size while the decoded size is over.
#[tokio::test]
async fn import_directory_splits_large_compressed_file() {
    let db_dir = tempfile::tempdir().expect("db tmpdir");
    let data_dir = tempfile::tempdir().expect("data tmpdir");

    // ~5 MB of decoded N-Triples; gzip of this repetitive text is well under
    // 1 MB on disk, so on-disk < chunk_size(1 MB) but decoded > chunk_size.
    let mut nt = String::new();
    {
        use std::fmt::Write as _;
        for i in 0..40_000 {
            writeln!(
                nt,
                "<http://example.org/ns/s{i}> <http://schema.org/name> \"name-{i}\" ."
            )
            .unwrap();
        }
    }
    let gz_path = write_gzipped(data_dir.path(), "big.nt.gz", nt.as_bytes());
    let on_disk = std::fs::metadata(&gz_path).unwrap().len();
    assert!(
        on_disk < 1024 * 1024,
        "compressed file should be < 1 MB on disk (got {on_disk}) so the \
         split decision must come from the decoded-size estimate"
    );

    let fluree = FlureeBuilder::file(db_dir.path().to_string_lossy().to_string())
        .build()
        .expect("build");

    let result = fluree
        .create("test/split-gz-dir:main")
        .import(data_dir.path())
        .threads(2)
        .chunk_size_mb(1)
        .memory_budget_mb(256)
        .cleanup(false)
        .execute()
        .await
        .expect("directory with large compressed file should import");

    // Decoded ~5 MB over a 1 MB chunk target → must sub-split into > 1 chunk.
    assert!(
        result.t > 1,
        "compressed file decoding above chunk_size should sub-split: t={}",
        result.t
    );
    assert!(result.flake_count as usize >= 40_000);

    let ledger = fluree.ledger("test/split-gz-dir:main").await.expect("load");
    let qr = support::query_jsonld(
        &fluree,
        &ledger,
        &json!({"select": ["?o"], "where": {"@id": "?s", "http://schema.org/name": "?o"}}),
    )
    .await
    .expect("query");
    let objs = extract_nth_column(&qr.to_jsonld(&ledger.snapshot).unwrap(), 0);
    assert!(objs.contains(&"name-0".to_string()));
    assert!(objs.contains(&"name-39999".to_string()));
}

// Regression: the serial TriG import path allocated namespace codes only in
// `state.ns_registry`, invisible to the SpoolContext (which resolves
// code->prefix via the SHARED allocator at record-push time, mid-parse). Its
// empty-prefix fallback wrote suffix-only predicate strings ("name" instead
// of "http://schema.org/name") into the index's predicate dict, so
// bound-predicate patterns matched nothing and results rendered bare
// suffixes. The TriG path now allocates through a shared-allocator-backed
// WorkerCache like the parallel Turtle path.
#[tokio::test]
async fn import_trig_bound_predicate_queryable() {
    let db_dir = tempfile::tempdir().expect("db tmpdir");
    let data_dir = tempfile::tempdir().expect("data tmpdir");
    let trig = r#"@prefix ex: <http://example.org/> .
@prefix schema: <http://schema.org/> .

ex:alice schema:name "Alice" .
ex:bob schema:name "Bob" .

GRAPH <http://example.org/graphs/g1> {
    ex:event1 schema:description "login" .
}
"#;
    let path = data_dir.path().join("data.trig");
    std::fs::write(&path, trig).expect("write trig");

    let fluree = FlureeBuilder::file(db_dir.path().to_string_lossy().to_string())
        .build()
        .expect("build");
    fluree
        .create("test/bound-pred:main")
        .import(&path)
        .threads(1)
        .memory_budget_mb(256)
        .cleanup(false)
        .execute()
        .await
        .expect("import");
    let ledger = fluree.ledger("test/bound-pred:main").await.expect("ledger");

    // Full scan must render complete predicate IRIs (not bare suffixes).
    let scan = support::query_jsonld(
        &fluree,
        &ledger,
        &json!({"select": ["?s","?p","?o"], "where": {"@id": "?s", "?p": "?o"}}),
    )
    .await
    .expect("scan");
    let scan_rows = scan.to_jsonld(&ledger.snapshot).expect("jsonld");
    let preds: Vec<&str> = scan_rows
        .as_array()
        .expect("array")
        .iter()
        .filter_map(|r| r.as_array().and_then(|row| row[1].as_str()))
        .collect();
    assert!(
        preds.iter().all(|p| *p == "http://schema.org/name"),
        "predicates must decode to full IRIs; got {scan_rows}"
    );

    // Bound-predicate pattern must match via the index predicate dict.
    let bound = support::query_jsonld(
        &fluree,
        &ledger,
        &json!({"select": ["?s","?o"], "where": {"@id": "?s", "http://schema.org/name": "?o"}}),
    )
    .await
    .expect("bound");
    let bound_rows = bound.to_jsonld(&ledger.snapshot).expect("jsonld");
    assert_eq!(
        bound_rows.as_array().map(Vec::len),
        Some(2),
        "bound-predicate must match both subjects; got {bound_rows}"
    );

    // Named graph too: bound predicate against the GRAPH-block data.
    let named = fluree
        .query_connection(&json!({
            "from": "test/bound-pred:main#http://example.org/graphs/g1",
            "select": ["?s","?o"],
            "where": {"@id": "?s", "http://schema.org/description": "?o"}
        }))
        .await
        .expect("named bound");
    let named_rows = named.to_jsonld(&ledger.snapshot).expect("jsonld");
    assert_eq!(
        named_rows.as_array().map(Vec::len),
        Some(1),
        "named-graph bound-predicate must match; got {named_rows}"
    );
}

// ============================================================================
// Incremental index over an imported (store-less) base preserves stats
// ============================================================================

/// `ex:val`'s ledger-wide NDV estimate in the ledger's current index.
async fn val_ndv(fluree: &fluree_db_api::Fluree, ledger_id: &str) -> (u64, u64) {
    let db = fluree.db(ledger_id).await.expect("db");
    let stats = db.snapshot.stats.as_ref().expect("index stats");
    let prop = stats
        .properties
        .as_ref()
        .expect("aggregate properties")
        .iter()
        .find(|p| p.sid.1 == "val")
        .expect("ex:val");
    (prop.count, prop.ndv_values)
}

/// An import writes every entry's HLL registers to the statistics store, as
/// a full rebuild does. The first incremental build reads them, so its NDV
/// matches a rebuild's exactly (integer values hash the same in both); before
/// the store, it reseeded from the root and held NDV at the import's floor.
/// The same holds from a second process over the same files.
#[tokio::test]
async fn incremental_ndv_after_import_matches_a_rebuild() {
    let db_dir = tempfile::tempdir().expect("db tmpdir");
    let data_dir = tempfile::tempdir().expect("data tmpdir");
    let ttl: String = std::iter::once("@prefix ex: <http://example.org/ns/> .\n".to_string())
        .chain((0..300).map(|i| format!("ex:s{i} ex:val {i} .\n")))
        .collect();
    let ttl_path = write_ttl(data_dir.path(), "values.ttl", &ttl);
    let path = db_dir.path().to_string_lossy().to_string();
    let ledger_id = "test/import-store:main";
    let ctx = json!({"ex": "http://example.org/ns/"});
    let insert = |range: std::ops::Range<u32>| {
        json!({
            "@context": ctx,
            "@graph": range.map(|i| json!({"@id": format!("ex:s{i}"), "ex:val": i})).collect::<Vec<_>>()
        })
    };

    let fluree = FlureeBuilder::file(path.clone()).build().expect("build");
    fluree
        .create(ledger_id)
        .import(&ttl_path)
        .threads(2)
        .memory_budget_mb(256)
        .cleanup(false)
        .execute()
        .await
        .expect("import");

    let ledger = fluree.ledger(ledger_id).await.expect("load after import");
    fluree
        .insert(ledger, &insert(300..400))
        .await
        .expect("insert");
    support::build_and_publish_index(&fluree, ledger_id).await;
    let incremental = val_ndv(&fluree, ledger_id).await;
    fluree
        .reindex(ledger_id, fluree_db_api::ReindexOptions::default())
        .await
        .expect("reindex");
    let rebuilt = val_ndv(&fluree, ledger_id).await;
    assert_eq!(incremental.0, 400);
    assert_eq!(
        incremental, rebuilt,
        "incremental after import vs a rebuild"
    );
    drop(fluree);

    let restarted = FlureeBuilder::file(path).build().expect("restart");
    let ledger = restarted
        .ledger(ledger_id)
        .await
        .expect("load after restart");
    restarted
        .insert(ledger, &insert(400..450))
        .await
        .expect("insert");
    support::build_and_publish_index(&restarted, ledger_id).await;
    let incremental = val_ndv(&restarted, ledger_id).await;
    restarted
        .reindex(ledger_id, fluree_db_api::ReindexOptions::default())
        .await
        .expect("reindex");
    assert_eq!(incremental.0, 450);
    assert_eq!(
        incremental,
        val_ndv(&restarted, ledger_id).await,
        "after a restart"
    );
}

/// Bulk import writes no statistics store, so the first incremental index
/// cannot merge base property stats from HLL registers. It must fall back to
/// seeding from the base root's persisted per-graph property stats —
/// previously it started from zero and persisted DELTA-ONLY stats (base
/// predicates vanished; net-zero churn kept count 0), which silently broke
/// stats-driven folds and planner selectivities on every imported ledger
/// after its first post-import write.
#[tokio::test]
async fn incremental_index_over_import_preserves_property_stats() {
    let db_dir = tempfile::tempdir().expect("db tmpdir");
    let data_dir = tempfile::tempdir().expect("data tmpdir");

    let ttl = r#"
@prefix ex: <http://example.org/ns/> .
@prefix schema: <http://schema.org/> .

ex:alice a ex:User ;
    schema:name "Alice" ;
    schema:age 42 .

ex:bob a ex:User ;
    schema:name "Bob" ;
    schema:age 22 .
"#;
    let ttl_path = write_ttl(data_dir.path(), "people.ttl", ttl);

    let fluree = FlureeBuilder::file(db_dir.path().to_string_lossy().to_string())
        .build()
        .expect("build file-backed Fluree");
    let ledger_id = "test/import-incr-stats:main";
    fluree
        .create(ledger_id)
        .import(&ttl_path)
        .threads(2)
        .memory_budget_mb(256)
        .cleanup(false)
        .execute()
        .await
        .expect("import should succeed");

    // Post-import writes: net-zero churn on schema:age (retract+assert) and
    // a brand-new predicate.
    let ledger = fluree.ledger(ledger_id).await.expect("load after import");
    let ctx = json!({"ex": "http://example.org/ns/", "schema": "http://schema.org/"});
    let ledger = fluree
        .update(
            ledger,
            &json!({
                "@context": ctx,
                "delete": [{"@id": "ex:alice", "schema:age": 42}],
                "insert": [{"@id": "ex:alice", "schema:age": 43}]
            }),
        )
        .await
        .expect("churn age")
        .ledger;
    let _ledger = fluree
        .insert(
            ledger,
            &json!({
                "@context": ctx,
                "@id": "ex:cam", "@type": "ex:User", "ex:brandnew": 7
            }),
        )
        .await
        .expect("new predicate")
        .ledger;

    // Incremental index (base exists, small gap).
    support::build_and_publish_index(&fluree, ledger_id).await;
    let db = fluree.db(ledger_id).await.expect("incremental view");

    let stats = db.snapshot.stats.as_ref().expect("index stats");
    let g0 = stats
        .graphs
        .as_ref()
        .expect("per-graph stats")
        .iter()
        .find(|g| g.g_id == 0)
        .expect("default graph stats");
    let prop_sum: u64 = g0.properties.iter().map(|p| p.count).sum();
    assert_eq!(
        prop_sum,
        g0.flakes,
        "per-graph property counts must cover all flakes; entries: {:?}",
        g0.properties
            .iter()
            .map(|p| (p.p_id, p.count))
            .collect::<Vec<_>>()
    );
    assert!(
        g0.properties.iter().all(|p| p.count > 0),
        "net-zero churn must keep the base count: {:?}",
        g0.properties
            .iter()
            .map(|p| (p.p_id, p.count))
            .collect::<Vec<_>>()
    );
    // ndv floors survive even though the base had no HLL registers.
    assert!(
        g0.properties.iter().any(|p| p.ndv_values >= 2),
        "base ndv estimates must not reset: {:?}",
        g0.properties
            .iter()
            .map(|p| (p.p_id, p.ndv_values))
            .collect::<Vec<_>>()
    );
}

// ============================================================================
// Duplicate-statement deduplication (#1651)
// ============================================================================

/// SPARQL `COUNT(*)` over all default-graph triples.
async fn count_all_triples(
    fluree: &fluree_db_api::Fluree,
    ledger: &fluree_db_api::LedgerState,
) -> u64 {
    let qr = support::query_sparql(fluree, ledger, "SELECT (COUNT(*) AS ?c) WHERE { ?s ?p ?o }")
        .await
        .expect("count query");
    let json = qr.to_sparql_json(&ledger.snapshot).expect("format");
    json["results"]["bindings"][0]["c"]["value"]
        .as_str()
        .expect("count value")
        .parse()
        .expect("count number")
}

// The issue #1651 minimal repro: an RDF graph is a set of triples, so a
// 6-line file with every line duplicated holds 3 facts, blank-node lines
// included (labeled blank nodes are document-scoped). All copies land in one
// chunk, so this pins the chunk-sort dedup lane.
#[tokio::test]
async fn import_deduplicates_repeated_statements() {
    let db_dir = tempfile::tempdir().expect("db tmpdir");
    let data_dir = tempfile::tempdir().expect("data tmpdir");

    let nt = r#"<http://ex.org/pub1> <http://ex.org/hasId> _:id1 .
_:id1 <http://ex.org/scheme> <http://ex.org/doi> .
<http://ex.org/pub1> <http://ex.org/hasId> _:id1 .
_:id1 <http://ex.org/scheme> <http://ex.org/doi> .
<http://ex.org/pub2> <http://ex.org/title> "Hello" .
<http://ex.org/pub2> <http://ex.org/title> "Hello" .
"#;
    let path = write_data(data_dir.path(), "dupe.nt", nt);

    let fluree = FlureeBuilder::file(db_dir.path().to_string_lossy().to_string())
        .build()
        .expect("build");

    let result = fluree
        .create("test/import-dedup:main")
        .import(&path)
        .threads(1)
        .memory_budget_mb(256)
        .cleanup(false)
        .execute()
        .await
        .expect("import");

    assert_eq!(result.duplicates_removed, 3, "three duplicated lines");
    // flake_count reports raw commit ops — the commit chain keeps every op.
    assert_eq!(result.flake_count, 6);

    let ledger = fluree.ledger("test/import-dedup:main").await.expect("load");
    assert_eq!(count_all_triples(&fluree, &ledger).await, 3);
}

// Copies of the same statement split across import chunks meet only in the
// k-way SPOT/secondary merges — the chunk-sort dedup cannot see them. Pins
// the merge lane (`next_unique_assert`) plus the stats discount: per-property
// counts must describe the set view, not the op log.
#[tokio::test]
async fn import_deduplicates_repeated_statements_across_chunks() {
    use std::fmt::Write as _;

    let db_dir = tempfile::tempdir().expect("db tmpdir");
    let data_dir = tempfile::tempdir().expect("data tmpdir");

    let mut ttl = String::new();
    ttl.push_str("@prefix ex: <http://example.org/> .\n");
    ttl.push_str("@prefix schema: <http://schema.org/> .\n\n");
    ttl.push_str("_:dupbn schema:name \"bn-dup\" .\n");
    ttl.push_str("ex:dup schema:jobTitle \"iri-dup\" .\n");
    for i in 0..12_000 {
        let _ = writeln!(
            ttl,
            "ex:filler{i} schema:description \"padding that pushes the trailing duplicates into a later import chunk\" ."
        );
    }
    ttl.push_str("_:dupbn schema:name \"bn-dup\" .\n");
    ttl.push_str("ex:dup schema:jobTitle \"iri-dup\" .\n");
    assert!(ttl.len() > 1024 * 1024, "fixture must exceed one chunk");
    let path = write_ttl(data_dir.path(), "big-dupes.ttl", &ttl);

    let fluree = FlureeBuilder::file(db_dir.path().to_string_lossy().to_string())
        .build()
        .expect("build");

    let result = fluree
        .create("test/import-dedup-chunks:main")
        .import(&path)
        .threads(2)
        .chunk_size_mb(1)
        .memory_budget_mb(256)
        .collect_id_stats(true)
        .cleanup(false)
        .execute()
        .await
        .expect("chunked import");
    assert!(
        result.t > 1,
        "test is vacuous unless the file was split: {} chunk(s)",
        result.t
    );
    assert_eq!(
        result.duplicates_removed, 2,
        "one bnode + one IRI duplicate"
    );

    let ledger = fluree
        .ledger("test/import-dedup-chunks:main")
        .await
        .expect("load");

    // One row per fact, duplicate-free.
    assert_eq!(count_all_triples(&fluree, &ledger).await, 12_002);

    // Per-property stats describe the set view: exactly one jobTitle fact,
    // even though the op log holds two (merge-dedup discount applied).
    assert_eq!(
        property_count(&ledger.snapshot, "http://schema.org/jobTitle"),
        Some(1),
        "stats must discount the merge-collapsed duplicate"
    );
    assert_eq!(
        property_count(&ledger.snapshot, "http://schema.org/name"),
        Some(1)
    );
}

// Near misses must all survive: statements differing only in language tag,
// only in datatype, or plain-vs-tagged are distinct RDF facts.
#[tokio::test]
async fn import_preserves_near_miss_statements() {
    let db_dir = tempfile::tempdir().expect("db tmpdir");
    let data_dir = tempfile::tempdir().expect("data tmpdir");

    let ttl = r#"
@prefix ex: <http://example.org/> .
@prefix xsd: <http://www.w3.org/2001/XMLSchema#> .

ex:pub ex:title "Hello"@en .
ex:pub ex:title "Hello"@de .
ex:pub ex:title "Hello" .
ex:n ex:v "5" .
ex:n ex:v 5 .
ex:n ex:v "5"^^xsd:byte .
"#;
    let path = write_ttl(data_dir.path(), "near-miss.ttl", ttl);

    let fluree = FlureeBuilder::file(db_dir.path().to_string_lossy().to_string())
        .build()
        .expect("build");

    let result = fluree
        .create("test/import-near-miss:main")
        .import(&path)
        .threads(1)
        .memory_budget_mb(256)
        .cleanup(false)
        .execute()
        .await
        .expect("import");

    assert_eq!(result.duplicates_removed, 0, "no line is a duplicate fact");

    let ledger = fluree
        .ledger("test/import-near-miss:main")
        .await
        .expect("load");
    assert_eq!(count_all_triples(&fluree, &ledger).await, 6);
}

// Adversarial language-tag introduction order across chunks. Chunk 2 parses
// "de" before "en" while chunk 1 established "en" first; a first-seen global
// lang dictionary makes chunk 2's local→global remap non-monotone, which
// un-sorts its remapped stream within (subject, predicate) — the two @en
// copies then never sit adjacent in the merge and the duplicate survives.
// Lexical assignment on both sides (chunk sort + unified dict) keeps every
// remap monotone; this pins that.
#[tokio::test]
async fn import_deduplicates_lang_tagged_across_chunks_adversarial_order() {
    use std::fmt::Write as _;

    let db_dir = tempfile::tempdir().expect("db tmpdir");
    let data_dir = tempfile::tempdir().expect("data tmpdir");

    let mut ttl = String::new();
    ttl.push_str("@prefix ex: <http://example.org/> .\n");
    ttl.push_str("@prefix schema: <http://schema.org/> .\n\n");
    ttl.push_str("ex:l schema:name \"shared\"@en .\n");
    for i in 0..12_000 {
        let _ = writeln!(
            ttl,
            "ex:filler{i} schema:description \"padding that pushes the trailing statements into a later import chunk\" ."
        );
    }
    // Same subject and predicate: the lang id is the deciding sort component,
    // and "de" enters this chunk's dictionary first.
    ttl.push_str("ex:l schema:name \"anders\"@de .\n");
    ttl.push_str("ex:l schema:name \"shared\"@en .\n");
    assert!(ttl.len() > 1024 * 1024, "fixture must exceed one chunk");
    let path = write_ttl(data_dir.path(), "lang-dupes.ttl", &ttl);

    let fluree = FlureeBuilder::file(db_dir.path().to_string_lossy().to_string())
        .build()
        .expect("build");

    let result = fluree
        .create("test/import-dedup-lang:main")
        .import(&path)
        .threads(2)
        .chunk_size_mb(1)
        .memory_budget_mb(256)
        .cleanup(false)
        .execute()
        .await
        .expect("chunked import");
    assert!(
        result.t > 1,
        "test is vacuous unless the file was split: {} chunk(s)",
        result.t
    );
    assert_eq!(result.duplicates_removed, 1, "the repeated @en statement");

    let ledger = fluree
        .ledger("test/import-dedup-lang:main")
        .await
        .expect("load");

    let qr = support::query_sparql(
        &fluree,
        &ledger,
        "SELECT ?o WHERE { <http://example.org/l> <http://schema.org/name> ?o }",
    )
    .await
    .expect("name query");
    let json = qr.to_sparql_json(&ledger.snapshot).expect("format");
    let bindings = json["results"]["bindings"].as_array().expect("bindings");
    assert_eq!(
        bindings.len(),
        2,
        "one @en fact (deduped) plus the @de fact: {bindings:?}"
    );
}

// ============================================================================
// Reserved system graphs on the bulk-import path (issue #1846)
//
// Bulk import bypasses `stage()`, so #1838's data-write reserved-graph guard
// never sees a `GRAPH <urn:fluree:{ledger}#txn-meta> { … }` block. The flakes
// were encoded into the commit blob under the reserved g_id and then dropped
// by the graph-scoped index builder — which builds g_id 1 only from the
// synthetic commit-metadata chunk and has no pass for g_id 2 at all.
//
// The tests below pin the END-TO-END property rather than the write path. That
// distinction is the whole point: the write path was already *correct* (the
// allocator really did assign g_id 1), so any assertion about what the import
// wrote passes against the bug. What was wrong is that correctly-routed records
// were unreachable.
// ============================================================================

/// What happened to a named graph a TriG file asked to fill.
#[derive(Debug)]
enum NamedGraphImportOutcome {
    /// The import was refused. Carries the error message.
    Refused(String),
    /// The import committed and every triple in the block reads back.
    Readable,
    /// The import committed and the block's triples are NOT readable.
    /// This is the #1846 defect; no test below may observe it.
    PersistedButUnreachable { expected: usize, found: usize },
}

/// Import a one-block TriG file and classify the outcome for that block.
///
/// `probe_alias` is the ledger-scoped graph address to read the block back
/// through (`L#<full-iri>` for user graphs, `L#txn-meta` / `L#config` for the
/// reserved pair). Every triple in the block carries `marker_predicate`, so the
/// readback count is exact and does not collide with the commit metadata that
/// legitimately occupies `#txn-meta`.
async fn import_one_named_graph(
    ledger_id: &str,
    trig: &str,
    probe_alias: &str,
    marker_predicate: &str,
    expected: usize,
) -> NamedGraphImportOutcome {
    let db_dir = tempfile::tempdir().expect("db tmpdir");
    let data_dir = tempfile::tempdir().expect("data tmpdir");

    let path = data_dir.path().join("data.trig");
    std::fs::write(&path, trig).expect("write trig");

    let fluree = FlureeBuilder::file(db_dir.path().to_string_lossy().to_string())
        .build()
        .expect("build file-backed Fluree");

    let imported = fluree
        .create(ledger_id)
        .import(&path)
        .threads(1)
        .memory_budget_mb(256)
        .cleanup(false)
        .execute()
        .await;

    if let Err(e) = imported {
        return NamedGraphImportOutcome::Refused(e.to_string());
    }

    let Ok(ledger) = fluree.ledger(ledger_id).await else {
        return NamedGraphImportOutcome::PersistedButUnreachable { expected, found: 0 };
    };

    // Read the block back through its graph address, counting only the
    // marker-predicate triples the fixture put there.
    let q = json!({
        "from": probe_alias,
        "select": ["?s", "?o"],
        "where": {"@id": "?s", marker_predicate: "?o"}
    });
    let found = match fluree.query_connection(&q).await {
        Ok(qr) => qr
            .to_jsonld(&ledger.snapshot)
            .ok()
            .and_then(|v| v.as_array().map(Vec::len))
            .unwrap_or(0),
        // An address that will not resolve is a form of unreachable.
        Err(_) => 0,
    };

    if found == expected {
        NamedGraphImportOutcome::Readable
    } else {
        NamedGraphImportOutcome::PersistedButUnreachable { expected, found }
    }
}

const MARKER: &str = "http://example.org/probe#marker";

fn marker_block(graph_iri: &str, n: usize) -> String {
    let triples: String = (0..n)
        .map(|i| format!("    <http://example.org/s{i}> <{MARKER}> \"v{i}\" .\n"))
        .collect();
    format!(
        "<http://example.org/seed> <{MARKER}> \"base\" .\n\nGRAPH <{graph_iri}> {{\n{triples}}}\n"
    )
}

/// **The #1846 invariant, stated as a property.**
///
/// For a TriG file naming any graph, exactly one of these must hold after
/// import: the import was *refused*, or every triple in the block is *readable
/// back* from that graph. "Committed, and silently unreachable" is the third
/// state and it is the bug.
///
/// Run across all three graph kinds in one test on purpose. A future half-fix
/// that refuses `#txn-meta` and forgets `#config` — the exact shape the issue
/// itself missed, since it never tested `#config` — fails here.
#[tokio::test]
async fn import_trig_reserved_graph_refused_or_readable_never_persisted_unreachable() {
    let cases: [(&str, &str, &str); 3] = [
        // (label, graph IRI in the file, address to read it back through)
        (
            "user",
            "http://example.org/graphs/audit",
            "#http://example.org/graphs/audit",
        ),
        ("txn-meta", "urn:fluree:{L}#txn-meta", "#txn-meta"),
        ("config", "urn:fluree:{L}#config", "#config"),
    ];

    for (label, graph_tpl, alias_suffix) in cases {
        let ledger_id = format!("test/reserved-prop-{label}:main");
        let graph_iri = graph_tpl.replace("{L}", &ledger_id);
        let probe_alias = format!("{ledger_id}{alias_suffix}");

        let outcome = import_one_named_graph(
            &ledger_id,
            &marker_block(&graph_iri, 3),
            &probe_alias,
            MARKER,
            3,
        )
        .await;

        match outcome {
            // A refusal only satisfies the property if it is a refusal *of
            // this block*. Without this check a blanket parse failure would
            // satisfy every arm vacuously.
            NamedGraphImportOutcome::Refused(msg) => assert!(
                msg.contains(&graph_iri)
                    || msg.contains("reserved system graph")
                    || msg.contains("ledger config graph"),
                "`{label}` was refused, but not for naming <{graph_iri}>: {msg}"
            ),
            NamedGraphImportOutcome::Readable => {}
            NamedGraphImportOutcome::PersistedButUnreachable { expected, found } => {
                panic!(
                    "#1846: `{label}` graph <{graph_iri}> was committed but is not readable \
                     ({found}/{expected} triples visible at `{probe_alias}`). The import must \
                     either refuse the block or make its triples reachable — never persist \
                     them unreachably."
                );
            }
        }
    }
}

/// The user-graph arm of the property, asserted positively and separately:
/// the guard must not catch ordinary named graphs, which is exactly what a
/// faithful `--format trig` export will start emitting in volume (#1847).
#[tokio::test]
async fn import_trig_reserved_graph_guard_still_admits_user_named_graphs() {
    let ledger_id = "test/reserved-user-graph:main";
    let graph_iri = "http://example.org/graphs/audit";
    let probe_alias = format!("{ledger_id}#{graph_iri}");

    let outcome = import_one_named_graph(
        ledger_id,
        &marker_block(graph_iri, 3),
        &probe_alias,
        MARKER,
        3,
    )
    .await;
    assert!(
        matches!(outcome, NamedGraphImportOutcome::Readable),
        "a user named graph must import and read back, got {outcome:?}"
    );

    // …and it must land in the user range, not a reserved slot.
    let db_dir = tempfile::tempdir().expect("db tmpdir");
    let data_dir = tempfile::tempdir().expect("data tmpdir");
    let path = data_dir.path().join("data.trig");
    std::fs::write(&path, marker_block(graph_iri, 3)).expect("write trig");
    let fluree = FlureeBuilder::file(db_dir.path().to_string_lossy().to_string())
        .build()
        .expect("build file-backed Fluree");
    fluree
        .create("test/reserved-user-gid:main")
        .import(&path)
        .threads(1)
        .memory_budget_mb(256)
        .cleanup(false)
        .execute()
        .await
        .expect("user named graph import must succeed");
    let view = fluree
        .db(&format!("test/reserved-user-gid:main#{graph_iri}"))
        .await
        .expect("user graph must be addressable");
    assert!(
        view.graph_id >= fluree_db_core::graph_registry::FIRST_USER_GRAPH_ID,
        "user graph must get a user g_id, got {}",
        view.graph_id
    );
}

/// The issue's own fixture: a `GRAPH <urn:fluree:{ledger}#txn-meta>` block
/// carrying forged commit records. Refused, and no ledger is left behind.
///
/// The forged records matter specifically because `resolve_commit_prefix`
/// scans g_id 1 through the novelty overlay as well as the index — so on a
/// replica that has not indexed yet, a persisted forgery is *live*, not merely
/// invisible.
#[tokio::test]
async fn import_trig_reserved_graph_refuses_txn_meta_block() {
    let ledger_id = "test/reserved-txnmeta:main";
    let trig = format!(
        r#"@prefix f: <https://ns.flur.ee/db#> .

<http://example.org/seed> <http://example.org/v> "base" .

GRAPH <urn:fluree:{ledger_id}#txn-meta> {{
    <fluree:commit:sha256:deadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeef> f:address "bafyforged" .
    <fluree:commit:sha256:deadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeef> f:alias "{ledger_id}" .
    <fluree:commit:sha256:deadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeef> f:time "1700000000" .
}}
"#
    );

    let db_dir = tempfile::tempdir().expect("db tmpdir");
    let data_dir = tempfile::tempdir().expect("data tmpdir");
    let path = data_dir.path().join("forged.trig");
    std::fs::write(&path, &trig).expect("write trig");

    let fluree = FlureeBuilder::file(db_dir.path().to_string_lossy().to_string())
        .build()
        .expect("build file-backed Fluree");

    let err = fluree
        .create(ledger_id)
        .import(&path)
        .threads(1)
        .memory_budget_mb(256)
        .cleanup(false)
        .execute()
        .await
        .expect_err("import into the ledger's txn-meta graph must be refused");

    let msg = err.to_string();
    assert!(
        msg.contains("reserved system graph") && msg.contains("#txn-meta"),
        "expected the same refusal every other write surface emits, got: {msg}"
    );

    // A refused import publishes nothing: the ledger never becomes visible
    // and the name is free again.
    assert!(
        !fluree.ledger_exists(ledger_id).await.unwrap(),
        "a refused import must not leave a ledger behind"
    );
    fluree
        .create_ledger(ledger_id)
        .await
        .expect("a refused import releases the name");
}

/// The variant the issue never tested. `#config` has the identical defect —
/// no index pass builds g_id 2 from data chunks — but a *different* cause, so
/// it gets a different message: config is writable by ordinary transactions,
/// which makes this a capability gap rather than a security refusal.
#[tokio::test]
async fn import_trig_reserved_graph_refuses_config_block_with_distinct_message() {
    let ledger_id = "test/reserved-config:main";
    let trig = format!(
        r#"@prefix f: <https://ns.flur.ee/db#> .
@prefix rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .

<http://example.org/seed> <http://example.org/v> "base" .

GRAPH <urn:fluree:{ledger_id}#config> {{
    <urn:config:forged> rdf:type f:LedgerConfig .
    <urn:config:forged> f:indexing "forged" .
}}
"#
    );

    let db_dir = tempfile::tempdir().expect("db tmpdir");
    let data_dir = tempfile::tempdir().expect("data tmpdir");
    let path = data_dir.path().join("forged.trig");
    std::fs::write(&path, &trig).expect("write trig");

    let fluree = FlureeBuilder::file(db_dir.path().to_string_lossy().to_string())
        .build()
        .expect("build file-backed Fluree");

    let err = fluree
        .create(ledger_id)
        .import(&path)
        .threads(1)
        .memory_budget_mb(256)
        .cleanup(false)
        .execute()
        .await
        .expect_err("import into the ledger's config graph must be refused");

    let msg = err.to_string();
    assert!(
        msg.contains("cannot populate the ledger config graph"),
        "config must get the capability-gap message, not the reserved-graph \
         security refusal, so the two cannot be transposed unnoticed; got: {msg}"
    );
    assert!(
        !msg.contains("reserved system graph"),
        "config must NOT reuse the txn-meta security wording; got: {msg}"
    );
}

/// The `<#txn-meta>` *sentinel* spelling is a different construct and stays
/// supported: `parse_trig_phase1` routes it to the commit envelope's
/// `txn_meta` field, so it never reaches the named-graph loop the guard sits
/// in. Without this test the guard could be "tightened" to match the fragment
/// and would silently break legitimate commit metadata on import.
#[tokio::test]
async fn import_trig_reserved_graph_sentinel_txn_meta_still_accepted() {
    let ledger_id = "test/reserved-sentinel:main";
    let trig = r#"@prefix f: <https://ns.flur.ee/db#> .

<http://example.org/seed> <http://example.org/v> "base" .

GRAPH <#txn-meta> {
    <fluree:commit:this> f:author "alice" .
}
"#;

    let db_dir = tempfile::tempdir().expect("db tmpdir");
    let data_dir = tempfile::tempdir().expect("data tmpdir");
    let path = data_dir.path().join("meta.trig");
    std::fs::write(&path, trig).expect("write trig");

    let fluree = FlureeBuilder::file(db_dir.path().to_string_lossy().to_string())
        .build()
        .expect("build file-backed Fluree");

    fluree
        .create(ledger_id)
        .import(&path)
        .threads(1)
        .memory_budget_mb(256)
        .cleanup(false)
        .execute()
        .await
        .expect("the `<#txn-meta>` sidecar spelling must remain accepted");
}

/// The sidecar is held to a transaction's predicate rule: a Fluree provenance
/// predicate such as `f:identity` is refused rather than imported as the
/// commit's provenance.
#[tokio::test]
async fn import_trig_txn_meta_refuses_fluree_provenance_predicates() {
    let ledger_id = "test/txn-meta-provenance:main";
    let trig = r#"@prefix f: <https://ns.flur.ee/db#> .

<http://example.org/seed> <http://example.org/v> "base" .

GRAPH <#txn-meta> {
    <fluree:commit:this> f:identity "did:example:forged" .
}
"#;

    let db_dir = tempfile::tempdir().expect("db tmpdir");
    let data_dir = tempfile::tempdir().expect("data tmpdir");
    let path = data_dir.path().join("meta.trig");
    std::fs::write(&path, trig).expect("write trig");

    let fluree = FlureeBuilder::file(db_dir.path().to_string_lossy().to_string())
        .build()
        .expect("build file-backed Fluree");

    let err = fluree
        .create(ledger_id)
        .import(&path)
        .threads(1)
        .memory_budget_mb(256)
        .cleanup(false)
        .execute()
        .await
        .expect_err("f:identity in the sidecar must be refused");
    assert!(
        err.to_string()
            .contains("only f:message and f:author are user-settable"),
        "{err}"
    );
}

/// The forgery channel, tested in the only state where it is live.
///
/// On an INDEXED ledger the forged records are invisible — the graph-scoped
/// index builder filters them out — so an indexed-only test reports "not
/// readable" and passes against the bug. On an UNINDEXED one they are live:
/// `load_novelty` routes every blob flake by its graph Sid, the registry maps
/// the reserved IRI to g_id 1, and the records land exactly where
/// `resolve_commit_prefix` scans. That is the state `clone` / `pull
/// --no-indexes` and the automatic large-transfer index skip leave a consumer
/// in.
///
/// So this test deletes the index ref and reloads before asserting. The
/// assertion is about *reachability*, not about the refusal, which is what
/// makes it fail if the guard is removed: without the guard the import
/// commits, and the reload surfaces the forged record.
#[tokio::test]
async fn import_trig_reserved_graph_forged_txn_meta_absent_on_unindexed_reload() {
    const FORGED: &str =
        "fluree:commit:sha256:deadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeef";
    let ledger_id = "test/unindexed-forgery:main";

    let db_dir = tempfile::tempdir().expect("db tmpdir");
    let data_dir = tempfile::tempdir().expect("data tmpdir");
    let trig = format!(
        r#"@prefix f: <https://ns.flur.ee/db#> .

<http://example.org/seed> <http://example.org/v> "base" .

GRAPH <urn:fluree:{ledger_id}#txn-meta> {{
    <{FORGED}> f:address "bafyforged" .
    <{FORGED}> f:alias "{ledger_id}" .
    <{FORGED}> f:time "1700000000" .
}}
"#
    );
    let path = data_dir.path().join("forged.trig");
    std::fs::write(&path, &trig).expect("write trig");

    let root = db_dir.path().to_string_lossy().to_string();
    {
        let fluree = FlureeBuilder::file(root.clone())
            .build()
            .expect("build file-backed Fluree");
        // The import may be refused (fixed) or succeed (bug present). Either
        // way the reachability assertion below is the one that decides.
        let _ = fluree
            .create(ledger_id)
            .import(&path)
            .threads(1)
            .memory_budget_mb(256)
            .cleanup(false)
            .execute()
            .await;
    }

    // Drop the index ref, reproducing a commits-only replica.
    let index_ref = db_dir
        .path()
        .join("ns@v3")
        .join("test/unindexed-forgery")
        .join("main.index.json");
    if index_ref.exists() {
        std::fs::remove_file(&index_ref).expect("remove index ref");
    }

    // Fresh handle so nothing is served from the first instance's caches.
    let fluree = FlureeBuilder::file(root)
        .build()
        .expect("rebuild file-backed Fluree");
    let Ok(ledger) = fluree.ledger(ledger_id).await else {
        return; // No ledger at all is trivially free of forged provenance.
    };

    let q = json!({
        "from": format!("{ledger_id}#txn-meta"),
        "select": ["?p", "?o"],
        "where": {"@id": FORGED, "?p": "?o"}
    });
    let rows = match fluree.query_connection(&q).await {
        Ok(qr) => qr
            .to_jsonld(&ledger.snapshot)
            .ok()
            .and_then(|v| v.as_array().map(Vec::len))
            .unwrap_or(0),
        Err(_) => 0,
    };
    assert_eq!(
        rows, 0,
        "#1846: forged commit provenance is live in the txn-meta graph of an \
         unindexed ledger — this is the state a `--no-indexes` clone leaves a \
         consumer in, and it is where `resolve_commit_prefix` looks"
    );
}

/// The positive half of the #1846 load-side drop: legitimate commit metadata
/// must still be there afterwards.
///
/// The `<#txn-meta>` sidecar supplies `f:author` through the commit *envelope*,
/// not the flake stream. On an unindexed reload that metadata is regenerated by
/// `generate_commit_flakes` with `g: None` and then stamped into the txn-meta
/// graph — passing through the very same one-pass filter that drops forgeries.
/// If that filter were even slightly too broad, this is what would silently
/// disappear, and an absent-metadata failure is not something a forgery test
/// can catch.
#[tokio::test]
async fn import_trig_reserved_graph_sentinel_txn_meta_survives_unindexed_reload() {
    let ledger_id = "test/sentinel-survives:main";
    let trig = r#"@prefix f: <https://ns.flur.ee/db#> .

<http://example.org/seed> <http://example.org/v> "base" .

GRAPH <#txn-meta> {
    <fluree:commit:this> f:author "alice" .
}
"#;

    let db_dir = tempfile::tempdir().expect("db tmpdir");
    let data_dir = tempfile::tempdir().expect("data tmpdir");
    let path = data_dir.path().join("meta.trig");
    std::fs::write(&path, trig).expect("write trig");
    let root = db_dir.path().to_string_lossy().to_string();

    {
        let fluree = FlureeBuilder::file(root.clone())
            .build()
            .expect("build file-backed Fluree");
        fluree
            .create(ledger_id)
            .import(&path)
            .threads(1)
            .memory_budget_mb(256)
            .cleanup(false)
            .execute()
            .await
            .expect("the `<#txn-meta>` sidecar spelling must remain accepted");
    }

    // Drop the index ref so the read goes through `load_novelty`, which is
    // where the forgery filter runs.
    let index_ref = db_dir
        .path()
        .join("ns@v3")
        .join("test/sentinel-survives")
        .join("main.index.json");
    if index_ref.exists() {
        std::fs::remove_file(&index_ref).expect("remove index ref");
    }

    let fluree = FlureeBuilder::file(root)
        .build()
        .expect("rebuild file-backed Fluree");
    let ledger = fluree.ledger(ledger_id).await.expect("load ledger");
    let rows = fluree
        .query_connection(&json!({
            "from": format!("{ledger_id}#txn-meta"),
            "select": ["?s", "?o"],
            "where": {"@id": "?s", "https://ns.flur.ee/db#author": "?o"}
        }))
        .await
        .expect("txn-meta must be queryable")
        .to_jsonld(&ledger.snapshot)
        .expect("jsonld");

    let authors = extract_nth_column(&rows, 1);
    assert_eq!(
        authors,
        vec!["alice".to_string()],
        "envelope-supplied commit metadata must survive the load-side drop; got {rows}"
    );
}

/// Bulk JSON-LD import writes graph-scoped statements to their graph, as
/// the TriG spelling of the same data does: a node's graph selector and a
/// JSON-LD named graph's content both land in `ex:g`. (They used to be
/// refused, and before that the selector was dropped and the named graph's
/// content lost.) `it_import_jsonld_graph_scope.rs` covers every form.
#[tokio::test]
async fn import_jsonld_graph_scoping_lands_in_its_graph_like_trig() {
    let files = [
        (
            "scoped.jsonld",
            r#"{"@context": {"ex": "http://example.org/ns/"},
                "@graph": [{"@id": "ex:a", "@graph": "ex:g", "ex:p": 1}]}"#,
        ),
        (
            "scoped.jsonld",
            r#"{"@context": {"ex": "http://example.org/ns/"},
                "@id": "ex:g", "@graph": [{"@id": "ex:a", "ex:p": 1}]}"#,
        ),
        (
            "scoped.trig",
            "GRAPH <http://example.org/ns/g> { <http://example.org/ns/a> <http://example.org/ns/p> 1 . }\n",
        ),
    ];
    for (i, (name, body)) in files.into_iter().enumerate() {
        let db_dir = tempfile::tempdir().expect("db tmpdir");
        let data_dir = tempfile::tempdir().expect("data tmpdir");
        let file_path = data_dir.path().join(name);
        std::fs::write(&file_path, body).unwrap();
        let fluree = FlureeBuilder::file(db_dir.path().to_string_lossy().to_string())
            .build()
            .expect("build file-backed Fluree");
        let ledger_id = format!("test/import-scoped-{i}:main");
        fluree
            .create(&ledger_id)
            .import(&file_path)
            .cleanup(false)
            .execute()
            .await
            .unwrap_or_else(|e| panic!("{name} #{i} imports: {e}"));
        let ledger = fluree.ledger(&ledger_id).await.expect("load");
        let rows = support::query_sparql_formatted(
            &fluree,
            &ledger,
            "SELECT ?o WHERE { GRAPH <http://example.org/ns/g> { ?s <http://example.org/ns/p> ?o } }",
        )
        .await
        .expect("query");
        assert_eq!(
            rows.as_array().map(Vec::len),
            Some(1),
            "{name} #{i}: {rows}"
        );
    }
}

/// A bulk-import TriG block named by the ledger's own address, in any
/// spelling, loads into the default graph, and one named `<ledger>#<g>` into
/// the graph `<g>`: the table every graph position of a ledger shares. The
/// import registers no graph under the address.
#[tokio::test]
async fn import_trig_blocks_named_by_the_ledger_address() {
    let db_dir = tempfile::tempdir().expect("db tmpdir");
    let data_dir = tempfile::tempdir().expect("data tmpdir");
    let trig = "@prefix ex: <http://a.org/> .\n\
                ex:x ex:p \"default\" .\n\
                GRAPH <trigown:main> { ex:y ex:p \"address block\" . }\n\
                GRAPH <urn:fluree:trigown:main> { ex:v ex:p \"urn block\" . }\n\
                GRAPH <trigown:main#http://example.org/g1> { ex:w ex:p \"g1\" . }\n";
    let path = data_dir.path().join("data.trig");
    std::fs::write(&path, trig).expect("write trig");

    let fluree = FlureeBuilder::file(db_dir.path().to_string_lossy().to_string())
        .build()
        .expect("build file-backed Fluree");
    fluree
        .create("trigown:main")
        .import(&path)
        .threads(1)
        .memory_budget_mb(256)
        .cleanup(false)
        .execute()
        .await
        .expect("trig import should succeed");
    let ledger = fluree.ledger("trigown:main").await.expect("load ledger");

    let rows = |sparql: &'static str| {
        let (fluree, ledger) = (&fluree, &ledger);
        async move {
            let result = support::query_sparql(fluree, ledger, sparql)
                .await
                .expect("query");
            let json = result.to_jsonld(&ledger.snapshot).expect("jsonld");
            let cell = |c: &serde_json::Value| {
                c.as_str()
                    .or_else(|| c.get("@id").and_then(|v| v.as_str()))
                    .or_else(|| c.get("@value").and_then(|v| v.as_str()))
                    .map(str::to_string)
                    .unwrap_or_else(|| c.to_string())
            };
            let mut rows: Vec<String> = json
                .as_array()
                .expect("rows")
                .iter()
                .map(|r| {
                    r.as_array()
                        .expect("row")
                        .iter()
                        .map(cell)
                        .collect::<Vec<_>>()
                        .join(" ")
                })
                .collect();
            rows.sort();
            rows
        }
    };
    assert_eq!(
        rows("SELECT ?s ?o WHERE { ?s <http://a.org/p> ?o }").await,
        [
            "http://a.org/v urn block",
            "http://a.org/x default",
            "http://a.org/y address block",
        ],
        "the address blocks are the default graph"
    );
    assert_eq!(
        rows("SELECT ?g ?s ?o WHERE { GRAPH ?g { ?s <http://a.org/p> ?o } }").await,
        ["http://example.org/g1 http://a.org/w g1"],
        "the `<ledger>#<g>` block is the graph <g>"
    );
    let registered: Vec<String> = ledger
        .snapshot
        .graph_registry
        .iter_entries()
        .filter(|(g_id, _)| *g_id >= fluree_db_core::graph_registry::FIRST_USER_GRAPH_ID)
        .map(|(_, iri)| iri.to_string())
        .collect();
    assert_eq!(registered, ["http://example.org/g1"]);
}

/// A bulk import folds an anonymous cell into its list only when it says
/// nothing more, whichever order its triples are written in: one with a
/// triple of its own stays a node, its triples kept.
#[tokio::test]
async fn import_folds_only_a_plain_anonymous_cell() {
    let db_dir = tempfile::tempdir().expect("db tmpdir");
    let data_dir = tempfile::tempdir().expect("data tmpdir");
    let fluree = FlureeBuilder::file(db_dir.path().to_string_lossy().to_string())
        .build()
        .expect("build file-backed Fluree");
    let ttl = write_ttl(
        data_dir.path(),
        "cells.ttl",
        "@prefix ex: <http://example.org/> .\n\
         @prefix rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .\n\
         ex:a ex:p ( [ rdf:first 1 ; rdf:rest rdf:nil ] 3 ) .\n\
         ex:b ex:p ( [ rdf:first 1 ; rdf:rest rdf:nil ; ex:note 0 ] 3 ) .\n\
         ex:c ex:p ( [ ex:note 0 ; rdf:first 1 ; rdf:rest rdf:nil ] 3 ) .\n\
         ex:d ex:p ( [ ex:k 1 ] [ ex:k 2 ] ) .\n",
    );
    let id = "test/import-plain-cells:main";
    fluree
        .create(id)
        .import(&ttl)
        .execute()
        .await
        .expect("import");
    let ledger = fluree.ledger(id).await.expect("load");
    let run = |query: &'static str| {
        let fluree = &fluree;
        let ledger = &ledger;
        async move {
            support::query_sparql(fluree, ledger, query)
                .await
                .expect(query)
                .to_jsonld(&ledger.snapshot)
                .expect("to_jsonld")
        }
    };
    let crawl = json!({"@context": {"ex": "http://example.org/"}, "select": {"ex:a": ["*"]}});
    let out = support::query_jsonld_formatted(&fluree, &ledger, &crawl)
        .await
        .expect("crawl");
    assert_eq!(out[0]["ex:p"], json!({"@list": [{"@list": [1]}, 3]}));
    let kept = run("PREFIX ex: <http://example.org/>
         PREFIX rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#>
         SELECT ?s ?note WHERE { ?s ex:p ?c . ?c rdf:first 1 ; ex:note ?note } ORDER BY ?s")
    .await;
    assert_eq!(kept, json!([["ex:b", 0], ["ex:c", 0]]));
    let nodes = run("PREFIX ex: <http://example.org/>
         SELECT ?k WHERE { ex:d ex:p ?n . ?n ex:k ?k } ORDER BY ?k")
    .await;
    assert_eq!(nodes, json!([[1], [2]]));
}

/// Two lists on one property stay two lists through bulk import — in one
/// chunk, and in two chunks parsed by different workers, which share the
/// owners of the lists stored compactly.
#[tokio::test]
async fn import_keeps_two_lists_on_one_property_apart() {
    use std::fmt::Write as _;
    let db_dir = tempfile::tempdir().expect("db tmpdir");
    let data_dir = tempfile::tempdir().expect("data tmpdir");
    let fluree = FlureeBuilder::file(db_dir.path().to_string_lossy().to_string())
        .build()
        .expect("build file-backed Fluree");

    let small = write_ttl(
        data_dir.path(),
        "small.ttl",
        "@prefix ex: <http://example.org/> .\nex:s ex:p (1 2), (3 4) ; ex:q (1 2), (1 3) .\n",
    );
    fluree
        .create("test/import-lists:main")
        .import(&small)
        .execute()
        .await
        .expect("import");
    let ledger = fluree.ledger("test/import-lists:main").await.expect("load");
    let lists = |p: &'static str| {
        let ledger = &ledger;
        async move {
            support::stored_int_lists(
                ledger,
                "http://example.org/s",
                &format!("http://example.org/{p}"),
            )
            .await
        }
    };
    assert_eq!(lists("p").await, [[1, 2], [3, 4]]);
    assert_eq!(lists("q").await, [[1, 2], [1, 3]]);

    let mut ttl = String::from("@prefix ex: <http://example.org/> .\nex:s ex:p (1 2) .\n");
    for i in 0..12_000 {
        let _ = writeln!(
            ttl,
            "ex:filler{i} ex:description \"padding that puts the two lists in different import chunks\" ."
        );
    }
    ttl.push_str("ex:s ex:p (3 4) .\n");
    let big = write_ttl(data_dir.path(), "big.ttl", &ttl);
    let result = fluree
        .create("test/import-lists-chunks:main")
        .import(&big)
        .threads(2)
        .chunk_size_mb(1)
        .memory_budget_mb(256)
        .execute()
        .await
        .expect("chunked import");
    assert!(
        result.t > 1,
        "test is vacuous unless the file was split: {} chunk(s)",
        result.t
    );
    let ledger = fluree
        .ledger("test/import-lists-chunks:main")
        .await
        .expect("load");
    assert_eq!(
        support::stored_int_lists(&ledger, "http://example.org/s", "http://example.org/p").await,
        [[1, 2], [3, 4]]
    );
}

/// A nested list imports as one compact tree, from Turtle and from JSON-LD,
/// in one chunk and in a file split into several: its values are values of
/// the property, and no `rdf:first` triple is stored.
#[tokio::test]
async fn import_stores_a_nested_list_as_one_list() {
    use std::fmt::Write as _;
    let db_dir = tempfile::tempdir().expect("db tmpdir");
    let data_dir = tempfile::tempdir().expect("data tmpdir");
    let fluree = FlureeBuilder::file(db_dir.path().to_string_lossy().to_string())
        .build()
        .expect("build file-backed Fluree");
    let tree = json!({"@list": [{"@list": [1, 2]}, 3]});
    let check = |id: &'static str| {
        let fluree = &fluree;
        let tree = &tree;
        async move {
            let ledger = fluree.ledger(id).await.expect("load");
            let crawl =
                json!({"@context": {"ex": "http://example.org/"}, "select": {"ex:s": ["*"]}});
            let out = support::query_jsonld_formatted(fluree, &ledger, &crawl)
                .await
                .expect("crawl");
            assert_eq!(&out[0]["ex:p"], tree, "{id}");
            let cells = support::query_sparql(
                fluree,
                &ledger,
                "SELECT ?c WHERE { ?c <http://www.w3.org/1999/02/22-rdf-syntax-ns#first> ?v }",
            )
            .await
            .expect("cells")
            .to_jsonld(&ledger.snapshot)
            .expect("to_jsonld");
            assert_eq!(cells, json!([]), "{id}");
        }
    };

    let ttl = write_ttl(
        data_dir.path(),
        "nested.ttl",
        "@prefix ex: <http://example.org/> .\nex:s ex:p ((1 2) 3) .\n",
    );
    fluree
        .create("test/import-nested-ttl:main")
        .import(&ttl)
        .execute()
        .await
        .expect("import");
    check("test/import-nested-ttl:main").await;

    let jsonld = data_dir.path().join("nested.jsonld");
    std::fs::write(
        &jsonld,
        r#"{"@context": {"ex": "http://example.org/"},
            "@id": "ex:s", "ex:p": {"@list": [{"@list": [1, 2]}, 3]}}"#,
    )
    .unwrap();
    fluree
        .create("test/import-nested-jsonld:main")
        .import(&jsonld)
        .execute()
        .await
        .expect("import");
    check("test/import-nested-jsonld:main").await;

    let mut big = String::from("@prefix ex: <http://example.org/> .\n");
    for i in 0..30_000 {
        let _ = writeln!(
            big,
            "ex:filler{i} ex:description \"padding that splits the file into chunks\" ."
        );
    }
    big.push_str("ex:s ex:p ((1 2) 3) .\n");
    let big = write_ttl(data_dir.path(), "nested-big.ttl", &big);
    let result = fluree
        .create("test/import-nested-chunks:main")
        .import(&big)
        .threads(2)
        .chunk_size_mb(1)
        .memory_budget_mb(256)
        .execute()
        .await
        .expect("chunked import");
    assert!(result.t > 1, "the file was split: {} chunk(s)", result.t);
    check("test/import-nested-chunks:main").await;
}
