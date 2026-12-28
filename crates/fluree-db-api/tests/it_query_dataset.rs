//! Dataset query integration tests
//!
//! Tests for multi-graph query execution using the datasets API.
//! Validates SPARQL dataset semantics:
//! - Default graphs union for non-GRAPH patterns
//! - Named graphs accessible via GRAPH patterns
//! - Variable GRAPH iteration over named graphs
//! - Cross-graph joins

use crate::support;
use crate::support::{
    assert_index_defaults, genesis_ledger, normalize_flat_results, normalize_rows, MemoryFluree,
    MemoryLedger,
};
use fluree_db_api::TimeSpec;
use fluree_db_api::{DataSetDb, DatasetSpec, FlureeBuilder, GraphDb, GraphSource, QueryInput};
use fluree_db_core::load_commit_by_id;
use serde_json::json;
use serde_json::Value as JsonValue;

// =============================================================================
// Helper functions
// =============================================================================

// =============================================================================
// Test data seeding helpers
// =============================================================================

fn ctx_schema() -> serde_json::Value {
    json!({
        "id": "@id",
        "type": "@type",
        "schema": "https://schema.org/"
    })
}

fn ctx_schema_value() -> serde_json::Value {
    json!([
        "https://schema.org",
        {
            "id": "@id",
            "type": "@type",
            "value": "@value",
            "schema": "https://schema.org/"
        }
    ])
}

async fn seed_authors_ledger(fluree: &MemoryFluree, ledger_id: &str) -> MemoryLedger {
    let ledger0 = genesis_ledger(fluree, ledger_id).await;
    let insert = json!({
        "@context": ["https://schema.org", ctx_schema()],
        "@graph": [
            {"@id":"https://www.wikidata.org/wiki/Q42","@type":"Person","name":"Douglas Adams"},
            {"@id":"https://www.wikidata.org/wiki/Q173540","@type":"Person","name":"Margaret Mitchell"}
        ]
    });
    fluree
        .insert(ledger0, &insert)
        .await
        .expect("insert authors")
        .ledger
}

async fn seed_books_ledger(fluree: &MemoryFluree, ledger_id: &str) -> MemoryLedger {
    let ledger0 = genesis_ledger(fluree, ledger_id).await;
    let insert = json!({
        "@context": ["https://schema.org", ctx_schema()],
        "@graph": [
            {"@id":"https://www.wikidata.org/wiki/Q3107329","@type":["Book"],"name":"The Hitchhiker's Guide to the Galaxy","isbn":"0-330-25864-8","author":{"@id":"https://www.wikidata.org/wiki/Q42"}},
            {"@id":"https://www.wikidata.org/wiki/Q2870","@type":["Book"],"name":"Gone with the Wind","isbn":"0-582-41805-4","author":{"@id":"https://www.wikidata.org/wiki/Q173540"}}
        ]
    });
    fluree
        .insert(ledger0, &insert)
        .await
        .expect("insert books")
        .ledger
}

async fn seed_movies_ledger(fluree: &MemoryFluree, ledger_id: &str) -> MemoryLedger {
    let ledger0 = genesis_ledger(fluree, ledger_id).await;
    let insert = json!({
        "@context": ["https://schema.org", ctx_schema()],
        "@graph": [
            {"@id":"https://www.wikidata.org/wiki/Q836821","@type":["Movie"],"name":"The Hitchhiker's Guide to the Galaxy","isBasedOn":{"@id":"https://www.wikidata.org/wiki/Q3107329"}},
            {"@id":"https://www.wikidata.org/wiki/Q2875","@type":["Movie"],"name":"Gone with the Wind","isBasedOn":{"@id":"https://www.wikidata.org/wiki/Q2870"}}
        ]
    });
    fluree
        .insert(ledger0, &insert)
        .await
        .expect("insert movies")
        .ledger
}

/// Seed a "people" ledger with person data
async fn seed_people_ledger(fluree: &MemoryFluree, ledger_id: &str) -> MemoryLedger {
    let ledger0 = genesis_ledger(fluree, ledger_id).await;

    let insert = json!({
        "@context": {
            "ex": "http://example.org/ns/",
            "schema": "http://schema.org/"
        },
        "@graph": [
            {
                "@id": "ex:alice",
                "@type": "ex:Person",
                "schema:name": "Alice",
                "schema:age": 30
            },
            {
                "@id": "ex:bob",
                "@type": "ex:Person",
                "schema:name": "Bob",
                "schema:age": 25
            }
        ]
    });

    fluree
        .insert(ledger0, &insert)
        .await
        .expect("insert should succeed")
        .ledger
}

/// Seed an "organizations" ledger with organization data
async fn seed_orgs_ledger(fluree: &MemoryFluree, ledger_id: &str) -> MemoryLedger {
    let ledger0 = genesis_ledger(fluree, ledger_id).await;

    let insert = json!({
        "@context": {
            "ex": "http://example.org/ns/",
            "schema": "http://schema.org/"
        },
        "@graph": [
            {
                "@id": "ex:acme",
                "@type": "ex:Organization",
                "schema:name": "Acme Corp"
            },
            {
                "@id": "ex:globex",
                "@type": "ex:Organization",
                "schema:name": "Globex Inc"
            }
        ]
    });

    fluree
        .insert(ledger0, &insert)
        .await
        .expect("insert should succeed")
        .ledger
}

/// Seed a second "people" ledger with different person data (for union tests)
async fn seed_people2_ledger(fluree: &MemoryFluree, ledger_id: &str) -> MemoryLedger {
    let ledger0 = genesis_ledger(fluree, ledger_id).await;

    let insert = json!({
        "@context": {
            "ex": "http://example.org/ns/",
            "schema": "http://schema.org/"
        },
        "@graph": [
            {
                "@id": "ex:charlie",
                "@type": "ex:Person",
                "schema:name": "Charlie",
                "schema:age": 35
            },
            {
                "@id": "ex:diana",
                "@type": "ex:Person",
                "schema:name": "Diana",
                "schema:age": 28
            }
        ]
    });

    fluree
        .insert(ledger0, &insert)
        .await
        .expect("insert should succeed")
        .ledger
}

// =============================================================================
// Single-graph tests
// =============================================================================

#[tokio::test]
async fn dataset_single_default_graph_basic_query() {
    assert_index_defaults();
    let fluree = FlureeBuilder::memory().build_memory();

    // Create and seed a single ledger
    let _ledger = seed_people_ledger(&fluree, "people:main").await;

    // Create dataset spec with single default graph
    let spec = DatasetSpec::new().with_default(GraphSource::parse("people:main").unwrap());

    // Load the dataset
    let dataset = fluree
        .build_dataset_view(&spec)
        .await
        .expect("build_dataset_view should succeed");

    assert_eq!(dataset.len(), 1);
    assert_eq!(dataset.default.len(), 1);
    assert_eq!(dataset.named.len(), 0);

    // Query against the dataset
    let query = json!({
        "@context": {
            "ex": "http://example.org/ns/",
            "schema": "http://schema.org/"
        },
        "select": "?name",
        "where": {
            "@id": "?person",
            "@type": "ex:Person",
            "schema:name": "?name"
        }
    });

    let result = fluree
        .query_dataset(&dataset, &query)
        .await
        .expect("query should succeed");

    let primary = dataset.primary().unwrap();
    let jsonld = result
        .to_jsonld(primary.snapshot.as_ref())
        .expect("to_jsonld");

    // Should return both Alice and Bob (single-variable result is flat array)
    assert_eq!(
        normalize_flat_results(&jsonld),
        normalize_flat_results(&json!(["Alice", "Bob"]))
    );
}

// =============================================================================
// Multiple default graphs (union semantics)
// =============================================================================

#[tokio::test]
async fn dataset_multiple_default_graphs_union() {
    assert_index_defaults();
    let fluree = FlureeBuilder::memory().build_memory();

    // Create two ledgers with different people
    let _ledger1 = seed_people_ledger(&fluree, "people1:main").await;
    let _ledger2 = seed_people2_ledger(&fluree, "people2:main").await;

    // Create dataset spec with both as default graphs
    let spec = DatasetSpec::new()
        .with_default(GraphSource::parse("people1:main").unwrap())
        .with_default(GraphSource::parse("people2:main").unwrap());

    let dataset = fluree
        .build_dataset_view(&spec)
        .await
        .expect("build_dataset_view should succeed");

    assert_eq!(dataset.len(), 2);
    assert_eq!(dataset.default.len(), 2);

    // Query all persons - should get union of both ledgers
    let query = json!({
        "@context": {
            "ex": "http://example.org/ns/",
            "schema": "http://schema.org/"
        },
        "select": "?name",
        "where": {
            "@id": "?person",
            "@type": "ex:Person",
            "schema:name": "?name"
        }
    });

    let result = fluree
        .query_dataset(&dataset, &query)
        .await
        .expect("query should succeed");

    let primary = dataset.primary().unwrap();
    let jsonld = result
        .to_jsonld(primary.snapshot.as_ref())
        .expect("to_jsonld");

    // Should return all 4 people from both ledgers (single-variable result is flat array)
    assert_eq!(
        normalize_flat_results(&jsonld),
        normalize_flat_results(&json!(["Alice", "Bob", "Charlie", "Diana"]))
    );
}

// =============================================================================
// Composed datasets across connections
// =============================================================================

#[tokio::test]
async fn dataset_composed_across_connections_selecting_variables() {
    assert_index_defaults();
    let fluree_authors = FlureeBuilder::memory().build_memory();
    let fluree_books = FlureeBuilder::memory().build_memory();
    let fluree_movies = FlureeBuilder::memory().build_memory();

    let authors = seed_authors_ledger(&fluree_authors, "test/authors:main").await;
    let books = seed_books_ledger(&fluree_books, "test/books:main").await;
    let movies = seed_movies_ledger(&fluree_movies, "test/movies:main").await;

    let dataset = DataSetDb::new()
        .with_default(GraphDb::from_ledger_state(&movies))
        .with_default(GraphDb::from_ledger_state(&books))
        .with_default(GraphDb::from_ledger_state(&authors));

    let query = json!({
        "@context": "https://schema.org",
        "select": ["?movieName", "?bookIsbn", "?authorName"],
        "where": {
            "type": "Movie",
            "name": "?movieName",
            "isBasedOn": {
                "isbn": "?bookIsbn",
                "author": { "name": "?authorName" }
            }
        }
    });

    let result = fluree_movies
        .query_dataset(&dataset, &query)
        .await
        .expect("query_dataset");
    let primary = dataset.primary().expect("primary");
    let jsonld = result
        .to_jsonld(primary.snapshot.as_ref())
        .expect("to_jsonld");

    assert_eq!(
        normalize_rows(&jsonld),
        normalize_rows(&json!([
            ["Gone with the Wind", "0-582-41805-4", "Margaret Mitchell"],
            [
                "The Hitchhiker's Guide to the Galaxy",
                "0-330-25864-8",
                "Douglas Adams"
            ]
        ]))
    );
}

#[tokio::test]
async fn dataset_composed_across_connections_selecting_subgraph_depth_3() {
    assert_index_defaults();
    let fluree_authors = FlureeBuilder::memory().build_memory();
    let fluree_books = FlureeBuilder::memory().build_memory();
    let fluree_movies = FlureeBuilder::memory().build_memory();

    let authors = seed_authors_ledger(&fluree_authors, "test/authors:main").await;
    let books = seed_books_ledger(&fluree_books, "test/books:main").await;
    let movies = seed_movies_ledger(&fluree_movies, "test/movies:main").await;

    let dataset = DataSetDb::new()
        .with_default(GraphDb::from_ledger_state(&movies))
        .with_default(GraphDb::from_ledger_state(&books))
        .with_default(GraphDb::from_ledger_state(&authors));

    let query = json!({
        "@context": ctx_schema_value(),
        "select": { "?goneWithTheWind": ["*"] },
        "depth": 3,
        "where": {
            "@id": "?goneWithTheWind",
            "type": "Movie",
            "name": "Gone with the Wind"
        }
    });

    let result = fluree_movies
        .query_dataset(&dataset, &query)
        .await
        .expect("query_dataset");
    let primary = dataset.primary().expect("primary");
    let jsonld = result
        .to_jsonld_async(primary.as_graph_db_ref())
        .await
        .expect("to_jsonld_async");

    assert_eq!(
        normalize_rows(&jsonld),
        normalize_rows(&json!([{
            "@id": "https://www.wikidata.org/wiki/Q2875",
            "@type": "Movie",
            "name": "Gone with the Wind",
            "isBasedOn": {
                "@id": "https://www.wikidata.org/wiki/Q2870",
                "@type": "Book",
                "name": "Gone with the Wind",
                "isbn": "0-582-41805-4",
                "author": {
                    "@id": "https://www.wikidata.org/wiki/Q173540",
                    "@type": "Person",
                    "name": "Margaret Mitchell"
                }
            }
        }]))
    );
}

/// Cross-LEDGER variant of the #1469 set-merge pin: two ledgers with
/// byte-identical content unioned as default graphs RDF-merge into one triple
/// set, even though each ledger encodes the same IRIs under its own
/// dictionary (multi-ledger execution decodes bindings, so the dedup key
/// compares by value, not by per-ledger sid).
#[tokio::test]
async fn dataset_multiple_default_graphs_set_merged_across_ledgers() {
    assert_index_defaults();
    let fluree = FlureeBuilder::memory().build_memory();

    // Two ledgers with the SAME data: the set-merge must collapse them.
    let _ledger1 = seed_people_ledger(&fluree, "dup1:main").await;
    let _ledger2 = seed_people_ledger(&fluree, "dup2:main").await;

    // Create dataset with both as default graphs
    let spec = DatasetSpec::new()
        .with_default(GraphSource::parse("dup1:main").unwrap())
        .with_default(GraphSource::parse("dup2:main").unwrap());

    let dataset = fluree
        .build_dataset_view(&spec)
        .await
        .expect("build_dataset_view should succeed");

    // Query all persons
    let query = json!({
        "@context": {
            "ex": "http://example.org/ns/",
            "schema": "http://schema.org/"
        },
        "select": ["?name"],
        "where": {
            "@id": "?person",
            "@type": "ex:Person",
            "schema:name": "?name"
        }
    });

    let result = fluree
        .query_dataset(&dataset, &query)
        .await
        .expect("query should succeed");

    // 2 people, present identically in both ledgers: the RDF merge (§13.2)
    // yields each person's name triple ONCE — 2 rows, not the bag's 4.
    assert_eq!(
        result.row_count(),
        2,
        "identical cross-ledger default graphs must set-merge, not double rows"
    );
}

// =============================================================================
// Named graph tests (GRAPH pattern)
// =============================================================================

#[tokio::test]
async fn dataset_named_graph_basic() {
    assert_index_defaults();
    let fluree = FlureeBuilder::memory().build_memory();

    // Create ledgers
    let _ledger1 = seed_people_ledger(&fluree, "default:main").await;
    let _ledger2 = seed_orgs_ledger(&fluree, "orgs:main").await;

    // Create dataset with one default and one named graph
    let spec = DatasetSpec::new()
        .with_default(GraphSource::parse("default:main").unwrap())
        .with_named(GraphSource::parse("orgs:main").unwrap());

    let dataset = fluree
        .build_dataset_view(&spec)
        .await
        .expect("build_dataset_view should succeed");

    assert_eq!(dataset.default.len(), 1);
    assert_eq!(dataset.named.len(), 1);

    // Query default graph - should only see people
    let query = json!({
        "@context": {
            "ex": "http://example.org/ns/",
            "schema": "http://schema.org/"
        },
        "select": "?name",
        "where": {
            "@id": "?s",
            "@type": "ex:Person",
            "schema:name": "?name"
        }
    });

    let result = fluree
        .query_dataset(&dataset, &query)
        .await
        .expect("query should succeed");

    let primary = dataset.primary().unwrap();
    let jsonld = result
        .to_jsonld(primary.snapshot.as_ref())
        .expect("to_jsonld");

    // Default graph should only have people, not organizations
    assert_eq!(
        normalize_flat_results(&jsonld),
        normalize_flat_results(&json!(["Alice", "Bob"]))
    );
}

// =============================================================================
// JSON-LD "from" parsing tests
// =============================================================================

#[tokio::test]
async fn dataset_from_json_single_string() {
    assert_index_defaults();
    let fluree = FlureeBuilder::memory().build_memory();
    let _ledger = seed_people_ledger(&fluree, "test:main").await;

    // Parse from JSON query with "from" as single string
    let query = json!({
        "@context": {
            "ex": "http://example.org/ns/",
            "schema": "http://schema.org/"
        },
        "from": "test:main",
        "select": "?name",
        "where": {
            "@id": "?person",
            "@type": "ex:Person",
            "schema:name": "?name"
        }
    });

    let spec = DatasetSpec::from_json(&query).expect("parse should succeed");
    assert_eq!(spec.num_graphs(), 1);
    assert_eq!(spec.default_graphs.len(), 1);
    assert_eq!(
        spec.default_graphs[0]
            .address()
            .expect("an address")
            .id()
            .as_str(),
        "test:main"
    );

    let dataset = fluree
        .build_dataset_view(&spec)
        .await
        .expect("build should succeed");
    let result = fluree
        .query_dataset(&dataset, &query)
        .await
        .expect("query should succeed");

    let primary = dataset.primary().unwrap();
    let jsonld = result
        .to_jsonld(primary.snapshot.as_ref())
        .expect("to_jsonld");
    assert_eq!(
        normalize_flat_results(&jsonld),
        normalize_flat_results(&json!(["Alice", "Bob"]))
    );
}

#[tokio::test]
async fn dataset_from_json_array() {
    assert_index_defaults();
    let fluree = FlureeBuilder::memory().build_memory();

    let _ledger1 = seed_people_ledger(&fluree, "p1:main").await;
    let _ledger2 = seed_people2_ledger(&fluree, "p2:main").await;

    // Parse from JSON query with "from" as array
    let query = json!({
        "@context": {
            "ex": "http://example.org/ns/",
            "schema": "http://schema.org/"
        },
        "from": ["p1:main", "p2:main"],
        "select": "?name",
        "where": {
            "@id": "?person",
            "@type": "ex:Person",
            "schema:name": "?name"
        }
    });

    let spec = DatasetSpec::from_json(&query).expect("parse should succeed");
    assert_eq!(spec.num_graphs(), 2);

    let dataset = fluree
        .build_dataset_view(&spec)
        .await
        .expect("build should succeed");
    let result = fluree
        .query_dataset(&dataset, &query)
        .await
        .expect("query should succeed");

    let primary = dataset.primary().unwrap();
    let jsonld = result
        .to_jsonld(primary.snapshot.as_ref())
        .expect("to_jsonld");

    // Should get all 4 people from union
    assert_eq!(
        normalize_flat_results(&jsonld),
        normalize_flat_results(&json!(["Alice", "Bob", "Charlie", "Diana"]))
    );
}

#[tokio::test]
async fn dataset_from_json_named() {
    assert_index_defaults();
    let fluree = FlureeBuilder::memory().build_memory();

    let _ledger1 = seed_people_ledger(&fluree, "default:main").await;
    let _ledger2 = seed_orgs_ledger(&fluree, "graph1:main").await;

    // Parse from JSON query with "fromNamed" (string array shorthand)
    let query = json!({
        "@context": {
            "ex": "http://example.org/ns/",
            "schema": "http://schema.org/"
        },
        "from": "default:main",
        "fromNamed": ["graph1:main"],
        "select": "?name",
        "where": {
            "@id": "?s",
            "@type": "ex:Person",
            "schema:name": "?name"
        }
    });

    let spec = DatasetSpec::from_json(&query).expect("parse should succeed");
    assert_eq!(spec.default_graphs.len(), 1);
    assert_eq!(spec.named_graphs.len(), 1);
    assert_eq!(
        spec.named_graphs[0]
            .address()
            .expect("an address")
            .id()
            .as_str(),
        "graph1:main"
    );

    let dataset = fluree
        .build_dataset_view(&spec)
        .await
        .expect("build should succeed");
    let result = fluree
        .query_dataset(&dataset, &query)
        .await
        .expect("query should succeed");

    let primary = dataset.primary().unwrap();
    let jsonld = result
        .to_jsonld(primary.snapshot.as_ref())
        .expect("to_jsonld");

    // Query against default graph - should only see people
    assert_eq!(
        normalize_flat_results(&jsonld),
        normalize_flat_results(&json!(["Alice", "Bob"]))
    );
}

// =============================================================================
// Empty/edge case tests
// =============================================================================

#[tokio::test]
async fn dataset_empty_spec_fails() {
    assert_index_defaults();
    let fluree = FlureeBuilder::memory().build_memory();

    // Empty dataset spec - no graphs
    let spec = DatasetSpec::new();
    assert!(spec.is_empty());

    let dataset = fluree
        .build_dataset_view(&spec)
        .await
        .expect("build should succeed");
    assert!(dataset.is_empty());

    // Query should fail - no primary ledger
    let query = json!({
        "select": ["?s"],
        "where": {"@id": "?s"}
    });

    let result = fluree.query_dataset(&dataset, &query).await;
    assert!(result.is_err(), "query with empty dataset should fail");
}

#[tokio::test]
async fn dataset_ledger_not_found_fails() {
    assert_index_defaults();
    let fluree = FlureeBuilder::memory().build_memory();

    // Try to load a non-existent ledger
    let spec = DatasetSpec::new().with_default(GraphSource::parse("nonexistent:main").unwrap());

    let result = fluree.build_dataset_view(&spec).await;
    assert!(result.is_err(), "loading nonexistent ledger should fail");
}

// =============================================================================
// Cross-graph join tests
// =============================================================================

#[tokio::test]
async fn dataset_cross_graph_join_in_union() {
    assert_index_defaults();
    let fluree = FlureeBuilder::memory().build_memory();

    // Create a people ledger with employment info
    let ledger0 = genesis_ledger(&fluree, "employed:main").await;
    let insert = json!({
        "@context": {
            "ex": "http://example.org/ns/",
            "schema": "http://schema.org/"
        },
        "@graph": [
            {
                "@id": "ex:alice",
                "@type": "ex:Person",
                "schema:name": "Alice",
                "ex:worksAt": {"@id": "ex:acme"}
            }
        ]
    });
    let _ledger1 = fluree.insert(ledger0, &insert).await.unwrap().ledger;

    // Create an orgs ledger
    let _ledger2 = seed_orgs_ledger(&fluree, "companies:main").await;

    // Create dataset with both as default graphs (union)
    let spec = DatasetSpec::new()
        .with_default(GraphSource::parse("employed:main").unwrap())
        .with_default(GraphSource::parse("companies:main").unwrap());

    let dataset = fluree
        .build_dataset_view(&spec)
        .await
        .expect("build should succeed");

    // Query that joins across the union
    let query = json!({
        "@context": {
            "ex": "http://example.org/ns/",
            "schema": "http://schema.org/"
        },
        "select": ["?personName", "?orgName"],
        "where": [
            {"@id": "?person", "schema:name": "?personName", "ex:worksAt": "?org"},
            {"@id": "?org", "schema:name": "?orgName"}
        ]
    });

    let result = fluree
        .query_dataset(&dataset, &query)
        .await
        .expect("query should succeed");

    let primary = dataset.primary().unwrap();
    let jsonld = result
        .to_jsonld(primary.snapshot.as_ref())
        .expect("to_jsonld");

    // Should find Alice works at Acme (join across union)
    assert_eq!(
        normalize_rows(&jsonld),
        normalize_rows(&json!([["Alice", "Acme Corp"]]))
    );
}

// =============================================================================
// GRAPH pattern tests (SPARQL)
// =============================================================================

#[tokio::test]
async fn sparql_graph_pattern_concrete_iri() {
    assert_index_defaults();
    let fluree = FlureeBuilder::memory().build_memory();

    // Create a default ledger (empty for this test)
    let ledger0 = genesis_ledger(&fluree, "default:main").await;
    let insert_default = json!({
        "@context": {
            "ex": "http://example.org/ns/",
            "schema": "http://schema.org/"
        },
        "@graph": [
            {
                "@id": "ex:defaultEntity",
                "schema:name": "Default Entity"
            }
        ]
    });
    let _default_ledger = fluree
        .insert(ledger0, &insert_default)
        .await
        .unwrap()
        .ledger;

    // Create a named graph with people data
    let _people_ledger = seed_people_ledger(&fluree, "people:main").await;

    // Create dataset with default and named graphs
    let spec = DatasetSpec::new()
        .with_default(GraphSource::parse("default:main").unwrap())
        .with_named(GraphSource::parse("people:main").unwrap());

    let dataset = fluree
        .build_dataset_view(&spec)
        .await
        .expect("build should succeed");

    // Query using GRAPH pattern with concrete IRI to access named graph
    let sparql = r"
        PREFIX schema: <http://schema.org/>
        SELECT ?name
        WHERE {
            GRAPH <people:main> {
                ?person schema:name ?name
            }
        }
    ";

    let result = fluree
        .query_dataset(&dataset, sparql)
        .await
        .expect("query should succeed");

    let primary = dataset.primary().unwrap();
    let jsonld = result
        .to_jsonld(primary.snapshot.as_ref())
        .expect("to_jsonld");

    // Should return names from the named graph (people:main)
    assert_eq!(
        normalize_rows(&jsonld),
        normalize_rows(&json!([["Alice"], ["Bob"]]))
    );
}

#[tokio::test]
async fn sparql_graph_pattern_variable_iteration() {
    assert_index_defaults();
    let fluree = FlureeBuilder::memory().build_memory();

    // Create two named graphs with different data
    let _people_ledger = seed_people_ledger(&fluree, "people:main").await;
    let _orgs_ledger = seed_orgs_ledger(&fluree, "orgs:main").await;

    // Create dataset with named graphs only (no default)
    let spec = DatasetSpec::new()
        .with_named(GraphSource::parse("people:main").unwrap())
        .with_named(GraphSource::parse("orgs:main").unwrap());

    let dataset = fluree
        .build_dataset_view(&spec)
        .await
        .expect("build should succeed");

    // Query using GRAPH ?g to iterate over all named graphs
    let sparql = r"
        PREFIX schema: <http://schema.org/>
        SELECT ?g ?name
        WHERE {
            GRAPH ?g {
                ?entity schema:name ?name
            }
        }
    ";

    let result = fluree
        .query_dataset(&dataset, sparql)
        .await
        .expect("query should succeed");

    let primary = dataset.primary().unwrap();
    let jsonld = result
        .to_jsonld(primary.snapshot.as_ref())
        .expect("to_jsonld");

    // Should return (graph, name) pairs from all named graphs
    // People graph: Alice, Bob
    // Orgs graph: Acme Corp, Globex Inc
    assert_eq!(
        normalize_rows(&jsonld),
        normalize_rows(&json!([
            ["orgs:main", "Acme Corp"],
            ["orgs:main", "Globex Inc"],
            ["people:main", "Alice"],
            ["people:main", "Bob"]
        ]))
    );
}

#[tokio::test]
async fn sparql_graph_pattern_nonexistent_graph_returns_empty() {
    assert_index_defaults();
    let fluree = FlureeBuilder::memory().build_memory();

    // Create a named graph
    let _people_ledger = seed_people_ledger(&fluree, "people:main").await;

    // Dataset with only people:main as named
    let spec = DatasetSpec::new().with_named(GraphSource::parse("people:main").unwrap());

    let dataset = fluree
        .build_dataset_view(&spec)
        .await
        .expect("build should succeed");

    // Query a graph that doesn't exist in the dataset
    let sparql = r"
        PREFIX schema: <http://schema.org/>
        SELECT ?name
        WHERE {
            GRAPH <nonexistent:main> {
                ?entity schema:name ?name
            }
        }
    ";

    let result = fluree
        .query_dataset(&dataset, sparql)
        .await
        .expect("query should succeed");

    // Should return empty results (missing graph → empty, not error)
    assert!(
        result.is_empty(),
        "nonexistent graph should return empty results"
    );
}

#[tokio::test]
async fn sparql_graph_pattern_default_vs_named() {
    assert_index_defaults();
    let fluree = FlureeBuilder::memory().build_memory();

    // Create default graph with people
    let _default_ledger = seed_people_ledger(&fluree, "default:main").await;

    // Create named graph with orgs
    let _orgs_ledger = seed_orgs_ledger(&fluree, "orgs:main").await;

    // Dataset: default graph is people, named graph is orgs
    let spec = DatasetSpec::new()
        .with_default(GraphSource::parse("default:main").unwrap())
        .with_named(GraphSource::parse("orgs:main").unwrap());

    let dataset = fluree
        .build_dataset_view(&spec)
        .await
        .expect("build should succeed");

    // Query default graph (no GRAPH pattern) - should get people
    let sparql_default = r"
        PREFIX schema: <http://schema.org/>
        SELECT ?name
        WHERE {
            ?entity schema:name ?name
        }
    ";

    let result_default = fluree
        .query_dataset(&dataset, sparql_default)
        .await
        .expect("query should succeed");

    let primary = dataset.primary().unwrap();
    let jsonld_default = result_default
        .to_jsonld(primary.snapshot.as_ref())
        .expect("to_jsonld");

    // Default graph should only have people
    assert_eq!(
        normalize_rows(&jsonld_default),
        normalize_rows(&json!([["Alice"], ["Bob"]]))
    );

    // Query named graph via GRAPH pattern - should get orgs
    let sparql_named = r"
        PREFIX schema: <http://schema.org/>
        SELECT ?name
        WHERE {
            GRAPH <orgs:main> {
                ?entity schema:name ?name
            }
        }
    ";

    let result_named = fluree
        .query_dataset(&dataset, sparql_named)
        .await
        .expect("query should succeed");

    let jsonld_named = result_named
        .to_jsonld(primary.snapshot.as_ref())
        .expect("to_jsonld");

    // Named graph should only have orgs
    assert_eq!(
        normalize_rows(&jsonld_named),
        normalize_rows(&json!([["Acme Corp"], ["Globex Inc"]]))
    );
}

// =============================================================================
// JSON-LD GRAPH Pattern Tests
// =============================================================================

/// Test JSON-LD ["graph", ...] syntax parsing
#[tokio::test]
async fn fql_graph_pattern_basic() {
    let fluree = FlureeBuilder::memory().build_memory();

    // Create ledgers
    let ledger0 = genesis_ledger(&fluree, "default:main").await;
    let insert_default = json!({
        "@context": {"ex": "http://example.org/ns/", "schema": "http://schema.org/"},
        "@graph": [{"@id": "ex:defaultEntity", "schema:name": "Default Entity"}]
    });
    let _default = fluree
        .insert(ledger0, &insert_default)
        .await
        .unwrap()
        .ledger;
    let _people = seed_people_ledger(&fluree, "people:main").await;

    // Create dataset
    let spec = DatasetSpec::new()
        .with_default(GraphSource::parse("default:main").unwrap())
        .with_named(GraphSource::parse("people:main").unwrap());
    let dataset = fluree.build_dataset_view(&spec).await.unwrap();

    // Query using JSON-LD ["graph", "name", {...}] syntax
    let query = json!({
        "@context": {"schema": "http://schema.org/"},
        "select": "?name",
        "where": [
            ["graph", "people:main", {"@id": "?person", "schema:name": "?name"}]
        ]
    });

    let result = fluree
        .query_dataset(&dataset, &query)
        .await
        .expect("query should succeed");

    let primary = dataset.primary().unwrap();
    let jsonld = result
        .to_jsonld(primary.snapshot.as_ref())
        .expect("to_jsonld");

    // Should return names from the named graph (people:main)
    assert_eq!(
        normalize_flat_results(&jsonld),
        normalize_flat_results(&json!(["Alice", "Bob"]))
    );
}

/// Test JSON-LD ["graph", <alias>, ...] syntax - graph pattern using dataset-local alias
///
/// When `fromNamed` specifies an alias (the object key), the GRAPH pattern
/// should be able to reference by that alias, not just by the ledger identifier.
#[tokio::test]
async fn fql_graph_pattern_with_alias() {
    let fluree = FlureeBuilder::memory().build_memory();

    // Create ledgers (seed_* functions handle ledger creation + data insertion)
    let _default = seed_orgs_ledger(&fluree, "default:main").await;
    let _people = seed_people_ledger(&fluree, "people:main").await;

    // Create dataset with alias for named graph
    let spec = DatasetSpec::new()
        .with_default(GraphSource::parse("default:main").unwrap())
        .with_named(
            GraphSource::parse("people:main")
                .unwrap()
                .with_alias("folks"),
        );
    let dataset = fluree.build_dataset_view(&spec).await.unwrap();

    // Query using JSON-LD ["graph", <alias>, {...}] syntax with the alias "folks"
    let query = json!({
        "@context": {"schema": "http://schema.org/"},
        "select": "?name",
        "where": [
            ["graph", "folks", {"@id": "?person", "schema:name": "?name"}]
        ]
    });

    let result = fluree
        .query_dataset(&dataset, &query)
        .await
        .expect("query should succeed using alias");

    let primary = dataset.primary().unwrap();
    let jsonld = result
        .to_jsonld(primary.snapshot.as_ref())
        .expect("to_jsonld");

    // Should return names from the named graph referenced by alias
    assert_eq!(
        normalize_flat_results(&jsonld),
        normalize_flat_results(&json!(["Alice", "Bob"]))
    );
}

// =============================================================================
// Time travel tests (dataset per-graph time specs)
// =============================================================================

#[tokio::test]
async fn dataset_time_travel_at_t() {
    assert_index_defaults();
    let fluree = FlureeBuilder::memory().build_memory();

    // Commit 1: Alice
    let ledger0 = genesis_ledger(&fluree, "people:main").await;
    let insert1 = json!({
        "@context": {"ex": "http://example.org/ns/", "schema": "http://schema.org/"},
        "@graph": [{"@id": "ex:alice", "@type": "ex:Person", "schema:name": "Alice"}]
    });
    let ledger1 = fluree.insert(ledger0, &insert1).await.unwrap().ledger;

    // Commit 2: Bob
    let insert2 = json!({
        "@context": {"ex": "http://example.org/ns/", "schema": "http://schema.org/"},
        "@graph": [{"@id": "ex:bob", "@type": "ex:Person", "schema:name": "Bob"}]
    });
    let _ledger2 = fluree.insert(ledger1, &insert2).await.unwrap().ledger;

    // Dataset pinned at t=1 should only see Alice.
    let spec = DatasetSpec::new().with_default(
        GraphSource::parse("people:main")
            .unwrap()
            .with_time(TimeSpec::AtT(1)),
    );
    let dataset = fluree.build_dataset_view(&spec).await.unwrap();

    let query = json!({
        "@context": {"ex": "http://example.org/ns/", "schema": "http://schema.org/"},
        "select": "?name",
        "where": {"@id": "?s", "schema:name": "?name"}
    });

    let result = fluree.query_dataset(&dataset, &query).await.unwrap();
    let primary = dataset.primary().unwrap();
    let jsonld = result.to_jsonld(primary.snapshot.as_ref()).unwrap();

    assert_eq!(
        normalize_flat_results(&jsonld),
        normalize_flat_results(&json!(["Alice"]))
    );
}

#[tokio::test]
async fn dataset_time_travel_at_time_iso() {
    assert_index_defaults();
    let fluree = FlureeBuilder::memory().build_memory();

    // Commit 1: Alice (capture its timestamp)
    let ledger0 = genesis_ledger(&fluree, "people:main").await;
    let insert1 = json!({
        "@context": {"ex": "http://example.org/ns/", "schema": "http://schema.org/"},
        "@graph": [{"@id": "ex:alice", "@type": "ex:Person", "schema:name": "Alice"}]
    });
    let tx1 = fluree.insert(ledger0, &insert1).await.unwrap();
    let content_store =
        fluree.content_store(&fluree.storage_namespace("people:main").await.unwrap());
    let commit1 = load_commit_by_id(&content_store, &tx1.receipt.commit_id)
        .await
        .unwrap();
    let time1 = commit1.time.expect("commit should have ISO timestamp");

    // Small delay to ensure second commit gets a different timestamp
    // (timestamps are millisecond-resolution, and fast test runs can
    // result in both commits having the same timestamp)
    tokio::time::sleep(std::time::Duration::from_millis(2)).await;

    // Commit 2: Bob
    let insert2 = json!({
        "@context": {"ex": "http://example.org/ns/", "schema": "http://schema.org/"},
        "@graph": [{"@id": "ex:bob", "@type": "ex:Person", "schema:name": "Bob"}]
    });
    let _tx2 = fluree.insert(tx1.ledger, &insert2).await.unwrap();

    // Dataset pinned at commit1 timestamp should only see Alice (t=1).
    let spec = DatasetSpec::new().with_default(
        GraphSource::parse("people:main")
            .unwrap()
            .with_time(TimeSpec::AtTime(time1)),
    );
    let dataset = fluree.build_dataset_view(&spec).await.unwrap();

    let query = json!({
        "@context": {"ex": "http://example.org/ns/", "schema": "http://schema.org/"},
        "select": "?name",
        "where": {"@id": "?s", "schema:name": "?name"}
    });

    let result = fluree.query_dataset(&dataset, &query).await.unwrap();
    let primary = dataset.primary().unwrap();
    let jsonld = result.to_jsonld(primary.snapshot.as_ref()).unwrap();

    assert_eq!(
        normalize_flat_results(&jsonld),
        normalize_flat_results(&json!(["Alice"]))
    );
}

#[tokio::test]
async fn dataset_time_travel_future_t_errors() {
    assert_index_defaults();
    let fluree = FlureeBuilder::memory().build_memory();

    // Single commit so head t=1
    let ledger0 = genesis_ledger(&fluree, "people:main").await;
    let insert1 = json!({
        "@context": {"ex": "http://example.org/ns/", "schema": "http://schema.org/"},
        "@graph": [{"@id": "ex:alice", "@type": "ex:Person", "schema:name": "Alice"}]
    });
    let _ledger1 = fluree.insert(ledger0, &insert1).await.unwrap().ledger;

    // Requesting future t should error.
    let spec = DatasetSpec::new().with_default(
        GraphSource::parse("people:main")
            .unwrap()
            .with_time(TimeSpec::AtT(999)),
    );
    let result = fluree.build_dataset_view(&spec).await;
    assert!(result.is_err(), "future t should error");
}

#[tokio::test]
async fn dataset_time_travel_mixed_graphs() {
    assert_index_defaults();
    let fluree = FlureeBuilder::memory().build_memory();

    // People ledger: t=1 Alice, t=2 Bob
    let ledger0 = genesis_ledger(&fluree, "people:main").await;
    let insert1 = json!({
        "@context": {"ex": "http://example.org/ns/", "schema": "http://schema.org/"},
        "@graph": [{"@id": "ex:alice", "@type": "ex:Person", "schema:name": "Alice"}]
    });
    let ledger1 = fluree.insert(ledger0, &insert1).await.unwrap().ledger;
    let insert2 = json!({
        "@context": {"ex": "http://example.org/ns/", "schema": "http://schema.org/"},
        "@graph": [{"@id": "ex:bob", "@type": "ex:Person", "schema:name": "Bob"}]
    });
    let _ledger2 = fluree.insert(ledger1, &insert2).await.unwrap().ledger;

    // Orgs ledger: single commit Acme
    let orgs_ledger0 = genesis_ledger(&fluree, "orgs:main").await;
    let orgs_insert = json!({
        "@context": {"ex": "http://example.org/ns/", "schema": "http://schema.org/"},
        "@graph": [{"@id": "ex:acme", "@type": "ex:Organization", "schema:name": "Acme Corp"}]
    });
    let _orgs_ledger1 = fluree
        .insert(orgs_ledger0, &orgs_insert)
        .await
        .unwrap()
        .ledger;

    // Dataset: people at t=1, orgs at head.
    let spec = DatasetSpec::new()
        .with_default(
            GraphSource::parse("people:main")
                .unwrap()
                .with_time(TimeSpec::AtT(1)),
        )
        .with_default(GraphSource::parse("orgs:main").unwrap());
    let dataset = fluree.build_dataset_view(&spec).await.unwrap();

    let query = json!({
        "@context": {"ex": "http://example.org/ns/", "schema": "http://schema.org/"},
        "select": "?name",
        "where": {"@id": "?s", "schema:name": "?name"}
    });

    let result = fluree.query_dataset(&dataset, &query).await.unwrap();
    let primary = dataset.primary().unwrap();
    let jsonld = result.to_jsonld(primary.snapshot.as_ref()).unwrap();

    // Should include Alice (people@t=1) and Acme Corp (orgs@head), but not Bob (people@t=2).
    assert_eq!(
        normalize_flat_results(&jsonld),
        normalize_flat_results(&json!(["Acme Corp", "Alice"]))
    );
}

#[tokio::test]
async fn dataset_time_travel_alias_syntax_at_t() {
    assert_index_defaults();
    let fluree = FlureeBuilder::memory().build_memory();

    // Commit 1: Alice
    let ledger0 = genesis_ledger(&fluree, "people:main").await;
    let insert1 = json!({
        "@context": {"ex": "http://example.org/ns/", "schema": "http://schema.org/"},
        "@graph": [{"@id": "ex:alice", "@type": "ex:Person", "schema:name": "Alice"}]
    });
    let ledger1 = fluree.insert(ledger0, &insert1).await.unwrap().ledger;

    // Commit 2: Bob
    let insert2 = json!({
        "@context": {"ex": "http://example.org/ns/", "schema": "http://schema.org/"},
        "@graph": [{"@id": "ex:bob", "@type": "ex:Person", "schema:name": "Bob"}]
    });
    let _ledger2 = fluree.insert(ledger1, &insert2).await.unwrap().ledger;

    // Use @t: alias syntax in "from" string
    let query = json!({
        "@context": {"ex": "http://example.org/ns/", "schema": "http://schema.org/"},
        "from": "people:main@t:1",
        "select": "?name",
        "where": {"@id": "?s", "schema:name": "?name"}
    });

    let spec = DatasetSpec::from_json(&query).unwrap();
    assert_eq!(
        spec.default_graphs[0]
            .address()
            .expect("an address")
            .id()
            .as_str(),
        "people:main"
    );
    assert!(matches!(
        spec.default_graphs[0].time_spec(),
        Some(TimeSpec::AtT(1))
    ));

    let dataset = fluree.build_dataset_view(&spec).await.unwrap();
    let result = fluree.query_dataset(&dataset, &query).await.unwrap();

    let primary = dataset.primary().unwrap();
    let jsonld = result.to_jsonld(primary.snapshot.as_ref()).unwrap();

    // Should only see Alice (t=1), not Bob (t=2)
    assert_eq!(
        normalize_flat_results(&jsonld),
        normalize_flat_results(&json!(["Alice"]))
    );
}

#[tokio::test]
async fn dataset_time_travel_at_commit() {
    assert_index_defaults();
    let fluree = FlureeBuilder::memory().build_memory();

    // Commit 1: Alice (capture its commit ID)
    let ledger0 = genesis_ledger(&fluree, "people:main").await;
    let insert1 = json!({
        "@context": {"ex": "http://example.org/ns/", "schema": "http://schema.org/"},
        "@graph": [{"@id": "ex:alice", "@type": "ex:Person", "schema:name": "Alice"}]
    });
    let tx1 = fluree.insert(ledger0, &insert1).await.unwrap();

    // Extract the hex digest directly from the receipt's ContentId
    let commit_prefix = tx1.receipt.commit_id.address_digest();

    // Commit 2: Bob
    let insert2 = json!({
        "@context": {"ex": "http://example.org/ns/", "schema": "http://schema.org/"},
        "@graph": [{"@id": "ex:bob", "@type": "ex:Person", "schema:name": "Bob"}]
    });
    let _tx2 = fluree.insert(tx1.ledger, &insert2).await.unwrap();

    // Dataset pinned at commit1 should only see Alice (t=1).
    let spec = DatasetSpec::new().with_default(
        GraphSource::parse("people:main")
            .unwrap()
            .with_time(TimeSpec::AtCommit(commit_prefix.clone())),
    );
    let dataset = fluree.build_dataset_view(&spec).await.unwrap();

    let query = json!({
        "@context": {"ex": "http://example.org/ns/", "schema": "http://schema.org/"},
        "select": "?name",
        "where": {"@id": "?s", "schema:name": "?name"}
    });

    let result = fluree.query_dataset(&dataset, &query).await.unwrap();
    let primary = dataset.primary().unwrap();
    let jsonld = result.to_jsonld(primary.snapshot.as_ref()).unwrap();

    assert_eq!(
        normalize_flat_results(&jsonld),
        normalize_flat_results(&json!(["Alice"]))
    );
}

#[tokio::test]
async fn dataset_time_travel_at_commit_short_prefix() {
    assert_index_defaults();
    let fluree = FlureeBuilder::memory().build_memory();

    // Commit 1: Alice (capture its commit ID)
    let ledger0 = genesis_ledger(&fluree, "people:main").await;
    let insert1 = json!({
        "@context": {"ex": "http://example.org/ns/", "schema": "http://schema.org/"},
        "@graph": [{"@id": "ex:alice", "@type": "ex:Person", "schema:name": "Alice"}]
    });
    let tx1 = fluree.insert(ledger0, &insert1).await.unwrap();

    // Extract the hex digest directly from the receipt's ContentId
    let digest_full = tx1.receipt.commit_id.address_digest();
    // Use just the first 10 characters as a prefix
    let commit_prefix = &digest_full[..10.min(digest_full.len())];

    // Commit 2: Bob
    let insert2 = json!({
        "@context": {"ex": "http://example.org/ns/", "schema": "http://schema.org/"},
        "@graph": [{"@id": "ex:bob", "@type": "ex:Person", "schema:name": "Bob"}]
    });
    let _tx2 = fluree.insert(tx1.ledger, &insert2).await.unwrap();

    // Dataset pinned at commit1 prefix should only see Alice (t=1).
    let spec = DatasetSpec::new().with_default(
        GraphSource::parse("people:main")
            .unwrap()
            .with_time(TimeSpec::AtCommit(commit_prefix.to_string())),
    );
    let dataset = fluree.build_dataset_view(&spec).await.unwrap();

    let query = json!({
        "@context": {"ex": "http://example.org/ns/", "schema": "http://schema.org/"},
        "select": "?name",
        "where": {"@id": "?s", "schema:name": "?name"}
    });

    let result = fluree.query_dataset(&dataset, &query).await.unwrap();
    let primary = dataset.primary().unwrap();
    let jsonld = result.to_jsonld(primary.snapshot.as_ref()).unwrap();

    assert_eq!(
        normalize_flat_results(&jsonld),
        normalize_flat_results(&json!(["Alice"]))
    );
}

#[tokio::test]
async fn dataset_time_travel_alias_syntax_commit() {
    assert_index_defaults();
    let fluree = FlureeBuilder::memory().build_memory();

    // Commit 1: Alice (capture its commit ID)
    let ledger0 = genesis_ledger(&fluree, "people:main").await;
    let insert1 = json!({
        "@context": {"ex": "http://example.org/ns/", "schema": "http://schema.org/"},
        "@graph": [{"@id": "ex:alice", "@type": "ex:Person", "schema:name": "Alice"}]
    });
    let tx1 = fluree.insert(ledger0, &insert1).await.unwrap();

    // Extract the hex digest directly from the receipt's ContentId
    let commit_prefix = tx1.receipt.commit_id.address_digest();

    // Commit 2: Bob
    let insert2 = json!({
        "@context": {"ex": "http://example.org/ns/", "schema": "http://schema.org/"},
        "@graph": [{"@id": "ex:bob", "@type": "ex:Person", "schema:name": "Bob"}]
    });
    let _tx2 = fluree.insert(tx1.ledger, &insert2).await.unwrap();

    // Use @commit: alias syntax in "from" string
    let alias_with_commit = format!("people:main@commit:{commit_prefix}");
    let query = json!({
        "@context": {"ex": "http://example.org/ns/", "schema": "http://schema.org/"},
        "from": alias_with_commit,
        "select": "?name",
        "where": {"@id": "?s", "schema:name": "?name"}
    });

    let spec = DatasetSpec::from_json(&query).unwrap();
    assert_eq!(
        spec.default_graphs[0]
            .address()
            .expect("an address")
            .id()
            .as_str(),
        "people:main"
    );
    assert!(matches!(
        spec.default_graphs[0].time_spec(),
        Some(TimeSpec::AtCommit(_))
    ));

    let dataset = fluree.build_dataset_view(&spec).await.unwrap();
    let result = fluree.query_dataset(&dataset, &query).await.unwrap();

    let primary = dataset.primary().unwrap();
    let jsonld = result.to_jsonld(primary.snapshot.as_ref()).unwrap();

    // Should only see Alice (t=1), not Bob (t=2)
    assert_eq!(
        normalize_flat_results(&jsonld),
        normalize_flat_results(&json!(["Alice"]))
    );
}

#[tokio::test]
async fn dataset_time_travel_commit_not_found_errors() {
    assert_index_defaults();
    let fluree = FlureeBuilder::memory().build_memory();

    // Single commit
    let ledger0 = genesis_ledger(&fluree, "people:main").await;
    let insert1 = json!({
        "@context": {"ex": "http://example.org/ns/", "schema": "http://schema.org/"},
        "@graph": [{"@id": "ex:alice", "@type": "ex:Person", "schema:name": "Alice"}]
    });
    let _tx1 = fluree.insert(ledger0, &insert1).await.unwrap();

    // Request a non-existent commit prefix - should error
    let spec = DatasetSpec::new().with_default(
        GraphSource::parse("people:main")
            .unwrap()
            .with_time(TimeSpec::AtCommit("bxxxxxx".to_string())),
    );
    let result = fluree.build_dataset_view(&spec).await;
    assert!(result.is_err(), "non-existent commit should error");
    let err = result.unwrap_err().to_string();
    assert!(
        err.contains("No commit found"),
        "error should mention no commit found: {err}"
    );
}

#[tokio::test]
async fn dataset_time_travel_commit_too_short_errors() {
    assert_index_defaults();
    let fluree = FlureeBuilder::memory().build_memory();

    // Single commit
    let ledger0 = genesis_ledger(&fluree, "people:main").await;
    let insert1 = json!({
        "@context": {"ex": "http://example.org/ns/", "schema": "http://schema.org/"},
        "@graph": [{"@id": "ex:alice", "@type": "ex:Person", "schema:name": "Alice"}]
    });
    let _tx1 = fluree.insert(ledger0, &insert1).await.unwrap();

    // Commit prefix too short (less than 6 chars) - should error
    let spec = DatasetSpec::new().with_default(
        GraphSource::parse("people:main")
            .unwrap()
            .with_time(TimeSpec::AtCommit("babc".to_string())),
    );
    let result = fluree.build_dataset_view(&spec).await;
    assert!(result.is_err(), "commit prefix too short should error");
    let err = result.unwrap_err().to_string();
    assert!(
        err.contains("at least 6 characters"),
        "error should mention minimum chars: {err}"
    );
}

// =============================================================================
// Single-DB Mode GRAPH Pattern Tests
// =============================================================================

/// GRAPH with matching alias returns results (single-db mode, no dataset)
#[tokio::test]
async fn sparql_single_db_graph_matching_alias() {
    assert_index_defaults();
    let fluree = FlureeBuilder::memory().build_memory();

    // Create a ledger with data
    let ledger = seed_people_ledger(&fluree, "people:main").await;

    // Query using GRAPH with the matching alias (no dataset)
    let sparql = r"
        PREFIX schema: <http://schema.org/>
        SELECT ?name
        WHERE {
            GRAPH <people:main> {
                ?person schema:name ?name
            }
        }
    ";

    let result = support::query_sparql(&fluree, &ledger, sparql)
        .await
        .expect("query should succeed");

    let jsonld = result.to_jsonld(&ledger.snapshot).expect("to_jsonld");

    // Should return results because alias matches
    assert_eq!(
        normalize_rows(&jsonld),
        normalize_rows(&json!([["Alice"], ["Bob"]]))
    );
}

/// GRAPH with non-matching alias returns empty (single-db mode, no dataset)
#[tokio::test]
async fn sparql_single_db_graph_non_matching_alias() {
    assert_index_defaults();
    let fluree = FlureeBuilder::memory().build_memory();

    // Create a ledger with data
    let ledger = seed_people_ledger(&fluree, "people:main").await;

    // Query using GRAPH with a different alias
    let sparql = r"
        PREFIX schema: <http://schema.org/>
        SELECT ?name
        WHERE {
            GRAPH <other:ledger> {
                ?person schema:name ?name
            }
        }
    ";

    let result = support::query_sparql(&fluree, &ledger, sparql)
        .await
        .expect("query should succeed");

    let jsonld = result.to_jsonld(&ledger.snapshot).expect("to_jsonld");

    // Should return empty because alias doesn't match
    assert_eq!(jsonld, json!([]));
}

/// Unbound `GRAPH ?g` ranges over NAMED graphs only (W3C semantics, decision
/// D-2 / issue #1442): with no user named graphs registered, the default
/// graph is NOT enumerated under the ledger alias, so the result is empty.
/// (Until #1442 this pinned the #1279 extension that bound ?g to the alias.)
#[tokio::test]
async fn sparql_single_db_graph_variable_unbound() {
    assert_index_defaults();
    let fluree = FlureeBuilder::memory().build_memory();

    // Create a ledger with data (default graph only, no user named graphs)
    let ledger = seed_people_ledger(&fluree, "people:main").await;

    // Query using GRAPH ?g — must NOT bind ?g to the ledger alias
    let sparql = r"
        PREFIX schema: <http://schema.org/>
        SELECT ?g ?name
        WHERE {
            GRAPH ?g {
                ?person schema:name ?name
            }
        }
    ";

    let result = support::query_sparql(&fluree, &ledger, sparql)
        .await
        .expect("query should succeed");

    let jsonld = result.to_jsonld(&ledger.snapshot).expect("to_jsonld");

    // No named graphs registered → GRAPH ?g matches nothing. The default
    // graph stays reachable explicitly: see
    // `sparql_single_db_graph_matching_alias` (GRAPH <people:main>).
    assert_eq!(jsonld, json!([]));
}

/// GRAPH ?g with bound matching value works (single-db mode)
#[tokio::test]
async fn sparql_single_db_graph_variable_bound_matching() {
    assert_index_defaults();
    let fluree = FlureeBuilder::memory().build_memory();

    // Create a ledger with data
    let ledger = seed_people_ledger(&fluree, "people:main").await;

    // Query using VALUES to bind ?g to matching alias, then use GRAPH ?g
    let sparql = r#"
        PREFIX schema: <http://schema.org/>
        SELECT ?g ?name
        WHERE {
            VALUES ?g { "people:main" }
            GRAPH ?g {
                ?person schema:name ?name
            }
        }
    "#;

    let result = support::query_sparql(&fluree, &ledger, sparql)
        .await
        .expect("query should succeed");

    let jsonld = result.to_jsonld(&ledger.snapshot).expect("to_jsonld");

    // Should return results because bound value matches alias
    let normalized = normalize_rows(&jsonld);
    assert_eq!(normalized.len(), 2);
}

/// GRAPH ?g with bound non-matching value returns empty (single-db mode)
#[tokio::test]
async fn sparql_single_db_graph_variable_bound_non_matching() {
    assert_index_defaults();
    let fluree = FlureeBuilder::memory().build_memory();

    // Create a ledger with data
    let ledger = seed_people_ledger(&fluree, "people:main").await;

    // Query using VALUES to bind ?g to non-matching alias, then use GRAPH ?g
    let sparql = r#"
        PREFIX schema: <http://schema.org/>
        SELECT ?g ?name
        WHERE {
            VALUES ?g { "other:ledger" }
            GRAPH ?g {
                ?person schema:name ?name
            }
        }
    "#;

    let result = support::query_sparql(&fluree, &ledger, sparql)
        .await
        .expect("query should succeed");

    let jsonld = result.to_jsonld(&ledger.snapshot).expect("to_jsonld");

    // Should return empty because bound value doesn't match alias
    assert_eq!(jsonld, json!([]));
}

// -----------------------------------------------------------------------------
// Issue #1279: user-registered named graphs are visible to GRAPH patterns in
// single-db mode WITHOUT an explicit `FROM NAMED`.
// -----------------------------------------------------------------------------

/// Seed a ledger via TriG upsert: "Alice" in the default graph and "Bob" in the
/// user named graph `<urn:probegraph>` (registered at g_id >= FIRST_USER_GRAPH_ID).
async fn seed_named_graph_ledger(fluree: &MemoryFluree, ledger_id: &str) -> MemoryLedger {
    let ledger0 = genesis_ledger(fluree, ledger_id).await;
    let trig = r#"
        @prefix ex: <http://example.org/ns/> .
        @prefix schema: <http://schema.org/> .

        ex:alice schema:name "Alice" .

        GRAPH <urn:probegraph> {
            ex:bob schema:name "Bob" .
        }
    "#;
    fluree
        .stage_owned(ledger0)
        .upsert_turtle(trig)
        .execute()
        .await
        .expect("trig upsert should succeed")
        .ledger
}

/// Concrete `GRAPH <user-iri>` with NO `FROM NAMED` returns the named graph's
/// data (issue #1279 reproducer, step 2). Previously returned empty.
#[tokio::test]
async fn sparql_single_db_graph_user_named_concrete() {
    assert_index_defaults();
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger = seed_named_graph_ledger(&fluree, "ngquirk:main").await;

    let sparql = r"
        PREFIX schema: <http://schema.org/>
        SELECT ?name
        WHERE {
            GRAPH <urn:probegraph> {
                ?s schema:name ?name
            }
        }
    ";
    let result = support::query_sparql(&fluree, &ledger, sparql)
        .await
        .expect("query should succeed");
    let jsonld = result.to_jsonld(&ledger.snapshot).expect("to_jsonld");

    // Only the named-graph subject (Bob) — Alice lives in the default graph.
    assert_eq!(normalize_rows(&jsonld), normalize_rows(&json!([["Bob"]])));
}

/// `GRAPH ?g` discovers user-registered named graphs ONLY — not the ledger
/// alias/default graph (W3C semantics, decision D-2 / issue #1442 resolved
/// #1279's open decision #1 by dropping the implicit enumeration) — and
/// EXCLUDES system graphs txn-meta/config (issue #1279 reproducer, step 4).
#[tokio::test]
async fn sparql_single_db_graph_variable_discovers_user_graphs() {
    assert_index_defaults();
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger = seed_named_graph_ledger(&fluree, "ngquirk:main").await;

    let sparql = r"
        SELECT DISTINCT ?g
        WHERE {
            GRAPH ?g { ?s ?p ?o }
        }
    ";
    let result = support::query_sparql(&fluree, &ledger, sparql)
        .await
        .expect("query should succeed");
    let jsonld = result.to_jsonld(&ledger.snapshot).expect("to_jsonld");

    let graphs: Vec<String> = normalize_rows(&jsonld)
        .into_iter()
        .map(|row| row[0].as_str().expect("?g is a string").to_string())
        .collect();

    // The user named graph only — the default graph (ledger alias) is not
    // enumerated (it stays explicitly addressable as GRAPH <ngquirk:main>),
    // and the reserved txn-meta (g_id=1) / config (g_id=2) graphs are not
    // auto-exposed.
    assert_eq!(graphs, vec!["urn:probegraph".to_string()]);
}

/// Bound `GRAPH ?g` to a user named graph resolves without `FROM NAMED`.
#[tokio::test]
async fn sparql_single_db_graph_variable_bound_user_graph() {
    assert_index_defaults();
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger = seed_named_graph_ledger(&fluree, "ngquirk:main").await;

    let sparql = r#"
        PREFIX schema: <http://schema.org/>
        SELECT ?name
        WHERE {
            VALUES ?g { "urn:probegraph" }
            GRAPH ?g { ?s schema:name ?name }
        }
    "#;
    let result = support::query_sparql(&fluree, &ledger, sparql)
        .await
        .expect("query should succeed");
    let jsonld = result.to_jsonld(&ledger.snapshot).expect("to_jsonld");

    assert_eq!(normalize_rows(&jsonld), normalize_rows(&json!([["Bob"]])));
}

/// Unregistered graph IRI still returns empty (registry resolution must not
/// match arbitrary IRIs).
#[tokio::test]
async fn sparql_single_db_graph_unregistered_iri_empty() {
    assert_index_defaults();
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger = seed_named_graph_ledger(&fluree, "ngquirk:main").await;

    let sparql = r"
        SELECT ?s
        WHERE {
            GRAPH <urn:does-not-exist> { ?s ?p ?o }
        }
    ";
    let result = support::query_sparql(&fluree, &ledger, sparql)
        .await
        .expect("query should succeed");
    let jsonld = result.to_jsonld(&ledger.snapshot).expect("to_jsonld");

    assert_eq!(jsonld, json!([]));
}

/// Idiomatic bound `GRAPH ?g` using an IRI term (`VALUES ?g { <iri> }`, which
/// lowers to a Sid/Iri binding, not a string literal) resolves the user named
/// graph without `FROM NAMED`.
#[tokio::test]
async fn sparql_single_db_graph_variable_bound_user_graph_iri() {
    assert_index_defaults();
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger = seed_named_graph_ledger(&fluree, "ngquirk:main").await;

    let sparql = r"
        PREFIX schema: <http://schema.org/>
        SELECT ?name
        WHERE {
            VALUES ?g { <urn:probegraph> }
            GRAPH ?g { ?s schema:name ?name }
        }
    ";
    let result = support::query_sparql(&fluree, &ledger, sparql)
        .await
        .expect("query should succeed");
    let jsonld = result.to_jsonld(&ledger.snapshot).expect("to_jsonld");

    assert_eq!(normalize_rows(&jsonld), normalize_rows(&json!([["Bob"]])));
}

/// The ledger's own address addresses the **default** graph even when a user
/// graph is registered under an IRI equal to it: `GRAPH <ledger-id>` is never
/// shadowed by that graph, which stays reachable as
/// `<ledger-id>#<ledger-id>`. No write registers such a graph any more, so the
/// fixture builds it the one way still open: `main` writes a graph named by a
/// branch's address, and the branch inherits it.
#[tokio::test]
async fn sparql_single_db_graph_alias_wins_over_colliding_named_graph() {
    assert_index_defaults();
    let fluree = FlureeBuilder::memory().build_memory();

    let ledger0 = genesis_ledger(&fluree, "ngquirk:main").await;
    let trig = r#"
        @prefix ex: <http://example.org/ns/> .
        @prefix schema: <http://schema.org/> .

        ex:alice schema:name "Alice" .

        GRAPH <ngquirk:dev> {
            ex:bob schema:name "Bob" .
        }
    "#;
    fluree
        .stage_owned(ledger0)
        .upsert_turtle(trig)
        .execute()
        .await
        .expect("trig upsert should succeed");
    fluree
        .create_branch("ngquirk", "dev", None, None)
        .await
        .expect("create the branch");
    let ledger = fluree.ledger("ngquirk:dev").await.expect("load the branch");

    // GRAPH <ngquirk:dev> must read the default graph (Alice), never the
    // colliding named graph (Bob), which `<ngquirk:dev#ngquirk:dev>` reads.
    for (graph, expected) in [
        ("ngquirk:dev", json!([["Alice"]])),
        ("urn:fluree:ngquirk:dev", json!([["Alice"]])),
        ("ngquirk:dev#ngquirk:dev", json!([["Bob"]])),
    ] {
        let sparql = format!(
            "PREFIX schema: <http://schema.org/> \
             SELECT ?name WHERE {{ GRAPH <{graph}> {{ ?s schema:name ?name }} }}"
        );
        let result = support::query_sparql(&fluree, &ledger, &sparql)
            .await
            .expect("query should succeed");
        let jsonld = result.to_jsonld(&ledger.snapshot).expect("to_jsonld");
        assert_eq!(
            normalize_rows(&jsonld),
            normalize_rows(&expected),
            "GRAPH <{graph}>"
        );
    }
}

/// JSON-LD parity: `["graph", "<iri>", {...}]` resolves a user named graph in
/// single-db mode without `FROM NAMED`, matching the SPARQL `GRAPH` behavior.
#[tokio::test]
async fn fql_single_db_graph_user_named_concrete() {
    assert_index_defaults();
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger = seed_named_graph_ledger(&fluree, "ngquirk:main").await;

    let query = json!({
        "@context": {"schema": "http://schema.org/"},
        "select": "?name",
        "where": [
            ["graph", "urn:probegraph", {"@id": "?s", "schema:name": "?name"}]
        ]
    });
    let jsonld = support::query_jsonld_formatted(&fluree, &ledger, &query)
        .await
        .expect("query should succeed");

    assert_eq!(jsonld, json!(["Bob"]));
}

/// JSON-LD parity for BUG-1 + BUG-2 (issue #1442 / D-2): unbound
/// `["graph", "?g", {...}]` ranges over user NAMED graphs only — the default
/// graph (ledger alias) is not enumerated — and `?g` is bound as an IRI term,
/// not a string literal. Same `GraphOperator` as SPARQL.
#[tokio::test]
async fn fql_single_db_graph_variable_excludes_default_binds_iri() {
    assert_index_defaults();
    let fluree = FlureeBuilder::memory().build_memory();
    // Alice in the default graph, Bob in named graph <urn:probegraph>.
    let ledger = seed_named_graph_ledger(&fluree, "ngquirk:main").await;

    let query = json!({
        "@context": {"schema": "http://schema.org/"},
        "select": ["?g", "?name"],
        "where": [
            ["graph", "?g", {"@id": "?s", "schema:name": "?name"}]
        ]
    });

    // Formatted: only the named-graph row; no ("ngquirk:main", "Alice") row.
    let jsonld = support::query_jsonld_formatted(&fluree, &ledger, &query)
        .await
        .expect("query should succeed");
    assert_eq!(
        normalize_rows(&jsonld),
        normalize_rows(&json!([["urn:probegraph", "Bob"]]))
    );

    // Term kind: ?g is an IRI binding, not an xsd:string literal.
    let raw = support::query_jsonld(&fluree, &ledger, &query)
        .await
        .expect("query should succeed");
    let mut saw_g = false;
    for batch in &raw.batches {
        for row in 0..batch.len() {
            let b = batch.get_by_col(row, 0); // select order: ?g first
            let iri = match b {
                fluree_db_query::binding::Binding::Sid { sid, .. } => {
                    ledger.snapshot.decode_sid(sid)
                }
                other => other.get_iri().map(ToString::to_string),
            };
            assert_eq!(
                iri.as_deref(),
                Some("urn:probegraph"),
                "?g must be an IRI term binding, got {b:?}"
            );
            saw_g = true;
        }
    }
    assert!(saw_g, "expected at least one ?g row");
}

/// JSON-LD parity for BUG-3 (issue #1442): the graph variable is seeded into
/// the inner subplan, so an inner occurrence of `?g` is CONSTRAINED to the
/// active graph's name (one variable, SPARQL-style unification) instead of
/// scanning free and being overwritten at merge time.
#[tokio::test]
async fn fql_single_db_graph_variable_join_inner_use() {
    assert_index_defaults();
    let fluree = FlureeBuilder::memory().build_memory();

    let ledger0 = genesis_ledger(&fluree, "ngjoin:main").await;
    // Named graph <urn:g1> holds two triples; only ONE has the graph's own
    // name as its subject. `["graph","?g",{"@id":"?g",...}]` must return only
    // that one (mirror of W3C graph-variable-join).
    let trig = r#"
        @prefix ex: <http://example.org/ns/> .

        GRAPH <urn:g1> {
            <urn:g1> ex:p "in-g1" .
            ex:other ex:p "other" .
        }
    "#;
    let ledger = fluree
        .stage_owned(ledger0)
        .upsert_turtle(trig)
        .execute()
        .await
        .expect("trig upsert should succeed")
        .ledger;

    let query = json!({
        "@context": {"ex": "http://example.org/ns/"},
        "select": ["?g", "?o"],
        "where": [
            ["graph", "?g", {"@id": "?g", "ex:p": "?o"}]
        ]
    });
    let jsonld = support::query_jsonld_formatted(&fluree, &ledger, &query)
        .await
        .expect("query should succeed");

    assert_eq!(
        normalize_rows(&jsonld),
        normalize_rows(&json!([["urn:g1", "in-g1"]]))
    );
}

/// JSON-LD parity for BUG-5 (issue #1443): a `?g` bound by a triple scan and
/// consumed by a GRAPH pattern inside EXISTS (the late-materialized shape —
/// a top-level scan-bound `?g` is eagerly resolved and passed even before the
/// fix) resolves the named graph.
#[tokio::test]
async fn fql_single_db_graph_variable_bound_from_scan_exists() {
    assert_index_defaults();
    let fluree = FlureeBuilder::memory().build_memory();

    let ledger0 = genesis_ledger(&fluree, "ngscan:main").await;
    // Default graph points at the named graph; the named graph has content.
    let trig = r#"
        @prefix ex: <http://example.org/ns/> .
        @prefix schema: <http://schema.org/> .

        ex:doc ex:inGraph <urn:probegraph> .

        GRAPH <urn:probegraph> {
            ex:bob schema:name "Bob" .
        }
    "#;
    let ledger = fluree
        .stage_owned(ledger0)
        .upsert_turtle(trig)
        .execute()
        .await
        .expect("trig upsert should succeed")
        .ledger;

    let query = json!({
        "@context": {"ex": "http://example.org/ns/", "schema": "http://schema.org/"},
        "select": "?doc",
        "where": [
            {"@id": "?doc", "ex:inGraph": "?g"},
            ["exists", ["graph", "?g", {"@id": "?s", "schema:name": "?name"}]]
        ]
    });
    let jsonld = support::query_jsonld_formatted(&fluree, &ledger, &query)
        .await
        .expect("query should succeed");

    assert_eq!(jsonld, json!(["ex:doc"]));
}

#[tokio::test]
async fn dataset_multi_ledger_time_travel_parsing() {
    assert_index_defaults();
    let _fluree = FlureeBuilder::memory().build_memory();

    // Test that parsing works for multiple ledgers with different time specs
    let query = json!({
        "@context": {
            "ex": "http://example.org/ns/",
            "schema": "http://schema.org/"
        },
        "from": ["ledger1:main@t:1", "ledger2:main@t:2"],
        "select": ["?name"],
        "where": {
            "@id": "?person",
            "@type": "ex:Person",
            "schema:name": "?name"
        }
    });

    let spec = DatasetSpec::from_json(&query).expect("parse should succeed");
    assert_eq!(spec.num_graphs(), 2);

    // Verify time specs are parsed correctly for multiple ledgers
    assert_eq!(
        spec.default_graphs[0]
            .address()
            .expect("an address")
            .id()
            .as_str(),
        "ledger1:main"
    );
    assert!(matches!(
        spec.default_graphs[0].time_spec(),
        Some(TimeSpec::AtT(1))
    ));
    assert_eq!(
        spec.default_graphs[1]
            .address()
            .expect("an address")
            .id()
            .as_str(),
        "ledger2:main"
    );
    assert!(matches!(
        spec.default_graphs[1].time_spec(),
        Some(TimeSpec::AtT(2))
    ));
}

#[tokio::test]
async fn dataset_multi_ledger_time_travel_execution() {
    assert_index_defaults();
    let fluree = FlureeBuilder::memory().build_memory();

    // Ledger 1: t=1 Alice, t=2 Bob
    let ledger1_0 = genesis_ledger(&fluree, "ledger1:main").await;
    let insert1 = json!({
        "@context": {"ex": "http://example.org/ns/", "schema": "http://schema.org/"},
        "@graph": [{"@id": "ex:alice", "@type": "ex:Person", "schema:name": "Alice"}]
    });
    let ledger1_1 = fluree.insert(ledger1_0, &insert1).await.unwrap().ledger;
    let insert2 = json!({
        "@context": {"ex": "http://example.org/ns/", "schema": "http://schema.org/"},
        "@graph": [{"@id": "ex:bob", "@type": "ex:Person", "schema:name": "Bob"}]
    });
    let _ledger1_2 = fluree.insert(ledger1_1, &insert2).await.unwrap().ledger;

    // Ledger 2: t=1 Carol, t=2 Dave
    let ledger2_0 = genesis_ledger(&fluree, "ledger2:main").await;
    let insert3 = json!({
        "@context": {"ex": "http://example.org/ns/", "schema": "http://schema.org/"},
        "@graph": [{"@id": "ex:carol", "@type": "ex:Person", "schema:name": "Carol"}]
    });
    let ledger2_1 = fluree.insert(ledger2_0, &insert3).await.unwrap().ledger;
    let insert4 = json!({
        "@context": {"ex": "http://example.org/ns/", "schema": "http://schema.org/"},
        "@graph": [{"@id": "ex:dave", "@type": "ex:Person", "schema:name": "Dave"}]
    });
    let _ledger2_2 = fluree.insert(ledger2_1, &insert4).await.unwrap().ledger;

    // Dataset: ledger1 pinned at t=1, ledger2 at t=2
    let query = json!({
        "@context": {"ex": "http://example.org/ns/", "schema": "http://schema.org/"},
        "from": ["ledger1:main@t:1", "ledger2:main@t:2"],
        "select": "?name",
        "where": {"@id": "?person", "@type": "ex:Person", "schema:name": "?name"}
    });

    let spec = DatasetSpec::from_json(&query).expect("parse should succeed");
    let dataset = fluree.build_dataset_view(&spec).await.unwrap();
    let result = fluree.query_dataset(&dataset, &query).await.unwrap();

    let primary = dataset.primary().unwrap();
    let jsonld = result.to_jsonld(primary.snapshot.as_ref()).unwrap();

    // Expect ledger1@t=1 (Alice) + ledger2@t=2 (Carol, Dave)
    assert_eq!(
        normalize_flat_results(&jsonld),
        normalize_flat_results(&json!(["Alice", "Carol", "Dave"]))
    );
}

#[tokio::test]
async fn sparql_from_time_travel_suffixes() {
    assert_index_defaults();
    let fluree = FlureeBuilder::memory().build_memory();

    // Ledger 1: t=1 Alice, t=2 Bob
    let ledger1_0 = genesis_ledger(&fluree, "ledger1:main").await;
    let insert1 = json!({
        "@context": {"ex": "http://example.org/ns/", "schema": "http://schema.org/"},
        "@graph": [{"@id": "ex:alice", "@type": "ex:Person", "schema:name": "Alice"}]
    });
    let ledger1_1 = fluree.insert(ledger1_0, &insert1).await.unwrap().ledger;
    let insert2 = json!({
        "@context": {"ex": "http://example.org/ns/", "schema": "http://schema.org/"},
        "@graph": [{"@id": "ex:bob", "@type": "ex:Person", "schema:name": "Bob"}]
    });
    let _ledger1_2 = fluree.insert(ledger1_1, &insert2).await.unwrap().ledger;

    // Ledger 2: t=1 Carol, t=2 Dave
    let ledger2_0 = genesis_ledger(&fluree, "ledger2:main").await;
    let insert3 = json!({
        "@context": {"ex": "http://example.org/ns/", "schema": "http://schema.org/"},
        "@graph": [{"@id": "ex:carol", "@type": "ex:Person", "schema:name": "Carol"}]
    });
    let ledger2_1 = fluree.insert(ledger2_0, &insert3).await.unwrap().ledger;
    let insert4 = json!({
        "@context": {"ex": "http://example.org/ns/", "schema": "http://schema.org/"},
        "@graph": [{"@id": "ex:dave", "@type": "ex:Person", "schema:name": "Dave"}]
    });
    let _ledger2_2 = fluree.insert(ledger2_1, &insert4).await.unwrap().ledger;

    let sparql = r"
        PREFIX schema: <http://schema.org/>
        SELECT ?name
        FROM <ledger1:main@t:1>
        FROM <ledger2:main@t:2>
        WHERE {
            ?person schema:name ?name
        }
    ";

    let jsonld = fluree
        .query_from()
        .sparql(sparql)
        .format(fluree_db_api::FormatterConfig::jsonld())
        .execute_formatted()
        .await
        .expect("query should succeed");

    // Expect ledger1@t=1 (Alice) + ledger2@t=2 (Carol, Dave)
    assert_eq!(
        normalize_rows(&jsonld),
        normalize_rows(&json!([["Alice"], ["Carol"], ["Dave"]]))
    );
}

// =============================================================================
// Regression: single-ledger dataset string function evaluation
// =============================================================================

/// Regression test for single-ledger dataset queries with SPARQL string functions.
///
/// Previously, `ExecutionContext::is_multi_ledger()` returned `true` for any
/// dataset-backed query, which disabled the binary-store decode path. This caused
/// CONTAINS, REGEX, STRLEN and other string functions to silently return empty
/// results because encoded literals were never materialized into strings.
#[tokio::test]
async fn single_ledger_dataset_string_functions() {
    assert_index_defaults();
    let fluree = FlureeBuilder::memory().build_memory();
    let _ledger = seed_people_ledger(&fluree, "strfn:main").await;

    let spec = DatasetSpec::new().with_default(GraphSource::parse("strfn:main").unwrap());
    let dataset = fluree
        .build_dataset_view(&spec)
        .await
        .expect("build dataset");

    // CONTAINS — should find "Alice" (not empty results)
    let contains = r#"
        PREFIX schema: <http://schema.org/>
        SELECT ?name
        WHERE {
            ?s schema:name ?name .
            FILTER(CONTAINS(?name, "lic"))
        }
    "#;
    let result = fluree
        .query_dataset(&dataset, QueryInput::Sparql(contains))
        .await
        .expect("CONTAINS query through dataset");
    let primary = dataset.primary().unwrap();
    let jsonld = result
        .to_jsonld(primary.snapshot.as_ref())
        .expect("to_jsonld");
    assert_eq!(normalize_rows(&jsonld), normalize_rows(&json!([["Alice"]])));

    // STRLEN — should return actual lengths (not empty/unbound)
    let strlen = r#"
        PREFIX schema: <http://schema.org/>
        SELECT ?name (STRLEN(?name) AS ?len)
        WHERE {
            ?s schema:name ?name .
            FILTER(?name = "Bob")
        }
    "#;
    let result = fluree
        .query_dataset(&dataset, QueryInput::Sparql(strlen))
        .await
        .expect("STRLEN query through dataset");
    let jsonld = result
        .to_jsonld(primary.snapshot.as_ref())
        .expect("to_jsonld");
    assert_eq!(
        normalize_rows(&jsonld),
        normalize_rows(&json!([["Bob", 3]]))
    );

    // LCASE — should return lowercased string (not empty)
    let lcase = r#"
        PREFIX schema: <http://schema.org/>
        SELECT (LCASE(?name) AS ?lower)
        WHERE {
            ?s schema:name ?name .
            FILTER(?name = "Alice")
        }
    "#;
    let result = fluree
        .query_dataset(&dataset, QueryInput::Sparql(lcase))
        .await
        .expect("LCASE query through dataset");
    let jsonld = result
        .to_jsonld(primary.snapshot.as_ref())
        .expect("to_jsonld");
    assert_eq!(normalize_rows(&jsonld), normalize_rows(&json!([["alice"]])));
}

// =============================================================================
// Staged transaction + multi-ledger dataset
// =============================================================================

/// Regression test: a staged (uncommitted) transaction that introduces a new
/// namespace prefix must be queryable in a multi-ledger dataset.
///
/// Before the fix, `GraphDb::from_staged()` cloned the base snapshot without
/// applying the staged transaction's namespace delta. SIDs using the new
/// namespace code could not be decoded to IRIs, so `sid_to_iri_match()` would
/// either silently fall back to `Binding::Sid` (breaking cross-ledger joins)
/// or — after the error-hardening fix — return an internal error.
///
/// The fix applies `apply_envelope_deltas()` to the snapshot clone in
/// `from_staged()` before building the reverse graph or constructing the
/// `GraphDb`, ensuring all namespace codes are resolvable.
#[tokio::test]
async fn dataset_staged_transaction_with_novel_namespace() {
    assert_index_defaults();
    let fluree = FlureeBuilder::memory().build_memory();

    // Ledger A: committed data using "ex:" namespace
    let ledger_a0 = genesis_ledger(&fluree, "committed:main").await;
    let insert_a = json!({
        "@context": {
            "ex": "http://example.org/ns/",
            "schema": "http://schema.org/"
        },
        "@graph": [{
            "@id": "ex:alice",
            "@type": "ex:Person",
            "schema:name": "Alice",
            "ex:partnerId": {"@id": "http://novel-namespace.example.com/org/acme"}
        }]
    });
    let _ledger_a = fluree
        .insert(ledger_a0, &insert_a)
        .await
        .expect("commit ledger A");

    // Ledger B: stage (not commit) a transaction that introduces
    // "http://novel-namespace.example.com/org/" — a namespace prefix that
    // does NOT exist on ledger B's base (genesis) snapshot.
    let ledger_b0 = genesis_ledger(&fluree, "staged:main").await;
    let insert_b = json!({
        "@context": {
            "novel": "http://novel-namespace.example.com/org/",
            "schema": "http://schema.org/"
        },
        "@graph": [{
            "@id": "novel:acme",
            "@type": "novel:Organization",
            "schema:name": "Acme Corp"
        }]
    });

    let staged = fluree
        .stage_owned(ledger_b0)
        .insert(&insert_b)
        .stage()
        .await
        .expect("stage ledger B");

    // Build a multi-ledger dataset: committed A + staged B
    let view_a = GraphDb::from_ledger_state(&_ledger_a.ledger);
    let view_b = GraphDb::from_staged(&staged).expect("from_staged");

    let dataset = DataSetDb::new().with_default(view_a).with_default(view_b);

    // Cross-ledger join: find the person whose partnerId matches the org
    let query = json!({
        "@context": {
            "ex": "http://example.org/ns/",
            "novel": "http://novel-namespace.example.com/org/",
            "schema": "http://schema.org/"
        },
        "select": ["?personName", "?orgName"],
        "where": [
            {"@id": "?person", "schema:name": "?personName", "ex:partnerId": "?org"},
            {"@id": "?org", "schema:name": "?orgName"}
        ]
    });

    let result = fluree
        .query_dataset(&dataset, &query)
        .await
        .expect("cross-ledger join with staged novel namespace should succeed");

    let primary = dataset.primary().expect("primary");
    let jsonld = result
        .to_jsonld(primary.snapshot.as_ref())
        .expect("to_jsonld");

    assert_eq!(
        normalize_rows(&jsonld),
        normalize_rows(&json!([["Alice", "Acme Corp"]]))
    );
}

// =============================================================================
// PR-G2: within-ledger SPARQL FROM / FROM NAMED (D-3, Option A)
//
// A `FROM` / `FROM NAMED` clause on a single `GraphDb` names graphs *within
// this ledger*; the engine builds a within-ledger `DataSetDb` over the one
// snapshot and runs it through the shared dataset path. These mirror the W3C
// data-r2/dataset semantics on a real Fluree ledger (rather than the harness).
// =============================================================================

/// Seed ONE ledger whose default graph and two named graphs each carry a
/// distinct `schema:name`: default = Alice, `<urn:g1>` = Bob, `<urn:g2>` =
/// Carol. All three live in the same ledger/snapshot.
async fn seed_within_ledger_dataset(fluree: &MemoryFluree, ledger_id: &str) -> MemoryLedger {
    let ledger0 = genesis_ledger(fluree, ledger_id).await;
    let trig = r#"
        @prefix ex: <http://example.org/ns/> .
        @prefix schema: <http://schema.org/> .

        ex:alice schema:name "Alice" .

        GRAPH <urn:g1> { ex:bob schema:name "Bob" . }
        GRAPH <urn:g2> { ex:carol schema:name "Carol" . }
    "#;
    fluree
        .stage_owned(ledger0)
        .upsert_turtle(trig)
        .execute()
        .await
        .expect("trig upsert should succeed")
        .ledger
}

/// `FROM <graph>` re-scopes the default graph to that within-ledger named
/// graph (the query sees the FROM graph, not the ledger's real default graph),
/// and multiple `FROM` union. W3C dawg-dataset-01/-05/-12b analog on one
/// ledger, driven through the plain `fluree.query(&db, sparql)` path.
#[tokio::test]
async fn sparql_within_ledger_from_scopes_default_graph() {
    assert_index_defaults();
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger = seed_within_ledger_dataset(&fluree, "wl:main").await;

    // Single FROM: default graph = <urn:g1> = Bob (NOT Alice from the ledger
    // default graph, NOT Carol from <urn:g2>).
    let sparql = r"
        PREFIX schema: <http://schema.org/>
        SELECT ?name FROM <urn:g1> { ?s schema:name ?name }
    ";
    let result = support::query_sparql(&fluree, &ledger, sparql)
        .await
        .expect("within-ledger FROM should succeed");
    let jsonld = result.to_jsonld(&ledger.snapshot).expect("to_jsonld");
    assert_eq!(normalize_rows(&jsonld), normalize_rows(&json!([["Bob"]])));

    // Two FROM graphs union into the default graph = Bob + Carol.
    let sparql = r"
        PREFIX schema: <http://schema.org/>
        SELECT ?name FROM <urn:g1> FROM <urn:g2> { ?s schema:name ?name }
    ";
    let result = support::query_sparql(&fluree, &ledger, sparql)
        .await
        .expect("within-ledger FROM union should succeed");
    let jsonld = result.to_jsonld(&ledger.snapshot).expect("to_jsonld");
    assert_eq!(
        normalize_rows(&jsonld),
        normalize_rows(&json!([["Bob"], ["Carol"]]))
    );
}

/// `FROM NAMED` exposes a within-ledger graph as a SPARQL named graph without
/// contributing to the default graph, and plain `FROM` does not create a named
/// graph. W3C dawg-dataset-02/-03/-04 analog on one ledger.
#[tokio::test]
async fn sparql_within_ledger_from_named_semantics() {
    assert_index_defaults();
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger = seed_within_ledger_dataset(&fluree, "wl:main").await;

    // FROM NAMED only → the default graph is empty (dataset-02).
    let sparql = r"
        PREFIX schema: <http://schema.org/>
        SELECT ?name FROM NAMED <urn:g1> { ?s schema:name ?name }
    ";
    let result = support::query_sparql(&fluree, &ledger, sparql)
        .await
        .expect("query should succeed");
    assert!(
        result.is_empty(),
        "FROM NAMED only ⇒ the default graph is empty"
    );

    // The FROM NAMED graph is addressable via GRAPH <iri> (dataset-03).
    let sparql = r"
        PREFIX schema: <http://schema.org/>
        SELECT ?name FROM NAMED <urn:g1> { GRAPH <urn:g1> { ?s schema:name ?name } }
    ";
    let result = support::query_sparql(&fluree, &ledger, sparql)
        .await
        .expect("query should succeed");
    let jsonld = result.to_jsonld(&ledger.snapshot).expect("to_jsonld");
    assert_eq!(normalize_rows(&jsonld), normalize_rows(&json!([["Bob"]])));

    // Plain FROM does NOT create a named graph: with no FROM NAMED, GRAPH ?g
    // ranges over an empty named set → no rows (dataset-04).
    let sparql = r"
        PREFIX schema: <http://schema.org/>
        SELECT ?name FROM <urn:g1> { GRAPH ?g { ?s schema:name ?name } }
    ";
    let result = support::query_sparql(&fluree, &ledger, sparql)
        .await
        .expect("query should succeed");
    assert!(
        result.is_empty(),
        "plain FROM creates no named graph ⇒ GRAPH ?g is empty"
    );
}

/// P2 (positive): a plain `FROM <ledger-alias>` resolves to THIS ledger's real
/// default graph — the alias→default-graph branch of
/// `resolve_within_ledger_graph` (view/query.rs), distinct from the
/// named-graph `FROM <urn:g1>` cases above where the FROM IRI names a graph in
/// the registry. Here the FROM IRI is the ledger id itself, so the query sees
/// the ledger default graph (Alice), not the named graphs (Bob/Carol).
#[tokio::test]
async fn sparql_within_ledger_from_alias_scopes_default_graph() {
    assert_index_defaults();
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger = seed_within_ledger_dataset(&fluree, "wl:main").await;

    let sparql = r"
        PREFIX schema: <http://schema.org/>
        SELECT ?name FROM <wl:main> { ?s schema:name ?name }
    ";
    let result = support::query_sparql(&fluree, &ledger, sparql)
        .await
        .expect("FROM <ledger-alias> must resolve to the ledger's default graph");
    let jsonld = result.to_jsonld(&ledger.snapshot).expect("to_jsonld");
    assert_eq!(normalize_rows(&jsonld), normalize_rows(&json!([["Alice"]])));
}

/// `urn:default`, the name ledger info lists the default graph under, names
/// the default graph in a within-ledger `FROM` / `FROM NAMED`, as the alias
/// does.
#[tokio::test]
async fn sparql_within_ledger_from_urn_default_scopes_default_graph() {
    assert_index_defaults();
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger = seed_within_ledger_dataset(&fluree, "wl:main").await;

    for sparql in [
        "PREFIX schema: <http://schema.org/>
         SELECT ?name FROM <urn:default> { ?s schema:name ?name }",
        "PREFIX schema: <http://schema.org/>
         SELECT ?name FROM NAMED <urn:default> { GRAPH <urn:default> { ?s schema:name ?name } }",
    ] {
        let result = support::query_sparql(&fluree, &ledger, sparql)
            .await
            .expect("urn:default must resolve to the ledger's default graph");
        let jsonld = result.to_jsonld(&ledger.snapshot).expect("to_jsonld");
        assert_eq!(
            normalize_rows(&jsonld),
            normalize_rows(&json!([["Alice"]])),
            "{sparql}"
        );
    }
}

/// Query-surface parity (D-3, Option A): the within-ledger SPARQL `FROM` /
/// `FROM NAMED` dataset the buffered `query` path now builds is the same
/// engine/view-level `DataSetDb` / `DatasetOperator` construction the JSON-LD
/// `from` / `fromNamed` surface reaches through `@graph` graph selectors. This
/// exercises the JSON-LD side over ONE ledger (the W3C submodule only guards
/// the SPARQL surface, so parity is asserted here).
#[tokio::test]
async fn fql_within_ledger_from_named_dataset_parity() {
    assert_index_defaults();
    let fluree = FlureeBuilder::memory().build_memory();
    let _ledger = seed_within_ledger_dataset(&fluree, "wl:main").await;

    // `from` scopes the default graph to <urn:g1>; `fromNamed` exposes <urn:g2>
    // as a dataset named graph (alias "g2") — both within the one ledger.
    let query = json!({
        "@context": {"schema": "http://schema.org/"},
        "from": {"@id": "wl:main", "graph": "urn:g1"},
        "fromNamed": {"g2": {"@id": "wl:main", "@graph": "urn:g2"}},
        "select": "?name",
        "where": {"@id": "?s", "schema:name": "?name"}
    });

    let spec = DatasetSpec::from_json(&query).expect("parse dataset spec");
    let dataset = fluree
        .build_dataset_view(&spec)
        .await
        .expect("build within-ledger dataset");

    // Single-ledger dataset: every graph shares the one ledger, so no
    // cross-ledger provenance engages (Option A's single-snapshot property).
    let ledgers: std::collections::HashSet<String> = dataset
        .default
        .iter()
        .chain(dataset.named.values())
        .map(|g| g.ledger_id.to_string())
        .collect();
    assert_eq!(
        ledgers.len(),
        1,
        "within-ledger dataset must span exactly one ledger, got {ledgers:?}"
    );

    // Default-graph query sees <urn:g1> (Bob): the `from` @graph selector
    // scoped the default graph to the within-ledger named graph — the JSON-LD
    // mirror of SPARQL `FROM <urn:g1>`.
    let result = fluree
        .query_dataset(&dataset, &query)
        .await
        .expect("dataset query should succeed");
    let primary = dataset.primary().unwrap();
    let jsonld = result
        .to_jsonld(primary.snapshot.as_ref())
        .expect("to_jsonld");
    assert_eq!(
        normalize_flat_results(&jsonld),
        normalize_flat_results(&json!(["Bob"]))
    );

    // The `fromNamed` graph <urn:g2> is reachable as a named graph (alias
    // "g2") and stays OUT of the default graph — Carol, absent from the Bob
    // result above.
    let named_query = json!({
        "@context": {"schema": "http://schema.org/"},
        "from": {"@id": "wl:main", "graph": "urn:g1"},
        "fromNamed": {"g2": {"@id": "wl:main", "@graph": "urn:g2"}},
        "select": "?name",
        "where": [["graph", "g2", {"@id": "?s", "schema:name": "?name"}]]
    });
    let result = fluree
        .query_dataset(&dataset, &named_query)
        .await
        .expect("named-graph dataset query should succeed");
    let jsonld = result
        .to_jsonld(primary.snapshot.as_ref())
        .expect("to_jsonld");
    assert_eq!(
        normalize_flat_results(&jsonld),
        normalize_flat_results(&json!(["Carol"]))
    );
}

/// **Reserved-graph access contract — the positive half.**
///
/// A reserved graph of THIS ledger is reachable through `FROM`/`FROM NAMED`
/// when the author writes its IRI out in full. Reachability is explicitness;
/// `f:policyDefaults` on the config graph is the access control
/// (`docs/ledger-config/README.md`, `writing-config.md`).
///
/// This INVERTS `sparql_from_rejects_reserved_system_graphs`, added by
/// `8d8870ba1` in PR #1462 as a review finding. That commit applied
/// `single_db_user_graph_id`'s `>= FIRST_USER_GRAPH_ID` ENUMERATION filter to
/// this ADDRESSING surface. The connection path — which resolves a `FROM`
/// source through `db()` — never had the filter, so the same
/// IRI resolved on one surface and was refused on the other. The negative half
/// Policy is the access control, on the surface the reversal actually opens.
///
/// The whole case for re-admitting `FROM <urn:fluree:{ledger}#config>` is that
/// reachability is explicitness and *policy* decides who may read — so the
/// claim has to hold on the **ledger-scoped** path, which is the one
/// `8d8870ba1` gated. The PR's supporting measurement was taken on the
/// connection path; this pins the same property where the gate was relaxed,
/// through `apply_graph_selector` and the reserved-graph admission, so a
/// future change to dataset-member policy wrapping fails here rather than
/// silently widening what the reversal exposed.
#[tokio::test]
async fn policy_still_governs_a_reserved_graph_admitted_by_full_iri() {
    assert_index_defaults();
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger = seed_within_ledger_dataset(&fluree, "wl-policy:main").await;
    let config_iri = fluree_db_core::config_graph_iri("wl-policy:main");

    // A marker in the config graph, and defaults that deny everything.
    let trig = format!(
        r#"@prefix schema: <http://schema.org/> .
           @prefix f: <https://ns.flur.ee/db#> .
           @prefix rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .
           GRAPH <{config_iri}> {{
               <urn:config:main> rdf:type f:LedgerConfig .
               <urn:config:main> schema:name "CONFIG-MARKER" .
               <urn:config:main> f:policyDefaults <urn:config:policy> .
               <urn:config:policy> f:defaultAllow false .
           }}"#
    );
    let ledger = fluree
        .stage_owned(ledger)
        .upsert_turtle(&trig)
        .execute()
        .await
        .expect("config write")
        .ledger;

    let sparql = format!(
        "PREFIX schema: <http://schema.org/> \
         SELECT ?n FROM <{config_iri}> WHERE {{ ?s schema:name ?n }}"
    );

    // Unwrapped, the marker is readable — otherwise a zero-row result below
    // would prove nothing about policy.
    let open = support::query_sparql(&fluree, &ledger, &sparql)
        .await
        .expect("unwrapped FROM <#config>")
        .to_jsonld(&ledger.snapshot)
        .expect("to_jsonld");
    assert_eq!(
        normalize_rows(&open),
        normalize_rows(&json!([["CONFIG-MARKER"]])),
        "without policy the reserved graph is readable — the control for the assertion below"
    );

    // Wrapped in the ledger's own defaults, the same query returns nothing.
    let db = fluree
        .wrap_policy_defaults(support::graphdb_from_ledger(&ledger))
        .await
        .expect("wrap policy defaults");
    let denied = fluree
        .query(&db, &sparql)
        .await
        .expect("policy-wrapped FROM <#config>")
        .to_jsonld(&ledger.snapshot)
        .expect("to_jsonld");
    assert_eq!(
        normalize_rows(&denied),
        normalize_rows(&json!([])),
        "f:defaultAllow false must deny the reserved graph on the ledger-scoped path too"
    );
}

/// is `sparql_reserved_graphs_stay_unreachable_when_not_named_in_full`.
#[tokio::test]
async fn sparql_from_admits_this_ledgers_reserved_graphs_by_full_iri() {
    assert_index_defaults();
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger = seed_within_ledger_dataset(&fluree, "wl-reserved:main").await;
    let config_iri = fluree_db_core::config_graph_iri("wl-reserved:main");
    let txn_meta_iri = fluree_db_core::txn_meta_graph_iri("wl-reserved:main");

    // Put a marker in the config graph so a hit is distinguishable from the
    // default graph's Alice and <urn:g1>'s Bob.
    let trig = format!(
        r#"@prefix schema: <http://schema.org/> .
           @prefix f: <https://ns.flur.ee/db#> .
           @prefix rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .
           GRAPH <{config_iri}> {{
               <urn:config:main> rdf:type f:LedgerConfig .
               <urn:config:main> schema:name "CONFIG-MARKER" .
           }}"#
    );
    let ledger = fluree
        .stage_owned(ledger)
        .upsert_turtle(&trig)
        .execute()
        .await
        .expect("config write")
        .ledger;

    for clause in ["FROM", "FROM NAMED"] {
        for iri in [config_iri.as_str(), txn_meta_iri.as_str()] {
            let sparql = format!(
                "PREFIX schema: <http://schema.org/> \
                 SELECT ?s {clause} <{iri}> WHERE {{ ?s ?p ?o }}"
            );
            support::query_sparql(&fluree, &ledger, &sparql)
                .await
                .unwrap_or_else(|e| {
                    panic!("{clause} <{iri}> must resolve within this ledger, got: {e}")
                });
        }
    }

    // ...and `FROM <#config>` actually scopes the default graph to the config
    // graph, rather than resolving to something empty that would pass above.
    let sparql = format!(
        "PREFIX schema: <http://schema.org/> \
         SELECT ?n FROM <{config_iri}> WHERE {{ ?s schema:name ?n }}"
    );
    let rows = support::query_sparql(&fluree, &ledger, &sparql)
        .await
        .expect("FROM <#config>")
        .to_jsonld(&ledger.snapshot)
        .expect("to_jsonld");
    assert_eq!(
        normalize_rows(&rows),
        normalize_rows(&json!([["CONFIG-MARKER"]])),
        "FROM <#config> must scope the default graph to the config graph"
    );

    // An explicit FROM NAMED makes the reserved graph addressable by
    // `GRAPH <iri>` — the dataset's named set, not enumeration.
    let sparql = format!(
        "PREFIX schema: <http://schema.org/> \
         SELECT ?n FROM NAMED <{config_iri}> \
         WHERE {{ GRAPH <{config_iri}> {{ ?s schema:name ?n }} }}"
    );
    let rows = support::query_sparql(&fluree, &ledger, &sparql)
        .await
        .expect("FROM NAMED + GRAPH <#config>")
        .to_jsonld(&ledger.snapshot)
        .expect("to_jsonld");
    assert_eq!(
        normalize_rows(&rows),
        normalize_rows(&json!([["CONFIG-MARKER"]])),
        "an explicitly-named reserved graph must be addressable via GRAPH <iri>"
    );
}

/// **Reserved-graph access contract — the negative half.**
///
/// This is what keeps the enumeration decision of `cf1c74291` (PR #1292)
/// honest. Admitting a fully-spelled reserved IRI must open NOTHING else:
///
/// - a bare or relative fragment name is not the graph's IRI;
/// - another ledger's reserved IRI is not in this ledger;
/// - `GRAPH <iri>` with no `FROM NAMED` still does not reach it;
/// - `GRAPH ?g` still does not enumerate it.
#[tokio::test]
async fn sparql_reserved_graphs_stay_unreachable_when_not_named_in_full() {
    assert_index_defaults();
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger = seed_within_ledger_dataset(&fluree, "wl-reserved-neg:main").await;
    let config_iri = fluree_db_core::config_graph_iri("wl-reserved-neg:main");
    let txn_meta_iri = fluree_db_core::txn_meta_graph_iri("wl-reserved-neg:main");

    // 1. Relative and foreign spellings are refused by FROM: a relative
    //    `#config` is not an IRI at all, and another ledger's config graph IRI
    //    names that ledger's, with a refusal naming this ledger's own. (The
    //    bare keywords `config` / `txn-meta` are an explicit naming of this
    //    ledger's reserved graph, as on every ledger-scoped surface.)
    let foreign_config = fluree_db_core::config_graph_iri("some-other:main");
    for (iri, needle) in [
        ("#config", "neither a ledger address"),
        ("#txn-meta", "neither a ledger address"),
        (foreign_config.as_str(), config_iri.as_str()),
    ] {
        let sparql = format!(
            "PREFIX schema: <http://schema.org/> \
             SELECT ?s FROM <{iri}> WHERE {{ ?s ?p ?o }}"
        );
        let err = support::query_sparql(&fluree, &ledger, &sparql)
            .await
            .expect_err(&format!("FROM <{iri}> must be rejected"));
        assert_eq!(err.status_code(), 400, "FROM <{iri}>: {err}");
        assert!(
            err.to_string().contains(needle),
            "expected the within-ledger rejection for FROM <{iri}>, got: {err}"
        );
    }
    // The JSON-LD twin: a `from` member's graph naming another ledger's
    // config graph is not this ledger's config graph.
    let err = fluree
        .query_from()
        .jsonld(&json!({
            "from": {"@id": "wl-reserved-neg:main", "graph": foreign_config},
            "select": "?s",
            "where": {"@id": "?s", "?p": "?o"}
        }))
        .execute_formatted()
        .await
        .expect_err("a from graph naming another ledger's config graph must be rejected");
    assert!(err.to_string().contains(&foreign_config), "{err}");

    // 2. `GRAPH <reserved>` with no FROM NAMED resolves to nothing. The
    //    reserved graphs hold data here (txn-meta always does), so an empty
    //    result is the block, not an artifact of an empty graph.
    for iri in [config_iri.as_str(), txn_meta_iri.as_str()] {
        let sparql = format!("SELECT ?s WHERE {{ GRAPH <{iri}> {{ ?s ?p ?o }} }}");
        let rows = support::query_sparql(&fluree, &ledger, &sparql)
            .await
            .unwrap_or_else(|e| panic!("GRAPH <{iri}> should not error, got: {e}"))
            .to_jsonld(&ledger.snapshot)
            .expect("to_jsonld");
        assert_eq!(
            normalize_rows(&rows),
            Vec::<serde_json::Value>::new(),
            "GRAPH <{iri}> with no FROM NAMED must not reach the reserved graph"
        );
    }

    // 3. `GRAPH ?g` enumerates user graphs only — P15, the canonical check
    //    that nothing deliberately closed was opened as a side effect.
    let rows = support::query_sparql(
        &fluree,
        &ledger,
        "SELECT DISTINCT ?g WHERE { GRAPH ?g { ?s ?p ?o } } ORDER BY ?g",
    )
    .await
    .expect("GRAPH ?g")
    .to_jsonld(&ledger.snapshot)
    .expect("to_jsonld");
    assert_eq!(
        normalize_rows(&rows),
        normalize_rows(&json!([["urn:g1"], ["urn:g2"]])),
        "GRAPH ?g must enumerate user graphs only, never the reserved graphs"
    );
}

/// §13.2: the dataset default graph is a SET — `FROM <g> FROM <g>` (the same
/// graph named twice) contributes ONE member, so solutions are not
/// bag-duplicated. Before the build-time dedup the duplicate member doubled
/// every row.
#[tokio::test]
async fn sparql_within_ledger_repeated_from_is_deduped() {
    assert_index_defaults();
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger = seed_within_ledger_dataset(&fluree, "wl-dup:main").await;

    let once = support::query_sparql(
        &fluree,
        &ledger,
        "PREFIX schema: <http://schema.org/> \
         SELECT ?name FROM <urn:g1> WHERE { ?s schema:name ?name } ORDER BY ?name",
    )
    .await
    .expect("single FROM")
    .to_jsonld(&ledger.snapshot)
    .expect("to_jsonld");

    let twice = support::query_sparql(
        &fluree,
        &ledger,
        "PREFIX schema: <http://schema.org/> \
         SELECT ?name FROM <urn:g1> FROM <urn:g1> WHERE { ?s schema:name ?name } ORDER BY ?name",
    )
    .await
    .expect("repeated FROM")
    .to_jsonld(&ledger.snapshot)
    .expect("to_jsonld");

    assert_eq!(
        twice, once,
        "FROM <g> FROM <g> must union the graph ONCE (set semantics), not double rows"
    );
}

// =============================================================================
// #1469: the default-graph union is a SET (RDF merge), not a BAG (SPARQL §13.2)
//
// `FROM <g1> FROM <g2>` unions g1 and g2 into the default graph as an RDF
// *merge*: a triple present in both members is emitted once, while two
// *distinct* triples that happen to project to the same value keep their
// multiplicity. These pin the `DatasetOperator` cross-member dedup, the forced
// full triple identity (so a pruned column can't collapse distinct triples),
// and the `COUNT(*)` set cardinality. All are new — no prior test seeded a
// shared triple across default-union members, so the bag/set difference was
// latent.
// =============================================================================

/// Seed ONE ledger with two named graphs that deliberately SHARE a triple.
/// `<urn:s1>` and `<urn:s2>` each carry a private `schema:name`, the
/// byte-identical shared triple `ex:x schema:name "Shared"`, and a *distinct*
/// triple whose object is the same string `"Dup"` (different subjects `ex:d1`
/// / `ex:d2`) to pin the EmitMask pruning trap. The ledger default graph holds
/// only `ex:alice schema:name "Alice"`.
async fn seed_union_dataset(fluree: &MemoryFluree, ledger_id: &str) -> MemoryLedger {
    let ledger0 = genesis_ledger(fluree, ledger_id).await;
    let trig = r#"
        @prefix ex: <http://example.org/ns/> .
        @prefix schema: <http://schema.org/> .

        ex:alice schema:name "Alice" .

        GRAPH <urn:s1> {
            ex:a  schema:name "A1" .
            ex:x  schema:name "Shared" .
            ex:d1 schema:name "Dup" .
        }
        GRAPH <urn:s2> {
            ex:b  schema:name "B2" .
            ex:x  schema:name "Shared" .
            ex:d2 schema:name "Dup" .
        }
    "#;
    fluree
        .stage_owned(ledger0)
        .upsert_turtle(trig)
        .execute()
        .await
        .expect("trig upsert should succeed")
        .ledger
}

/// (a) `FROM <g> FROM <g>` names the same graph twice. The default union is a
/// set, so the graph contributes ONE copy of each of its triples — not two.
#[tokio::test]
async fn sparql_within_ledger_from_self_union_is_single_copy() {
    assert_index_defaults();
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger = seed_union_dataset(&fluree, "wl:main").await;

    let sparql = r"
        PREFIX schema: <http://schema.org/>
        SELECT ?name FROM <urn:s1> FROM <urn:s1> { ?s schema:name ?name }
    ";
    let result = support::query_sparql(&fluree, &ledger, sparql)
        .await
        .expect("self-union FROM should succeed");
    let jsonld = result.to_jsonld(&ledger.snapshot).expect("to_jsonld");
    // s1's three triples, each once — NOT doubled.
    assert_eq!(
        normalize_rows(&jsonld),
        normalize_rows(&json!([["A1"], ["Dup"], ["Shared"]]))
    );
}

/// (b)+(c) `FROM <s1> FROM <s2>` merges the two graphs as a set: the shared
/// triple `ex:x schema:name "Shared"` is emitted ONCE, while the two *distinct*
/// triples projecting to `"Dup"` (`ex:d1` / `ex:d2`) both survive. The `?s`
/// column is unprojected and occurs once, so without the forced full triple
/// identity it would be pruned and collapse the two `"Dup"` rows — the pruning
/// trap this pins.
#[tokio::test]
async fn sparql_within_ledger_from_union_is_a_set() {
    assert_index_defaults();
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger = seed_union_dataset(&fluree, "wl:main").await;

    let sparql = r"
        PREFIX schema: <http://schema.org/>
        SELECT ?name FROM <urn:s1> FROM <urn:s2> { ?s schema:name ?name }
    ";
    let result = support::query_sparql(&fluree, &ledger, sparql)
        .await
        .expect("union FROM should succeed");
    let jsonld = result.to_jsonld(&ledger.snapshot).expect("to_jsonld");
    // "Shared" once (set-merge of the shared triple); "Dup" twice (two distinct
    // triples, multiplicity preserved); "A1" and "B2" once each.
    assert_eq!(
        normalize_rows(&jsonld),
        normalize_rows(&json!([["A1"], ["B2"], ["Dup"], ["Dup"], ["Shared"]]))
    );
}

/// (d) `COUNT(*)` over a default union is the set cardinality — the `drain_count`
/// fast path must fall back to the deduplicating scan, not sum per-member (bag)
/// counts. Self-union → 3; two-graph union with one shared triple → 5.
#[tokio::test]
async fn sparql_within_ledger_from_union_count_is_set() {
    assert_index_defaults();
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger = seed_union_dataset(&fluree, "wl:main").await;

    let self_union = r"
        PREFIX schema: <http://schema.org/>
        SELECT (COUNT(*) AS ?c) FROM <urn:s1> FROM <urn:s1> { ?s schema:name ?name }
    ";
    let result = support::query_sparql(&fluree, &ledger, self_union)
        .await
        .expect("self-union COUNT should succeed");
    let jsonld = result.to_jsonld(&ledger.snapshot).expect("to_jsonld");
    assert_eq!(normalize_rows(&jsonld), normalize_rows(&json!([[3]])));

    let two_graph = r"
        PREFIX schema: <http://schema.org/>
        SELECT (COUNT(*) AS ?c) FROM <urn:s1> FROM <urn:s2> { ?s schema:name ?name }
    ";
    let result = support::query_sparql(&fluree, &ledger, two_graph)
        .await
        .expect("union COUNT should succeed");
    let jsonld = result.to_jsonld(&ledger.snapshot).expect("to_jsonld");
    assert_eq!(normalize_rows(&jsonld), normalize_rows(&json!([[5]])));
}

/// (d2) Ground-pattern set-merge: a fully-constant pattern `{ <s> <p> <o> }`
/// emits the empty solution mapping with a zero-column schema even under forced
/// `EmitMask::ALL` (only variable positions form columns), so it can't be keyed
/// by the row-tuple dedup. The empty mapping is still a single set solution, so
/// `COUNT(*)` of a ground triple present in both members must be 1, not 2.
#[tokio::test]
async fn sparql_within_ledger_from_union_ground_pattern_count_is_set() {
    assert_index_defaults();
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger = seed_union_dataset(&fluree, "wl:main").await;

    let sparql = r#"
        PREFIX ex: <http://example.org/ns/>
        PREFIX schema: <http://schema.org/>
        SELECT (COUNT(*) AS ?c) FROM <urn:s1> FROM <urn:s2> { ex:x schema:name "Shared" }
    "#;
    let result = support::query_sparql(&fluree, &ledger, sparql)
        .await
        .expect("ground-pattern COUNT should succeed");
    let jsonld = result.to_jsonld(&ledger.snapshot).expect("to_jsonld");
    assert_eq!(normalize_rows(&jsonld), normalize_rows(&json!([[1]])));
}

/// (d3) A ground pattern that seeds a join must not multiply the join result by
/// the number of members holding the ground triple. The guard
/// `ex:x schema:name "Shared"` (present in both s1 and s2) contributes ONE empty
/// solution, so the joined `?s schema:name ?name` names are the plain set-merged
/// multiset, not doubled.
#[tokio::test]
async fn sparql_within_ledger_from_union_ground_seed_join_not_multiplied() {
    assert_index_defaults();
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger = seed_union_dataset(&fluree, "wl:main").await;

    let sparql = r#"
        PREFIX ex: <http://example.org/ns/>
        PREFIX schema: <http://schema.org/>
        SELECT ?name FROM <urn:s1> FROM <urn:s2>
        { ex:x schema:name "Shared" . ?s schema:name ?name }
    "#;
    let result = support::query_sparql(&fluree, &ledger, sparql)
        .await
        .expect("ground-seeded join should succeed");
    let jsonld = result.to_jsonld(&ledger.snapshot).expect("to_jsonld");
    // Same 5-row multiset as the guard-free union — NOT doubled to 10.
    assert_eq!(
        normalize_rows(&jsonld),
        normalize_rows(&json!([["A1"], ["B2"], ["Dup"], ["Dup"], ["Shared"]]))
    );
}

/// (e) `FROM NAMED` graphs are NOT merged: each named graph keeps its own
/// triples, so `GRAPH ?g` over two named graphs that share a triple yields that
/// triple once per graph. Set-merge dedup is scoped to the default union and
/// must leave named-graph semantics untouched.
#[tokio::test]
async fn sparql_within_ledger_from_named_union_not_merged() {
    assert_index_defaults();
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger = seed_union_dataset(&fluree, "wl:main").await;

    let sparql = r"
        PREFIX schema: <http://schema.org/>
        SELECT ?name FROM NAMED <urn:s1> FROM NAMED <urn:s2>
        { GRAPH ?g { ?s schema:name ?name } }
    ";
    let result = support::query_sparql(&fluree, &ledger, sparql)
        .await
        .expect("FROM NAMED GRAPH ?g should succeed");
    let jsonld = result.to_jsonld(&ledger.snapshot).expect("to_jsonld");
    // Every triple of both named graphs, unmerged: "Shared" and "Dup" appear
    // twice (once per graph), "A1" and "B2" once.
    assert_eq!(
        normalize_rows(&jsonld),
        normalize_rows(&json!([
            ["A1"],
            ["B2"],
            ["Dup"],
            ["Dup"],
            ["Shared"],
            ["Shared"]
        ]))
    );
}

/// (f) The no-FROM and single-FROM paths are byte-identical to before (no
/// dedup, no forced emit): a plain query sees the ledger default graph, and a
/// single `FROM` scopes to one graph with each triple once.
#[tokio::test]
async fn sparql_within_ledger_no_from_and_single_from_unaffected() {
    assert_index_defaults();
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger = seed_union_dataset(&fluree, "wl:main").await;

    // No FROM: the ledger's real default graph (only Alice).
    let no_from = r"
        PREFIX schema: <http://schema.org/>
        SELECT ?name { ?s schema:name ?name }
    ";
    let result = support::query_sparql(&fluree, &ledger, no_from)
        .await
        .expect("no-FROM query should succeed");
    let jsonld = result.to_jsonld(&ledger.snapshot).expect("to_jsonld");
    assert_eq!(normalize_rows(&jsonld), normalize_rows(&json!([["Alice"]])));

    // Single FROM: one graph, each triple once.
    let single_from = r"
        PREFIX schema: <http://schema.org/>
        SELECT ?name FROM <urn:s1> { ?s schema:name ?name }
    ";
    let result = support::query_sparql(&fluree, &ledger, single_from)
        .await
        .expect("single-FROM query should succeed");
    let jsonld = result.to_jsonld(&ledger.snapshot).expect("to_jsonld");
    assert_eq!(
        normalize_rows(&jsonld),
        normalize_rows(&json!([["A1"], ["Dup"], ["Shared"]]))
    );
}

/// (g) JSON-LD parity: the JSON-LD `from` array builds the same within-ledger
/// `DataSetDb` / `DatasetOperator` as SPARQL `FROM ... FROM ...`, so it enforces
/// the same set-merge — shared triple once, distinct-but-equal-valued triples
/// both kept. Mirrors `sparql_within_ledger_from_union_is_a_set`.
#[tokio::test]
async fn fql_within_ledger_from_union_is_a_set() {
    assert_index_defaults();
    let fluree = FlureeBuilder::memory().build_memory();
    let _ledger = seed_union_dataset(&fluree, "wl:main").await;

    let query = json!({
        "@context": {"schema": "http://schema.org/"},
        "from": [
            {"@id": "wl:main", "graph": "urn:s1"},
            {"@id": "wl:main", "graph": "urn:s2"}
        ],
        "select": "?name",
        "where": {"@id": "?s", "schema:name": "?name"}
    });

    let spec = DatasetSpec::from_json(&query).expect("parse dataset spec");
    assert_eq!(spec.default_graphs.len(), 2, "two default-union members");
    let dataset = fluree
        .build_dataset_view(&spec)
        .await
        .expect("build within-ledger union dataset");
    let result = fluree
        .query_dataset(&dataset, &query)
        .await
        .expect("union dataset query should succeed");
    let primary = dataset.primary().unwrap();
    let jsonld = result
        .to_jsonld(primary.snapshot.as_ref())
        .expect("to_jsonld");
    // Same multiset as the SPARQL twin: "Shared" once, "Dup" twice.
    assert_eq!(
        normalize_flat_results(&jsonld),
        normalize_flat_results(&json!(["A1", "B2", "Dup", "Dup", "Shared"]))
    );
}

/// Multi-FROM + OFFSET/LIMIT (#1483 review): the §13.2 set-merge happens at
/// scan time, BELOW the slice — so paging over a deduplicated union is stable
/// and never re-serves (or skips past) the collapsed duplicate.
#[tokio::test]
async fn sparql_within_ledger_from_union_offset_limit_pages_the_set() {
    assert_index_defaults();
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger = seed_union_dataset(&fluree, "wl-union-page:main").await;

    // Deduped, ordered union = A1, B2, Dup, Dup, Shared (ex:x collapses to
    // one row; ex:d1/ex:d2 are DISTINCT subjects sharing a value).
    let all = support::query_sparql(
        &fluree,
        &ledger,
        "PREFIX schema: <http://schema.org/> \
         SELECT ?name FROM <urn:s1> FROM <urn:s2> WHERE { ?s schema:name ?name } ORDER BY ?name ?s",
    )
    .await
    .expect("full union")
    .to_jsonld(&ledger.snapshot)
    .expect("to_jsonld");
    assert_eq!(
        all,
        json!([["A1"], ["B2"], ["Dup"], ["Dup"], ["Shared"]]),
        "set-merged union baseline"
    );

    // Page 2 of size 2 must be exactly rows 3-4 of the SET (both Dups) —
    // a bag would shift the page by the duplicated Shared row.
    let page = support::query_sparql(
        &fluree,
        &ledger,
        "PREFIX schema: <http://schema.org/> \
         SELECT ?name FROM <urn:s1> FROM <urn:s2> WHERE { ?s schema:name ?name } \
         ORDER BY ?name ?s OFFSET 2 LIMIT 2",
    )
    .await
    .expect("paged union")
    .to_jsonld(&ledger.snapshot)
    .expect("to_jsonld");
    assert_eq!(
        page,
        json!([["Dup"], ["Dup"]]),
        "OFFSET/LIMIT must slice the deduplicated sequence"
    );
}

/// Var-var multi-pattern join over the union where BOTH patterns carry the
/// cross-member duplicate and join on the shared subject (#1483 review): each
/// scan set-merges independently, so the join multiplicity is 1×1 — not the
/// 2×2 a bag union would produce.
#[tokio::test]
async fn sparql_within_ledger_from_union_var_var_join_is_set_merged() {
    assert_index_defaults();
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "wl-union-join:main";
    let ledger0 = genesis_ledger(&fluree, ledger_id).await;
    // ex:x carries BOTH properties in BOTH graphs — the worst case for
    // bag-union join inflation (2 copies × 2 copies = 4 rows).
    let trig = r#"
        @prefix ex: <http://example.org/ns/> .
        @prefix schema: <http://schema.org/> .

        GRAPH <urn:j1> {
            ex:x schema:name "Shared" .
            ex:x schema:jobTitle "Engineer" .
        }
        GRAPH <urn:j2> {
            ex:x schema:name "Shared" .
            ex:x schema:jobTitle "Engineer" .
        }
    "#;
    let ledger = fluree
        .stage_owned(ledger0)
        .upsert_turtle(trig)
        .execute()
        .await
        .expect("trig upsert")
        .ledger;

    let rows = support::query_sparql(
        &fluree,
        &ledger,
        "PREFIX schema: <http://schema.org/> \
         SELECT ?name ?title FROM <urn:j1> FROM <urn:j2> \
         WHERE { ?s schema:name ?name . ?s schema:jobTitle ?title }",
    )
    .await
    .expect("join over union")
    .to_jsonld(&ledger.snapshot)
    .expect("to_jsonld");
    assert_eq!(
        rows,
        json!([["Shared", "Engineer"]]),
        "both scans must set-merge independently: 1×1 join row, not 2×2"
    );
}

/// Seed mutual `schema:knows` edges — the shape that makes a join's right
/// triple bind nothing new (`?a knows ?b . ?b knows ?a`).
async fn seed_mutual_knows_ledger(fluree: &MemoryFluree, ledger_id: &str) -> MemoryLedger {
    let ledger0 = genesis_ledger(fluree, ledger_id).await;
    let insert = json!({
        "@context": {"ex": "http://example.org/ns/", "schema": "http://schema.org/"},
        "@graph": [
            {"@id": "ex:alice", "schema:knows": {"@id": "ex:bob"}},
            {"@id": "ex:bob", "schema:knows": {"@id": "ex:alice"}}
        ]
    });
    fluree
        .insert(ledger0, &insert)
        .await
        .expect("insert mutual knows")
        .ledger
}

/// A join whose right triple binds nothing new is evaluated as a membership
/// probe (`MembershipJoinOperator`) when the shape and cost gates allow. That
/// rewrite is keep/drop, which is only join-equivalent when a ground triple
/// matches at most once. Under #1469 the multi-member default union is a SET
/// (RDF merge, SPARQL §13.2): identical triples across members collapse to
/// one (see `dataset_multiple_default_graphs_set_merged_across_ledgers`), so
/// unioning a graph with identical content must leave the mutual-knows join
/// at its single-graph cardinality — not the pre-#1469 bag answer (8 = one
/// row per graph per side) and not the half-collapsed 4 the operator's
/// multi-graph guard was originally added against. That guard stays
/// load-bearing for multi-graph *named* scopes, where no set-dedup arms and
/// bag multiplicity is still the contract.
#[tokio::test]
async fn dataset_membership_shape_set_merges_identical_graphs() {
    assert_index_defaults();
    let fluree = FlureeBuilder::memory().build_memory();

    let _g1 = seed_mutual_knows_ledger(&fluree, "knows1:main").await;
    let _g2 = seed_mutual_knows_ledger(&fluree, "knows2:main").await;

    let query = json!({
        "@context": {"ex": "http://example.org/ns/", "schema": "http://schema.org/"},
        "select": ["?a", "?b"],
        "where": [
            {"@id": "?a", "schema:knows": "?b"},
            {"@id": "?b", "schema:knows": "?a"}
        ]
    });

    let one_spec = DatasetSpec::new().with_default(GraphSource::parse("knows1:main").unwrap());
    let one = fluree
        .build_dataset_view(&one_spec)
        .await
        .expect("single-graph dataset");
    let single_rows = fluree
        .query_dataset(&one, &query)
        .await
        .expect("single-graph query")
        .row_count();
    assert_eq!(
        single_rows, 2,
        "one graph: the mutual pair joins both ways (alice/bob, bob/alice)"
    );

    let two_spec = DatasetSpec::new()
        .with_default(GraphSource::parse("knows1:main").unwrap())
        .with_default(GraphSource::parse("knows2:main").unwrap());
    let two = fluree
        .build_dataset_view(&two_spec)
        .await
        .expect("two-graph dataset");
    let union_rows = fluree
        .query_dataset(&two, &query)
        .await
        .expect("two-graph query")
        .row_count();

    // The two members carry byte-identical triples, so the RDF merge is the
    // same set as either member alone: the join must see each triple once,
    // keeping the single-graph answer. 8 would be the pre-#1469 bag union;
    // 4 would be the membership keep/drop collapse over a bag.
    assert_eq!(
        union_rows, single_rows,
        "two identical default graphs RDF-merge to one triple set (§13.2); the join must not multiply"
    );
}

// =============================================================================
// HTTP ledger-endpoint dataset semantics (azure-chat#50)
//
// The HTTP ledger endpoint builds its own `DatasetSpec` from a SPARQL dataset
// clause (`ledger_scoped_sparql_dataset_spec` in fluree-db-server) and feeds it
// to `build_dataset_view`, so its semantics are pinned here — in the crate that
// owns the builder — as well as through the route itself in
// crates/fluree-db-server/tests/sparql_dataset_semantics.rs.
//
// The spec that endpoint builds for a within-ledger clause sets
// `identifier` = the ledger id (a loading detail) and `source_alias` = the
// graph IRI the user wrote. Registering both keys used to inject the ledger
// alias into the named-graph map pointing at the named graph's view, so
// `GRAPH ?g` enumerated it and doubled every solution.
// =============================================================================

const HTTP_DS_LEDGER: &str = "httpds:main";
const HTTP_DS_G1: &str = "http://ex.org/g1";
const HTTP_DS_G2: &str = "http://ex.org/g2";

/// One default-graph triple plus a two-triple named graph, so "empty default
/// graph" and "named graph enumerated once" are separately discriminating.
async fn seed_http_dataset_ledger(fluree: &MemoryFluree, ledger_id: &str) -> MemoryLedger {
    let ledger0 = genesis_ledger(fluree, ledger_id).await;
    let trig = r#"
        @prefix ex: <http://ex.org/> .

        ex:d1 ex:name "D" .

        <http://ex.org/g1> {
            ex:s1 ex:name "A" .
            ex:s2 ex:name "B" .
            ex:s1 ex:knows ex:s2 .
        }

        <http://ex.org/g2> {
            ex:s3 ex:name "C" .
        }
    "#;
    fluree
        .stage_owned(ledger0)
        .upsert_turtle(trig)
        .execute()
        .await
        .expect("trig upsert should succeed")
        .ledger
}

/// The spec the ledger endpoint builds for `FROM NAMED <g1>` with no `FROM`:
/// no default graph (SPARQL 1.1 §13.2) and one named source keyed by the IRI
/// the user wrote.
fn http_from_named_only_spec(graphs: &[&str]) -> DatasetSpec {
    let mut spec = DatasetSpec::new();
    for g in graphs {
        spec = spec.with_named(
            GraphSource::ledger(
                fluree_db_api::LedgerRef::parse(HTTP_DS_LEDGER)
                    .unwrap()
                    .with_graph(fluree_db_api::dataset::GraphSel::parse(g).unwrap()),
            )
            .with_alias(*g),
        );
    }
    spec
}

async fn http_ds_rows(dataset: &DataSetDb, fluree: &MemoryFluree, sparql: &str) -> Vec<JsonValue> {
    let result = fluree
        .query_dataset(dataset, sparql)
        .await
        .expect("query should succeed");
    let primary = dataset.primary().expect("primary view");
    let jsonld = result
        .to_jsonld(primary.snapshot.as_ref())
        .expect("to_jsonld");
    normalize_rows(&jsonld)
}

/// `FROM NAMED <g1>` + `GRAPH ?g` binds `?g` to the declared graph and nothing
/// else, once per solution. The ledger alias is not a named-graph key.
#[tokio::test]
async fn http_dataset_from_named_binds_only_declared_graph() {
    assert_index_defaults();
    let fluree = FlureeBuilder::memory().build_memory();
    let _ledger = seed_http_dataset_ledger(&fluree, HTTP_DS_LEDGER).await;

    let dataset = fluree
        .build_dataset_view(&http_from_named_only_spec(&[HTTP_DS_G1]))
        .await
        .expect("build_dataset_view should succeed");

    assert!(
        dataset.get_named(HTTP_DS_LEDGER).is_none(),
        "the ledger alias must not be registered as a named graph"
    );
    assert!(
        dataset.get_named(HTTP_DS_G1).is_some(),
        "the declared graph IRI is the dataset-local name"
    );

    let rows = http_ds_rows(
        &dataset,
        &fluree,
        r"
        PREFIX ex: <http://ex.org/>
        SELECT ?g ?n WHERE { GRAPH ?g { ?s ex:name ?n } }
        ",
    )
    .await;

    assert_eq!(
        rows.len(),
        2,
        "one solution per triple, not one per graph key"
    );
    // `?g` reads as the query's `ex:` prefix compacts it.
    for row in &rows {
        assert_eq!(
            row[0], "ex:g1",
            "?g must bind only the declared graph, got {row}"
        );
    }
}

/// Property-path form of the same shape: the single `ex:knows` edge comes back
/// once, not once per graph key.
#[tokio::test]
async fn http_dataset_from_named_property_path_not_doubled() {
    assert_index_defaults();
    let fluree = FlureeBuilder::memory().build_memory();
    let _ledger = seed_http_dataset_ledger(&fluree, HTTP_DS_LEDGER).await;

    let dataset = fluree
        .build_dataset_view(&http_from_named_only_spec(&[HTTP_DS_G1]))
        .await
        .expect("build_dataset_view should succeed");

    let rows = http_ds_rows(
        &dataset,
        &fluree,
        r"
        PREFIX ex: <http://ex.org/>
        SELECT ?x ?y WHERE { GRAPH ?g { ?x ex:knows+ ?y } }
        ",
    )
    .await;

    assert_eq!(rows.len(), 1, "the single knows edge is one solution");
}

/// N `FROM NAMED` clauses give exactly N graph bindings. The pre-fix shape
/// gave N+1, the extra key aliasing whichever clause was processed last.
#[tokio::test]
async fn http_dataset_two_from_named_give_two_bindings() {
    assert_index_defaults();
    let fluree = FlureeBuilder::memory().build_memory();
    let _ledger = seed_http_dataset_ledger(&fluree, HTTP_DS_LEDGER).await;

    let dataset = fluree
        .build_dataset_view(&http_from_named_only_spec(&[HTTP_DS_G1, HTTP_DS_G2]))
        .await
        .expect("build_dataset_view should succeed");

    assert!(
        dataset.get_named(HTTP_DS_LEDGER).is_none(),
        "the ledger alias must not be registered as a named graph"
    );

    let rows = http_ds_rows(
        &dataset,
        &fluree,
        r"
        PREFIX ex: <http://ex.org/>
        SELECT ?g ?n WHERE { GRAPH ?g { ?s ex:name ?n } }
        ",
    )
    .await;

    // g1 carries two names, g2 one — three solutions over exactly two graphs.
    assert_eq!(rows.len(), 3);
    let graphs: std::collections::BTreeSet<&str> = rows
        .iter()
        .map(|row| row[0].as_str().expect("?g"))
        .collect();
    assert_eq!(
        graphs,
        ["ex:g1", "ex:g2"].into_iter().collect(),
        "only the two declared graphs, no ledger-alias graph binding"
    );
}

/// `FROM NAMED` with no `FROM` leaves the default graph empty (§13.2), so a
/// pattern outside `GRAPH { }` matches nothing — the ledger's default-graph
/// triple ("D") must not leak in.
#[tokio::test]
async fn http_dataset_from_named_only_has_empty_default_graph() {
    assert_index_defaults();
    let fluree = FlureeBuilder::memory().build_memory();
    let _ledger = seed_http_dataset_ledger(&fluree, HTTP_DS_LEDGER).await;

    let dataset = fluree
        .build_dataset_view(&http_from_named_only_spec(&[HTTP_DS_G1]))
        .await
        .expect("build_dataset_view should succeed");

    let rows = http_ds_rows(
        &dataset,
        &fluree,
        r"
        PREFIX ex: <http://ex.org/>
        SELECT ?n WHERE { ?s ex:name ?n }
        ",
    )
    .await;

    assert!(
        rows.is_empty(),
        "empty default graph matches nothing, got {rows:?}"
    );
}

/// Under a dataset clause the ledger alias is not a graph name, so
/// `GRAPH <ledger-alias>` behaves like any unknown graph name: zero rows, no
/// error. Before the fix it resolved — to the *named* graph's triples.
///
/// Whether a dataset clause should let `GRAPH <ledger-alias>` address the
/// ledger's default graph is a deliberate feature decision, not something to
/// inherit by accident; D-2 keeps that spelling only on the no-dataset-clause
/// path.
#[tokio::test]
async fn http_dataset_graph_ledger_alias_is_an_unknown_graph_name() {
    assert_index_defaults();
    let fluree = FlureeBuilder::memory().build_memory();
    let _ledger = seed_http_dataset_ledger(&fluree, HTTP_DS_LEDGER).await;

    let dataset = fluree
        .build_dataset_view(&http_from_named_only_spec(&[HTTP_DS_G1]))
        .await
        .expect("build_dataset_view should succeed");

    let rows = http_ds_rows(
        &dataset,
        &fluree,
        r"
        PREFIX ex: <http://ex.org/>
        SELECT ?n WHERE { GRAPH <httpds:main> { ?s ex:name ?n } }
        ",
    )
    .await;

    assert!(
        rows.is_empty(),
        "an unnamed graph yields no solutions and no error, got {rows:?}"
    );
}

/// The spelling that still reaches the ledger's default graph under a dataset
/// clause: name it with `FROM`. This is the migration path for queries written
/// against the pre-4.1.4 fallback.
#[tokio::test]
async fn http_dataset_explicit_from_default_keeps_default_graph() {
    assert_index_defaults();
    let fluree = FlureeBuilder::memory().build_memory();
    let _ledger = seed_http_dataset_ledger(&fluree, HTTP_DS_LEDGER).await;

    let spec = DatasetSpec::new()
        .with_default(GraphSource::ledger(
            fluree_db_api::LedgerRef::parse(HTTP_DS_LEDGER).unwrap(),
        ))
        .with_named(
            GraphSource::ledger(
                fluree_db_api::LedgerRef::parse(HTTP_DS_LEDGER)
                    .unwrap()
                    .with_graph(fluree_db_api::dataset::GraphSel::parse(HTTP_DS_G1).unwrap()),
            )
            .with_alias(HTTP_DS_G1),
        );
    let dataset = fluree
        .build_dataset_view(&spec)
        .await
        .expect("build_dataset_view should succeed");

    let rows = http_ds_rows(
        &dataset,
        &fluree,
        r"
        PREFIX ex: <http://ex.org/>
        SELECT ?n WHERE { ?s ex:name ?n }
        ",
    )
    .await;

    assert_eq!(rows.len(), 1, "the default-graph triple, and only that");
}

// =============================================================================
// Typed dataset references: one resolver for every spelling
// =============================================================================

/// The names a within-ledger query returns, sorted.
async fn view_names(fluree: &MemoryFluree, ledger: &MemoryLedger, sparql: &str) -> Vec<JsonValue> {
    let result = support::query_sparql(fluree, ledger, sparql)
        .await
        .unwrap_or_else(|e| panic!("{sparql}: {e}"));
    normalize_rows(&result.to_jsonld(&ledger.snapshot).expect("to_jsonld"))
}

/// Every spelling of the ledger's own address names its default graph on a
/// within-ledger dataset: the short name, `name:branch`, and `urn:fluree:`.
/// The comparison is on the parsed id, not the text, so a short alias no
/// longer falls through to the cross-ledger rejection (#1512).
#[tokio::test]
async fn sparql_within_ledger_from_accepts_every_spelling_of_the_ledger() {
    assert_index_defaults();
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger = seed_within_ledger_dataset(&fluree, "wl:main").await;

    for from in ["wl", "wl:main", "urn:fluree:wl", "urn:fluree:wl:main"] {
        let sparql = format!(
            "PREFIX schema: <http://schema.org/> \
             SELECT ?name FROM <{from}> {{ ?s schema:name ?name }}"
        );
        assert_eq!(
            view_names(&fluree, &ledger, &sparql).await,
            normalize_rows(&json!([["Alice"]])),
            "FROM <{from}>"
        );
    }
}

/// A graph named through the ledger's address (`L#<iri>`) resolves on the
/// view path exactly as the bare IRI does; the CLI's local route answers
/// through this path (#1512).
#[tokio::test]
async fn sparql_within_ledger_from_names_a_graph_through_the_address() {
    assert_index_defaults();
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger = seed_within_ledger_dataset(&fluree, "wl:main").await;

    for from in [
        "wl:main#urn:g1",
        "wl#urn:g1",
        "urn:fluree:wl:main#urn:g1",
        "urn:g1",
    ] {
        let sparql = format!(
            "PREFIX schema: <http://schema.org/> \
             SELECT ?name FROM <{from}> {{ ?s schema:name ?name }}"
        );
        assert_eq!(
            view_names(&fluree, &ledger, &sparql).await,
            normalize_rows(&json!([["Bob"]])),
            "FROM <{from}>"
        );
    }
}

/// What a within-ledger clause cannot resolve is a typed caller error, never
/// an internal one: another ledger is a 400 that names the fix, a graph the
/// ledger does not have is a 404, and a pin (one view is one snapshot) is a
/// 400.
#[tokio::test]
async fn sparql_within_ledger_from_rejections_are_typed() {
    assert_index_defaults();
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger = seed_within_ledger_dataset(&fluree, "wl:main").await;

    for (from, status, needle) in [
        ("other:main", 400, "names ledger 'other:main'"),
        ("wl:dev", 400, "names ledger 'wl:dev'"),
        // Lexically both a graph IRI and an address: not a graph here, so the
        // address reading (ledger `urn`, branch `nope`) is what it names.
        ("urn:nope", 400, "is not a graph of this ledger"),
        ("urn:ex:nope", 404, "names no graph"),
        ("http://ex.org/nope", 404, "names no graph"),
        ("wl:main#urn:ex:nope", 404, "names no graph"),
        ("wl:main@t:1", 400, "pins a time"),
    ] {
        let sparql = format!("SELECT ?s FROM <{from}> WHERE {{ ?s ?p ?o }}");
        let err = support::query_sparql(&fluree, &ledger, &sparql)
            .await
            .expect_err(&format!("FROM <{from}> must be refused"));
        assert_eq!(err.status_code(), status, "FROM <{from}>: {err}");
        assert!(err.to_string().contains(needle), "FROM <{from}>: {err}");
    }
}

/// Seed `nm:main` over two commits: Alice at t=1, Dave added at t=2.
async fn seed_two_commit_ledger(fluree: &MemoryFluree) {
    let ledger = genesis_ledger(fluree, "nm:main").await;
    let ledger = fluree
        .insert(
            ledger,
            &json!({"@id": "http://example.org/ns/alice", "http://schema.org/name": "Alice"}),
        )
        .await
        .expect("t=1")
        .ledger;
    fluree
        .insert(
            ledger,
            &json!({"@id": "http://example.org/ns/dave", "http://schema.org/name": "Dave"}),
        )
        .await
        .expect("t=2");
}

/// `(g, name)` pairs of a connection query, sorted.
async fn connection_graph_names(fluree: &MemoryFluree, sparql: &str) -> Vec<(String, String)> {
    let result = fluree
        .query_from()
        .sparql(sparql)
        .format(fluree_db_api::FormatterConfig::sparql_json())
        .execute_formatted()
        .await
        .unwrap_or_else(|e| panic!("{sparql}: {e}"));
    let mut rows: Vec<(String, String)> = result["results"]["bindings"]
        .as_array()
        .expect("bindings")
        .iter()
        .map(|b| {
            (
                b["g"]["value"].as_str().unwrap_or_default().to_string(),
                b["name"]["value"].as_str().unwrap().to_string(),
            )
        })
        .collect();
    rows.sort();
    rows
}

/// A pinned `FROM NAMED` member is named as written, pin included, so
/// `GRAPH <L@t:1>` matches it and two pins of one ledger are two members
/// with two `?g` bindings. Its old, time-stripped name still answers
/// `GRAPH <L>` while exactly one member claims it, and is refused once two
/// do (it used to read nothing).
#[tokio::test]
async fn pinned_from_named_members_are_named_as_written() {
    assert_index_defaults();
    let fluree = FlureeBuilder::memory().build_memory();
    seed_two_commit_ledger(&fluree).await;
    let q = |dataset: &str, graph: &str| {
        format!(
            "PREFIX schema: <http://schema.org/> SELECT ?g ?name {dataset} \
             WHERE {{ BIND({graph} AS ?g) GRAPH {graph} {{ ?s schema:name ?name }} }}"
        )
    };
    let pair = |g: &str, n: &str| (g.to_string(), n.to_string());

    // Two pins, two members, each bound by its own name.
    let sparql = "PREFIX schema: <http://schema.org/> SELECT ?g ?name \
                  FROM NAMED <nm:main@t:1> FROM NAMED <nm:main@t:2> \
                  WHERE { GRAPH ?g { ?s schema:name ?name } }";
    assert_eq!(
        connection_graph_names(&fluree, sparql).await,
        vec![
            pair("nm:main@t:1", "Alice"),
            pair("nm:main@t:2", "Alice"),
            pair("nm:main@t:2", "Dave"),
        ]
    );

    // The written name addresses the member.
    let sparql = q("FROM NAMED <nm:main@t:1>", "<nm:main@t:1>");
    assert_eq!(
        connection_graph_names(&fluree, &sparql).await,
        vec![pair("nm:main@t:1", "Alice")]
    );

    // The time-stripped name still answers while one member claims it...
    let sparql = q("FROM NAMED <nm:main@t:1>", "<nm:main>");
    assert_eq!(
        connection_graph_names(&fluree, &sparql).await,
        vec![pair("nm:main", "Alice")]
    );

    // ...and is refused once two do: it could mean either.
    let sparql = q(
        "FROM NAMED <nm:main@t:1> FROM NAMED <nm:main@t:2>",
        "<nm:main>",
    );
    let err = connection_query_error(&fluree, &sparql).await;
    assert_eq!(err.status_code(), 400, "{err}");
    assert!(
        err.to_string()
            .contains("GRAPH <nm:main> could mean <nm:main@t:1> or <nm:main@t:2>"),
        "{err}"
    );
}

/// The error a connection SPARQL query is refused with.
async fn connection_query_error(fluree: &MemoryFluree, sparql: &str) -> fluree_db_api::ApiError {
    fluree
        .query_from()
        .sparql(sparql)
        .format(fluree_db_api::FormatterConfig::sparql_json())
        .execute_formatted()
        .await
        .expect_err(sparql)
}

/// The error a connection JSON-LD query is refused with.
async fn connection_jsonld_error(
    fluree: &MemoryFluree,
    query: &JsonValue,
) -> fluree_db_api::ApiError {
    fluree
        .query_from()
        .jsonld(query)
        .execute_formatted()
        .await
        .expect_err(&query.to_string())
}

/// `(g, name)` pairs of a connection JSON-LD query selecting `?g` and
/// `?name`, sorted.
async fn connection_jsonld_graph_names(
    fluree: &MemoryFluree,
    query: &JsonValue,
) -> Vec<(String, String)> {
    let rows = fluree
        .query_from()
        .jsonld(query)
        .execute_formatted()
        .await
        .unwrap_or_else(|e| panic!("{query}: {e}"));
    let text = |v: &JsonValue| {
        v.as_str()
            .or_else(|| v["@id"].as_str())
            .unwrap_or_else(|| panic!("{query}: {v}"))
            .to_string()
    };
    let mut pairs: Vec<(String, String)> = rows
        .as_array()
        .expect("rows")
        .iter()
        .map(|row| (text(&row[0]), text(&row[1])))
        .collect();
    pairs.sort();
    pairs
}

/// Seed `sp:main`: Alice in the default graph and Gina in `<http://ex.org/g>`
/// at t=1, Dave in the default graph at t=2; then branch `sp:dev` at t=2.
/// Returns t=1's commit digest.
async fn seed_spelled_ledger(fluree: &MemoryFluree) -> String {
    let trig = r#"
        @prefix ex: <http://example.org/ns/> .
        @prefix schema: <http://schema.org/> .
        ex:alice schema:name "Alice" .
        GRAPH <http://ex.org/g> { ex:gina schema:name "Gina" . }
    "#;
    let t1 = fluree
        .stage_owned(genesis_ledger(fluree, "sp:main").await)
        .upsert_turtle(trig)
        .execute()
        .await
        .expect("t=1");
    let commit = t1.receipt.commit_id.address_digest();
    fluree
        .insert(
            t1.ledger,
            &json!({"@id": "http://example.org/ns/dave", "http://schema.org/name": "Dave"}),
        )
        .await
        .expect("t=2");
    fluree
        .create_branch("sp", "dev", None, None)
        .await
        .expect("branch sp:dev");
    commit
}

/// The `schema:name`s `GRAPH <graph>` reads over the connection dataset
/// `FROM NAMED <member>`, sorted. SPARQL and JSON-LD (`fromNamed` with a
/// `["graph", …]` pattern) share one IR, so both run and must agree.
async fn names_read_through(fluree: &MemoryFluree, member: &str, graph: &str) -> Vec<String> {
    let sparql = format!(
        "PREFIX schema: <http://schema.org/> SELECT ?name FROM NAMED <{member}> \
         WHERE {{ GRAPH <{graph}> {{ ?s schema:name ?name }} }}"
    );
    let rows = fluree
        .query_from()
        .sparql(&sparql)
        .format(fluree_db_api::FormatterConfig::sparql_json())
        .execute_formatted()
        .await
        .unwrap_or_else(|e| panic!("{sparql}: {e}"));
    let mut from_sparql: Vec<String> = rows["results"]["bindings"]
        .as_array()
        .expect("bindings")
        .iter()
        .map(|b| b["name"]["value"].as_str().unwrap().to_string())
        .collect();
    from_sparql.sort();

    let query = json!({
        "@context": {"schema": "http://schema.org/"},
        "fromNamed": [member],
        "select": ["?name"],
        "where": [["graph", graph, {"@id": "?s", "schema:name": "?name"}]]
    });
    let rows = fluree
        .query_from()
        .jsonld(&query)
        .execute_formatted()
        .await
        .unwrap_or_else(|e| panic!("{query}: {e}"));
    let mut from_jsonld: Vec<String> = rows
        .as_array()
        .expect("rows")
        .iter()
        .map(|row| {
            let v = row.as_array().and_then(|r| r.first()).unwrap_or(row);
            v.as_str().unwrap().to_string()
        })
        .collect();
    from_jsonld.sort();

    assert_eq!(
        from_sparql, from_jsonld,
        "FROM NAMED <{member}> GRAPH <{graph}>: SPARQL and JSON-LD disagree"
    );
    from_sparql
}

/// Two spellings of one ledger address name one dataset member: `GRAPH` (or
/// `["graph", …]`) reaches the `FROM NAMED` / `fromNamed` member whose name
/// spells the same address, however either spells it — a bare name or
/// `:main`, the `urn:fluree:` wrapper, `#default`, a `@t:` or `@commit:` pin,
/// `@iso:` for `@time:`, a `#<graph>`, a branch other than `main`. Unless both
/// sides were spelled alike, the pattern used to match nothing, silently.
#[tokio::test]
async fn every_spelling_of_a_named_members_address_reaches_it() {
    assert_index_defaults();
    let fluree = FlureeBuilder::memory().build_memory();
    let commit = seed_spelled_ledger(&fluree).await;
    let c = &commit[..12];
    let at_t1: &[&str] = &["Alice"];
    let head: &[&str] = &["Alice", "Dave"];
    let in_g: &[&str] = &["Gina"];
    let iso = "2100-01-01T00:00:00Z";
    let cases: Vec<(String, String, &[&str])> = vec![
        ("sp@t:1".into(), "sp@t:1".into(), at_t1),
        ("sp@t:1".into(), "sp:main@t:1".into(), at_t1),
        ("sp:main@t:1".into(), "sp@t:1".into(), at_t1),
        ("sp:main@t:1".into(), "urn:fluree:sp:main@t:1".into(), at_t1),
        ("urn:fluree:sp@t:1".into(), "sp:main@t:1".into(), at_t1),
        ("sp".into(), "sp:main".into(), head),
        ("sp:main".into(), "sp".into(), head),
        ("sp:main".into(), "urn:fluree:sp:main".into(), head),
        ("sp:main".into(), "sp:main#default".into(), head),
        (
            format!("sp@commit:{c}"),
            format!("sp:main@commit:{c}"),
            at_t1,
        ),
        (
            format!("sp:main@commit:{c}"),
            format!("sp@commit:{c}"),
            at_t1,
        ),
        (format!("sp:main@iso:{iso}"), format!("sp@time:{iso}"), head),
        (
            "sp#http://ex.org/g".into(),
            "sp:main#http://ex.org/g".into(),
            in_g,
        ),
        (
            "sp:main#http://ex.org/g".into(),
            "sp#http://ex.org/g".into(),
            in_g,
        ),
        (
            "sp@t:1#http://ex.org/g".into(),
            "urn:fluree:sp:main@t:1#http://ex.org/g".into(),
            in_g,
        ),
        ("sp:dev@t:2".into(), "urn:fluree:sp:dev@t:2".into(), head),
        ("sp:dev".into(), "sp:dev#default".into(), head),
        // A pinned member still answers to its address with no time, now in
        // any spelling of it.
        ("sp@t:1".into(), "sp".into(), at_t1),
        ("sp@t:1".into(), "sp:main".into(), at_t1),
        ("sp@t:1".into(), "urn:fluree:sp:main".into(), at_t1),
    ];
    for (member, graph, expected) in &cases {
        assert_eq!(
            names_read_through(&fluree, member, graph).await,
            expected
                .iter()
                .map(|s| (*s).to_string())
                .collect::<Vec<_>>(),
            "FROM NAMED <{member}> GRAPH <{graph}>"
        );
    }

    // Another spelling reaches its member only: not another branch, time or
    // graph of the same ledger.
    for (member, graph) in [
        ("sp@t:1", "sp:main@t:2"),
        ("sp", "sp:dev"),
        ("sp", "sp#http://ex.org/g"),
        ("sp#http://ex.org/g", "sp"),
    ] {
        assert!(
            names_read_through(&fluree, member, graph).await.is_empty(),
            "FROM NAMED <{member}> GRAPH <{graph}> reads another member's graph"
        );
    }
}

/// Another spelling reaches a member without making it a second member:
/// `GRAPH ?g` lists it once, by its name as written, and a `?g` bound before
/// the pattern (`VALUES`) reaches it by any spelling, as a constant does.
#[tokio::test]
async fn a_spelling_is_no_second_member() {
    assert_index_defaults();
    let fluree = FlureeBuilder::memory().build_memory();
    seed_spelled_ledger(&fluree).await;
    let pair = |g: &str, n: &str| (g.to_string(), n.to_string());

    let sparql = "PREFIX schema: <http://schema.org/> SELECT ?g ?name \
                  FROM NAMED <sp@t:1> WHERE { GRAPH ?g { ?s schema:name ?name } }";
    assert_eq!(
        connection_graph_names(&fluree, sparql).await,
        vec![pair("sp@t:1", "Alice")]
    );

    let sparql = "PREFIX schema: <http://schema.org/> SELECT ?g ?name FROM NAMED <sp@t:1> \
                  WHERE { VALUES ?g { <urn:fluree:sp:main@t:1> } GRAPH ?g { ?s schema:name ?name } }";
    assert_eq!(
        connection_graph_names(&fluree, sparql).await,
        vec![pair("urn:fluree:sp:main@t:1", "Alice")]
    );

    // JSON-LD twin of the bound `?g`.
    let query = json!({
        "@context": {"schema": "http://schema.org/"},
        "fromNamed": ["sp@t:1"],
        "select": ["?name"],
        "values": ["?g", [{"@id": "urn:fluree:sp:main@t:1"}]],
        "where": [["graph", "?g", {"@id": "?s", "schema:name": "?name"}]]
    });
    let rows = fluree
        .query_from()
        .jsonld(&query)
        .execute_formatted()
        .await
        .expect("JSON-LD bound ?g");
    assert_eq!(rows, json!([["Alice"]]));
}

/// When a spelling could name either of two members, a member's own name
/// decides first: a member named `L` outright is what `L:main` names, not a
/// pinned `L:main@t:1` that also claims the address with no time. (Before
/// spellings were compared, the pinned member answered to its text minus the
/// pin, `L:main`, so `GRAPH <L:main>` read it at t=1.) Two names that spell
/// one address and pin are one member, which every spelling reaches.
#[tokio::test]
async fn a_members_own_address_outranks_a_pins_claim() {
    assert_index_defaults();
    let fluree = FlureeBuilder::memory().build_memory();
    seed_spelled_ledger(&fluree).await;
    let names = |dataset: &str, graph: &str| {
        format!(
            "PREFIX schema: <http://schema.org/> SELECT ?g ?name {dataset} \
             WHERE {{ BIND(<{graph}> AS ?g) GRAPH <{graph}> {{ ?s schema:name ?name }} }}"
        )
    };
    let pair = |g: &str, n: &str| (g.to_string(), n.to_string());

    for dataset in [
        "FROM NAMED <sp:main@t:1> FROM NAMED <sp>",
        "FROM NAMED <sp@t:1> FROM NAMED <sp>",
    ] {
        assert_eq!(
            connection_graph_names(&fluree, &names(dataset, "sp:main")).await,
            vec![pair("sp:main", "Alice"), pair("sp:main", "Dave")],
            "{dataset}"
        );
    }

    let both = "FROM NAMED <sp@t:1> FROM NAMED <sp:main@t:1>";
    for graph in ["sp@t:1", "sp:main@t:1", "urn:fluree:sp@t:1", "sp"] {
        assert_eq!(
            connection_graph_names(&fluree, &names(both, graph)).await,
            vec![pair(graph, "Alice")],
            "{both} GRAPH <{graph}>"
        );
    }
}

/// Members that read one address at one time under one per-source policy are
/// one member, however each spells it: the dataset keeps the first and names it
/// as the first is written, so `GRAPH ?g` binds each solution once, as it does
/// for a member written twice alike, and every spelling reaches it. A
/// different time or per-source policy makes a second member.
#[tokio::test]
async fn two_spellings_of_one_member_are_one_member() {
    assert_index_defaults();
    let fluree = FlureeBuilder::memory().build_memory();
    seed_spelled_ledger(&fluree).await;
    let pair = |g: &str, n: &str| (g.to_string(), n.to_string());
    let head = |g: &str| vec![pair(g, "Alice"), pair(g, "Dave")];

    for (members, expected) in [
        (vec!["sp", "sp"], head("sp")),
        (vec!["sp", "sp:main"], head("sp")),
        (vec!["sp:main", "urn:fluree:sp:main", "sp"], head("sp:main")),
        (
            vec!["sp@t:1", "urn:fluree:sp:main@t:1"],
            vec![pair("sp@t:1", "Alice")],
        ),
        (
            vec!["sp:main#http://ex.org/g", "sp#http://ex.org/g"],
            vec![pair("sp:main#http://ex.org/g", "Gina")],
        ),
    ] {
        let dataset: String = members
            .iter()
            .map(|m| format!("FROM NAMED <{m}> "))
            .collect();
        let sparql = format!(
            "PREFIX schema: <http://schema.org/> SELECT ?g ?name {dataset}\
             WHERE {{ GRAPH ?g {{ ?s schema:name ?name }} }}"
        );
        assert_eq!(
            connection_graph_names(&fluree, &sparql).await,
            expected,
            "{sparql}"
        );
        let query = json!({
            "@context": {"schema": "http://schema.org/"},
            "fromNamed": members,
            "select": ["?g", "?name"],
            "where": [["graph", "?g", {"@id": "?s", "schema:name": "?name"}]]
        });
        assert_eq!(
            connection_jsonld_graph_names(&fluree, &query).await,
            expected,
            "{query}"
        );
        // Every spelling, the merged one's included, reaches the one member.
        for graph in &members {
            let sparql = format!(
                "PREFIX schema: <http://schema.org/> SELECT ?g ?name {dataset}\
                 WHERE {{ BIND(<{graph}> AS ?g) GRAPH <{graph}> {{ ?s schema:name ?name }} }}"
            );
            assert_eq!(
                connection_graph_names(&fluree, &sparql).await.len(),
                expected.len(),
                "{sparql}"
            );
        }
    }

    // JSON-LD can give a member's time in a key: `{"@id": "sp", "t": 1}` and
    // `"sp:main@t:1"` read one address at one time.
    let query = json!({
        "@context": {"schema": "http://schema.org/"},
        "fromNamed": [{"@id": "sp", "t": 1}, "sp:main@t:1"],
        "select": ["?g", "?name"],
        "where": [["graph", "?g", {"@id": "?s", "schema:name": "?name"}]]
    });
    assert_eq!(
        connection_jsonld_graph_names(&fluree, &query).await,
        vec![pair("sp", "Alice")]
    );

    // A per-source policy, or a different time, makes a second member, bound
    // under its own name.
    for (members, expected) in [
        (
            json!(["sp@t:1", {"@id": "sp:main@t:1", "policy": {"default-allow": true}}]),
            vec![pair("sp:main@t:1", "Alice"), pair("sp@t:1", "Alice")],
        ),
        (
            json!([{"@id": "sp", "t": 1}, "sp:main@t:2"]),
            vec![
                pair("sp", "Alice"),
                pair("sp:main@t:2", "Alice"),
                pair("sp:main@t:2", "Dave"),
            ],
        ),
    ] {
        let query = json!({
            "@context": {"schema": "http://schema.org/"},
            "fromNamed": members,
            "select": ["?g", "?name"],
            "where": [["graph", "?g", {"@id": "?s", "schema:name": "?name"}]]
        });
        assert_eq!(
            connection_jsonld_graph_names(&fluree, &query).await,
            expected,
            "{query}"
        );
    }
}

/// What `GRAPH <graph>` reads: the sorted `schema:name`s, or the status the
/// query is refused with.
type GraphOutcome = Result<Vec<String>, u16>;

/// A JSON-LD `fromNamed` value, its SPARQL dataset-clause twin, and what each
/// `GRAPH` name reads over either.
type DatasetTwinCase<'a> = (JsonValue, &'a str, Vec<(&'a str, GraphOutcome)>);

/// What `GRAPH <graph>` reads over a connection dataset. `dataset` is a
/// SPARQL dataset clause, or a JSON-LD `fromNamed` value.
async fn graph_outcome(
    fluree: &MemoryFluree,
    dataset: Result<&str, &JsonValue>,
    graph: &str,
) -> GraphOutcome {
    let rows = match dataset {
        Ok(clause) => {
            let sparql = format!(
                "PREFIX schema: <http://schema.org/> SELECT ?name {clause} \
                 WHERE {{ GRAPH <{graph}> {{ ?s schema:name ?name }} }}"
            );
            let result = fluree
                .query_from()
                .sparql(&sparql)
                .format(fluree_db_api::FormatterConfig::sparql_json())
                .execute_formatted()
                .await
                .map_err(|e| e.status_code())?;
            result["results"]["bindings"]
                .as_array()
                .expect("bindings")
                .iter()
                .map(|b| b["name"]["value"].as_str().unwrap().to_string())
                .collect::<Vec<_>>()
        }
        Err(from_named) => {
            let query = json!({
                "@context": {"schema": "http://schema.org/"},
                "fromNamed": from_named,
                "select": ["?name"],
                "where": [["graph", graph, {"@id": "?s", "schema:name": "?name"}]]
            });
            let rows = fluree
                .query_from()
                .jsonld(&query)
                .execute_formatted()
                .await
                .map_err(|e| e.status_code())?;
            rows.as_array()
                .expect("rows")
                .iter()
                .map(|row| {
                    let v = row.as_array().and_then(|r| r.first()).unwrap_or(row);
                    v.as_str().unwrap().to_string()
                })
                .collect()
        }
    };
    let mut rows = rows;
    rows.sort();
    Ok(rows)
}

/// A JSON-LD member's `graph` and `t` / `at` keys are part of the address it
/// answers to, as the same graph and pin written into its `@id` are:
/// `{"@id": "sp", "graph": "http://ex.org/g"}` is `sp#http://ex.org/g` and
/// `{"@id": "sp", "t": 1}` is `sp@t:1`. Each object form reads, by every
/// spelling of its address, what its SPARQL `FROM NAMED` text twin reads. The
/// address index used to read only the `@id`, so `GRAPH <sp#http://ex.org/g>`
/// read nothing, `{"@id": "sp", "graph": …}` beside `"sp:main"` made
/// `GRAPH <urn:fluree:sp:main>` a 400 naming both, and `{"@id": "sp", "t": 1}`
/// beside `"sp@t:2"` let `GRAPH <sp:main>` read t=1 where the SPARQL twin
/// refuses it. (A member's own `@id` stays its name, so `GRAPH <sp>` reads
/// the member written `{"@id": "sp", …}` itself, and is left out here.)
#[tokio::test]
async fn an_object_members_graph_and_time_keys_are_part_of_its_address() {
    assert_index_defaults();
    let fluree = FlureeBuilder::memory().build_memory();
    seed_spelled_ledger(&fluree).await;
    let names =
        |names: &[&str]| -> GraphOutcome { Ok(names.iter().map(|n| (*n).to_string()).collect()) };
    let head = names(&["Alice", "Dave"]);
    let in_g = names(&["Gina"]);
    let at_t1 = names(&["Alice"]);
    let cases: Vec<DatasetTwinCase> = vec![
        (
            json!([{"@id": "sp", "graph": "http://ex.org/g"}, "sp:main"]),
            "FROM NAMED <sp#http://ex.org/g> FROM NAMED <sp:main>",
            vec![
                ("urn:fluree:sp:main", head.clone()),
                ("sp:main", head.clone()),
                ("sp#http://ex.org/g", in_g.clone()),
                ("urn:fluree:sp:main#http://ex.org/g", in_g.clone()),
            ],
        ),
        (
            json!([{"@id": "sp", "t": 1}]),
            "FROM NAMED <sp@t:1>",
            vec![
                ("sp@t:1", at_t1.clone()),
                ("urn:fluree:sp:main@t:1", at_t1.clone()),
                ("sp:main", at_t1.clone()),
                ("sp:main@t:2", names(&[])),
            ],
        ),
        (
            json!([{"@id": "sp", "at": "t:1"}]),
            "FROM NAMED <sp@t:1>",
            vec![
                ("sp:main@t:1", at_t1.clone()),
                ("urn:fluree:sp:main", at_t1.clone()),
            ],
        ),
        (
            json!([{"@id": "sp", "graph": "http://ex.org/g", "t": 1}]),
            "FROM NAMED <sp@t:1#http://ex.org/g>",
            vec![
                ("sp:main@t:1#http://ex.org/g", in_g.clone()),
                ("sp#http://ex.org/g", in_g.clone()),
                ("sp:main", names(&[])),
            ],
        ),
        (
            json!([{"@id": "sp", "t": 1}, "sp@t:2"]),
            "FROM NAMED <sp@t:1> FROM NAMED <sp@t:2>",
            vec![
                ("sp:main", Err(400)),
                ("urn:fluree:sp:main", Err(400)),
                ("sp:main@t:1", at_t1.clone()),
                ("sp:main@t:2", head.clone()),
            ],
        ),
    ];
    for (from_named, clause, graphs) in &cases {
        for (graph, expected) in graphs {
            assert_eq!(
                &graph_outcome(&fluree, Err(from_named), graph).await,
                expected,
                "fromNamed {from_named} GRAPH <{graph}>"
            );
            assert_eq!(
                &graph_outcome(&fluree, Ok(clause), graph).await,
                expected,
                "{clause} GRAPH <{graph}>"
            );
        }
    }
}

/// A `GRAPH` name the dataset's naming rules give to two or more members is
/// refused with a 400 naming them, rather than read as an empty graph: two
/// pins claim one address with no time, however each spells it, or two members
/// spell one address with different per-source options. The name is checked
/// when the query is planned, so a block that would never run is refused too.
/// Each member's own name, and any other spelling of it, still reads it; a name
/// that reaches no member still reads an empty graph (SPARQL 1.1 §18.6); and a
/// `?g` a row binds to the contested name reads nothing.
#[tokio::test]
async fn a_graph_name_two_members_claim_is_refused() {
    assert_index_defaults();
    let fluree = FlureeBuilder::memory().build_memory();
    let commit = seed_spelled_ledger(&fluree).await;
    let c = &commit[..12];
    let q = |dataset: &str, graph: &str| {
        format!(
            "PREFIX schema: <http://schema.org/> SELECT ?g ?name {dataset} \
             WHERE {{ BIND(<{graph}> AS ?g) GRAPH <{graph}> {{ ?s schema:name ?name }} }}"
        )
    };
    let pair = |g: &str, n: &str| (g.to_string(), n.to_string());
    let three = format!(
        "FROM NAMED <sp@t:1> FROM NAMED <sp:main@t:2> FROM NAMED <urn:fluree:sp@commit:{c}>"
    );
    let three_members = format!("<sp@t:1>, <sp:main@t:2> or <urn:fluree:sp@commit:{c}>");

    for (dataset, claimants) in [
        (
            "FROM NAMED <sp@t:1> FROM NAMED <sp:main@t:2>",
            "<sp@t:1> or <sp:main@t:2>",
        ),
        (
            "FROM NAMED <sp@t:1> FROM NAMED <sp@t:2>",
            "<sp@t:1> or <sp@t:2>",
        ),
        (three.as_str(), three_members.as_str()),
    ] {
        for graph in ["sp", "sp:main", "urn:fluree:sp:main"] {
            let err = connection_query_error(&fluree, &q(dataset, graph)).await;
            assert_eq!(err.status_code(), 400, "{dataset} GRAPH <{graph}>: {err}");
            let expected = format!(
                "GRAPH <{graph}> could mean {claimants}; name one as the dataset clause wrote it"
            );
            assert!(
                err.to_string().contains(&expected),
                "{dataset} GRAPH <{graph}>: {err}"
            );
        }
    }

    let two_pins = "FROM NAMED <sp@t:1> FROM NAMED <sp:main@t:2>";
    // Refused at plan time: inside an OPTIONAL that might never run, too.
    let err = connection_query_error(
        &fluree,
        &format!(
            "PREFIX schema: <http://schema.org/> SELECT ?name {two_pins} \
             WHERE {{ OPTIONAL {{ GRAPH <sp> {{ ?s schema:name ?name }} }} }}"
        ),
    )
    .await;
    assert_eq!(err.status_code(), 400, "{err}");

    // A member's own name, or another spelling of it, reads that member.
    for (graph, expected) in [
        ("sp@t:1", vec![pair("sp@t:1", "Alice")]),
        (
            "urn:fluree:sp:main@t:1",
            vec![pair("urn:fluree:sp:main@t:1", "Alice")],
        ),
        (
            "sp:main@t:2",
            vec![pair("sp:main@t:2", "Alice"), pair("sp:main@t:2", "Dave")],
        ),
        // A name no member answers to reads an empty graph.
        ("sp:dev", vec![]),
    ] {
        assert_eq!(
            connection_graph_names(&fluree, &q(two_pins, graph)).await,
            expected,
            "{two_pins} GRAPH <{graph}>"
        );
    }

    // A `?g` bound at run time can't be refused before the query runs: it
    // reads nothing.
    let sparql = format!(
        "PREFIX schema: <http://schema.org/> SELECT ?g ?name {two_pins} \
         WHERE {{ VALUES ?g {{ <sp> }} GRAPH ?g {{ ?s schema:name ?name }} }}"
    );
    assert!(connection_graph_names(&fluree, &sparql).await.is_empty());

    // JSON-LD: the same two pins, and two members whose `@id`s spell one
    // address with different times (`t` keys) or policies.
    for (from_named, graph, claimants) in [
        (
            json!(["sp@t:1", "sp:main@t:2"]),
            "sp:main",
            "<sp@t:1> or <sp:main@t:2>",
        ),
        (
            json!([{"@id": "sp", "t": 1}, {"@id": "sp:main", "t": 2}]),
            "urn:fluree:sp:main",
            "<sp> or <sp:main>",
        ),
        (
            json!(["sp@t:1", {"@id": "sp:main@t:1", "policy": {"default-allow": true}}]),
            "urn:fluree:sp@t:1",
            "<sp@t:1> or <sp:main@t:1>",
        ),
    ] {
        let query = json!({
            "@context": {"schema": "http://schema.org/"},
            "fromNamed": from_named,
            "select": ["?name"],
            "where": [["graph", graph, {"@id": "?s", "schema:name": "?name"}]]
        });
        let err = connection_jsonld_error(&fluree, &query).await;
        assert_eq!(err.status_code(), 400, "{query}: {err}");
        assert!(
            err.to_string()
                .contains(&format!("GRAPH <{graph}> could mean {claimants}")),
            "{query}: {err}"
        );
    }
    // Each member's own name still reads it.
    for (graph, expected) in [
        ("sp", json!([["Alice"]])),
        ("sp:main", json!([["Alice"], ["Dave"]])),
    ] {
        let query = json!({
            "@context": {"schema": "http://schema.org/"},
            "fromNamed": [{"@id": "sp", "t": 1}, {"@id": "sp:main", "t": 2}],
            "select": ["?name"],
            "where": [["graph", graph, {"@id": "?s", "schema:name": "?name"}]],
            "orderBy": ["?name"]
        });
        let rows = fluree
            .query_from()
            .jsonld(&query)
            .execute_formatted()
            .await
            .unwrap_or_else(|e| panic!("{query}: {e}"));
        assert_eq!(rows, expected, "{query}");
    }
}

/// A JSON-LD alias that spells an address another member answers to is
/// refused, however it spells it: the member's address (`"urn:fluree:sp:main"`
/// beside `"sp"`, `"sp@t:1"` beside `{"@id": "sp", "t": 1}`), or a pinned
/// member's address without its pin (`"sp"` beside `"sp@t:1"`). Every other
/// spelling of that address reaches the member, so the alias would make two
/// spellings of one address read two members. (An alias written exactly as a
/// member is refused already.)
///
/// Only a member the address index holds answers to another spelling: one in
/// `fromNamed` without an alias (or a graph source in the default graph). An
/// alias spelling an aliased member's address, or a `from` member's, names one
/// member and is kept, as it always was.
#[tokio::test]
async fn an_alias_spelling_another_members_address_is_refused() {
    assert_index_defaults();
    let fluree = FlureeBuilder::memory().build_memory();
    seed_spelled_ledger(&fluree).await;
    for (from_named, member) in [
        (
            json!([{"@id": "sp:dev", "alias": "urn:fluree:sp:main"}, "sp"]),
            "sp",
        ),
        (
            json!([{"@id": "sp:dev", "alias": "sp:main"}, "sp@t:1"]),
            "sp@t:1",
        ),
        (
            json!([{"@id": "sp:dev", "alias": "sp@t:1"}, "sp:main@t:1"]),
            "sp:main@t:1",
        ),
        (
            json!([{"@id": "sp:dev", "alias": "sp@t:1"}, {"@id": "sp", "t": 1}]),
            "sp",
        ),
        (
            json!([
                {"@id": "sp:dev", "alias": "sp#http://ex.org/g"},
                {"@id": "sp:main", "graph": "http://ex.org/g"}
            ]),
            "sp:main",
        ),
    ] {
        let query = json!({
            "@context": {"schema": "http://schema.org/"},
            "fromNamed": from_named,
            "select": ["?name"],
            "where": [["graph", "sp:main", {"@id": "?s", "schema:name": "?name"}]]
        });
        let err = connection_jsonld_error(&fluree, &query).await;
        assert_eq!(err.status_code(), 400, "{query}: {err}");
        assert!(
            err.to_string()
                .contains(&format!("spells an address member '{member}' answers to")),
            "{query}: {err}"
        );
    }

    // Kept: an alias spelling its own member's address, an aliased member's
    // address (which answers to its alias only), a `from` member's, or another
    // time of a member's address. Each alias reads its own member.
    for (dataset, alias, expected) in [
        (
            json!({"fromNamed": {"sp": {"@id": "sp:main@t:1"}}}),
            "sp",
            json!([["Alice"]]),
        ),
        (
            json!({"fromNamed": {"cur": {"@id": "sp:main"}, "sp": {"@id": "sp:main@t:1"}}}),
            "sp",
            json!([["Alice"]]),
        ),
        (
            json!({"from": "sp:main", "fromNamed": {"sp": {"@id": "sp:main@t:1"}}}),
            "sp",
            json!([["Alice"]]),
        ),
        (
            json!({"fromNamed": [{"@id": "sp:main@t:1", "alias": "sp@t:2"}, "sp"]}),
            "sp@t:2",
            json!([["Alice"]]),
        ),
    ] {
        let mut query = json!({
            "@context": {"schema": "http://schema.org/"},
            "select": ["?name"],
            "where": [["graph", alias, {"@id": "?s", "schema:name": "?name"}]]
        });
        for (key, value) in dataset.as_object().unwrap() {
            query[key] = value.clone();
        }
        let rows = fluree
            .query_from()
            .jsonld(&query)
            .execute_formatted()
            .await
            .unwrap_or_else(|e| panic!("{query}: {e}"));
        assert_eq!(rows, expected, "{query}");
    }
}

/// The within-ledger twin: a view's SPARQL `FROM NAMED` names graphs of its
/// own ledger, and `GRAPH` reaches a member by any name a graph position of
/// that ledger gives its graph: `L#<g>` in any spelling of `L` for `<g>`, and
/// the ledger's address in any spelling, or `urn:default`, for its default
/// graph. (A view refuses a JSON-LD `fromNamed`, so there is no JSON-LD twin
/// on this path.)
#[tokio::test]
async fn a_view_dataset_member_answers_to_every_name_of_its_graph() {
    assert_index_defaults();
    let fluree = FlureeBuilder::memory().build_memory();
    seed_spelled_ledger(&fluree).await;
    let ledger = fluree.ledger("sp:main").await.expect("sp:main");
    let names = |member: &str, graph: &str| {
        format!(
            "PREFIX schema: <http://schema.org/> SELECT ?name FROM NAMED <{member}> \
             WHERE {{ GRAPH <{graph}> {{ ?s schema:name ?name }} }}"
        )
    };
    for (member, graph, expected) in [
        ("http://ex.org/g", "sp:main#http://ex.org/g", vec!["Gina"]),
        ("http://ex.org/g", "sp#http://ex.org/g", vec!["Gina"]),
        ("sp:main#http://ex.org/g", "http://ex.org/g", vec!["Gina"]),
        (
            "sp#http://ex.org/g",
            "urn:fluree:sp:main#http://ex.org/g",
            vec!["Gina"],
        ),
        ("sp:main", "sp", vec!["Alice", "Dave"]),
        ("sp", "sp:main", vec!["Alice", "Dave"]),
        ("sp:main", "urn:default", vec!["Alice", "Dave"]),
        ("http://ex.org/g", "sp:main", vec![]),
        ("sp:main", "sp#http://ex.org/g", vec![]),
    ] {
        let sparql = names(member, graph);
        let rows = support::query_sparql(&fluree, &ledger, &sparql)
            .await
            .unwrap_or_else(|e| panic!("{sparql}: {e}"))
            .to_jsonld(&ledger.snapshot)
            .expect("jsonld");
        let mut got: Vec<String> = rows
            .as_array()
            .expect("rows")
            .iter()
            .map(|row| {
                let v = row.as_array().and_then(|r| r.first()).unwrap_or(row);
                v.as_str().unwrap().to_string()
            })
            .collect();
        got.sort();
        assert_eq!(got, expected, "FROM NAMED <{member}> GRAPH <{graph}>");
    }
}

/// A view's SPARQL `FROM NAMED` that lists one graph twice, by two of its
/// names, holds it once, named as the first is written: `GRAPH ?g` binds each
/// solution once, as for one IRI written twice.
#[tokio::test]
async fn a_view_dataset_holds_a_graph_listed_twice_once() {
    assert_index_defaults();
    let fluree = FlureeBuilder::memory().build_memory();
    seed_spelled_ledger(&fluree).await;
    let ledger = fluree.ledger("sp:main").await.expect("sp:main");
    for (first, second, expected) in [
        (
            "http://ex.org/g",
            "sp:main#http://ex.org/g",
            vec![("http://ex.org/g", "Gina")],
        ),
        (
            "sp#http://ex.org/g",
            "http://ex.org/g",
            vec![("sp#http://ex.org/g", "Gina")],
        ),
        (
            "sp:main",
            "sp",
            vec![("sp:main", "Alice"), ("sp:main", "Dave")],
        ),
    ] {
        let sparql = format!(
            "PREFIX schema: <http://schema.org/> SELECT ?g ?name \
             FROM NAMED <{first}> FROM NAMED <{second}> \
             WHERE {{ GRAPH ?g {{ ?s schema:name ?name }} }}"
        );
        let rows = support::query_sparql(&fluree, &ledger, &sparql)
            .await
            .unwrap_or_else(|e| panic!("{sparql}: {e}"))
            .to_jsonld(&ledger.snapshot)
            .expect("jsonld");
        let text = |v: &JsonValue| {
            v.as_str()
                .or_else(|| v["@id"].as_str())
                .unwrap_or_else(|| panic!("{sparql}: {v}"))
                .to_string()
        };
        let mut got: Vec<(String, String)> = rows
            .as_array()
            .expect("rows")
            .iter()
            .map(|row| (text(&row[0]), text(&row[1])))
            .collect();
        got.sort();
        let expected: Vec<(String, String)> = expected
            .into_iter()
            .map(|(g, n)| (g.to_string(), n.to_string()))
            .collect();
        assert_eq!(got, expected, "{sparql}");
    }
}

/// A bare graph IRI names a graph of some ledger, and a connection query has
/// no ledger to find it in: a 400 naming the fix, not a nameservice lookup of
/// the IRI as a ledger (which read `http://…` as ledger `http`).
#[tokio::test]
async fn a_connection_query_refuses_a_bare_graph_iri() {
    assert_index_defaults();
    let fluree = FlureeBuilder::memory().build_memory();
    seed_two_commit_ledger(&fluree).await;

    for iri in [
        "http://ex.org/graphs/g",
        "urn:ex:doc:1",
        "http://ex.org/@alice/g",
    ] {
        let sparql = format!("SELECT ?s FROM <nm:main> FROM NAMED <{iri}> WHERE {{ ?s ?p ?o }}");
        let err = fluree
            .query_from()
            .sparql(&sparql)
            .execute()
            .await
            .expect_err(&format!("FROM NAMED <{iri}> must be refused"));
        assert_eq!(err.status_code(), 400, "{iri}: {err}");
        assert!(err.to_string().contains("no target"), "{iri}: {err}");
    }
}

/// Prefixed and BASE-relative dataset IRIs expand against the prologue before
/// they are read, on the connection route as on the view path.
#[tokio::test]
async fn connection_dataset_iris_expand_against_the_prologue() {
    assert_index_defaults();
    let fluree = FlureeBuilder::memory().build_memory();
    seed_two_commit_ledger(&fluree).await;

    let sparql = "PREFIX schema: <http://schema.org/> PREFIX db: <nm:> \
                  SELECT ?name FROM db:main WHERE { ?s schema:name ?name }";
    let rows = fluree
        .query_from()
        .sparql(sparql)
        .format(fluree_db_api::FormatterConfig::sparql_json())
        .execute_formatted()
        .await
        .expect("a prefixed FROM expands to the ledger address");
    assert_eq!(rows["results"]["bindings"].as_array().unwrap().len(), 2);
}

/// Under a declared `BASE`, a ledger address that names its branch or a time
/// is no relative IRI reference (`n_m:main`, `nm@t:1`: RFC 3986 keeps a `:`
/// out of a relative reference's first segment), so the dataset reads it as
/// written; BASE-resolved, it named no ledger. A bare name is a relative
/// reference, like `data.ttl`, so BASE resolves it, as SPARQL specifies.
#[tokio::test]
async fn base_leaves_a_ledger_address_with_a_branch_or_time_as_written() {
    let fluree = FlureeBuilder::memory().build_memory();
    seed_two_commit_ledger(&fluree).await;
    let ledger = genesis_ledger(&fluree, "n_m:main").await;
    fluree
        .insert(
            ledger,
            &json!({"@id": "http://example.org/ns/bo", "http://schema.org/name": "Bo"}),
        )
        .await
        .expect("seed n_m");

    let names = |from: &str| {
        let sparql = format!(
            "BASE <http://example.org/base/> PREFIX schema: <http://schema.org/> \
             SELECT ?name FROM <{from}> WHERE {{ ?s schema:name ?name }}"
        );
        let fluree = &fluree;
        async move {
            let rows = fluree
                .query_from()
                .sparql(&sparql)
                .format(fluree_db_api::FormatterConfig::sparql_json())
                .execute_formatted()
                .await
                .map_err(|e| e.to_string())?;
            let mut names: Vec<String> = rows["results"]["bindings"]
                .as_array()
                .expect("bindings")
                .iter()
                .map(|row| row["name"]["value"].as_str().unwrap().to_string())
                .collect();
            names.sort();
            Ok::<_, String>(names)
        }
    };
    for (from, want) in [
        ("nm@t:1", vec!["Alice"]),
        ("n_m:main", vec!["Bo"]),
        ("n_m:main@t:1", vec!["Bo"]),
    ] {
        assert_eq!(names(from).await, Ok(strings(&want)), "FROM <{from}>");
    }
    let bare = names("nm").await.expect_err("a bare name is BASE-resolved");
    assert!(bare.contains("http://example.org/base/nm"), "{bare}");
}

fn strings(v: &[&str]) -> Vec<String> {
    v.iter().map(|s| (*s).to_string()).collect()
}

/// A JSON-LD query on a view reads that view's ledger, whole, at the view's
/// time. A dataset member naming anything else was ignored and the query
/// answered from the view: another ledger or one that does not exist, and
/// equally a pin, a graph of this ledger (by address, keyword or object), a
/// named graph, or a history range. Every view entry point refuses each now,
/// buffered and tracked, with and without the graph-source providers, and the
/// streaming planner, wherever the parser reads the dataset (`opts` first).
/// Naming the view's own ledger, in any spelling, still answers from the view.
#[tokio::test]
async fn a_view_refuses_a_jsonld_dataset_beyond_its_own_ledger() {
    let fluree = FlureeBuilder::memory().build_memory();
    seed_people_ledger(&fluree, "o4-people:main").await;
    seed_orgs_ledger(&fluree, "o4-orgs:main").await;
    let view = fluree.db("o4-people:main").await.expect("view");

    let with = |key: &str, members: JsonValue| {
        let mut q = json!({
            "@context": {"schema": "http://schema.org/"},
            "select": ["?name"],
            "where": {"@id": "?s", "schema:name": "?name"},
            "orderBy": "?name"
        });
        q[key] = members;
        q
    };
    let names = |r: fluree_db_api::QueryResult| {
        normalize_rows(&r.to_jsonld(view.snapshot.as_ref()).expect("to_jsonld"))
    };
    let expected = names(
        fluree
            .query(&view, &with("select", json!(["?name"])))
            .await
            .expect("no from"),
    );
    assert_eq!(expected.len(), 2, "{expected:?}");

    for (key, members) in [
        ("from", json!("o4-orgs:main")),
        ("from", json!("o4-nosuch:main")),
        ("from", json!({"@id": "o4-orgs:main"})),
        ("from", json!(["o4-people:main", "o4-orgs"])),
        ("fromNamed", json!(["o4-orgs:main"])),
        // The view's own ledger, but more than the whole of it at the view's
        // time: a pin, a graph (by address, keyword or object), a named graph.
        ("from", json!("o4-people:main@t:1")),
        ("from", json!({"@id": "o4-people:main", "t": 1})),
        ("from", json!("o4-people:main#txn-meta")),
        ("from", json!("config")),
        ("from", json!({"@id": "o4-people:main", "graph": "config"})),
        ("fromNamed", json!(["o4-people:main"])),
        // A dataset that does not parse (a `to` with no `from`).
        ("to", json!("o4-people:main@t:latest")),
        // `opts` is where the parser reads first.
        ("opts", json!({"from": "o4-orgs:main"})),
        ("opts", json!({"from": "o4-people:main@t:1"})),
    ] {
        let q = with(key, members.clone());
        let case = format!("{key}: {members}");
        let mut failures = Vec::new();

        match fluree.query(&view, &q).await {
            Err(e) if e.status_code() == 400 && e.to_string().contains("query_from()") => {}
            other => failures.push(format!("query: {other:?}")),
        }
        match fluree
            .graph("o4-people:main")
            .query()
            .jsonld(&q)
            .execute()
            .await
        {
            Err(e) if e.status_code() == 400 && e.to_string().contains("query_from()") => {}
            other => failures.push(format!("graph().query(): {other:?}")),
        }
        match view.query(&fluree).jsonld(&q).execute_tracked().await {
            Err(e) if e.status == 400 && e.error.contains("query_from()") => {}
            other => failures.push(format!("view tracked: {:?}", other.map(|_| ()))),
        }
        match fluree
            .graph("o4-people:main")
            .query()
            .jsonld(&q)
            .execute_tracked()
            .await
        {
            Err(e) if e.status == 400 && e.error.contains("query_from()") => {}
            other => failures.push(format!("graph() tracked: {:?}", other.map(|_| ()))),
        }
        match fluree
            .plan_stream_query(&view, &fluree_db_api::OwnedStreamQuery::JsonLd(q.clone()))
            .await
        {
            Err(e) if e.status_code() == 400 && e.to_string().contains("query_from()") => {}
            other => failures.push(format!("stream plan: {:?}", other.map(|_| ()))),
        }
        assert!(failures.is_empty(), "{case}:\n{}", failures.join("\n"));
    }

    // A history range, with the `from` it starts at.
    let mut history = with("from", json!("o4-people:main@t:1"));
    history["to"] = json!("o4-people:main@t:latest");
    match fluree.query(&view, &history).await {
        Err(e) if e.status_code() == 400 && e.to_string().contains("history range") => {}
        other => panic!("history range on a view: {:?}", other.map(|_| ())),
    }

    for own in [
        json!("o4-people"),
        json!("o4-people:main"),
        json!("urn:fluree:o4-people:main"),
        json!({"@id": "o4-people:main"}),
    ] {
        let rows = names(
            fluree
                .query(&view, &with("from", own.clone()))
                .await
                .unwrap_or_else(|e| panic!("from {own}: {e}")),
        );
        assert_eq!(rows, expected, "from {own}");
        fluree
            .plan_stream_query(
                &view,
                &fluree_db_api::OwnedStreamQuery::JsonLd(with("from", own.clone())),
            )
            .await
            .unwrap_or_else(|e| panic!("stream plan, from {own}: {e}"));
    }
    let rows = names(
        fluree
            .query(&view, &with("opts", json!({"from": "o4-people"})))
            .await
            .expect("opts.from naming the view's own ledger"),
    );
    assert_eq!(rows, expected, "opts.from");
}

/// A caller that authorizes the ledgers a query names before running it reads
/// them from `DatasetSpec::from_query_json` (JSON-LD) and
/// `sparql_dataset_ledger_ids` (SPARQL). For every shape here, each ledger
/// whose record the engine reads while running the query (seen through a
/// recording nameservice) is covered by a reported string as such a consumer
/// reads it: its `#graph` and `@pin` dropped, its branch kept, and nothing
/// else normalized, so a report in some other form (a `urn:fluree:` wrapper,
/// say) fails here. The id grammar's one equivalence holds: a bare name is its
/// `main` branch. The shapes cover every dataset key, `opts` first, named
/// objects, a sub-query's own keys, and SERVICE, nested or not.
#[tokio::test]
async fn reported_dataset_ledgers_cover_every_ledger_the_engine_reads() {
    use crate::support::recording_ns::RecordingLookups;

    let fluree = FlureeBuilder::memory().build_memory();
    seed_people_ledger(&fluree, "rep-a:main").await;
    seed_orgs_ledger(&fluree, "rep-b:main").await;
    seed_people_ledger(&fluree, "rep-h:main").await;

    // The engine side is which ledger was read, however it was asked for.
    let canonical = |id: &str| -> String {
        fluree_db_core::LedgerRef::parse(id)
            .map(|r| r.id().to_string())
            .unwrap_or_else(|_| id.to_string())
    };
    // The consumer side: the reported string without `#graph` and `@pin`.
    let consumer = |id: &str| -> String {
        let id = id.split('#').next().unwrap_or(id);
        id.split('@').next().unwrap_or(id).to_string()
    };
    let covers = |reported: &str, read: &str| {
        reported == read || format!("{reported}:{}", fluree_db_core::DEFAULT_BRANCH) == read
    };
    let observed = || {
        let recording = std::sync::Arc::new(RecordingLookups::new(
            fluree
                .nameservice_mode()
                .publisher_arc()
                .expect("read-write nameservice"),
        ));
        let observed = fluree_db_api::Fluree::from_backend(
            fluree.config().clone(),
            fluree.backend().clone(),
            fluree_db_api::NameServiceMode::ReadOnly(recording.clone()),
        );
        (observed, recording)
    };
    let mut failures = Vec::new();
    let mut check = |case: String, reported: Vec<String>, read: Vec<String>| {
        let reported: Vec<String> = reported.iter().map(|id| consumer(id)).collect();
        if read.is_empty() {
            failures.push(format!("{case}: the query read no ledger"));
        }
        for id in read {
            let id = canonical(&id);
            if !reported.iter().any(|r| covers(r, &id)) {
                failures.push(format!("{case}: read '{id}', reported {reported:?}"));
            }
        }
    };

    let sub_query = json!([["query", {
        "from": "rep-b:main",
        "select": ["?s"],
        "where": {"@id": "?s"}
    }]]);
    for dataset in [
        json!({"from": "rep-a:main"}),
        json!({"from": "rep-a"}),
        json!({"from": ["rep-a", "rep-b:main"]}),
        json!({"from": {"@id": "rep-h:main", "t": 1}}),
        json!({"from": "rep-h:main@t:1"}),
        json!({"from": "rep-a:main", "fromNamed": {"x": {"@id": "rep-b:main"}}}),
        json!({"fromNamed": [{"@id": "urn:fluree:rep-b:main#txn-meta", "alias": "b"}]}),
        json!({"from-named": ["rep-b:main"]}),
        json!({"opts": {"from": "rep-b:main"}}),
        json!({"from": "rep-a:main", "opts": {"from": "rep-b:main"}}),
        json!({"from": "rep-a:main", "opts": {"fromNamed": ["rep-h@t:1"]}}),
        json!({"ledger": "rep-a:main"}),
        json!({"from": "urn:fluree:rep-a:main#txn-meta"}),
        json!({"from": {"@id": "urn:fluree:rep-h", "t": 1}}),
        // A sub-query's own dataset keys.
        json!({"from": "rep-a:main", "where": sub_query.clone()}),
    ] {
        let mut body = json!({"select": ["?s"], "where": {"@id": "?s"}});
        for (k, v) in dataset.as_object().unwrap() {
            body[k] = v.clone();
        }
        let (spec, _) = DatasetSpec::from_query_json(&body).expect("parse");
        let reported = spec
            .default_graphs
            .iter()
            .chain(spec.named_graphs.iter())
            .map(|g| g.identifier.split('#').next().unwrap().to_string())
            .collect();
        let (observed, recording) = observed();
        let _ = observed.query_from().jsonld(&body).execute().await;
        check(
            format!("JSON-LD {dataset}"),
            reported,
            recording.records_read(),
        );
    }

    for sparql in [
        "SELECT ?s FROM<rep-a:main> WHERE { ?s ?p ?o }",
        "SELECT ?s FROM rep-a:main WHERE { ?s ?p ?o }",
        "SELECT ?s FROM <rep-a> FROM <rep-b:main> FROM NAMED <rep-h:main> WHERE { ?s ?p ?o }",
        "# FROM <rep-b:main>\nSELECT ?s FROM <rep-a:main> WHERE { ?s ?p ?o }",
        "SELECT ?s FROM <urn:fluree:rep-b:main> WHERE { ?s ?p ?o }",
        "SELECT ?s FROM <urn:fluree:rep-b> WHERE { ?s ?p ?o }",
        "SELECT ?s FROM <rep-h:main@t:1> WHERE { ?s ?p ?o }",
        "SELECT ?s FROM NAMED <urn:fluree:rep-h@t:1#txn-meta> WHERE { GRAPH ?g { ?s ?p ?o } }",
        "SELECT ?s FROM <rep-a:main> WHERE { SERVICE <fluree:ledger:rep-b:main> { ?s ?p ?o } }",
        "SELECT ?s FROM <rep-a:main> FROM NAMED <rep-b:main> \
         WHERE { SERVICE <fluree:ledger:rep-b:main> { ?s ?p ?o } }",
        // SERVICE inside a nested sub-select.
        "SELECT ?s FROM <rep-a:main> \
         WHERE { { SELECT ?s WHERE { SERVICE <fluree:ledger:rep-b:main> { ?s ?p ?o } } } }",
    ] {
        let reported = fluree_db_api::sparql_dataset_ledger_ids(sparql).expect("parse");
        let (observed, recording) = observed();
        let _ = observed.query_from().sparql(sparql).execute().await;
        check(
            format!("SPARQL {sparql}"),
            reported,
            recording.records_read(),
        );
    }

    assert!(failures.is_empty(), "\n{}", failures.join("\n"));
}

/// A dataset that names only named graphs has an empty default graph (SPARQL
/// 1.1 §13.2), so a query that also matches outside `GRAPH` reads nothing
/// there. The result says so with a typed advisory, in either language and
/// wherever the pattern sits (an `EXISTS` filter included). A query that stays
/// inside `GRAPH`, or whose dataset names a default graph, carries none.
#[tokio::test]
async fn a_named_only_dataset_advises_when_the_query_reads_its_empty_default_graph() {
    use fluree_db_api::QueryAdvisory;

    let fluree = FlureeBuilder::memory().build_memory();
    seed_people_ledger(&fluree, "adv-a:main").await;
    let empty = vec![QueryAdvisory::EmptyDefaultGraph];

    for (sparql, expected) in [
        (
            "SELECT ?s FROM NAMED <adv-a:main> WHERE { ?s ?p ?o }",
            empty.clone(),
        ),
        (
            "SELECT ?s FROM NAMED <adv-a:main> \
             WHERE { GRAPH ?g { ?s ?p ?o } FILTER EXISTS { ?s ?p ?o } }",
            empty.clone(),
        ),
        (
            "SELECT ?s FROM NAMED <adv-a:main> \
             WHERE { GRAPH ?g { ?s ?p ?o } FILTER(EXISTS { ?s ?p ?o } || false) }",
            empty.clone(),
        ),
        (
            "SELECT ?s FROM NAMED <adv-a:main> WHERE { GRAPH ?g { ?s ?p ?o } }",
            vec![],
        ),
        (
            "SELECT ?s FROM <adv-a:main> FROM NAMED <adv-a:main> WHERE { ?s ?p ?o }",
            vec![],
        ),
    ] {
        let result = fluree
            .query_from()
            .sparql(sparql)
            .execute()
            .await
            .unwrap_or_else(|e| panic!("{sparql}: {e}"));
        assert_eq!(result.advisories, expected, "{sparql}");
    }

    for (body, expected) in [
        (
            json!({"fromNamed": ["adv-a:main"], "select": ["?s"],
                   "where": {"@id": "?s", "?p": "?o"}}),
            empty.clone(),
        ),
        (
            json!({"fromNamed": ["adv-a:main"], "select": ["?s"],
                   "where": [["graph", "adv-a:main", {"@id": "?s", "?p": "?o"}]]}),
            vec![],
        ),
    ] {
        let result = fluree
            .query_from()
            .jsonld(&body)
            .execute()
            .await
            .unwrap_or_else(|e| panic!("{body}: {e}"));
        assert_eq!(result.advisories, expected, "{body}");
    }
    assert!(QueryAdvisory::EmptyDefaultGraph.message().contains("FROM"));
}

/// On a branch, its own config URN and the `config` keyword read its config
/// graph, which holds what main wrote there before the fork; main's config URN
/// names main's config graph, so the branch's view and `query_from()` naming
/// the branch refuse it, naming the branch's own (SPARQL `FROM`, `FROM NAMED`
/// + `GRAPH`, and the JSON-LD `from` object). A connection query naming main's
/// URN reads main's config. Main's txn-meta URN is refused the same way. A
/// user graph named `urn:fluree:…#…` is a graph, never an address. On a branch
/// of an unindexed main, and of an indexed one, whose system graph slots hold
/// main's URNs.
#[tokio::test]
async fn a_branch_reads_config_by_its_own_urn_and_urn_named_graphs_stay_graphs() {
    for indexed in [false, true] {
        let fluree = FlureeBuilder::memory().build_memory();
        let name = if indexed { "so1i" } else { "so1u" };
        let main_config = format!("urn:fluree:{name}:main#config");
        let user_graph = format!("urn:fluree:{name}:main#resolution-config");
        let branch_id = format!("{name}:feature");
        let branch_config = format!("urn:fluree:{branch_id}#config");
        let ledger = fluree.create_ledger(name).await.unwrap();
        fluree
            .stage_owned(ledger)
            .upsert_turtle(&format!(
                r#"@prefix ex: <http://example.org/ns/> .
                   ex:a ex:setting "in-default" .
                   GRAPH <{main_config}> {{ ex:cfg ex:setting "in-config" . }}
                   GRAPH <{user_graph}> {{ ex:r ex:setting "in-user-graph" . }}"#
            ))
            .execute()
            .await
            .expect("seed");
        if indexed {
            support::rebuild_and_publish_index(&fluree, &format!("{name}:main")).await;
        }
        fluree
            .create_branch(name, "feature", None, None)
            .await
            .unwrap();
        let branch = fluree.ledger(&branch_id).await.unwrap();
        let branch = fluree
            .stage_owned(branch)
            .upsert_turtle(&format!(
                r#"@prefix ex: <http://example.org/ns/> .
                   GRAPH <{branch_config}> {{ ex:bcfg ex:setting "in-branch-config" . }}"#
            ))
            .execute()
            .await
            .expect("the branch's own config")
            .ledger;
        let main_txn_meta = format!("urn:fluree:{name}:main#txn-meta");
        let branch_txn_meta = format!("urn:fluree:{branch_id}#txn-meta");
        for (g_id, main_iri, branch_iri) in [
            (
                fluree_db_core::graph_registry::CONFIG_GRAPH_ID,
                &main_config,
                &branch_config,
            ),
            (
                fluree_db_core::graph_registry::TXN_META_GRAPH_ID,
                &main_txn_meta,
                &branch_txn_meta,
            ),
        ] {
            let slot = branch.snapshot.graph_registry.iri_for_graph_id(g_id);
            let expected = if indexed { main_iri } else { branch_iri };
            assert_eq!(
                slot,
                Some(expected.as_str()),
                "indexed={indexed}, slot {g_id}"
            );
        }
        let case = |graph: &str| format!("indexed={indexed}, graph {graph}");

        for (graph, want) in [
            (
                branch_config.as_str(),
                &["in-config", "in-branch-config"][..],
            ),
            ("config", &["in-config", "in-branch-config"][..]),
            (user_graph.as_str(), &["in-user-graph"][..]),
        ] {
            let sparql = format!(
                "SELECT ?v FROM <{graph}> WHERE {{ ?s <http://example.org/ns/setting> ?v }}"
            );
            let rows = view_names(&fluree, &branch, &sparql).await;
            for want in want {
                assert!(
                    rows.contains(&json!([want])) && !rows.contains(&json!(["in-default"])),
                    "the branch's view, FROM: {}: {rows:?}",
                    case(graph)
                );
            }
            let query = json!({
                "from": {"@id": branch_id, "graph": graph},
                "select": "?v",
                "where": {"@id": "?s", "http://example.org/ns/setting": "?v"}
            });
            let result = fluree
                .query_from()
                .jsonld(&query)
                .execute_formatted()
                .await
                .unwrap_or_else(|e| panic!("query_from(): {}: {e}", case(graph)));
            let values = result.as_array().cloned().unwrap_or_default();
            for want in want {
                assert!(
                    values.contains(&json!(want)) && !values.contains(&json!("in-default")),
                    "query_from(): {}: {result}",
                    case(graph)
                );
            }
        }
        let names = format!(
            "SELECT ?v FROM NAMED <{user_graph}> \
             WHERE {{ GRAPH <{user_graph}> {{ ?s <http://example.org/ns/setting> ?v }} }}"
        );
        let rows = view_names(&fluree, &branch, &names).await;
        assert!(
            rows.contains(&json!(["in-user-graph"])),
            "the branch's view, FROM NAMED: {}: {rows:?}",
            case(&user_graph)
        );

        // Main's config URN names main's config graph.
        let refused = |err: fluree_db_api::ApiError, surface: &str| {
            assert_eq!(
                err.status_code(),
                400,
                "{surface}: {}: {err}",
                case(&main_config)
            );
            assert!(
                err.to_string().contains(&branch_config),
                "{surface} names the branch's own config graph: {err}"
            );
        };
        for sparql in [
            format!(
                "SELECT ?v FROM <{main_config}> WHERE {{ ?s <http://example.org/ns/setting> ?v }}"
            ),
            format!(
                "SELECT ?v FROM NAMED <{main_config}> \
                 WHERE {{ GRAPH <{main_config}> {{ ?s <http://example.org/ns/setting> ?v }} }}"
            ),
        ] {
            let err = support::query_sparql(&fluree, &branch, &sparql)
                .await
                .map(|_| ())
                .expect_err(&sparql);
            refused(err, "the branch's view");
        }
        let err = fluree
            .query_from()
            .jsonld(&json!({
                "from": {"@id": branch_id, "graph": main_config},
                "select": "?v",
                "where": {"@id": "?s", "http://example.org/ns/setting": "?v"}
            }))
            .execute_formatted()
            .await
            .map(|_| ())
            .expect_err("query_from() naming the branch and main's config URN");
        refused(err, "query_from()");
        // Main's txn-meta URN names main's txn-meta graph, as main's config URN
        // names its config graph: refused, naming the branch's own where the
        // branch holds main's at its slot.
        let err = support::query_sparql(
            &fluree,
            &branch,
            &format!("SELECT ?s FROM <{main_txn_meta}> WHERE {{ ?s ?p ?o }}"),
        )
        .await
        .map(|_| ())
        .expect_err("main's txn-meta URN on the branch's view");
        assert_eq!(err.status_code(), 400, "{}: {err}", case(&main_txn_meta));
        if indexed {
            assert!(
                err.to_string().contains(&branch_txn_meta),
                "names the branch's own txn-meta graph: {err}"
            );
        }
        let rows = fluree
            .query_from()
            .sparql(&format!(
                "SELECT ?v FROM <{main_config}> WHERE {{ ?s <http://example.org/ns/setting> ?v }}"
            ))
            .format(fluree_db_api::FormatterConfig::sparql_json())
            .execute_formatted()
            .await
            .unwrap_or_else(|e| panic!("a connection query: {}: {e}", case(&main_config)));
        let values: Vec<&str> = rows["results"]["bindings"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|binding| binding["v"]["value"].as_str())
            .collect();
        assert!(
            values.contains(&"in-config") && !values.contains(&"in-branch-config"),
            "a connection query reads main's config: {}: {rows}",
            case(&main_config)
        );
    }
}

/// The JSON-LD dataset shapes solo sends through `query_from()` still answer: a
/// pinned object reading `txn-meta` by `t` and by `at`, an object naming a
/// user graph, the bare and the branch-qualified ledger, and a history range.
#[tokio::test]
async fn solo_jsonld_dataset_shapes_still_answer() {
    async fn run(fluree: &MemoryFluree, query: JsonValue) -> Vec<JsonValue> {
        let result = fluree
            .query_from()
            .jsonld(&query)
            .execute_formatted()
            .await
            .unwrap_or_else(|e| panic!("{query}: {e}"));
        let mut rows = result
            .as_array()
            .cloned()
            .unwrap_or_else(|| panic!("{query}: {result}"));
        rows.sort_by_key(ToString::to_string);
        rows
    }
    fn ts(rows: &[JsonValue]) -> Vec<i64> {
        rows.iter()
            .map(|v| v.as_i64().or_else(|| v["@value"].as_i64()).unwrap())
            .collect()
    }
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger = fluree.create_ledger("so7").await.unwrap();
    let ledger = fluree
        .stage_owned(ledger)
        .upsert_turtle(
            r#"@prefix ex: <http://example.org/ns/> .
               ex:a ex:name "A" .
               GRAPH <http://example.org/ns/g> { ex:g ex:name "G" . }"#,
        )
        .execute()
        .await
        .expect("t=1")
        .ledger;
    fluree
        .stage_owned(ledger)
        .upsert_turtle(r#"@prefix ex: <http://example.org/ns/> . ex:b ex:name "B" ."#)
        .execute()
        .await
        .expect("t=2");

    let names = |from: JsonValue| {
        json!({"from": from, "select": "?n",
               "where": {"@id": "?s", "http://example.org/ns/name": "?n"}})
    };
    let commits = |from: JsonValue| {
        json!({"from": from, "select": "?t",
               "where": {"@id": "?c", "https://ns.flur.ee/db#t": "?t"}})
    };

    let at_1 = json!({"@id": "so7:main", "t": 1, "graph": "txn-meta"});
    assert_eq!(ts(&run(&fluree, commits(at_1)).await), [1]);
    let at_time = json!({"@id": "so7:main", "at": "2999-01-01T00:00:00Z", "graph": "txn-meta"});
    assert_eq!(ts(&run(&fluree, commits(at_time)).await), [1, 2]);
    let user_graph = json!({"@id": "so7:main", "graph": "http://example.org/ns/g"});
    assert_eq!(run(&fluree, names(user_graph)).await, [json!("G")]);
    for ledger in ["so7", "so7:main"] {
        assert_eq!(
            run(&fluree, names(json!(ledger))).await,
            [json!("A"), json!("B")],
            "from {ledger}"
        );
    }
    let history = json!({
        "from": "so7:main@t:1", "to": "so7:main@t:latest", "select": "?n",
        "where": [{"@id": "?s", "http://example.org/ns/name": {"@value": "?n", "@t": "?t"}}]
    });
    assert_eq!(run(&fluree, history).await, [json!("A"), json!("B")]);
}

/// The embedder surface this change keeps source-compatible, named the way an
/// embedder names it: struct literals, field names, paths and entry points. It
/// only has to compile; a change to any of them fails the build here first.
#[test]
fn the_embedder_surface_on_the_hard_keep_list_still_compiles() {
    use fluree_db_api::dataset::GovernanceOptions;
    use fluree_db_api::query::multi::{MultiQueryRequest, MultiQuerySubquery, SubqueryLanguage};
    use fluree_db_api::{AgentJsonContext, Fluree, OwnedStreamQuery};
    use fluree_db_core::LedgerIdTimeSpec;

    // Multi-query envelopes are built as struct literals.
    let mut queries = indexmap::IndexMap::new();
    queries.insert(
        "q".to_string(),
        MultiQuerySubquery {
            language: SubqueryLanguage::Sparql,
            query: json!("SELECT * WHERE { ?s ?p ?o }"),
            opts: None,
        },
    );
    let _ = MultiQueryRequest {
        context: None,
        as_of: None,
        opts: None,
        queries,
    };

    // The agent-JSON context's fields.
    let _ = AgentJsonContext {
        sparql_text: None,
        from_count: 1,
        iso_timestamp: None,
        resume_limit: 100,
        binds_params: false,
    };

    // Paths, including the stats graph selector (a different type from
    // `dataset::GraphSelector`).
    let _: Option<GovernanceOptions> = None;
    fluree_db_core::validate_branch_name("main").unwrap();
    let _ = fluree_db_api::ledger_info::GraphSelector::ByIri("http://ex.org/g".to_string());

    // The streaming entry points.
    let _ = Fluree::build_stream_dataset;
    let _ = Fluree::build_stream_dataset_for_sparql;
    let _ = Fluree::plan_stream_query_dataset;
    let _ = Fluree::run_stream_query_dataset;
    let _ = Fluree::run_stream_query;
    let _: Option<OwnedStreamQuery> = None;

    // The SPARQL dataset clause, the time-travel split and the TimeSpec
    // conversion.
    let ast = fluree_db_sparql::parse_sparql(
        "SELECT * FROM <mydb:main@t:1> FROM NAMED <http://ex.org/g> WHERE { ?s ?p ?o }",
    )
    .ast
    .expect("parses");
    let fluree_db_sparql::ResolvedDatasetClause {
        default_graphs,
        named_graphs,
        to_graph,
    } = fluree_db_sparql::resolve_dataset_clause(&ast)
        .unwrap()
        .expect("a dataset clause");
    assert_eq!(
        (default_graphs.len(), named_graphs.len(), to_graph),
        (1, 1, None)
    );
    let (base, spec) = fluree_db_core::split_time_travel_suffix("mydb:main@t:1").unwrap();
    assert_eq!(base, "mydb:main");
    assert_eq!(TimeSpec::from(spec.unwrap()), TimeSpec::AtT(1));
    assert_eq!(TimeSpec::from(LedgerIdTimeSpec::AtT(2)), TimeSpec::AtT(2));

    // The dataset parsers an authorizer reads.
    let (spec, _): (DatasetSpec, GovernanceOptions) =
        DatasetSpec::from_query_json(&json!({"from": "mydb:main@t:1"})).unwrap();
    let GraphSource {
        identifier,
        policy_override,
        ..
    } = &spec.default_graphs[0];
    assert_eq!(
        (identifier.as_str(), policy_override.is_none()),
        ("mydb:main", true)
    );
    let ids: Vec<String> =
        fluree_db_api::sparql_dataset_ledger_ids("SELECT * FROM <mydb:main> WHERE { ?s ?p ?o }")
            .unwrap();
    assert_eq!(ids, ["mydb:main"]);
}

/// A language-tagged constant read through the range path (a dataset that
/// spans ledgers reads every member that way) reads its tag's rows only: each
/// tag is its own object type, so the range read narrows to it as it does to
/// a custom datatype's. With three-row leaflets and ten tags, the read returns
/// one tag's rows and reads a fraction of the leaflets a read of every tag's
/// does. The tag matches whatever its case, and a tag only novelty holds is
/// still read.
#[tokio::test]
async fn a_tagged_constant_reads_only_its_tags_rows_across_ledgers() {
    use fluree_db_api::admin::ReindexOptions;
    use fluree_db_indexer::IndexerConfig;
    const A: &str = "it/dataset-tagged-a:main";
    const B: &str = "it/dataset-tagged-b:main";
    const TAGS: [&str; 10] = ["de", "en", "es", "fi", "fr", "it", "ja", "nl", "pt", "sv"];
    let fluree = FlureeBuilder::memory().without_indexing().build_memory();
    let labels: String = (0..60)
        .map(|i| format!("ex:s{i} ex:label \"chat\"@{} .\n", TAGS[i % TAGS.len()]))
        .collect();
    for (ledger, turtle) in [
        (A, labels),
        (B, "ex:t ex:label \"chat\"@fr .\n".to_string()),
    ] {
        fluree.create_ledger(ledger).await.expect("create");
        let handle = fluree.ledger_cached(ledger).await.expect("cache");
        fluree
            .stage(&handle)
            .upsert_turtle(&format!("@prefix ex: <http://example.org/ns/> .\n{turtle}"))
            .execute()
            .await
            .expect("seed");
        fluree
            .reindex(
                ledger,
                ReindexOptions::default()
                    .with_indexer_config(IndexerConfig::default().with_leaflet_rows(3)),
            )
            .await
            .expect("index");
        fluree.disconnect_ledger(ledger).await;
    }
    // A tag only novelty holds.
    let handle = fluree.ledger_cached(A).await.expect("cache");
    fluree
        .stage(&handle)
        .upsert_turtle("@prefix ex: <http://example.org/ns/> .\nex:n ex:label \"chat\"@ko .")
        .execute()
        .await
        .expect("novelty");

    // The range read itself, tracked: with the tag, and without one.
    let db = fluree.db(A).await.expect("db");
    let read = |lang: Option<&str>| {
        let tracker = fluree_db_core::Tracker::new(fluree_db_core::TrackingOptions {
            track_fuel: true,
            ..Default::default()
        });
        let snapshot = &db.snapshot;
        let match_val = fluree_db_core::RangeMatch {
            p: snapshot.encode_iri("http://example.org/ns/label"),
            o: Some(fluree_db_core::FlakeValue::String("chat".into())),
            dt: snapshot.encode_iri("http://www.w3.org/1999/02/22-rdf-syntax-ns#langString"),
            lang: lang.map(std::sync::Arc::from),
            ..Default::default()
        };
        let opts = fluree_db_core::RangeOptions {
            to_t: Some(db.t),
            ..Default::default()
        };
        async move {
            let flakes = fluree_db_core::range::range_with_overlay_tracked(
                snapshot,
                0,
                &fluree_db_core::NoOverlay,
                fluree_db_core::IndexType::Post,
                fluree_db_core::RangeTest::Eq,
                match_val,
                opts,
                Some(&tracker),
            )
            .await
            .expect("range read");
            let fuel = tracker.tally().and_then(|t| t.fuel).expect("fuel");
            (flakes.len(), fuel)
        }
    };
    let (tagged, tagged_fuel) = read(Some("fr")).await;
    let (any_tag, any_tag_fuel) = read(None).await;
    assert_eq!(
        (tagged, any_tag),
        (6, 60),
        "the tag's rows, and every tag's"
    );
    assert!(
        tagged_fuel * 3.0 < any_tag_fuel,
        "one of ten tags read {tagged_fuel} fuel, every tag {any_tag_fuel}"
    );

    let run = |object: &str| {
        let query = format!(
            "PREFIX ex: <http://example.org/ns/>
             SELECT ?s FROM <{A}> FROM <{B}> WHERE {{ ?s ex:label {object} }}"
        );
        let fluree = fluree.clone();
        async move {
            let json = fluree
                .query_from()
                .sparql(&query)
                .execute_formatted()
                .await
                .unwrap_or_else(|e| panic!("{query}: {e}"));
            json["results"]["bindings"].as_array().map_or(0, Vec::len)
        }
    };
    assert_eq!(
        run("\"chat\"@fr").await,
        7,
        "one tag's rows over both ledgers"
    );
    assert_eq!(run("?o").await, 62, "every label");
    assert_eq!(run("\"chat\"@FR").await, 7, "a tag matches in any case");
    assert_eq!(run("\"chat\"@ko").await, 1, "a tag only novelty holds");
    assert_eq!(run("\"chat\"@zz").await, 0, "a tag nothing holds");
}

const PINNED_JOIN_LEDGER: &str = "dataset/pinned-join:main";

/// Two commits under one persisted index: at t=1 Alice (30) and Bob (25); at
/// t=2 Alice is 31 and Dave (50) joins.
async fn indexed_two_versions() -> MemoryFluree {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger = genesis_ledger(&fluree, PINNED_JOIN_LEDGER).await;
    let no_background = fluree_db_api::IndexConfig {
        reindex_min_bytes: 1_000_000_000,
        reindex_max_bytes: 1_000_000_000,
    };
    let ledger = fluree
        .insert_with_opts(
            ledger,
            &json!({
                "@context": {"ex": "http://example.org/ns/"},
                "@graph": [
                    {"@id": "ex:alice", "ex:name": "Alice", "ex:age": 30},
                    {"@id": "ex:bob", "ex:name": "Bob", "ex:age": 25}
                ]
            }),
            fluree_db_api::TxnOpts::default(),
            fluree_db_api::CommitOpts::default(),
            &no_background,
        )
        .await
        .expect("t=1")
        .ledger;
    fluree
        .upsert_with_opts(
            ledger,
            &json!({
                "@context": {"ex": "http://example.org/ns/"},
                "@graph": [
                    {"@id": "ex:alice", "ex:age": 31},
                    {"@id": "ex:dave", "ex:name": "Dave", "ex:age": 50}
                ]
            }),
            fluree_db_api::TxnOpts::default(),
            fluree_db_api::CommitOpts::default(),
            &no_background,
        )
        .await
        .expect("t=2");
    fluree
        .reindex(PINNED_JOIN_LEDGER, fluree_db_api::ReindexOptions::default())
        .await
        .expect("reindex");
    fluree
}

/// `(name, age)` rows of a formatted SPARQL or JSON-LD result, sorted.
fn name_age_rows(result: &JsonValue) -> Vec<(String, i64)> {
    let mut rows: Vec<(String, i64)> = match result.pointer("/results/bindings") {
        Some(bindings) => bindings
            .as_array()
            .expect("bindings")
            .iter()
            .map(|b| {
                (
                    b["n"]["value"].as_str().unwrap_or_default().to_string(),
                    b["a"]["value"]
                        .as_str()
                        .and_then(|a| a.parse().ok())
                        .unwrap_or(-1),
                )
            })
            .collect(),
        None => result
            .as_array()
            .expect("rows")
            .iter()
            .map(|row| {
                (
                    row[0].as_str().unwrap_or_default().to_string(),
                    row[1].as_i64().unwrap_or(-1),
                )
            })
            .collect(),
    };
    rows.sort();
    rows
}

/// A read inside a `GRAPH` scope reads the dataset member at the member's own
/// `t`, whatever `t` the default graph is read at. A join inside the scope
/// (the batched probe lanes' shape) answers as the member queried alone does,
/// with the member pinned below the default graph's `t` and above it. SPARQL
/// and JSON-LD twins.
#[tokio::test(flavor = "current_thread")]
async fn a_join_in_a_graph_scope_reads_the_member_at_its_own_t() {
    let fluree = indexed_two_versions().await;
    let (store, guard) = support::span_capture::init_test_tracing();
    let ledger = PINNED_JOIN_LEDGER;
    let pinned = format!("{ledger}@t:1");
    let join = "?s <http://example.org/ns/name> ?n . ?s <http://example.org/ns/age> ?a";
    let mut wrong = Vec::new();
    for (label, default, member) in [
        (
            "member pinned below the default graph",
            ledger,
            pinned.as_str(),
        ),
        (
            "default graph pinned below the member",
            pinned.as_str(),
            ledger,
        ),
    ] {
        let alone = fluree
            .query_from()
            .sparql(&format!("SELECT ?n ?a FROM <{member}> WHERE {{ {join} }}"))
            .execute_formatted()
            .await
            .unwrap_or_else(|e| panic!("{label} alone: {e}"));
        let want = name_age_rows(&alone);
        let sparql = format!(
            "SELECT ?n ?a FROM <{default}> FROM NAMED <{member}> \
             WHERE {{ GRAPH <{member}> {{ {join} }} }}"
        );
        let jsonld = json!({
            "@context": {"ex": "http://example.org/ns/"},
            "from": default,
            "fromNamed": [member],
            "select": ["?n", "?a"],
            "where": [["graph", member, {"@id": "?s", "ex:name": "?n", "ex:age": "?a"}]]
        });
        for surface in ["SPARQL", "JSON-LD"] {
            let before = store.find_events("fast-path outcome").len();
            let result = match surface {
                "SPARQL" => {
                    fluree
                        .query_from()
                        .sparql(&sparql)
                        .execute_formatted()
                        .await
                }
                _ => {
                    fluree
                        .query_from()
                        .jsonld(&jsonld)
                        .execute_formatted()
                        .await
                }
            }
            .unwrap_or_else(|e| panic!("{label} {surface}: {e}"));
            let got = name_age_rows(&result);
            let lanes: Vec<String> = store.find_events("fast-path outcome")[before..]
                .iter()
                .filter_map(|e| {
                    Some(format!(
                        "{}={}",
                        e.fields.get("site")?,
                        e.fields.get("outcome")?
                    ))
                })
                .collect();
            if got != want {
                wrong.push(format!(
                    "{label} {surface}: {got:?}, the member alone {want:?}; lanes {lanes:?}"
                ));
            }
        }
    }
    drop(guard);
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}
