//! What a process keeps of one ledger state is not served for another.

use crate::support::{genesis_ledger, MemoryFluree};
use fluree_db_api::{DropMode, FlureeBuilder, GraphDb, ReindexOptions};
use serde_json::json;

const PART_OF: &str = "
    @prefix ex: <http://example.org/> .
    @prefix owl: <http://www.w3.org/2002/07/owl#> .
    @prefix rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .
    ex:partOf rdf:type owl:TransitiveProperty .
";

async fn indexed_view(fluree: &MemoryFluree, id: &str, turtle: &str) -> GraphDb {
    let ledger = genesis_ledger(fluree, id).await;
    fluree
        .stage_owned(ledger)
        .upsert_turtle(turtle)
        .execute()
        .await
        .expect("seed");
    fluree
        .reindex(id, ReindexOptions::default())
        .await
        .expect("reindex");
    fluree.disconnect_ledger(id).await;
    fluree.db(id).await.expect("reload")
}

/// Reads a ledger, drops it, and returns the view of one created again under
/// its id. Indexed, reloaded and with no novelty, the two agree on `t`, the
/// index `t` and the overlay's content version: only the index root tells
/// their states apart.
async fn dropped_then_created_again(
    fluree: &MemoryFluree,
    name: &str,
    first: &str,
    second: &str,
    read_the_first: impl AsyncFnOnce(&GraphDb),
) -> GraphDb {
    let id = format!("{name}:main");
    let before = indexed_view(fluree, &id, first).await;
    read_the_first(&before).await;
    fluree
        .drop_ledger(name, DropMode::Hard)
        .await
        .expect("drop");
    let after = indexed_view(fluree, &id, second).await;
    assert_eq!((before.t, before.snapshot.t), (after.t, after.snapshot.t));
    assert_eq!(
        before.overlay.content_version(),
        after.overlay.content_version()
    );
    assert_ne!(
        before.snapshot.index_root_id(),
        after.snapshot.index_root_id()
    );
    after
}

async fn parts_of_d(fluree: &MemoryFluree, db: &GraphDb) -> Vec<String> {
    let query = json!({
        "@context": {"ex": "http://example.org/"},
        "select": "?x",
        "where": {"@id": "?x", "ex:partOf": {"@id": "ex:d"}},
        "reasoning": "owl2rl"
    });
    let rows = db
        .query(fluree)
        .jsonld(&query)
        .execute_formatted()
        .await
        .expect("query");
    let mut parts: Vec<String> = rows
        .as_array()
        .expect("rows")
        .iter()
        .map(|row| row.as_str().expect("an id").to_string())
        .collect();
    parts.sort();
    parts
}

#[tokio::test]
async fn a_recreated_ledger_derives_its_own_facts() {
    let fluree = FlureeBuilder::memory().build_memory();
    let chain =
        format!("{PART_OF} ex:a ex:partOf ex:b . ex:b ex:partOf ex:c . ex:c ex:partOf ex:d .");
    let apart =
        format!("{PART_OF} ex:a ex:partOf ex:b . ex:b ex:partOf ex:c . ex:e ex:partOf ex:d .");

    let after =
        dropped_then_created_again(&fluree, "state/derived", &chain, &apart, async |before| {
            assert_eq!(parts_of_d(&fluree, before).await, ["ex:a", "ex:b", "ex:c"]);
        })
        .await;

    assert_eq!(parts_of_d(&fluree, &after).await, ["ex:e"]);
}

#[cfg(feature = "graphql")]
#[tokio::test]
async fn a_recreated_ledger_derives_its_own_graphql_schema() {
    use fluree_db_api::graphql::schema_sdl;

    fn typed(class: &str) -> String {
        format!(
            "@prefix ex: <http://example.org/> .
             ex:one a ex:{class} ; ex:label \"one\" ."
        )
    }
    fn view(db: &GraphDb) -> GraphDb {
        db.clone()
            .with_default_context(Some(json!({"ex": "http://example.org/"})))
    }
    let fluree = FlureeBuilder::memory().build_memory();

    let after = dropped_then_created_again(
        &fluree,
        "state/schema",
        &typed("Person"),
        &typed("Widget"),
        async |before| {
            let sdl = schema_sdl(&view(before)).await.expect("sdl");
            assert!(sdl.contains("Person"), "{sdl}");
        },
    )
    .await;

    let sdl = schema_sdl(&view(&after)).await.expect("sdl");
    assert!(sdl.contains("Widget") && !sdl.contains("Person"), "{sdl}");
}

/// Two graphs of one ledger state differ in nothing but the graph.
#[tokio::test]
async fn each_graph_of_a_state_derives_its_own_facts() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger = genesis_ledger(&fluree, "state/graphs:main").await;
    let ledger = fluree
        .stage_owned(ledger)
        .upsert_turtle(&format!(
            "{PART_OF}
             ex:a ex:partOf ex:b . ex:b ex:partOf ex:c . ex:c ex:partOf ex:d .
             GRAPH ex:other {{
                 ex:partOf rdf:type owl:TransitiveProperty .
                 ex:p ex:partOf ex:q . ex:q ex:partOf ex:d .
             }}"
        ))
        .execute()
        .await
        .expect("seed")
        .ledger;
    let default_graph = GraphDb::from_ledger_state(&ledger);
    let other = ledger
        .snapshot
        .graph_registry
        .assigned_graph_id("http://example.org/other")
        .expect("the named graph");
    let other_graph = default_graph.clone().with_graph_id(other);

    // Read first: what it derives is kept for its own graph.
    parts_of_d(&fluree, &other_graph).await;
    assert_eq!(
        parts_of_d(&fluree, &default_graph).await,
        ["ex:a", "ex:b", "ex:c"]
    );
}
