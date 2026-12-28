//! What a process keeps of one ledger state is not served for another.

use crate::support::{genesis_ledger, MemoryFluree};
use fluree_db_api::{ConflictStrategy, DropMode, FlureeBuilder, GraphDb, ReindexOptions};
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

async fn upsert(fluree: &MemoryFluree, id: &str, turtle: &str) {
    let ledger = fluree.ledger(id).await.expect("ledger");
    fluree
        .stage_owned(ledger)
        .upsert_turtle(turtle)
        .execute()
        .await
        .expect("upsert");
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

/// A rebase keeps the branch's id and instance, and its `t` reaches the
/// rebased-away commit's again on another commit.
#[tokio::test]
async fn a_rebased_branch_reads_its_own_schema_source() {
    async fn people(fluree: &MemoryFluree, db: &GraphDb) -> Vec<String> {
        let query = json!({
            "@context": {"ex": "http://example.org/"},
            "select": "?s",
            "where": {"@id": "?s", "@type": "ex:Person"},
            "reasoning": "rdfs"
        });
        let rows = db
            .query(fluree)
            .jsonld(&query)
            .execute_formatted()
            .await
            .expect("query");
        let mut people: Vec<String> = rows
            .as_array()
            .expect("rows")
            .iter()
            .map(|row| row.as_str().expect("an id").to_string())
            .collect();
        people.sort();
        people
    }
    const PREFIXES: &str = "
        @prefix ex: <http://example.org/> .
        @prefix f: <https://ns.flur.ee/db#> .
        @prefix rdfs: <http://www.w3.org/2000/01/rdf-schema#> .
    ";
    let fluree = FlureeBuilder::memory().build_memory();
    genesis_ledger(&fluree, "state/rebase:main").await;
    upsert(
        &fluree,
        "state/rebase:main",
        &format!(
            "{PREFIXES}
             ex:alice a ex:Employee .
             ex:bob a ex:Person .
             GRAPH ex:ontology {{ ex:Manager rdfs:subClassOf ex:Employee . }}
             GRAPH <urn:fluree:state/rebase:main#config> {{
                 <urn:config:main> a f:LedgerConfig ;
                     f:reasoningDefaults <urn:config:reasoning> .
                 <urn:config:reasoning> f:schemaSource <urn:config:schema-ref> .
                 <urn:config:schema-ref> a f:GraphRef ;
                     f:graphSource <urn:config:schema-source> .
                 <urn:config:schema-source> f:graphSelector ex:ontology .
             }}"
        ),
    )
    .await;
    fluree
        .create_branch("state/rebase", "dev", None, None)
        .await
        .expect("branch");
    upsert(
        &fluree,
        "state/rebase:dev",
        &format!("{PREFIXES} ex:carol a ex:Manager ."),
    )
    .await;
    let before = fluree.db_at_t("state/rebase:dev", 2).await.expect("view");
    assert_eq!(people(&fluree, &before).await, ["ex:bob"]);

    upsert(
        &fluree,
        "state/rebase:main",
        &format!("{PREFIXES} GRAPH ex:ontology {{ ex:Employee rdfs:subClassOf ex:Person . }}"),
    )
    .await;
    fluree
        .rebase_branch("state/rebase", "dev", ConflictStrategy::default())
        .await
        .expect("rebase");

    let after = fluree.db_at_t("state/rebase:dev", 2).await.expect("view");
    assert_eq!(people(&fluree, &after).await, ["ex:alice", "ex:bob"]);
}

/// A rebase that skips the branch's one commit leaves it at the source's
/// head: the same id, instance, `t` and SHACL epoch as the state it replaced.
#[cfg(feature = "graphql")]
#[tokio::test]
async fn a_rebased_branch_compiles_its_own_shapes() {
    use fluree_db_api::graphql::schema_sdl;

    async fn sdl(fluree: &MemoryFluree, id: &str) -> String {
        let db = fluree
            .db(id)
            .await
            .expect("view")
            .with_default_context(Some(json!({"ex": "http://example.org/"})));
        schema_sdl(&db).await.expect("sdl")
    }
    const PREFIXES: &str = "
        @prefix ex: <http://example.org/> .
        @prefix f: <https://ns.flur.ee/db#> .
        @prefix sh: <http://www.w3.org/ns/shacl#> .
        @prefix xsd: <http://www.w3.org/2001/XMLSchema#> .
    ";
    let fluree = FlureeBuilder::memory().build_memory();
    genesis_ledger(&fluree, "state/rebase-shapes:main").await;
    upsert(
        &fluree,
        "state/rebase-shapes:main",
        &format!(
            "{PREFIXES}
             ex:one a ex:Person ; ex:name \"one\" .
             ex:PersonShape a sh:NodeShape ;
                 sh:targetClass ex:Person ;
                 sh:property ex:nameShape .
             ex:nameShape sh:path ex:name ; sh:datatype xsd:string ;
                 sh:minCount 1 ; sh:maxCount 1 .
             GRAPH <urn:fluree:state/rebase-shapes:main#config> {{
                 <urn:config:main> a f:LedgerConfig ;
                     f:shaclDefaults <urn:config:shacl> .
                 <urn:config:shacl> f:shaclEnabled true .
             }}"
        ),
    )
    .await;
    fluree
        .create_branch("state/rebase-shapes", "dev", None, None)
        .await
        .expect("branch");
    upsert(
        &fluree,
        "state/rebase-shapes:dev",
        &format!("{PREFIXES} ex:nameShape sh:minCount 0 ."),
    )
    .await;
    let before = sdl(&fluree, "state/rebase-shapes:dev").await;
    assert!(before.contains("name: String\n"), "{before}");

    upsert(
        &fluree,
        "state/rebase-shapes:main",
        &format!("{PREFIXES} ex:nameShape sh:minCount 2 ."),
    )
    .await;
    let report = fluree
        .rebase_branch("state/rebase-shapes", "dev", ConflictStrategy::Skip)
        .await
        .expect("rebase");
    assert_eq!((report.skipped, report.replayed), (1, 0));

    let after = sdl(&fluree, "state/rebase-shapes:dev").await;
    assert!(after.contains("name: String!"), "{after}");
}

/// A staged view reports the overlay epoch its base reports once a commit
/// lands at its `t`, whichever transaction that commit holds.
#[tokio::test]
async fn a_commit_at_a_staged_views_t_scores_with_its_own_novelty() {
    fn doc(id: &str, text: &str) -> serde_json::Value {
        json!({
            "@context": {"ex": "http://example.org/"},
            "@id": id,
            "ex:content": {"@value": text, "@type": "@fulltext"}
        })
    }
    async fn indexed(fluree: &MemoryFluree, id: &str) -> fluree_db_api::LedgerState {
        let ledger = genesis_ledger(fluree, id).await;
        fluree
            .insert(ledger, &doc("ex:one", "bananas grow in warm places"))
            .await
            .expect("seed");
        fluree
            .reindex(id, ReindexOptions::default())
            .await
            .expect("reindex");
        fluree.ledger(id).await.expect("reload")
    }
    async fn scores(fluree: &MemoryFluree, db: &GraphDb) -> serde_json::Value {
        let query = json!({
            "@context": {"ex": "http://example.org/"},
            "select": ["?doc", "?score"],
            "where": [
                {"@id": "?doc", "ex:content": "?content"},
                ["bind", "?score", "(fulltext ?content \"banana\")"],
                ["filter", "(> ?score 0)"]
            ],
            "orderBy": "?doc"
        });
        db.query(fluree)
            .jsonld(&query)
            .execute_formatted()
            .await
            .expect("query")
    }
    let fluree = FlureeBuilder::memory().build_memory();
    let reference = indexed(&fluree, "state/fulltext-reference:main").await;
    let reference = fluree
        .insert(reference, &doc("ex:two", "banana"))
        .await
        .expect("commit")
        .ledger;
    let expected = scores(&fluree, &GraphDb::from_ledger_state(&reference)).await;

    let base = indexed(&fluree, "state/fulltext:main").await;
    let staged = fluree
        .stage_owned(base.clone())
        .insert(&doc("ex:two", "a banana and an apple and a pear"))
        .stage()
        .await
        .expect("stage");
    let preview = GraphDb::from_staged(&staged).expect("staged view");
    scores(&fluree, &preview).await;
    let committed = fluree
        .insert(base, &doc("ex:two", "banana"))
        .await
        .expect("commit")
        .ledger;

    assert_eq!(
        scores(&fluree, &GraphDb::from_ledger_state(&committed)).await,
        expected
    );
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
