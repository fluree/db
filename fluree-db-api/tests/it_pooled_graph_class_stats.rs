//! An incremental build reads the base index of a small named graph, which
//! lives in the pooled tree, as it reads any other: a subject retyped there
//! moves its properties' counts from the class it left to the class it
//! joined, as a full rebuild counts them, and as the data holds them.

use fluree_db_api::{Fluree, FlureeBuilder, ReindexOptions};
use fluree_db_binary_index::BinaryIndexStore;
use fluree_db_core::{GraphId, Sid, Tracker};

const LEDGER: &str = "it/pooled-graph-class-stats:main";

async fn update(fluree: &Fluree, sparql: &str) {
    let handle = fluree.ledger_cached(LEDGER).await.unwrap();
    fluree
        .stage(&handle)
        .sparql_update(&format!("PREFIX ex: <http://example.org/> {sparql}"))
        .execute()
        .await
        .unwrap();
}

/// An incremental build over the commits since the last index, published.
async fn index(fluree: &Fluree) {
    let built = fluree.build_index(LEDGER).await.unwrap();
    fluree
        .nameservice_mode()
        .publisher()
        .unwrap()
        .publish_index_allow_equal_fenced(LEDGER, built.basis, built.index_t, &built.root_id)
        .await
        .unwrap();
}

/// Graph `g_id`'s class table, as `(class, count, [(property, flakes)])`.
async fn class_table(fluree: &Fluree, g_id: GraphId) -> Vec<(String, u64, Vec<(String, u64)>)> {
    let state = fluree.ledger(LEDGER).await.unwrap();
    let stats = state.snapshot.stats.clone().unwrap();
    let graph = stats
        .graphs
        .iter()
        .flatten()
        .find(|g| g.g_id == g_id)
        .expect("the graph's stats");
    graph
        .classes
        .iter()
        .flatten()
        .map(|c| {
            let properties = c
                .properties
                .iter()
                .map(|p| {
                    let flakes = p.datatypes.iter().map(|(_, n)| n).sum();
                    (p.property_sid.name.to_string(), flakes)
                })
                .collect();
            (c.class_sid.name.to_string(), c.count, properties)
        })
        .collect()
}

#[tokio::test]
async fn a_retype_in_a_pooled_graph_moves_its_property_counts() {
    let dir = tempfile::tempdir().unwrap();
    let fluree = FlureeBuilder::file(dir.path().to_string_lossy().to_string())
        .without_indexing()
        .without_ledger_caching()
        .build()
        .unwrap();
    fluree.create_ledger(LEDGER).await.unwrap();
    update(
        &fluree,
        "INSERT DATA { GRAPH ex:g { \
           ex:d0 a ex:Doc ; ex:t \"a\" ; ex:by ex:p . ex:d1 a ex:Doc ; ex:t \"b\" ; ex:by ex:p . \
           ex:d2 a ex:Doc ; ex:t \"c\" ; ex:by ex:p . ex:p a ex:Person ; ex:name \"n\" . } }",
    )
    .await;
    fluree
        .reindex(LEDGER, ReindexOptions::default())
        .await
        .unwrap();

    // The base index's lookups the build makes, on the pooled graph.
    let state = fluree.ledger(LEDGER).await.unwrap();
    let g_id = state
        .snapshot
        .graph_registry
        .assigned_graph_id("http://example.org/g")
        .unwrap();
    let store = state
        .binary_store
        .as_ref()
        .and_then(|te| {
            std::sync::Arc::clone(&te.0)
                .downcast::<BinaryIndexStore>()
                .ok()
        })
        .unwrap();
    assert!(store.is_pooled(g_id), "a small graph pools");
    let d0 = store
        .find_subject_id("http://example.org/d0")
        .unwrap()
        .unwrap();
    let rdf_type = store
        .sid_to_p_id(&Sid::new(
            fluree_vocab::namespaces::RDF,
            fluree_vocab::rdf_names::TYPE,
        ))
        .unwrap();
    let t = state.snapshot.t;
    let types = fluree_db_binary_index::batched_lookup_predicate_refs(
        &store,
        g_id,
        rdf_type,
        &[d0],
        t,
        &Tracker::disabled(),
    )
    .unwrap();
    assert_eq!(types.get(&d0).map(Vec::len), Some(1), "its one type");
    let properties = fluree_db_binary_index::batched_lookup_subject_properties(
        &store,
        g_id,
        &[d0],
        t,
        &Tracker::disabled(),
    )
    .unwrap();
    assert_eq!(
        properties.get(&d0).map(Vec::len),
        Some(3),
        "type, title, author"
    );

    update(
        &fluree,
        "DELETE DATA { GRAPH ex:g { ex:d0 a ex:Doc } } ; \
         INSERT DATA { GRAPH ex:g { ex:d0 a ex:Note } }",
    )
    .await;
    index(&fluree).await;
    let expected = vec![
        (
            "Doc".to_string(),
            2,
            vec![("by".to_string(), 2), ("t".to_string(), 2)],
        ),
        (
            "Note".to_string(),
            1,
            vec![("by".to_string(), 1), ("t".to_string(), 1)],
        ),
        ("Person".to_string(), 1, vec![("name".to_string(), 1)]),
    ];
    assert_eq!(class_table(&fluree, g_id).await, expected, "incremental");

    fluree
        .reindex(LEDGER, ReindexOptions::default())
        .await
        .unwrap();
    assert_eq!(class_table(&fluree, g_id).await, expected, "rebuilt");
}

/// A view policy denying a class covers the properties its class table
/// credits to that class. A property added to an already typed subject of a
/// pooled graph stays covered once an incremental build counts it, as before
/// indexing and after a full rebuild.
#[tokio::test]
async fn a_class_deny_policy_keeps_covering_a_property_added_in_a_pooled_graph() {
    let dir = tempfile::tempdir().unwrap();
    let fluree = FlureeBuilder::file(dir.path().to_string_lossy().to_string())
        .without_indexing()
        .without_ledger_caching()
        .build()
        .unwrap();
    fluree.create_ledger(LEDGER).await.unwrap();
    update(
        &fluree,
        "INSERT DATA { GRAPH ex:g { ex:alice a ex:Employee ; ex:name \"A\" . } }",
    )
    .await;
    fluree
        .reindex(LEDGER, ReindexOptions::default())
        .await
        .unwrap();
    update(
        &fluree,
        "INSERT DATA { GRAPH ex:g { ex:alice ex:salary 100 . } }",
    )
    .await;

    let salaries = || async {
        let query = serde_json::json!({
            "@context": {"ex": "http://example.org/"},
            "from": format!("{LEDGER}#http://example.org/g"),
            "opts": {
                "policy": [{
                    "@id": "ex:hideEmployees",
                    "f:required": true,
                    "f:onClass": [{"@id": "http://example.org/Employee"}],
                    "f:action": [{"@id": "f:view"}],
                    "f:allow": false
                }],
                "default-allow": true
            },
            "select": ["?s", "?sal"],
            "where": {"@id": "?s", "ex:salary": "?sal"}
        });
        let result = fluree.query_connection(&query).await.unwrap();
        let ledger = fluree.ledger(LEDGER).await.unwrap();
        result.to_jsonld(&ledger.snapshot).unwrap()
    };
    let hidden = serde_json::json!([]);
    assert_eq!(salaries().await, hidden, "before indexing");
    index(&fluree).await;
    assert_eq!(salaries().await, hidden, "after the incremental build");
    fluree
        .reindex(LEDGER, ReindexOptions::default())
        .await
        .unwrap();
    assert_eq!(salaries().await, hidden, "after a full rebuild");
}
