//! Bulk import of lists written out as `rdf:first` / `rdf:rest` triples.
//!
//! A transaction stores a list spelled out over the document's own blank
//! nodes compactly, as it stores a `( … )`. A bulk import stores it the same
//! way, whether its source is one chunk or cut into several, so an N-Triples
//! export re-imports as the lists it was exported from.

#![cfg(feature = "native")]

use crate::support;
use fluree_db_api::export::ExportFormat;
use fluree_db_api::FlureeBuilder;
use serde_json::{json, Value as JsonValue};

fn ctx() -> JsonValue {
    json!({"ex": "http://example.org/"})
}

/// `subject`'s properties as a JSON-LD crawl returns them: a list in order.
async fn crawl(fluree: &fluree_db_api::Fluree, ledger_id: &str, subject: &str) -> JsonValue {
    let ledger = fluree.ledger(ledger_id).await.expect("load");
    let query = json!({"@context": ctx(), "selectOne": {subject: ["*"]}});
    support::query_jsonld(fluree, &ledger, &query)
        .await
        .expect("crawl")
        .to_jsonld_async(ledger.as_graph_db_ref(0))
        .await
        .expect("to_jsonld")
}

/// Every default-graph value, sorted. A JSON-LD query sees a compact list's
/// members as values, and a list stored as triples as its head node.
async fn triples(fluree: &fluree_db_api::Fluree, ledger_id: &str) -> Vec<JsonValue> {
    let ledger = fluree.ledger(ledger_id).await.expect("load");
    let query = json!({
        "select": ["?s", "?p", "?o"],
        "where": {"@id": "?s", "?p": "?o"}
    });
    let rows = support::query_jsonld(fluree, &ledger, &query)
        .await
        .expect("query")
        .to_jsonld(&ledger.snapshot)
        .expect("to_jsonld");
    support::normalize_rows(&rows)
}

/// The values of `subject ex:p`, sorted: a compact list's members, or the
/// head node of a list stored as triples.
async fn values(fluree: &fluree_db_api::Fluree, ledger_id: &str, subject: &str) -> Vec<JsonValue> {
    let ledger = fluree.ledger(ledger_id).await.expect("load");
    let query = json!({
        "@context": ctx(),
        "select": ["?o"],
        "where": {"@id": subject, "ex:p": "?o"}
    });
    let rows = support::query_jsonld(fluree, &ledger, &query)
        .await
        .expect("query")
        .to_jsonld(&ledger.snapshot)
        .expect("to_jsonld");
    support::normalize_rows(&rows)
}

async fn insert_turtle(fluree: &fluree_db_api::Fluree, ledger_id: &str, text: &str) {
    fluree.create_ledger(ledger_id).await.expect("create");
    fluree
        .graph(ledger_id)
        .transact()
        .insert_turtle(text)
        .commit()
        .await
        .unwrap_or_else(|e| panic!("insert: {e}\n{text}"));
}

/// Import the files in `dir` into a new ledger `alias`; the import's last `t`.
async fn import(
    fluree: &fluree_db_api::Fluree,
    alias: &str,
    dir: &std::path::Path,
    chunk_size_mb: Option<usize>,
) -> i64 {
    let mut builder = fluree
        .create(alias)
        .import(dir)
        .threads(1)
        .memory_budget_mb(256)
        .cleanup(false);
    if let Some(mb) = chunk_size_mb {
        builder = builder.chunk_size_mb(mb);
    }
    builder.execute().await.expect("import").t
}

/// An N-Triples export writes each list as its cells; a bulk import of it
/// stores them as the lists they were.
#[tokio::test]
async fn an_ntriples_export_imports_as_the_lists_it_spells_out() {
    let db_dir = tempfile::tempdir().expect("db tmpdir");
    let data_dir = tempfile::tempdir().expect("data tmpdir");
    let fluree = FlureeBuilder::file(db_dir.path().to_string_lossy().to_string())
        .build()
        .expect("build file-backed Fluree");

    let source = "it/import-spelled-lists/source:main";
    insert_turtle(
        &fluree,
        source,
        "@prefix ex: <http://example.org/> .
         ex:s ex:items ( \"c\" \"a\" \"b\" ) ; ex:nested ( ( 1 2 ) 3 ) .
         ex:t ex:refs ( ex:z ex:y ) ; ex:name \"t\" .",
    )
    .await;
    let mut nt = Vec::new();
    fluree
        .export(source)
        .format(ExportFormat::NTriples)
        .write_to(&mut nt)
        .await
        .expect("export");
    let nt = String::from_utf8(nt).expect("UTF-8 export");
    assert!(
        nt.contains("rdf-syntax-ns#first"),
        "lists export as cells: {nt}"
    );
    std::fs::write(data_dir.path().join("source.nt"), &nt).expect("write export");

    let copy = "it/import-spelled-lists/copy:main";
    import(&fluree, copy, data_dir.path(), None).await;

    assert_eq!(
        triples(&fluree, copy).await,
        triples(&fluree, source).await,
        "the copy holds the lists' members, not their cells"
    );
    for subject in ["ex:s", "ex:t"] {
        assert_eq!(
            crawl(&fluree, copy, subject).await,
            crawl(&fluree, source, subject).await,
            "{subject}'s lists in the same order"
        );
    }
}

/// A list whose edge and cells fall in different chunks of one file is
/// stored compactly, nested lists included, and a node another chunk
/// describes stays triples, as a transaction of the file stores them.
#[tokio::test]
async fn a_list_cut_across_chunks_is_stored_as_a_transaction_stores_it() {
    let db_dir = tempfile::tempdir().expect("db tmpdir");
    let data_dir = tempfile::tempdir().expect("data tmpdir");
    let fluree = FlureeBuilder::file(db_dir.path().to_string_lossy().to_string())
        .build()
        .expect("build file-backed Fluree");

    const FIRST: &str = "<http://www.w3.org/1999/02/22-rdf-syntax-ns#first>";
    const REST: &str = "<http://www.w3.org/1999/02/22-rdf-syntax-ns#rest>";
    const NIL: &str = "<http://www.w3.org/1999/02/22-rdf-syntax-ns#nil>";
    let padding = |from: usize| -> String {
        (from..from + 11_000)
            .map(|i| {
                format!(
                    "<http://example.org/filler{i}> <http://example.org/d> \
                     \"padding that pushes what follows into a later import chunk\" .\n"
                )
            })
            .collect()
    };
    // Edges whose cells are in later chunks; and ex:w's whole list, whose
    // cell the last chunk names again.
    let mut text = format!(
        "<http://example.org/s> <http://example.org/p> _:l0 .\n\
         <http://example.org/u> <http://example.org/p> _:n0 .\n\
         <http://example.org/t> <http://example.org/p> _:m0 .\n\
         <http://example.org/w> <http://example.org/p> _:d0 .\n\
         _:d0 {FIRST} \"y\" .\n_:d0 {REST} {NIL} .\n"
    );
    text.push_str(&padding(0));
    // The cells of those edges; and ex:v's whole list, no other chunk names.
    text.push_str(&format!(
        "_:l0 {FIRST} \"a\" .\n_:l0 {REST} _:l1 .\n_:l1 {FIRST} \"b\" .\n_:l1 {REST} {NIL} .\n\
         _:n0 {FIRST} _:i0 .\n_:n0 {REST} {NIL} .\n\
         _:m0 {FIRST} \"x\" .\n_:m0 {REST} {NIL} .\n\
         <http://example.org/v> <http://example.org/p> _:k0 .\n\
         _:k0 {FIRST} \"c\" .\n_:k0 {REST} _:k1 .\n_:k1 {FIRST} \"d\" .\n_:k1 {REST} {NIL} .\n"
    ));
    text.push_str(&padding(11_000));
    text.push_str(&format!(
        "_:i0 {FIRST} \"1\" .\n_:i0 {REST} {NIL} .\n\
         _:m0 <http://example.org/note> \"no cell\" .\n\
         <http://example.org/w2> <http://example.org/q> _:d0 .\n"
    ));
    assert!(
        text.len() > 2 * 1024 * 1024,
        "fixture must span three chunks"
    );
    std::fs::write(data_dir.path().join("lists.nt"), &text).expect("write fixture");

    let copy = "it/import-spelled-lists/cut:main";
    let t = import(&fluree, copy, data_dir.path(), Some(1)).await;
    // Three chunks, the middle one's held-back list, and the lists decided
    // at the end.
    assert!(
        t >= 5,
        "test is vacuous unless the file was cut and a chunk held back a list: t = {t}"
    );

    let reference = "it/import-spelled-lists/reference:main";
    insert_turtle(
        &fluree,
        reference,
        "@prefix ex: <http://example.org/> .
         ex:s ex:p ( \"a\" \"b\" ) .
         ex:u ex:p ( ( \"1\" ) ) .
         ex:v ex:p ( \"c\" \"d\" ) .",
    )
    .await;
    for subject in ["ex:s", "ex:u", "ex:v"] {
        assert_eq!(
            values(&fluree, copy, subject).await,
            values(&fluree, reference, subject).await,
            "{subject}'s list, cut across chunks, is stored compactly"
        );
        assert_eq!(
            crawl(&fluree, copy, subject).await["ex:p"],
            crawl(&fluree, reference, subject).await["ex:p"],
            "{subject}'s list in order"
        );
    }

    let ledger = fluree.ledger(copy).await.expect("load");
    let rows = support::query_jsonld(
        &fluree,
        &ledger,
        &json!({
            "@context": ctx(),
            "select": ["?first", "?note"],
            "where": [
                {"@id": "ex:t", "ex:p": "?m"},
                {"@id": "?m", "http://www.w3.org/1999/02/22-rdf-syntax-ns#first": "?first",
                 "ex:note": "?note"}
            ]
        }),
    )
    .await
    .expect("query")
    .to_jsonld(&ledger.snapshot)
    .expect("to_jsonld");
    assert_eq!(
        rows,
        json!([["x", "no cell"]]),
        "a node another chunk describes stays triples"
    );

    let rows = support::query_jsonld(
        &fluree,
        &ledger,
        &json!({
            "@context": ctx(),
            "select": ["?first"],
            "where": [
                {"@id": "ex:w", "ex:p": "?d"},
                {"@id": "ex:w2", "ex:q": "?d"},
                {"@id": "?d", "http://www.w3.org/1999/02/22-rdf-syntax-ns#first": "?first"}
            ]
        }),
    )
    .await
    .expect("query")
    .to_jsonld(&ledger.snapshot)
    .expect("to_jsonld");
    assert_eq!(
        rows,
        json!([["y"]]),
        "a list a chunk held back, whose cell another chunk names, stays triples"
    );
}

/// A file that describes its blank nodes apart from their edges, as an
/// N-Triples export does, carries those edges to the import's end, where
/// they are stored as they are, in commits of their own.
#[tokio::test]
async fn edges_carried_to_the_end_are_all_stored() {
    let db_dir = tempfile::tempdir().expect("db tmpdir");
    let data_dir = tempfile::tempdir().expect("data tmpdir");
    let fluree = FlureeBuilder::file(db_dir.path().to_string_lossy().to_string())
        .build()
        .expect("build file-backed Fluree");

    const NODES: usize = 24_000;
    let mut text: String = (0..NODES)
        .map(|i| format!("_:b{i} <http://example.org/name> \"b{i}\" .\n"))
        .collect();
    text.extend(
        (0..NODES).map(|i| format!("<http://example.org/s{i}> <http://example.org/p> _:b{i} .\n")),
    );
    assert!(
        (2 * 1024 * 1024..3 * 1024 * 1024).contains(&text.len()),
        "fixture must span three chunks: {} bytes",
        text.len()
    );
    std::fs::write(data_dir.path().join("nodes.nt"), &text).expect("write fixture");

    let copy = "it/import-spelled-lists/carried:main";
    let t = import(&fluree, copy, data_dir.path(), Some(1)).await;
    assert!(
        t >= 4,
        "test is vacuous unless the file was cut and its edges carried: t = {t}"
    );

    let ledger = fluree.ledger(copy).await.expect("load");
    let count = support::query_jsonld(
        &fluree,
        &ledger,
        &json!({
            "@context": ctx(),
            "select": ["(count ?b)"],
            "where": [{"@id": "?s", "ex:p": "?b"}, {"@id": "?b", "ex:name": "?n"}]
        }),
    )
    .await
    .expect("count")
    .to_jsonld(&ledger.snapshot)
    .expect("to_jsonld");
    assert_eq!(count, json!([[NODES]]), "every edge reaches its node");
    let rows = support::query_jsonld(
        &fluree,
        &ledger,
        &json!({
            "@context": ctx(),
            "select": ["?n"],
            "where": [{"@id": "ex:s7", "ex:p": "?b"}, {"@id": "?b", "ex:name": "?n"}]
        }),
    )
    .await
    .expect("query")
    .to_jsonld(&ledger.snapshot)
    .expect("to_jsonld");
    assert_eq!(rows, json!([["b7"]]));
}

/// The values of `subject ex:p` in the named graph `ex:g`, sorted.
async fn graph_values(
    fluree: &fluree_db_api::Fluree,
    ledger_id: &str,
    subject: &str,
) -> Vec<String> {
    let ledger = fluree.ledger(ledger_id).await.expect("load");
    let sparql = format!(
        "PREFIX ex: <http://example.org/>
         SELECT ?o WHERE {{ GRAPH ex:g {{ {subject} ex:p ?o }} }}"
    );
    let json = support::query_sparql(fluree, &ledger, &sparql)
        .await
        .unwrap_or_else(|e| panic!("query failed: {e}\n{sparql}"))
        .to_sparql_json(&ledger.snapshot)
        .expect("sparql json");
    let mut values: Vec<String> = json["results"]["bindings"]
        .as_array()
        .expect("bindings")
        .iter()
        .map(|b| b["o"]["value"].as_str().unwrap_or_default().to_string())
        .collect();
    values.sort();
    values
}

/// A list spelled out in a named graph of a TriG or N-Quads file is stored
/// as a transaction stores it: `ex:p` binds its members, not its head node.
#[tokio::test]
async fn a_list_in_a_named_graph_imports_as_a_transaction_stores_it() {
    let db_dir = tempfile::tempdir().expect("db tmpdir");
    let fluree = FlureeBuilder::file(db_dir.path().to_string_lossy().to_string())
        .build()
        .expect("build file-backed Fluree");

    let reference = "it/import-spelled-lists/graph-reference:main";
    fluree.create_ledger(reference).await.expect("create");
    fluree
        .graph(reference)
        .transact()
        .sparql_update(
            "PREFIX ex: <http://example.org/>
             PREFIX rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#>
             INSERT DATA { GRAPH ex:g {
               ex:t ex:p _:l0 . _:l0 rdf:first \"c\" ; rdf:rest _:l1 .
               _:l1 rdf:first \"c2\" ; rdf:rest rdf:nil .
               ex:u ex:p _:m0 . _:m0 rdf:first \"d\" ; rdf:rest rdf:nil .
             } }",
        )
        .commit()
        .await
        .expect("insert");

    let trig_dir = tempfile::tempdir().expect("data tmpdir");
    std::fs::write(
        trig_dir.path().join("lists.trig"),
        "@prefix ex: <http://example.org/> .
         @prefix rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .
         ex:x ex:q \"default graph\" .
         GRAPH ex:g {
           _:l1 rdf:first \"c2\" ; rdf:rest rdf:nil .
           ex:t ex:p _:l0 . _:l0 rdf:first \"c\" ; rdf:rest _:l1 .
         }",
    )
    .expect("write trig");
    let nq_dir = tempfile::tempdir().expect("data tmpdir");
    std::fs::write(
        nq_dir.path().join("lists.nq"),
        "<http://example.org/u> <http://example.org/p> _:m0 <http://example.org/g> .
_:m0 <http://www.w3.org/1999/02/22-rdf-syntax-ns#first> \"d\" <http://example.org/g> .
_:m0 <http://www.w3.org/1999/02/22-rdf-syntax-ns#rest> <http://www.w3.org/1999/02/22-rdf-syntax-ns#nil> <http://example.org/g> .
",
    )
    .expect("write nquads");

    let trig = "it/import-spelled-lists/graph-trig:main";
    import(&fluree, trig, trig_dir.path(), None).await;
    let nq = "it/import-spelled-lists/graph-nq:main";
    import(&fluree, nq, nq_dir.path(), None).await;

    let mut imported = Vec::new();
    let mut transacted = Vec::new();
    for (copy, subject) in [(trig, "ex:t"), (nq, "ex:u")] {
        imported.push((subject, graph_values(&fluree, copy, subject).await));
        transacted.push((subject, graph_values(&fluree, reference, subject).await));
    }
    assert_eq!(imported, transacted);
    assert_eq!(transacted[0].1, ["c", "c2"], "the reference stores members");
}
