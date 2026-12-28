//! A Turtle file larger than one chunk is imported in streamed chunks, its
//! `@prefix` lines (the prelude) applying to every chunk. The prelude's
//! namespaces are new to the ledger, so the import's commits must publish
//! them: a full rebuild from the commit chain resolves terms only through
//! the namespaces the commits define.

#![cfg(feature = "native")]

use crate::support;
use std::io::Write;

use fluree_db_api::{Fluree, FlureeBuilder, ReindexOptions};

const LEDGER: &str = "test/ns-prelude:main";
const SUBJECT_COUNT: usize = 30_000;
const QUERY: &str =
    "PREFIX ex: <http://example.org/vocab#> SELECT (COUNT(*) AS ?c) WHERE { ?s ex:name ?name }";

/// `SUBJECT_COUNT` statements under two `@prefix` declarations. At about
/// 60 bytes a line this is well over 1 MB, so `chunk_size_mb(1)` streams it
/// in chunks that share the prelude.
fn write_dataset(path: &std::path::Path) {
    let mut f = std::io::BufWriter::new(std::fs::File::create(path).unwrap());
    writeln!(f, "@prefix ex: <http://example.org/vocab#> .").unwrap();
    writeln!(f, "@prefix id: <http://example.org/id/> .").unwrap();
    for j in 0..SUBJECT_COUNT {
        writeln!(
            f,
            "id:s{j} ex:name \"subject {j}, padded past one chunk\" ."
        )
        .unwrap();
    }
}

async fn count(fluree: &Fluree) -> u64 {
    let ledger = fluree.ledger(LEDGER).await.expect("load ledger");
    let result = support::query_sparql(fluree, &ledger, QUERY)
        .await
        .expect("query");
    let json = result
        .to_sparql_json(&ledger.snapshot)
        .expect("sparql json");
    json["results"]["bindings"][0]["c"]["value"]
        .as_str()
        .expect("count value")
        .parse()
        .expect("count is a number")
}

#[tokio::test]
async fn a_streamed_imports_prelude_namespaces_survive_a_full_rebuild() {
    let data_dir = tempfile::tempdir().expect("data tmpdir");
    let db_dir = tempfile::tempdir().expect("db tmpdir");
    let ttl_path = data_dir.path().join("data.ttl");
    write_dataset(&ttl_path);

    let fluree = FlureeBuilder::file(db_dir.path().to_string_lossy().to_string())
        .build()
        .expect("build file-backed Fluree");
    let result = fluree
        .create(LEDGER)
        .import(&ttl_path)
        .threads(2)
        .memory_budget_mb(128)
        .chunk_size_mb(1)
        .execute()
        .await
        .expect("import");
    assert!(
        result.t > 1,
        "vacuous unless the file was split: {} chunk(s)",
        result.t
    );
    assert_eq!(count(&fluree).await, SUBJECT_COUNT as u64, "after import");

    let cs = fluree.content_store(&fluree.storage_namespace(LEDGER).await.unwrap());
    let head = fluree
        .ledger(LEDGER)
        .await
        .expect("load ledger")
        .head_commit_id
        .expect("head commit");
    let walk = fluree_db_core::collect_first_parent_cids_with_split_mode(cs.as_ref(), &head, 0)
        .await
        .expect("walk commits");
    for ns in ["http://example.org/vocab#", "http://example.org/id/"] {
        assert!(
            walk.namespace_codes.values().any(|prefix| prefix == ns),
            "no commit publishes {ns}: {:?}",
            walk.namespace_codes
        );
    }

    fluree
        .reindex(LEDGER, ReindexOptions::default())
        .await
        .expect("reindex");

    // A fresh instance, so the rebuilt root is loaded rather than a cached one.
    let fluree = FlureeBuilder::file(db_dir.path().to_string_lossy().to_string())
        .without_storage_lock()
        .build()
        .expect("build second Fluree");
    assert_eq!(count(&fluree).await, SUBJECT_COUNT as u64, "after reindex");
}
