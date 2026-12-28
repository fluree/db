//! An instance's index builds stage under its index staging directory, set by
//! `FlureeBuilder::with_index_staging_dir` (the server's `--index-staging-dir`)
//! or by the `data_dir` of `with_indexer_config`: the background worker's
//! builds, a reindex and `build_index`, with or without background indexing.
//!
//! A full rebuild leaves `{data_dir}/{name}/{branch}/tmp_import` behind once
//! it has removed its session directory, which is how these tests see where
//! it staged.

#![cfg(feature = "native")]

use fluree_db_api::{Fluree, FlureeBuilder, ReindexOptions, TriggerIndexOptions};
use serde_json::json;
use std::path::Path;

async fn seed(fluree: &Fluree, ledger_id: &str) {
    let ledger = fluree
        .create_ledger(ledger_id)
        .await
        .expect("create ledger");
    let tx = json!({
        "@context": { "ex": "http://example.org/" },
        "@id": "ex:alice",
        "ex:name": "Alice",
    });
    fluree.insert(ledger, &tx).await.expect("insert");
}

/// Whether a rebuild of `name`'s `main` branch staged under `data_dir`.
fn staged_under(data_dir: &Path, name: &str) -> bool {
    data_dir.join(name).join("main").join("tmp_import").is_dir()
}

#[tokio::test]
async fn reindex_stages_under_the_builders_data_dir() {
    let staging = tempfile::tempdir().expect("tempdir");
    let fluree = FlureeBuilder::memory()
        .with_index_staging_dir(staging.path())
        .build_memory();
    assert_eq!(fluree.index_staging_dir(), Some(staging.path()));
    seed(&fluree, "it/data-dir-reindex:main").await;

    fluree
        .reindex("it/data-dir-reindex:main", ReindexOptions::default())
        .await
        .expect("reindex");
    assert!(staged_under(staging.path(), "it/data-dir-reindex"));
}

#[tokio::test]
async fn the_data_dir_outlives_without_indexing() {
    let storage = tempfile::tempdir().expect("tempdir");
    let staging = tempfile::tempdir().expect("tempdir");
    let fluree = FlureeBuilder::file(storage.path().to_string_lossy().to_string())
        .with_index_staging_dir(staging.path())
        .without_indexing()
        .build()
        .expect("build");
    seed(&fluree, "it/data-dir-unindexed:main").await;

    fluree
        .reindex("it/data-dir-unindexed:main", ReindexOptions::default())
        .await
        .expect("reindex");
    assert!(staged_under(staging.path(), "it/data-dir-unindexed"));
}

#[tokio::test]
async fn a_data_dir_in_the_indexer_config_reaches_a_reindex() {
    let staging = tempfile::tempdir().expect("tempdir");
    let fluree = FlureeBuilder::memory()
        .with_indexer_config(
            fluree_db_indexer::IndexerConfig::default().with_data_dir(staging.path()),
        )
        .build_memory();
    seed(&fluree, "it/data-dir-config:main").await;

    fluree
        .reindex("it/data-dir-config:main", ReindexOptions::default())
        .await
        .expect("reindex");
    assert!(staged_under(staging.path(), "it/data-dir-config"));
}

#[tokio::test]
async fn build_index_stages_under_the_data_dir() {
    let staging = tempfile::tempdir().expect("tempdir");
    let fluree = FlureeBuilder::memory()
        .with_index_staging_dir(staging.path())
        .build_memory();
    seed(&fluree, "it/data-dir-build:main").await;

    // No index yet, so this build is a full rebuild.
    fluree
        .build_index("it/data-dir-build:main")
        .await
        .expect("build_index");
    assert!(staged_under(staging.path(), "it/data-dir-build"));
}

#[tokio::test]
async fn the_background_worker_stages_under_the_builders_data_dir() {
    let storage = tempfile::tempdir().expect("tempdir");
    let staging = tempfile::tempdir().expect("tempdir");
    let fluree = FlureeBuilder::file(storage.path().to_string_lossy().to_string())
        .with_index_staging_dir(staging.path())
        .build()
        .expect("build");
    seed(&fluree, "it/data-dir-worker:main").await;

    // The ledger's first index is a full rebuild.
    fluree
        .trigger_index("it/data-dir-worker:main", TriggerIndexOptions::default())
        .await
        .expect("trigger_index");
    assert!(staged_under(staging.path(), "it/data-dir-worker"));
}

/// A worker the embedder starts beside the instance's, such as a Raft
/// leader's, runs with what the builder gave the instance's own worker.
#[tokio::test]
async fn a_worker_beside_the_instances_runs_with_its_configuration() {
    let storage = tempfile::tempdir().expect("tempdir");
    let staging = tempfile::tempdir().expect("tempdir");
    let interval = std::time::Duration::from_secs(17);
    let fluree = FlureeBuilder::file(storage.path().to_string_lossy().to_string())
        .with_index_staging_dir(staging.path())
        .with_gc_settings(Some(7), Some(11), Some(13))
        .with_indexer_catchup_interval(interval)
        .build()
        .expect("build");

    let config = fluree.worker_indexer_config();
    assert_eq!(config.data_dir.as_deref(), Some(staging.path()));
    assert_eq!(config.gc_max_old_indexes, 7);
    assert_eq!(config.gc_min_time_mins, 11);
    assert_eq!(config.gc_hard_max_old_indexes, Some(13));
    assert_eq!(config.catchup_interval, interval);
    assert!(config.ledger_config_provider.is_some());
}

/// Without a background worker it is the defaults, still staging under the
/// instance's directory.
#[tokio::test]
async fn without_a_worker_the_configuration_keeps_the_staging_dir() {
    let storage = tempfile::tempdir().expect("tempdir");
    let staging = tempfile::tempdir().expect("tempdir");
    let fluree = FlureeBuilder::file(storage.path().to_string_lossy().to_string())
        .with_index_staging_dir(staging.path())
        .without_indexing()
        .build()
        .expect("build");

    let config = fluree.worker_indexer_config();
    assert_eq!(config.data_dir.as_deref(), Some(staging.path()));
    assert!(config.ledger_config_provider.is_some());
}

/// A bulk import stages under the staging directory too, in an `import`
/// directory of its own beside a rebuild's, unless `FLUREE_IMPORT_DIR` names
/// another place. CI leaves that variable unset.
#[tokio::test]
async fn a_bulk_import_stages_under_the_staging_dir() {
    assert!(
        std::env::var_os("FLUREE_IMPORT_DIR").is_none(),
        "FLUREE_IMPORT_DIR overrides the staging directory for imports"
    );
    let storage = tempfile::tempdir().expect("tempdir");
    let staging = tempfile::tempdir().expect("tempdir");
    let source = tempfile::tempdir().expect("tempdir");
    let ttl = source.path().join("data.ttl");
    std::fs::write(
        &ttl,
        "<http://example.org/alice> <http://example.org/name> \"Alice\" .\n",
    )
    .expect("write source");
    let fluree = FlureeBuilder::file(storage.path().to_string_lossy().to_string())
        .with_index_staging_dir(staging.path())
        .build()
        .expect("build");

    fluree
        .create("it/data-dir-import:main")
        .import(&ttl)
        .threads(1)
        .execute()
        .await
        .expect("import");
    assert!(staging
        .path()
        .join("it/data-dir-import/main/import")
        .is_dir());
}

/// A rebuild first clears the sessions a crashed rebuild of the same ledger
/// left under the staging directory.
#[tokio::test]
async fn a_rebuild_clears_a_crashed_rebuilds_sessions() {
    let staging = tempfile::tempdir().expect("tempdir");
    let fluree = FlureeBuilder::memory()
        .with_index_staging_dir(staging.path())
        .build_memory();
    seed(&fluree, "it/data-dir-crash:main").await;
    let ended = {
        let mut child = std::process::Command::new("true").spawn().unwrap();
        let pid = child.id();
        child.wait().unwrap();
        pid
    };
    let crashed = staging
        .path()
        .join("it/data-dir-crash/main/index")
        .join(format!("{ended}-crashed"));
    std::fs::create_dir_all(&crashed).unwrap();

    fluree
        .reindex("it/data-dir-crash:main", ReindexOptions::default())
        .await
        .expect("reindex");
    assert!(!crashed.exists());
}
