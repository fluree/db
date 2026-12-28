//! A running `build_client()` client installs the indexes it builds, on
//! every storage it supports without containers. The S3 storages run the same
//! check in `it_storage_s3_testcontainers`.

use crate::support::client_index_install::assert_running_client_installs_its_indexes;
use fluree_db_api::FlureeBuilder;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_running_memory_client_installs_its_indexes() {
    assert_running_client_installs_its_indexes(FlureeBuilder::memory(), "installs-memory:main")
        .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_running_file_client_installs_its_indexes() {
    let dir = tempfile::TempDir::new().expect("tempdir");
    assert_running_client_installs_its_indexes(
        FlureeBuilder::file(dir.path().to_string_lossy()),
        "installs-file:main",
    )
    .await;
}
