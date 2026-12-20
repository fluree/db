//! A backup in an S3 repository, restored into an S3 store, on LocalStack.
//!
//! Run (requires Docker):
//!   cargo test -p fluree-db-backup --features aws-testcontainers --lib s3

use aws_config::{BehaviorVersion, Region};
use aws_sdk_s3::config::Credentials;
use fluree_db_storage_aws::{S3Config, S3Storage};
use std::time::Duration;
use testcontainers::core::{IntoContainerPort, WaitFor};
use testcontainers::{runners::AsyncRunner, ContainerAsync, GenericImage, ImageExt};

use super::*;

const EDGE_PORT: u16 = 4566;
const BUCKET: &str = "fluree-backup";

/// LocalStack tests across the workspace take this lock, so one container
/// runs at a time.
fn localstack_lock() -> std::fs::File {
    let path = std::env::temp_dir().join("fluree-localstack-tests.lock");
    let file = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(&path)
        .unwrap_or_else(|e| panic!("open {}: {e}", path.display()));
    file.lock()
        .unwrap_or_else(|e| panic!("lock {}: {e}", path.display()));
    file
}

async fn localstack() -> (std::fs::File, ContainerAsync<GenericImage>, String) {
    let lock = tokio::task::spawn_blocking(localstack_lock).await.unwrap();
    let container = GenericImage::new("localstack/localstack", "4.4")
        .with_exposed_port(EDGE_PORT.tcp())
        .with_wait_for(WaitFor::message_on_stdout("Ready."))
        .with_env_var("SERVICES", "s3")
        .with_env_var("SKIP_SSL_CERT_DOWNLOAD", "1")
        .with_startup_timeout(Duration::from_secs(300))
        .start()
        .await
        .expect("LocalStack started (Docker must be running)");
    let port = container.get_host_port_ipv4(EDGE_PORT).await.unwrap();
    (lock, container, format!("http://127.0.0.1:{port}"))
}

async fn s3_store(
    sdk: &aws_config::SdkConfig,
    endpoint: &str,
    prefix: &str,
) -> Arc<dyn ObjectStore> {
    let storage = S3Storage::new(
        sdk,
        S3Config {
            bucket: BUCKET.to_string(),
            prefix: Some(prefix.to_string()),
            endpoint: Some(endpoint.to_string()),
            force_path_style: Some(true),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    Arc::new(StorageStore::new(storage))
}

#[tokio::test(flavor = "multi_thread")]
async fn a_backup_in_s3_restores_into_an_s3_store() {
    let (_lock, _container, endpoint) = localstack().await;
    let sdk = aws_config::defaults(BehaviorVersion::latest())
        .region(Region::new("us-east-1"))
        .endpoint_url(&endpoint)
        .credentials_provider(Credentials::new("test", "test", None, None, "localstack"))
        .load()
        .await;
    let client = aws_sdk_s3::Client::from_conf(
        aws_sdk_s3::config::Builder::from(&sdk)
            .force_path_style(true)
            .build(),
    );
    client.create_bucket().bucket(BUCKET).send().await.unwrap();

    let live_dir = tempfile::tempdir().unwrap();
    let fluree = fixture(live_dir.path()).await;
    let cluster = FakeCluster::with([checkpoint(live_dir.path(), &fluree, 10).await]);
    let repo = Repository::init(
        s3_store(&sdk, &endpoint, "repo").await,
        Policy { keep_days: None },
    )
    .await
    .unwrap();
    let report = run_backup(file_store(live_dir.path()), &repo, &cluster, &options())
        .await
        .unwrap();
    assert!(report.published.is_some());

    let target = s3_store(&sdk, &endpoint, "restored").await;
    let restored = run_restore(
        &repo,
        Arc::clone(&target),
        &cluster,
        &RestoreOptions::default(),
    )
    .await
    .unwrap();
    assert!(restored.reindex.is_empty(), "{:?}", restored.reindex);
    let again = run_restore(
        &repo,
        Arc::clone(&target),
        &cluster,
        &RestoreOptions::default(),
    )
    .await;
    assert!(matches!(again, Err(Error::Restore(_))), "{again:?}");

    // Read what the restore wrote through a folder.
    let copy_dir = tempfile::tempdir().unwrap();
    let keys = target.list("").await.unwrap();
    assert!(!keys.is_empty());
    for key in keys {
        let bytes = target.get(&key).await.unwrap().unwrap();
        let path = copy_dir.path().join(&key);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, bytes).unwrap();
    }
    copy_nameservice(live_dir.path(), copy_dir.path());
    let copy = open(copy_dir.path()).await;
    for ledger in ["bk:main", "bk:dev"] {
        assert_eq!(names(&copy, ledger).await, names(&fluree, ledger).await);
    }
}
