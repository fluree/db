//! A live store, a repository and a restored store on S3 (LocalStack), S3
//! copying index files between them.
//!
//! Run (requires Docker):
//!   cargo test -p fluree-db-backup --features aws-testcontainers --lib s3

use aws_config::{BehaviorVersion, Region};
use aws_sdk_s3::config::Credentials;
use fluree_db_storage_aws::{S3Config, S3Copy, S3Storage};
use std::time::Duration;
use testcontainers::core::{IntoContainerPort, WaitFor};
use testcontainers::{runners::AsyncRunner, ContainerAsync, GenericImage, ImageExt};

use super::*;

const EDGE_PORT: u16 = 4566;
const LIVE: &str = "fluree-live";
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

fn config(endpoint: &str, bucket: &str, prefix: &str) -> S3Config {
    S3Config {
        bucket: bucket.to_string(),
        prefix: Some(prefix.to_string()),
        endpoint: Some(endpoint.to_string()),
        force_path_style: Some(true),
        ..Default::default()
    }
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
    for bucket in [LIVE, BUCKET] {
        client.create_bucket().bucket(bucket).send().await.unwrap();
    }
    let store = |bucket, prefix| crate::open::s3_with(&sdk, config(&endpoint, bucket, prefix));

    let live_dir = tempfile::tempdir().unwrap();
    let fluree = fixture(live_dir.path()).await;
    let cluster = FakeCluster::with([checkpoint(live_dir.path(), &fluree, 10).await]);
    let live = store(LIVE, "live data").await.unwrap();
    super::provider::upload(live_dir.path(), &live).await;
    let (live, counts) = Counting::wrap(live);
    let repo = Repository::init(
        store(BUCKET, "repo").await.unwrap(),
        Policy { keep_days: None },
    )
    .await
    .unwrap();
    let report = run_backup(live, &repo, &cluster, &options()).await.unwrap();
    assert!(report.published.is_some());
    assert!(report.uncovered.is_empty(), "{:?}", report.uncovered);
    assert!(report.copied.copied_by_provider > 0, "{:?}", report.copied);
    let read = counts.get_keys.lock().unwrap().clone();
    assert!(!read.iter().any(|key| key.ends_with(".fli")), "{read:?}");

    let target = store(BUCKET, "restored").await.unwrap();
    let restored = run_restore(
        &repo,
        Arc::clone(&target),
        &cluster,
        &RestoreOptions::default(),
    )
    .await
    .unwrap();
    assert!(restored.reindex.is_empty(), "{:?}", restored.reindex);
    assert!(restored.copied.copied_by_provider > 0);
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

#[tokio::test(flavor = "multi_thread")]
async fn s3_copies_an_object_and_says_what_it_wrote() {
    use fluree_db_core::{StorageRead, StorageWrite};
    use sha2::{Digest, Sha256};

    let (_lock, _container, endpoint) = localstack().await;
    let sdk = aws_config::defaults(BehaviorVersion::latest())
        .region(Region::new("us-east-1"))
        .endpoint_url(&endpoint)
        .credentials_provider(Credentials::new("test", "test", None, None, "localstack"))
        .load()
        .await;
    let from = S3Storage::new(&sdk, config(&endpoint, LIVE, "a b/@x"))
        .await
        .unwrap();
    let to = S3Storage::new(&sdk, config(&endpoint, BUCKET, "repo"))
        .await
        .unwrap();
    let client = aws_sdk_s3::Client::from_conf(
        aws_sdk_s3::config::Builder::from(&sdk)
            .force_path_style(true)
            .build(),
    );
    for bucket in [LIVE, BUCKET] {
        client.create_bucket().bucket(bucket).send().await.unwrap();
    }
    // Characters a copy source has to escape.
    let address = "fluree:s3://l+1/@shared/é%20.dict";
    let key = from.to_key(address).unwrap();
    assert_eq!(
        to.copy_from(LIVE, &key, address).await.unwrap(),
        S3Copy::SourceMissing
    );
    from.write_bytes(address, b"one").await.unwrap();
    assert_eq!(
        to.copy_from(LIVE, &key, address).await.unwrap(),
        S3Copy::Copied {
            sha256: Some(Sha256::digest(b"one").into())
        }
    );
    assert_eq!(to.read_bytes(address).await.unwrap(), b"one");
    assert!(to.copy_from("no-such-bucket", &key, address).await.is_err());
}
