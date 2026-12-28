//! S3 storage integration tests using testcontainers + LocalStack.
//!
//! Run (requires Docker):
//!   cargo test -p fluree-db-api --features aws,aws-testcontainers --test it_storage_s3_testcontainers -- --nocapture

#![cfg(feature = "aws-testcontainers")]

mod support;

use aws_config::meta::region::RegionProviderChain;
use fluree_db_api::{tx, Fluree};
use fluree_db_connection::ConnectionConfig;
use fluree_db_indexer::IndexerConfig;
use fluree_db_storage_aws::{DynamoDbConfig, DynamoDbNameService, S3Config, S3Storage};
use fs2::FileExt;
use serde_json::json;
use std::sync::Arc;
use std::time::Duration;
use testcontainers::core::{IntoContainerPort, WaitFor};
use testcontainers::{runners::AsyncRunner, GenericImage, ImageExt};

const LOCALSTACK_EDGE_PORT: u16 = 4566;
const REGION: &str = "us-east-1";

struct LocalstackTestLock {
    _file: std::fs::File,
}

fn set_test_aws_env() {
    // Dummy credentials accepted by LocalStack.
    std::env::set_var("AWS_ACCESS_KEY_ID", "test");
    std::env::set_var("AWS_SECRET_ACCESS_KEY", "test");
    std::env::set_var("AWS_REGION", REGION);
    std::env::set_var("AWS_DEFAULT_REGION", REGION);
    // Avoid IMDS lookups that can hang tests.
    std::env::set_var("AWS_EC2_METADATA_DISABLED", "true");
}

async fn sdk_config_for_localstack(endpoint: &str) -> aws_config::SdkConfig {
    set_test_aws_env();
    let region_provider = RegionProviderChain::default_provider().or_else(REGION);
    aws_config::defaults(aws_config::BehaviorVersion::latest())
        .region(region_provider)
        .endpoint_url(endpoint)
        .load()
        .await
}

async fn ensure_bucket(sdk_config: &aws_config::SdkConfig, bucket: &str) {
    let s3 = aws_sdk_s3::Client::new(sdk_config);
    let _ = s3.create_bucket().bucket(bucket).send().await;

    for _ in 0..30 {
        if s3.head_bucket().bucket(bucket).send().await.is_ok() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    panic!("S3 bucket was not available: {bucket}");
}

async fn ensure_dynamodb_table(sdk_config: &aws_config::SdkConfig, table_name: &str) {
    let client = aws_sdk_dynamodb::Client::new(sdk_config);
    let ns = DynamoDbNameService::from_client(client, table_name.to_string());
    ns.ensure_table()
        .await
        .expect("DynamoDB table creation failed");
}

async fn acquire_localstack_test_lock() -> LocalstackTestLock {
    tokio::task::spawn_blocking(|| {
        let lock_path = std::env::temp_dir().join("fluree-localstack-tests.lock");
        let lock_file = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(&lock_path)
            .unwrap_or_else(|e| panic!("open LocalStack test lock {}: {e}", lock_path.display()));

        lock_file
            .lock_exclusive()
            .unwrap_or_else(|e| panic!("lock LocalStack test lock {}: {e}", lock_path.display()));

        LocalstackTestLock { _file: lock_file }
    })
    .await
    .expect("join LocalStack test lock task")
}

async fn wait_for_localstack_host_port(
    container: &testcontainers::ContainerAsync<GenericImage>,
) -> u16 {
    let mut last_err = None;

    for _ in 0..40 {
        match container.get_host_port_ipv4(LOCALSTACK_EDGE_PORT).await {
            Ok(host_port) => return host_port,
            Err(err) => {
                last_err = Some(err);
                tokio::time::sleep(Duration::from_millis(250)).await;
            }
        }
    }

    panic!(
        "LocalStack edge port mapped after retries: {:?}",
        last_err.expect("at least one port lookup attempt")
    );
}

async fn start_localstack(
    services: &str,
) -> (
    LocalstackTestLock,
    testcontainers::ContainerAsync<GenericImage>,
    String,
) {
    let lock = acquire_localstack_test_lock().await;
    let image = GenericImage::new("localstack/localstack", "4.4")
        .with_exposed_port(LOCALSTACK_EDGE_PORT.tcp())
        .with_wait_for(WaitFor::message_on_stdout("Ready."))
        .with_env_var("SERVICES", services)
        .with_env_var("DEFAULT_REGION", REGION)
        .with_env_var("SKIP_SSL_CERT_DOWNLOAD", "1")
        .with_startup_timeout(Duration::from_secs(300));
    let container = image
        .start()
        .await
        .expect("LocalStack started (Docker must be running)");
    let host_port = wait_for_localstack_host_port(&container).await;
    let endpoint = format!("http://127.0.0.1:{host_port}");
    (lock, container, endpoint)
}

fn build_fluree(storage: S3Storage, nameservice: DynamoDbNameService) -> Fluree {
    Fluree::new(
        ConnectionConfig::default(),
        storage,
        fluree_db_api::NameServiceMode::ReadWrite(Arc::new(nameservice)),
    )
}

async fn list_object_keys(sdk_config: &aws_config::SdkConfig, bucket: &str) -> Vec<String> {
    let s3 = aws_sdk_s3::Client::new(sdk_config);
    let resp = s3
        .list_objects_v2()
        .bucket(bucket)
        .send()
        .await
        .expect("list_objects_v2");
    resp.contents()
        .iter()
        .filter_map(|o| o.key().map(std::string::ToString::to_string))
        .collect()
}

#[tokio::test]
async fn s3_testcontainers_basic_test() {
    // Boot LocalStack (edge port 4566)
    let (_lock, _container, endpoint) = start_localstack("s3,dynamodb").await;

    let sdk_config = sdk_config_for_localstack(&endpoint).await;

    // Provision infra
    let bucket = "fluree-test";
    let table = "fluree-test-ns";
    ensure_bucket(&sdk_config, bucket).await;
    ensure_dynamodb_table(&sdk_config, table).await;

    // Create Fluree over S3 + DynamoDB nameservice
    let storage = S3Storage::new(
        &sdk_config,
        S3Config {
            bucket: bucket.to_string(),
            prefix: Some("test".to_string()),
            endpoint: None,
            force_path_style: None,
            timeout_ms: Some(30_000),
            max_retries: None,
            retry_base_delay_ms: None,
            retry_max_delay_ms: None,
            max_concurrent_requests: None,
        },
    )
    .await
    .expect("S3Storage::new");

    let nameservice = DynamoDbNameService::new(
        &sdk_config,
        DynamoDbConfig {
            table_name: table.to_string(),
            region: None,
            endpoint: None,
            timeout_ms: Some(30_000),
        },
    )
    .await
    .expect("DynamoDbNameService::new");

    let fluree = build_fluree(storage.clone(), nameservice.clone());

    // Create ledger + insert data + query
    let ledger_id = "testcontainers-test:main";
    let ledger0 = fluree
        .create_ledger(ledger_id)
        .await
        .expect("create ledger");

    let tx = json!({
        "@context": [support::default_context(), {"ex": "http://example.org/ns/"}],
        "insert": [
            {"@id": "ex:alice", "@type": "ex:Person", "ex:name": "Alice"},
            {"@id": "ex:bob", "@type": "ex:Person", "ex:name": "Bob"}
        ]
    });
    let ledger1 = fluree.update(ledger0, &tx).await.expect("update").ledger;

    let q = json!({
        "@context": [support::default_context(), {"ex": "http://example.org/ns/"}],
        "select": ["?s", "?name"],
        "where": {"@id": "?s", "@type": "ex:Person", "ex:name": "?name"}
    });
    let results = support::query_jsonld(&fluree, &ledger1, &q)
        .await
        .expect("query")
        .to_jsonld_async(ledger1.as_graph_db_ref(0))
        .await
        .expect("to_jsonld_async");

    assert_eq!(results.as_array().unwrap().len(), 2);
    assert_eq!(results, json!([["ex:alice", "Alice"], ["ex:bob", "Bob"]]));

    // Reload from a "fresh connection" (new cache) and re-query
    let fluree2 = build_fluree(storage.clone(), nameservice.clone());
    let reloaded = fluree2.ledger(ledger_id).await.expect("ledger reload");
    let reload_results = support::query_jsonld(&fluree2, &reloaded, &q)
        .await
        .expect("query reload")
        .to_jsonld_async(reloaded.as_graph_db_ref(0))
        .await
        .expect("to_jsonld_async");
    assert_eq!(results, reload_results);

    // Verify no double slashes in stored S3 keys
    let keys = list_object_keys(&sdk_config, bucket).await;
    assert!(!keys.is_empty(), "expected objects in bucket after commit");
    assert!(
        keys.iter().all(|k| !k.contains("//")),
        "paths should not contain double slashes: {keys:?}"
    );
}

#[tokio::test]
#[cfg(feature = "native")]
async fn s3_testcontainers_indexing_test() {
    use fluree_db_transact::{CommitOpts, TxnOpts};

    // Boot LocalStack
    let (_lock, _container, endpoint) = start_localstack("s3,dynamodb").await;

    let sdk_config = sdk_config_for_localstack(&endpoint).await;

    let bucket = "fluree-indexing-test";
    let table = "fluree-indexing-test-ns";
    ensure_bucket(&sdk_config, bucket).await;
    ensure_dynamodb_table(&sdk_config, table).await;

    let storage = S3Storage::new(
        &sdk_config,
        S3Config {
            bucket: bucket.to_string(),
            prefix: Some("indexing".to_string()),
            endpoint: None,
            force_path_style: None,
            timeout_ms: Some(30_000),
            max_retries: None,
            retry_base_delay_ms: None,
            retry_max_delay_ms: None,
            max_concurrent_requests: None,
        },
    )
    .await
    .expect("S3Storage::new");

    let nameservice = DynamoDbNameService::new(
        &sdk_config,
        DynamoDbConfig {
            table_name: table.to_string(),
            region: None,
            endpoint: None,
            timeout_ms: Some(30_000),
        },
    )
    .await
    .expect("DynamoDbNameService::new");

    let mut fluree = build_fluree(storage.clone(), nameservice.clone());

    // Start background indexing worker + handle (LocalSet since worker may be !Send)
    let (local, handle) = support::start_background_indexer_local(
        fluree.backend().clone(),
        std::sync::Arc::new(nameservice.clone()),
        IndexerConfig::small(),
    );
    fluree.set_indexing_mode(tx::IndexingMode::Background(handle.clone()));

    local
        .run_until(async move {
            let ledger_id = "indexing-test:main";
            let ledger0 = fluree
                .create_ledger(ledger_id)
                .await
                .expect("create ledger");

            // Insert enough data to justify indexing and force indexing_needed=true.
            let tx = json!({
                "@context": [support::default_context(), {"ex": "http://example.org/ns/"}],
                "insert": (0..50).map(|i| json!({
                    "@id": format!("ex:person{}", i),
                    "@type": "ex:Person",
                    "ex:name": format!("Person {}", i),
                    "ex:age": i
                })).collect::<Vec<_>>()
            });

            let index_cfg = fluree_db_api::IndexConfig {
                reindex_min_bytes: 0,
                reindex_max_bytes: 1_000_000,
            };

            let result = fluree
                .insert_with_opts(
                    ledger0,
                    &tx,
                    TxnOpts::default(),
                    CommitOpts::default(),
                    &index_cfg,
                )
                .await
                .expect("insert_with_opts");

            // Trigger indexing and wait
            let completion = handle
                .trigger(result.ledger.ledger_id(), result.receipt.t)
                .await;
            match completion.wait().await {
                fluree_db_api::IndexOutcome::Completed {
                    index_t, root_id, ..
                } => {
                    assert!(index_t >= result.receipt.t);
                    assert!(root_id.is_some(), "expected root_id after indexing");
                }
                fluree_db_api::IndexOutcome::Failed(e) => panic!("indexing failed: {e}"),
                fluree_db_api::IndexOutcome::Cancelled => panic!("indexing cancelled"),
            }

            // Verify index address got published to nameservice
            let rec = fluree
                .nameservice()
                .lookup(result.ledger.ledger_id())
                .await
                .expect("nameservice lookup")
                .expect("record exists");
            assert!(rec.index_head_id.is_some(), "expected published index id");

            // Verify bucket contains index artifacts and no double slashes
            let keys = list_object_keys(&sdk_config, bucket).await;
            assert!(!keys.is_empty());
            assert!(
                keys.iter().all(|k| !k.contains("//")),
                "paths should not contain double slashes: {keys:?}"
            );
            assert!(
                keys.iter().any(|k| k.contains("index")),
                "expected some index files in S3: {keys:?}"
            );
        })
        .await;
}

/// End-to-end hard drop on S3 + DynamoDB.
///
/// Covers the fixes that were needed for Hard drop to work on AWS:
/// 1. `DynamoDbNameService::purge` deletes every row under the alias (not just
///    flipping `meta.retracted = true`), so the alias can be re-initialized.
/// 2. `S3Storage::list_prefix` parses the `fluree:s3://...` scheme like
///    reads/writes/deletes, so the enumeration actually finds artifacts under
///    the configured bucket prefix.
/// 3. `drop_artifacts` enumerates per-subprefix (`commit/`, `txn/`, `index/`,
///    `config/`, and optionally `@shared/dicts/`) so `TieredStorage` routes
///    each list to the right tier and no artifact class is missed.
#[tokio::test]
#[cfg(feature = "native")]
async fn s3_testcontainers_hard_drop_clears_ledger() {
    use fluree_db_api::{DropMode, DropStatus};

    let (_lock, _container, endpoint) = start_localstack("s3,dynamodb").await;
    let sdk_config = sdk_config_for_localstack(&endpoint).await;

    let bucket = "fluree-drop-test";
    let table = "fluree-drop-test-ns";
    ensure_bucket(&sdk_config, bucket).await;
    ensure_dynamodb_table(&sdk_config, table).await;

    let storage = S3Storage::new(
        &sdk_config,
        S3Config {
            bucket: bucket.to_string(),
            prefix: Some("fluree-data".to_string()),
            endpoint: None,
            force_path_style: None,
            timeout_ms: Some(30_000),
            max_retries: None,
            retry_base_delay_ms: None,
            retry_max_delay_ms: None,
            max_concurrent_requests: None,
        },
    )
    .await
    .expect("S3Storage::new");

    let nameservice = DynamoDbNameService::new(
        &sdk_config,
        DynamoDbConfig {
            table_name: table.to_string(),
            region: None,
            endpoint: None,
            timeout_ms: Some(30_000),
        },
    )
    .await
    .expect("DynamoDbNameService::new");

    let fluree = build_fluree(storage.clone(), nameservice.clone());

    let ledger_id = "drop-test:main";
    let ledger_name = "drop-test";
    let ledger0 = fluree
        .create_ledger(ledger_id)
        .await
        .expect("create ledger");

    let tx = json!({
        "@context": [support::default_context(), {"ex": "http://example.org/ns/"}],
        "insert": (0..10).map(|i| json!({
            "@id": format!("ex:person{}", i),
            "@type": "ex:Person",
            "ex:name": format!("Person {}", i)
        })).collect::<Vec<_>>()
    });
    let _ledger1 = fluree.update(ledger0, &tx).await.expect("update").ledger;

    // Write a default context so the bucket also has `config/` artifacts
    // (both `ConfigPayload` and `default_context` blobs are stored under
    // `ContentKind::LedgerConfig` → `{ledger}/{branch}/config/`).
    fluree
        .set_default_context(
            ledger_id,
            &json!({"ex": "http://example.org/ns/", "rdf": "http://www.w3.org/1999/02/22-rdf-syntax-ns#"}),
        )
        .await
        .expect("set_default_context");

    // Sanity: commits and a config blob landed in the bucket.
    let namespace = fluree.storage_namespace(ledger_id).await.unwrap();
    let branch_dir = format!("/{}/", namespace.branch_prefix());
    let keys_before = list_object_keys(&sdk_config, bucket).await;
    assert!(
        keys_before.iter().any(|k| k.contains("/commit/")),
        "expected commit artifacts before drop: {keys_before:?}"
    );
    assert!(
        keys_before
            .iter()
            .any(|k| k.contains(&format!("{branch_dir}config/"))),
        "expected a config artifact before drop: {keys_before:?}"
    );

    // Hard drop.
    let report = fluree
        .drop_ledger(ledger_name, DropMode::Hard)
        .await
        .expect("drop_ledger");
    assert_eq!(report.status, DropStatus::Dropped);
    assert!(
        report.artifacts_deleted > 0,
        "expected hard drop to remove artifacts, got 0 with warnings: {:?}",
        report.warnings
    );

    // Nameservice purged: lookup returns None and we can re-init the alias.
    let after = fluree
        .nameservice()
        .lookup(ledger_id)
        .await
        .expect("lookup after drop");
    assert!(
        after.is_none(),
        "hard drop must purge the NS record entirely, got: {after:?}"
    );

    // Bucket cleared of every per-ledger artifact class we enumerate:
    // commit/, txn/, index/, config/, and (since this is the only branch)
    // @shared/dicts/. We don't assert on the bucket prefix itself.
    let keys_after = list_object_keys(&sdk_config, bucket).await;
    let stragglers: Vec<_> = keys_after
        .iter()
        .filter(|k| {
            ["commit/", "txn/", "index/", "config/"]
                .iter()
                .any(|kind| k.contains(&format!("{branch_dir}{kind}")))
                || k.contains(&format!("/{}/dicts/", namespace.shared_prefix()))
        })
        .cloned()
        .collect();
    assert!(
        stragglers.is_empty(),
        "expected no per-ledger artifacts after hard drop, found: {stragglers:?}"
    );

    // Re-initialization works because purge removed every row under the alias.
    let _reinit = fluree
        .create_ledger(ledger_id)
        .await
        .expect("re-create ledger after hard drop");
}

/// The collector and a fork drop, end to end on S3 + DynamoDB with the worker
/// running. Exercises what differs from the file backends: batch releases as
/// `DeleteObjects` against the shared dictionary prefix, sibling discovery
/// through DynamoDB's eventually consistent listing index, and each sibling's
/// head through a consistent `lookup`.
// Multi-threaded, as a server is: an insert after the first build probes the
// persisted dictionaries synchronously, and on remote storage that read needs
// a runtime thread other than the one blocked on it. On a current-thread
// runtime the probe times out.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[cfg(feature = "native")]
async fn s3_testcontainers_collector_and_fork_drop_keep_every_referenced_dictionary() {
    let (_lock, _container, endpoint) = start_localstack("s3,dynamodb").await;
    let sdk_config = sdk_config_for_localstack(&endpoint).await;
    let bucket = "fluree-gc-e2e";
    let table = "fluree-gc-e2e-ns";
    ensure_bucket(&sdk_config, bucket).await;
    ensure_dynamodb_table(&sdk_config, table).await;

    let storage = S3Storage::new(
        &sdk_config,
        S3Config {
            bucket: bucket.to_string(),
            prefix: Some("gc".to_string()),
            endpoint: None,
            force_path_style: None,
            timeout_ms: Some(30_000),
            max_retries: None,
            retry_base_delay_ms: None,
            retry_max_delay_ms: None,
            max_concurrent_requests: None,
        },
    )
    .await
    .expect("S3Storage::new");
    let nameservice = DynamoDbNameService::new(
        &sdk_config,
        DynamoDbConfig {
            table_name: table.to_string(),
            region: None,
            endpoint: None,
            timeout_ms: Some(30_000),
        },
    )
    .await
    .expect("DynamoDbNameService::new");

    let mut fluree = build_fluree(storage, nameservice.clone());
    // Spawned, as the server does, rather than on a `LocalSet`: the blocking
    // region a remote dictionary read enters is not allowed inside one.
    let (worker, handle) = fluree_db_api::BackgroundIndexerWorker::new(
        fluree.backend().clone(),
        Arc::new(nameservice),
        support::collecting_indexer_config(),
    );
    let worker = tokio::spawn(worker.run());
    fluree.set_indexing_mode(tx::IndexingMode::Background(handle.clone()));

    support::run_collector_and_fork_drop_scenario(&fluree, &handle, "gc-e2e").await;
    worker.abort();
}

/// `delete_many` issues one `DeleteObjects` per thousand keys: every key in a
/// batch spanning two requests goes, a key that never existed is not a
/// failure, and nothing outside the batch is touched.
#[tokio::test]
async fn s3_testcontainers_delete_many_batches_across_requests() {
    use fluree_db_core::{StorageRead, StorageWrite};
    use futures::StreamExt;

    let (_lock, _container, endpoint) = start_localstack("s3").await;
    let sdk_config = sdk_config_for_localstack(&endpoint).await;
    let bucket = "fluree-delete-many";
    ensure_bucket(&sdk_config, bucket).await;

    let storage = S3Storage::new(
        &sdk_config,
        S3Config {
            bucket: bucket.to_string(),
            prefix: Some("test".to_string()),
            endpoint: None,
            force_path_style: None,
            timeout_ms: Some(30_000),
            max_retries: None,
            retry_base_delay_ms: None,
            retry_max_delay_ms: None,
            max_concurrent_requests: None,
        },
    )
    .await
    .expect("S3Storage::new");

    let address = |i: usize| format!("fluree:s3://batch/main/index/objects/leaves/{i:05}.fli");
    let doomed: Vec<String> = (0..1003).map(address).collect();
    let survivor = address(9000);
    let writes: Vec<_> = doomed
        .iter()
        .chain(std::iter::once(&survivor))
        .map(|addr| storage.write_bytes(addr, b"x"))
        .collect();
    let written: Vec<_> = futures::stream::iter(writes)
        .buffer_unordered(16)
        .collect()
        .await;
    assert!(written.iter().all(Result::is_ok), "seed writes succeed");
    assert_eq!(list_all_keys(&sdk_config, bucket).await, 1004);

    let mut batch = doomed.clone();
    batch.push(address(9999));
    let failures = storage.delete_many(&batch).await;
    assert!(
        failures.is_empty(),
        "a missing key is not a failure: {failures:?}"
    );
    assert_eq!(
        list_all_keys(&sdk_config, bucket).await,
        1,
        "both DeleteObjects requests landed"
    );
    assert_eq!(storage.read_bytes(&survivor).await.expect("survivor"), b"x");
}

/// Object count in `bucket`, paginated: `list_object_keys` reads one page.
async fn list_all_keys(sdk_config: &aws_config::SdkConfig, bucket: &str) -> usize {
    let s3 = aws_sdk_s3::Client::new(sdk_config);
    let mut pages = s3.list_objects_v2().bucket(bucket).into_paginator().send();
    let mut count = 0;
    while let Some(page) = pages.next().await {
        count += page.expect("list_objects_v2").contents().len();
    }
    count
}

/// `build_client()` from a JSON-LD S3 config with `AES256Key`: every object
/// the ledger writes to the bucket carries the encryption envelope, and a
/// second client built from the same config reads it back.
#[tokio::test]
async fn s3_testcontainers_build_client_honours_aes256_key() {
    use fluree_db_api::FlureeBuilder;

    let (_lock, _container, endpoint) = start_localstack("s3,dynamodb").await;
    let sdk_config = sdk_config_for_localstack(&endpoint).await;

    let bucket = "fluree-encrypted-test";
    let table = "fluree-encrypted-test-ns";
    ensure_bucket(&sdk_config, bucket).await;
    ensure_dynamodb_table(&sdk_config, table).await;

    let config = json!({
        "@context": {
            "@base": "https://ns.flur.ee/config/connection/",
            "@vocab": "https://ns.flur.ee/system#"
        },
        "@graph": [
            {
                "@id": "storage",
                "@type": "Storage",
                "s3Bucket": bucket,
                "s3Prefix": "enc",
                "s3Endpoint": endpoint,
                "s3ForcePathStyle": true,
                "AES256Key": "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA="
            },
            {
                "@id": "publisher",
                "@type": "Publisher",
                "dynamodbTable": table,
                "dynamodbEndpoint": endpoint
            },
            {
                "@id": "connection",
                "@type": "Connection",
                "indexStorage": {"@id": "storage"},
                "primaryPublisher": {"@id": "publisher"}
            }
        ]
    });
    let build = || async {
        let builder = FlureeBuilder::from_json_ld(&config).expect("config");
        assert!(builder.has_encryption_key());
        builder.build_client().await.expect("build_client")
    };

    let fluree = build().await;
    let ledger_id = "encrypted-s3:main";
    let ledger0 = fluree.create_ledger(ledger_id).await.expect("create");
    let tx = json!({
        "@context": [support::default_context(), {"ex": "http://example.org/ns/"}],
        "insert": [
            {"@id": "ex:alice", "@type": "ex:Person", "ex:name": "Alice"},
            {"@id": "ex:bob", "@type": "ex:Person", "ex:name": "Bob"}
        ]
    });
    fluree.update(ledger0, &tx).await.expect("update");

    let s3 = aws_sdk_s3::Client::new(&sdk_config);
    let keys = list_object_keys(&sdk_config, bucket).await;
    assert!(!keys.is_empty(), "expected objects in bucket after commit");
    for key in &keys {
        let body = s3
            .get_object()
            .bucket(bucket)
            .key(key)
            .send()
            .await
            .expect("get_object")
            .body
            .collect()
            .await
            .expect("body")
            .into_bytes();
        assert!(
            body.starts_with(b"FLU\x00"),
            "plaintext object in bucket: {key}"
        );
    }

    let fluree2 = build().await;
    let reloaded = fluree2.ledger(ledger_id).await.expect("ledger reload");
    let q = json!({
        "@context": [support::default_context(), {"ex": "http://example.org/ns/"}],
        "select": ["?s", "?name"],
        "where": {"@id": "?s", "@type": "ex:Person", "ex:name": "?name"}
    });
    let results = support::query_jsonld(&fluree2, &reloaded, &q)
        .await
        .expect("query")
        .to_jsonld_async(reloaded.as_graph_db_ref(0))
        .await
        .expect("to_jsonld_async");
    assert_eq!(results, json!([["ex:alice", "Alice"], ["ex:bob", "Bob"]]));
}

/// The nameservice lifecycle conformance suite against DynamoDB, each case on
/// a fresh table in one LocalStack.
#[tokio::test]
async fn dynamodb_lifecycle_conformance() {
    let (_lock, _container, endpoint) = start_localstack("dynamodb").await;
    let sdk_config = sdk_config_for_localstack(&endpoint).await;
    let mut case = 0;
    fluree_db_nameservice::conformance::run_all(|| {
        case += 1;
        let table = format!("lifecycle-conformance-{case}");
        let sdk_config = sdk_config.clone();
        async move {
            ensure_dynamodb_table(&sdk_config, &table).await;
            DynamoDbNameService::from_client(aws_sdk_dynamodb::Client::new(&sdk_config), table)
        }
    })
    .await;
}

/// A table holding a ledger whose id an older release accepted but bindings
/// cannot carry (`@`, `#`) is refused before the in-place migration writes
/// anything: the refusal names it, and the table still works with the
/// release that wrote it.
#[tokio::test]
async fn dynamodb_refuses_ids_bindings_cannot_carry_before_writing() {
    use aws_sdk_dynamodb::types::AttributeValue;
    use fluree_db_nameservice::BranchRecordStore;
    use fluree_db_storage_aws::dynamodb::schema::{
        ATTR_BRANCH, ATTR_KIND, ATTR_NAME, ATTR_PK, ATTR_RETRACTED, ATTR_SK, KIND_LEDGER,
        PK_FORMAT, SK_META,
    };

    let (_lock, _container, endpoint) = start_localstack("dynamodb").await;
    let sdk_config = sdk_config_for_localstack(&endpoint).await;
    let client = aws_sdk_dynamodb::Client::new(&sdk_config);
    let table = "upgrade-unmigratable-ids";
    ensure_dynamodb_table(&sdk_config, table).await;
    let ns = DynamoDbNameService::from_client(client.clone(), table.into());

    let plain = fluree_db_nameservice::NsRecord::new(
        fluree_db_core::LedgerId::parse("plain:main").unwrap(),
    );
    assert!(ns.insert_record(&plain).await.expect("insert").is_none());
    client
        .put_item()
        .table_name(table)
        .item(ATTR_PK, AttributeValue::S("rep@2026:main".into()))
        .item(ATTR_SK, AttributeValue::S(SK_META.into()))
        .item(ATTR_KIND, AttributeValue::S(KIND_LEDGER.into()))
        .item(ATTR_NAME, AttributeValue::S("rep@2026".into()))
        .item(ATTR_BRANCH, AttributeValue::S("main".into()))
        .item(ATTR_RETRACTED, AttributeValue::Bool(false))
        .send()
        .await
        .expect("put a 4.2 record");

    let err = ns.migrate().await.expect_err("refused").to_string();
    assert!(
        err.contains("rep@2026:main") && !err.contains("plain"),
        "{err}"
    );
    let format = client
        .get_item()
        .table_name(table)
        .key(ATTR_PK, AttributeValue::S(PK_FORMAT.into()))
        .key(ATTR_SK, AttributeValue::S(SK_META.into()))
        .consistent_read(true)
        .send()
        .await
        .expect("get format item");
    assert!(format.item.is_none(), "no format marker is written");
    let record = ns
        .raw_record("plain:main")
        .await
        .expect("read")
        .expect("record");
    assert!(record.fence.is_none(), "nothing was bound: {record:?}");
}

/// A drop deletes a branch's commit-index items, more than one batch of
/// them, along with its fenced items.
#[tokio::test]
async fn dynamodb_drop_deletes_the_commit_index() {
    use aws_sdk_dynamodb::types::AttributeValue;
    use fluree_db_core::ContentKind;
    use fluree_db_nameservice::testing::CurrentFence;

    let (_lock, _container, endpoint) = start_localstack("dynamodb").await;
    let sdk_config = sdk_config_for_localstack(&endpoint).await;
    let client = aws_sdk_dynamodb::Client::new(&sdk_config);
    ensure_dynamodb_table(&sdk_config, "drop-commit-index").await;
    let ns = DynamoDbNameService::from_client(client.clone(), "drop-commit-index".into());

    let id = fluree_db_core::LedgerId::parse("many:main").unwrap();
    fluree_db_nameservice::lifecycle::create_ledger(&ns, &id)
        .await
        .unwrap();
    for t in 1..=40 {
        let commit =
            fluree_db_core::ContentId::new(ContentKind::Commit, format!("c{t}").as_bytes());
        ns.publish_commit("many:main", t, &commit).await.unwrap();
    }
    let items = |client: aws_sdk_dynamodb::Client| async move {
        client
            .query()
            .table_name("drop-commit-index")
            .key_condition_expression("pk = :pk")
            .expression_attribute_values(":pk", AttributeValue::S("many:main".into()))
            .consistent_read(true)
            .send()
            .await
            .unwrap()
            .count()
    };
    assert!(
        items(client.clone()).await > 40,
        "the commit index is there"
    );

    let name = fluree_db_core::LedgerName::parse("many").unwrap();
    fluree_db_nameservice::lifecycle::drop_ledger(&ns, &name, false)
        .await
        .unwrap();
    assert_eq!(items(client).await, 0);
}

/// Bindings and dropped-ledger entries are listed with batched reads, more
/// than one batch of them included.
#[tokio::test]
async fn dynamodb_lists_bindings_and_dropped_ledgers_in_batches() {
    use fluree_db_nameservice::{
        BindingState, BranchFence, DroppedLedger, DroppedState, Fence, LedgerRegistry, NameBinding,
    };

    let (_lock, _container, endpoint) = start_localstack("dynamodb").await;
    let sdk_config = sdk_config_for_localstack(&endpoint).await;
    let client = aws_sdk_dynamodb::Client::new(&sdk_config);
    ensure_dynamodb_table(&sdk_config, "batched-listings").await;
    let ns = DynamoDbNameService::from_client(client, "batched-listings".into());

    const N: usize = 130;
    for i in 0..N {
        let name = fluree_db_core::LedgerName::parse(&format!("db{i}")).unwrap();
        let instance =
            fluree_db_core::InstanceId::parse(&format!("01JB8ZK4X5Y6Z7A8B9C0D{i:05}")).unwrap();
        let binding = NameBinding {
            extra: Default::default(),
            instance: instance.clone(),
            root: fluree_db_core::StorageRoot::legacy(&name),
            root_branch: "main".into(),
            state: BindingState::Active,
            branches: vec![BranchFence::new("main", Fence::generate())],
        };
        ns.cas_binding(name.as_str(), None, Some(&binding))
            .await
            .unwrap();
        let entry = DroppedLedger {
            extra: Default::default(),
            reasoning_indexes: Default::default(),
            instance: instance.clone(),
            state: DroppedState::Dropped,
            dropped_at: 0,
            name: name.to_string(),
            root: fluree_db_core::StorageRoot::legacy(&name),
            root_branch: "main".into(),
            branches: Vec::new(),
            configs: None,
        };
        ns.cas_dropped(&instance, None, Some(&entry)).await.unwrap();
    }
    // A deleted binding keeps its kind, and is not listed.
    ns.cas_binding("db0", Some(1), None).await.unwrap();

    assert_eq!(ns.list_bindings().await.unwrap().len(), N - 1);
    assert_eq!(ns.list_dropped().await.unwrap().len(), N);
}

/// The dropped-ledger entry cap leaves room under DynamoDB's 400 KB item
/// limit: an entry just under it is written. A drop or restore whose entry
/// would exceed it is refused before it writes anything.
#[tokio::test]
async fn dynamodb_dropped_entry_at_the_cap_is_written() {
    use fluree_db_core::ContentKind;
    use fluree_db_nameservice::{
        DroppedLedger, DroppedState, LedgerRegistry, NsRecord, RegistryCas,
    };

    let (_lock, _container, endpoint) = start_localstack("dynamodb").await;
    let sdk_config = sdk_config_for_localstack(&endpoint).await;
    let client = aws_sdk_dynamodb::Client::new(&sdk_config);
    ensure_dynamodb_table(&sdk_config, "dropped-entry-cap").await;
    let ns = DynamoDbNameService::from_client(client, "dropped-entry-cap".into());
    let cap = ns
        .max_dropped_entry_bytes()
        .expect("DynamoDB caps an entry");

    let name = fluree_db_core::LedgerName::parse("big").unwrap();
    let instance = fluree_db_core::InstanceId::parse("01JB8ZK4X5Y6Z7A8B9C0D1E2F3").unwrap();
    let mut entry = DroppedLedger {
        extra: Default::default(),
        reasoning_indexes: Default::default(),
        instance: instance.clone(),
        state: DroppedState::Dropped,
        dropped_at: 0,
        name: name.to_string(),
        root: fluree_db_core::StorageRoot::legacy(&name),
        root_branch: "main".into(),
        branches: Vec::new(),
        configs: None,
    };
    for i in 0.. {
        let mut record = NsRecord::new(name.with_branch(&format!("b{i}")).unwrap());
        record.commit_head_id = Some(fluree_db_core::ContentId::new(
            ContentKind::Commit,
            format!("c{i}").as_bytes(),
        ));
        record.commit_t = 1;
        entry.branches.push(record);
        if serde_json::to_vec(&entry).unwrap().len() > cap {
            entry.branches.pop();
            break;
        }
    }
    let bytes = serde_json::to_vec(&entry).unwrap().len();
    assert!(bytes > cap - 1_000, "{bytes} of {cap}");

    let written = ns
        .cas_dropped(&instance, None, Some(&entry))
        .await
        .expect("an entry under the cap is written");
    assert!(matches!(written, RegistryCas::Updated { .. }));
    let read = ns.get_dropped(&instance).await.unwrap().expect("read back");
    assert_eq!(read.value.branches.len(), entry.branches.len());
}

/// A ledger a 4.2 process created after the upgrade: unbound, so unseen,
/// and found by a scan for ledger `meta` items without a `fence`. Deleting
/// the `@format` item runs the upgrade again at the next start, which binds
/// it, as the upgrade guide describes.
#[tokio::test]
async fn dynamodb_rerun_upgrade_binds_a_late_ledger() {
    use aws_sdk_dynamodb::types::AttributeValue;
    use fluree_db_nameservice::{BranchRecordStore, NameServiceLookup, NsRecord};
    use fluree_db_storage_aws::dynamodb::schema::{ATTR_PK, ATTR_SK, PK_FORMAT, SK_META};

    let (_lock, _container, endpoint) = start_localstack("dynamodb").await;
    let sdk_config = sdk_config_for_localstack(&endpoint).await;
    let client = aws_sdk_dynamodb::Client::new(&sdk_config);
    let table = "upgrade-late-ledger";
    ensure_dynamodb_table(&sdk_config, table).await;
    let ns = DynamoDbNameService::from_client(client.clone(), table.into());
    ns.migrate().await.expect("upgrade");

    let late = fluree_db_core::LedgerId::parse("late:main").unwrap();
    assert!(ns
        .insert_record(&NsRecord::new(late.clone()))
        .await
        .expect("4.2 create")
        .is_none());
    assert!(ns.migrate().await.expect("current").is_none());
    assert!(ns.lookup("late:main").await.unwrap().is_none(), "unbound");

    let unfenced = client
        .scan()
        .table_name(table)
        .filter_expression("#sk = :meta AND #kind = :ledger AND attribute_not_exists(#fence)")
        .expression_attribute_names("#sk", "sk")
        .expression_attribute_names("#kind", "kind")
        .expression_attribute_names("#fence", "fence")
        .expression_attribute_values(":meta", AttributeValue::S(SK_META.to_string()))
        .expression_attribute_values(":ledger", AttributeValue::S("ledger".to_string()))
        .send()
        .await
        .expect("scan");
    let found: Vec<_> = unfenced
        .items()
        .iter()
        .filter_map(|item| item.get(ATTR_PK)?.as_s().ok().cloned())
        .collect();
    assert_eq!(found, vec!["late:main".to_string()]);

    client
        .delete_item()
        .table_name(table)
        .key(ATTR_PK, AttributeValue::S(PK_FORMAT.to_string()))
        .key(ATTR_SK, AttributeValue::S(SK_META.to_string()))
        .send()
        .await
        .expect("delete format item");
    let report = ns.migrate().await.expect("rerun").expect("ran");
    assert_eq!(report.bound, vec!["late".to_string()]);
    assert!(ns.lookup("late:main").await.unwrap().is_some());
    assert!(ns.migrate().await.expect("current again").is_none());
}

/// A table a newer binary has marked with a newer format is refused at
/// startup, and a binding in a state this binary does not know is refused
/// rather than read as a free name.
#[tokio::test]
async fn dynamodb_refuses_a_newer_format() {
    use aws_sdk_dynamodb::types::AttributeValue;
    use fluree_db_nameservice::NameServiceLookup;
    use fluree_db_storage_aws::dynamodb::schema::{
        ATTR_BINDING, ATTR_PK, ATTR_SCHEMA, ATTR_SK, PK_FORMAT, SK_BINDING, SK_META,
    };

    let (_lock, _container, endpoint) = start_localstack("dynamodb").await;
    let sdk_config = sdk_config_for_localstack(&endpoint).await;
    let client = aws_sdk_dynamodb::Client::new(&sdk_config);

    ensure_dynamodb_table(&sdk_config, "upgrade-newer-format").await;
    client
        .put_item()
        .table_name("upgrade-newer-format")
        .item(ATTR_PK, AttributeValue::S(PK_FORMAT.to_string()))
        .item(ATTR_SK, AttributeValue::S(SK_META.to_string()))
        .item(ATTR_SCHEMA, AttributeValue::N("4".to_string()))
        .send()
        .await
        .expect("put format item");
    let ns = DynamoDbNameService::from_client(client.clone(), "upgrade-newer-format".into());
    let err = ns.migrate().await.expect_err("newer format");
    assert!(err.to_string().contains("newer"), "{err}");

    ensure_dynamodb_table(&sdk_config, "upgrade-unknown-state").await;
    let ns = DynamoDbNameService::from_client(client.clone(), "upgrade-unknown-state".into());
    let id = fluree_db_core::LedgerId::parse("mydb:main").unwrap();
    fluree_db_nameservice::lifecycle::create_ledger(&ns, &id)
        .await
        .expect("create");
    let item = client
        .get_item()
        .table_name("upgrade-unknown-state")
        .key(ATTR_PK, AttributeValue::S("mydb".to_string()))
        .key(ATTR_SK, AttributeValue::S(SK_BINDING.to_string()))
        .consistent_read(true)
        .send()
        .await
        .expect("get binding")
        .item
        .expect("binding item");
    let json = item[ATTR_BINDING].as_s().expect("binding json");
    assert!(json.contains(r#""state":"active""#), "{json}");
    client
        .update_item()
        .table_name("upgrade-unknown-state")
        .key(ATTR_PK, AttributeValue::S("mydb".to_string()))
        .key(ATTR_SK, AttributeValue::S(SK_BINDING.to_string()))
        .update_expression("SET #b = :b")
        .expression_attribute_names("#b", ATTR_BINDING)
        .expression_attribute_values(
            ":b",
            AttributeValue::S(json.replace(r#""state":"active""#, r#""state":"archived""#)),
        )
        .send()
        .await
        .expect("rewrite binding");

    assert!(ns.lookup("mydb:main").await.is_err());
    assert!(fluree_db_nameservice::lifecycle::create_ledger(&ns, &id)
        .await
        .is_err());
}

/// A fresh Fluree over `bucket` and `table`, sharing nothing in memory with
/// another built the same way.
async fn s3_dynamodb_fluree(
    sdk_config: &aws_config::SdkConfig,
    bucket: &str,
    table: &str,
) -> Fluree {
    let storage = S3Storage::new(
        sdk_config,
        S3Config {
            bucket: bucket.to_string(),
            prefix: Some("reasoning".to_string()),
            endpoint: None,
            force_path_style: None,
            timeout_ms: Some(30_000),
            max_retries: None,
            retry_base_delay_ms: None,
            retry_max_delay_ms: None,
            max_concurrent_requests: None,
        },
    )
    .await
    .expect("S3Storage::new");
    let nameservice = DynamoDbNameService::new(
        sdk_config,
        DynamoDbConfig {
            table_name: table.to_string(),
            region: None,
            endpoint: None,
            timeout_ms: Some(30_000),
        },
    )
    .await
    .expect("DynamoDbNameService::new");
    build_fluree(storage, nameservice)
}

/// People an owl2rl query finds, and the generation that served it.
async fn reasoned_people(fluree: &Fluree, id: &str) -> (Vec<serde_json::Value>, Option<u64>) {
    let query = json!({
        "@context": {"ex": "http://example.org/"},
        "select": "?p",
        "where": {"@id": "?p", "@type": "ex:Person"},
        "reasoning": "owl2rl"
    });
    let resp = fluree
        .graph(id)
        .query()
        .jsonld(&query)
        .track_all()
        .execute_tracked()
        .await
        .expect("query");
    (
        support::normalize_rows(&resp.result),
        resp.reasoning
            .and_then(|r| r.index)
            .and_then(|h| h.generation),
    )
}

async fn head_manifest(
    fluree: &Fluree,
    id: &str,
    index: &fluree_db_core::reasoning_index::ReasoningIndexId,
) -> fluree_db_core::ContentId {
    fluree.reasoning_indexes(id).await.unwrap().indexes[index]
        .head
        .clone()
        .expect("a head")
        .manifest
}

/// A reasoning index on S3 and DynamoDB: generations land in the bucket and
/// heads on the branch's status item; a fresh process serves them; retention
/// releases superseded generations; and cleanup deletes a retired index's
/// files and entry.
// Multi-threaded for the reason the collector test above gives: an insert
// after a build probes the persisted dictionaries synchronously.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn reasoning_index_lifecycle_on_s3_and_dynamodb() {
    use fluree_db_api::reasoning_index::{GenerationRetention, RefreshOutcome};

    let (_lock, _container, endpoint) = start_localstack("s3,dynamodb").await;
    let sdk_config = sdk_config_for_localstack(&endpoint).await;
    let (bucket, table) = ("fluree-reasoning", "fluree-reasoning-ns");
    ensure_bucket(&sdk_config, bucket).await;
    ensure_dynamodb_table(&sdk_config, table).await;
    let ctx = json!({
        "ex": "http://example.org/",
        "rdfs": "http://www.w3.org/2000/01/rdf-schema#"
    });
    let student =
        |name: &str| json!({"@context": ctx, "@id": format!("ex:{name}"), "@type": "ex:Student"});
    let published = |outcome: RefreshOutcome| match outcome {
        RefreshOutcome::Published { generation, .. } => generation,
        other => panic!("expected a published generation, got {other:?}"),
    };

    let fluree = s3_dynamodb_fluree(&sdk_config, bucket, table).await;
    let id = "reasoning-s3:main";
    let ledger = fluree.create_ledger(id).await.expect("create");
    let ledger = fluree
        .insert(
            ledger,
            &json!({
                "@context": ctx,
                "@graph": [
                    {"@id": "ex:Student", "rdfs:subClassOf": {"@id": "ex:Person"}},
                    {"@id": "ex:alice", "@type": "ex:Student"},
                    {"@id": "ex:bob", "@type": "ex:Person"}
                ]
            }),
        )
        .await
        .expect("insert")
        .ledger;
    let index = fluree
        .register_reasoning_index(id, &json!({"reasoning": "owl2rl"}))
        .await
        .expect("register");
    assert_eq!(
        published(fluree.refresh_reasoning_index(id, &index).await.unwrap()),
        1
    );
    assert_eq!(
        reasoned_people(&fluree, id).await,
        (vec![json!("ex:alice"), json!("ex:bob")], Some(1))
    );
    let ledger = fluree
        .insert(ledger, &student("carol"))
        .await
        .unwrap()
        .ledger;
    assert_eq!(
        published(fluree.refresh_reasoning_index(id, &index).await.unwrap()),
        2
    );
    drop((fluree, ledger));

    let three = vec![json!("ex:alice"), json!("ex:bob"), json!("ex:carol")];
    let fluree = s3_dynamodb_fluree(&sdk_config, bucket, table).await;
    assert_eq!(reasoned_people(&fluree, id).await, (three.clone(), Some(2)));

    let record = fluree.nameservice().lookup(id).await.unwrap().unwrap();
    let store = fluree
        .backend()
        .content_store(&record.storage_namespace().reasoning_index(index.as_str()));
    let second = head_manifest(&fluree, id, &index).await;
    fluree.set_reasoning_index_retention(GenerationRetention {
        min_age_ms: 0,
        max_generations_in_guard: 8,
    });
    let ledger = fluree.ledger(id).await.unwrap();
    let _ledger = fluree
        .insert(ledger, &student("dave"))
        .await
        .unwrap()
        .ledger;
    assert_eq!(
        published(fluree.refresh_reasoning_index(id, &index).await.unwrap()),
        3
    );
    assert!(
        !store.has(&second).await.unwrap(),
        "the superseded generation is released"
    );
    assert!(store
        .has(&head_manifest(&fluree, id, &index).await)
        .await
        .unwrap());
    let (people, served) = reasoned_people(&fluree, id).await;
    assert_eq!((people.len(), served), (4, Some(3)));

    let index_keys = || async {
        list_object_keys(&sdk_config, bucket)
            .await
            .into_iter()
            .filter(|k| k.contains(&format!("@reasoning/{index}")))
            .count()
    };
    assert!(index_keys().await > 0);
    fluree.retire_reasoning_index(id, &index).await.unwrap();
    assert_eq!(
        fluree.clean_retired_reasoning_indexes(id).await.unwrap(),
        vec![index.clone()]
    );
    assert_eq!(
        index_keys().await,
        0,
        "the retired index's files are deleted"
    );
    assert!(fluree
        .reasoning_indexes(id)
        .await
        .unwrap()
        .indexes
        .is_empty());
    let (people, served) = reasoned_people(&fluree, id).await;
    assert_eq!((people.len(), served), (4, None));
}

/// DynamoDB holds a branch's reasoning-indexes document on its status item,
/// so the document has a size limit. A registration is refused unless the
/// document fits with room for every index's head and retirement; a refused
/// one leaves the document as it was; and a push past the limit is refused
/// before it writes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn dynamodb_reasoning_indexes_keep_within_their_size_limit() {
    use fluree_db_api::reasoning_index::{RefreshOutcome, ENTRY_GROWTH_BYTES};
    use fluree_db_nameservice::{NameServiceError, ReasoningIndexesPublisher};

    const LIMIT: usize = 8_000;
    let (_lock, _container, endpoint) = start_localstack("s3,dynamodb").await;
    let sdk_config = sdk_config_for_localstack(&endpoint).await;
    let (bucket, table) = ("fluree-sized", "fluree-sized-ns");
    ensure_bucket(&sdk_config, bucket).await;
    ensure_dynamodb_table(&sdk_config, table).await;
    let storage = S3Storage::new(
        &sdk_config,
        S3Config {
            bucket: bucket.to_string(),
            prefix: Some("sized".to_string()),
            endpoint: None,
            force_path_style: None,
            timeout_ms: Some(30_000),
            max_retries: None,
            retry_base_delay_ms: None,
            retry_max_delay_ms: None,
            max_concurrent_requests: None,
        },
    )
    .await
    .expect("S3Storage::new");
    let ns =
        DynamoDbNameService::from_client(aws_sdk_dynamodb::Client::new(&sdk_config), table.into())
            .with_max_reasoning_indexes_bytes(LIMIT);
    let fluree = build_fluree(storage, ns.clone());

    let ctx = json!({
        "ex": "http://example.org/",
        "rdfs": "http://www.w3.org/2000/01/rdf-schema#"
    });
    let ledger = fluree.create_ledger("sized:main").await.expect("create");
    fluree
        .insert(
            ledger,
            &json!({
                "@context": ctx,
                "@graph": [
                    {"@id": "ex:Student", "rdfs:subClassOf": {"@id": "ex:Person"}},
                    {"@id": "ex:alice", "@type": "ex:Student"}
                ]
            }),
        )
        .await
        .expect("insert");
    // A program `n` bytes longer for every byte of `n`.
    let padded = |n: usize| {
        json!({
            "reasoning": "owl2rl",
            "@context": {"pad": format!("http://example.org/{}", "x".repeat(n))}
        })
    };
    let doc_bytes = |doc: &fluree_db_api::ReasoningIndexes| serde_json::to_vec(doc).unwrap().len();
    for branch in ["probe", "fits", "over"] {
        fluree
            .create_branch("sized", branch, None, None)
            .await
            .expect("branch");
    }

    fluree
        .register_reasoning_index("sized:probe", &padded(100))
        .await
        .expect("a small program fits");
    let probe = doc_bytes(&fluree.reasoning_indexes("sized:probe").await.unwrap());
    let fits = 100 + (LIMIT - ENTRY_GROWTH_BYTES - probe);

    let err = fluree
        .register_reasoning_index("sized:over", &padded(fits + 1))
        .await
        .expect_err("one byte over is refused");
    assert!(
        matches!(
            err,
            fluree_db_api::ApiError::NameService(NameServiceError::TooLarge(_))
        ),
        "{err:?}"
    );
    assert_eq!(err.status_code(), 400);
    let over = fluree.reasoning_indexes("sized:over").await.unwrap();
    assert_eq!((over.v, over.indexes.len()), (0, 0), "nothing was written");

    let index = fluree
        .register_reasoning_index("sized:fits", &padded(fits))
        .await
        .expect("a program at the limit fits");
    assert!(matches!(
        fluree
            .refresh_reasoning_index("sized:fits", &index)
            .await
            .unwrap(),
        RefreshOutcome::Published { .. }
    ));
    fluree
        .retire_reasoning_index("sized:fits", &index)
        .await
        .expect("retiring fits");
    let grown = fluree.reasoning_indexes("sized:fits").await.unwrap();
    assert!(doc_bytes(&grown) <= LIMIT, "{} bytes", doc_bytes(&grown));

    // The store refuses a larger document itself, before it writes.
    let mut larger = grown.clone();
    larger.v += 1;
    let entry = larger.indexes.values_mut().next().unwrap();
    entry.registration.program = padded(LIMIT);
    let fence = fluree
        .nameservice()
        .lookup("sized:fits")
        .await
        .unwrap()
        .unwrap()
        .fence;
    let refused = ns
        .push_reasoning_indexes_fenced("sized:fits", fence, grown.v, &larger)
        .await;
    assert!(
        matches!(refused, Err(NameServiceError::TooLarge(_))),
        "{refused:?}"
    );
    assert_eq!(fluree.reasoning_indexes("sized:fits").await.unwrap(), grown);
}

/// A `build_client()` connection config: an S3 bucket plus `publisher`.
#[cfg(feature = "native")]
fn s3_connection_config(
    bucket: &str,
    endpoint: &str,
    publisher: serde_json::Value,
) -> serde_json::Value {
    json!({
        "@context": {
            "@base": "https://ns.flur.ee/config/connection/",
            "@vocab": "https://ns.flur.ee/system#"
        },
        "@graph": [
            {
                "@id": "storage",
                "@type": "Storage",
                "s3Bucket": bucket,
                "s3Prefix": "live",
                "s3Endpoint": endpoint,
                "s3ForcePathStyle": true
            },
            publisher,
            {
                "@id": "connection",
                "@type": "Connection",
                "indexStorage": {"@id": "storage"},
                "primaryPublisher": {"@id": "publisher"}
            }
        ]
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[cfg(feature = "native")]
async fn s3_testcontainers_running_client_installs_new_index_dynamodb() {
    let (_lock, _container, endpoint) = start_localstack("s3,dynamodb").await;
    let sdk_config = sdk_config_for_localstack(&endpoint).await;
    let (bucket, table) = ("fluree-live-index-dynamo", "fluree-live-index-ns");
    ensure_bucket(&sdk_config, bucket).await;
    ensure_dynamodb_table(&sdk_config, table).await;

    let publisher = json!({
        "@id": "publisher",
        "@type": "Publisher",
        "dynamodbTable": table,
        "dynamodbEndpoint": endpoint
    });
    support::client_index_install::assert_running_client_installs_its_indexes(
        fluree_db_api::FlureeBuilder::from_json_ld(&s3_connection_config(
            bucket, &endpoint, publisher,
        ))
        .expect("config"),
        "live-index-dynamo:main",
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[cfg(feature = "native")]
async fn s3_testcontainers_running_client_installs_new_index_s3_nameservice() {
    let (_lock, _container, endpoint) = start_localstack("s3").await;
    let sdk_config = sdk_config_for_localstack(&endpoint).await;
    let bucket = "fluree-live-index-s3";
    ensure_bucket(&sdk_config, bucket).await;

    let publisher = json!({
        "@id": "publisher",
        "@type": "Publisher",
        "storage": {"@id": "storage"}
    });
    support::client_index_install::assert_running_client_installs_its_indexes(
        fluree_db_api::FlureeBuilder::from_json_ld(&s3_connection_config(
            bucket, &endpoint, publisher,
        ))
        .expect("config"),
        "live-index-s3:main",
    )
    .await;
}
