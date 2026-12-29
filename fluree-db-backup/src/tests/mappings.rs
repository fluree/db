//! The mapping documents of graph sources.

use super::*;
use fluree_db_api::ApiSourceCreateConfig;
use fluree_db_core::{ContentId, ContentKind};
use fluree_db_nameservice::GraphSourceLookup;

fn mapping(kind: &str) -> String {
    json!({
        "version": 1,
        "@context": ctx(),
        "subject": "any",
        "request": {"get": format!("/{kind}/{{id}}")},
        "node": {
            "@id": format!("http://example.org/{kind}/{{id}}"),
            "ex:name": "$.name"
        }
    })
    .to_string()
}

#[tokio::test(flavor = "multi_thread")]
async fn every_mapping_of_an_api_source_is_restored() {
    let live_dir = tempfile::tempdir().unwrap();
    let fluree = fixture(live_dir.path()).await;
    let documents = [mapping("banks"), mapping("payees")];
    let mut config = ApiSourceCreateConfig::new("pay", "https://api.example.com", "");
    config.mappings = vec![
        ("banks".to_string(), documents[0].clone()),
        ("payees".to_string(), documents[1].clone()),
    ];
    fluree.create_api_graph_source(config).await.unwrap();
    let ns = FileNameService::new(live_dir.path());
    let record = ns.lookup_graph_source("pay:main").await.unwrap().unwrap();

    let file = checkpoint(live_dir.path(), &fluree, 10).await;
    let mut file = NameServiceCheckpoint::from_json(&file).unwrap();
    file.data.graph_sources = vec![("pay:main".to_string(), record)];
    let cluster = FakeCluster::with([file.to_json()]);
    let repo = Repository::init(memory(), Policy { keep_days: None })
        .await
        .unwrap();
    let backup = run_backup(file_store(live_dir.path()), &repo, &cluster, &options())
        .await
        .unwrap();
    assert_eq!(backup.not_copied, Vec::<String>::new());

    let target_dir = tempfile::tempdir().unwrap();
    let target = file_store(target_dir.path());
    let options = RestoreOptions::default();
    run_restore(&repo, Arc::clone(&target), &cluster, &options)
        .await
        .unwrap();
    let keys = target.list("").await.unwrap();
    for document in documents {
        let id = ContentId::new(ContentKind::GraphSourceMapping, document.as_bytes());
        let digest = id.address_digest();
        let key = keys.iter().find(|key| key.contains(&digest));
        let stored = target.get(key.expect("restored")).await.unwrap();
        assert_eq!(stored, Some(document.into_bytes()));
    }
}
