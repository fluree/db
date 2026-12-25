//! Permanent erasures through a backup and a restore, over Raft clusters
//! that prove them with fake receipts.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use fluree_db_api::retention::erasure::{ErasureConfig, ErasureJob, ErasureRequest, Verifier};
use fluree_db_api::retention::{FactSelector, OccurrenceRef, RemovalRequest};
use fluree_db_api::{DropMode, Fluree, FlureeBuilder, NameServiceMode, ReindexOptions};
use fluree_db_backup::open::{config_store, file_store, Access};
use fluree_db_backup::store::StoreResult;
use fluree_db_backup::{
    abort_job, run_backup, run_restore, sync_erasures, AdminClient, BackupOptions, BackupReport,
    Cluster, Error, ObjectStore, Policy, Repository, RestoreOptions, RestoreReport,
};
use fluree_db_consensus::raft::checkpoint::{self, RestoreAbort};
use fluree_db_consensus::raft::embedded::{EmbeddedRaftConfig, EmbeddedRaftNode};
use fluree_db_consensus::raft::integration::{RaftBootstrapConfig, RaftIntegration};
use fluree_db_consensus::raft::ClusterNode;
use fluree_db_consensus::retention::CommitterRetentionWriter;
use fluree_db_consensus::{Command, TransactionBody, TransactionRequest};
use fluree_db_core::{
    collect_first_parent_cids, load_commit_envelope_by_id, ContentId, FileStorage,
};
use fluree_db_erasure::testing::NativeProver;
use fluree_db_nameservice::NameServicePublisher;
use serde_json::{json, Value};
use tempfile::TempDir;

const LEDGER: &str = "bk:main";
const SECRET: &str = "a@secret.example";
/// Encryption keys, in base64.
const KEYS: [&str; 3] = [
    "AQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQE=",
    "AgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgI=",
    "AwMDAwMDAwMDAwMDAwMDAwMDAwMDAwMDAwMDAwMDAwM=",
];

async fn eventually(what: &str, mut check: impl AsyncFnMut() -> bool) {
    for _ in 0..1000 {
        if check().await {
            return;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("timed out waiting for {what}");
}

/// A cluster of one member over its own storage.
struct Deployment {
    data: TempDir,
    /// What its storage is encrypted under.
    key: Option<&'static str>,
    integration: Arc<RaftIntegration>,
    fluree: Arc<Fluree>,
    node: EmbeddedRaftNode,
    admin: AdminClient,
    _raft: TempDir,
}

fn verifier() -> Arc<Verifier> {
    Arc::new(Verifier::accepting_dev_receipts())
}

impl Deployment {
    async fn start() -> Self {
        Self::with_key(None).await
    }

    async fn with_key(key: Option<&'static str>) -> Self {
        let data = TempDir::new().unwrap();
        let raft = TempDir::new().unwrap();
        let config = RaftBootstrapConfig::new(1, raft.path());
        let integration = Arc::new(RaftIntegration::bootstrap(config).await.unwrap());
        let app = axum::Router::new()
            .nest("/raft/nameservice", integration.raft_rpc_router())
            .nest("/cluster/nameservice", integration.cluster_admin_router());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        let admin = format!("http://127.0.0.1:{port}/cluster/nameservice");
        let ns: Arc<dyn NameServicePublisher> = integration.nameservice();
        let mut fluree = FlureeBuilder::file(data.path().to_string_lossy());
        if let Some(key) = key {
            fluree = fluree.with_encryption_key_base64(key).unwrap();
        }
        let fluree = fluree
            .with_event_bus(Arc::clone(&integration.event_bus))
            .with_storage_wal_owner("node-1".to_string())
            .with_erasure(ErasureConfig {
                prover: Arc::new(NativeProver::default()),
                verifier: verifier(),
                retry_ms: 10,
            })
            .build_client_with_nameservice(NameServiceMode::ReadWrite(ns))
            .await
            .unwrap();
        let fluree = Arc::new(fluree);
        let node = EmbeddedRaftNode::attach(
            Arc::clone(&integration),
            Arc::clone(&fluree),
            EmbeddedRaftConfig::for_engine(&fluree),
        )
        .await;
        let address = ClusterNode::new(
            format!("http://127.0.0.1:{port}/raft/nameservice"),
            format!("http://127.0.0.1:{port}"),
        );
        let members = BTreeMap::from([(1, address)]);
        integration.raft.initialize(members).await.unwrap();
        eventually("a leader", async || {
            integration.raft.current_leader().await == Some(1)
        })
        .await;
        Self {
            data,
            key,
            integration,
            fluree,
            node,
            admin: AdminClient::new(vec![admin], None),
            _raft: raft,
        }
    }

    async fn insert(&self, ledger_id: &str, body: Value) {
        self.transact(ledger_id, TransactionBody::JsonLdInsert(body))
            .await;
    }

    async fn transact(&self, ledger_id: &str, body: TransactionBody) {
        let txn_opts = fluree_db_api::TxnOpts::default().store_raw_txn(true);
        let request = TransactionRequest {
            idempotency_key: None,
            ledger_id: ledger_id.into(),
            body,
            txn_opts,
            commit_opts: Default::default(),
            tracking: None,
            governance: Default::default(),
        };
        self.node.committer.transact(request).await.unwrap();
    }

    fn writer(&self) -> CommitterRetentionWriter {
        CommitterRetentionWriter::new(Arc::new(std::sync::OnceLock::from(Arc::clone(
            &self.node.committer,
        ))))
    }

    /// Erase alice's email, and publish the erasure.
    async fn erase(&self) {
        self.erase_email("alice", SECRET).await;
    }

    async fn erase_email(&self, subject: &str, value: &str) {
        self.erase_on(LEDGER, subject, value).await;
    }

    /// Erase an email from every branch, by a request on `ledger_id`.
    async fn erase_on(&self, ledger_id: &str, subject: &str, value: &str) {
        let request = ErasureRequest {
            matching: vec![email_of(subject, value)],
            ..Default::default()
        };
        self.erase_all_on(ledger_id, request).await;
    }

    async fn erase_all(&self, request: ErasureRequest) {
        self.erase_all_on(LEDGER, request).await;
    }

    async fn erase_all_on(&self, ledger_id: &str, request: ErasureRequest) {
        self.fluree
            .erase_occurrences_with(&self.writer(), ledger_id, request, None)
            .await
            .unwrap();
        eventually("the erasure to be published", async || {
            let _ = self.fluree.run_erasure_pass(ledger_id).await;
            let published = self.job_on(ledger_id).await.effective_ms().is_some();
            if !published {
                for ledger_id in self.branches().await {
                    let options = ReindexOptions::default();
                    let _ = self.fluree.reindex(&ledger_id, options).await;
                }
            }
            published
        })
        .await;
    }

    /// Purge the erasure from the deployment's storage: past the records of
    /// its request, which are kept an hour, in a few passes.
    async fn purge(&self) {
        self.purge_on(LEDGER).await;
    }

    async fn purge_on(&self, ledger_id: &str) {
        let evict = Command::EvictIdempotency {
            cutoff_millis: now_ms() as u64 + 1,
            marker_cutoff_millis: now_ms() as u64 + 1,
        };
        self.integration.raft.client_write(evict).await.unwrap();
        // On a busy machine a pass can end blocked, by an index built beside
        // it or a hold that ran out, or fail on an index that the collector
        // is releasing. Another one goes on from there.
        let mut last = None;
        for _ in 0..180 {
            last = Some(self.fluree.run_purge_pass(ledger_id, Duration::ZERO).await);
            if self.job_on(ledger_id).await.storage_purged() {
                return;
            }
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
        panic!("the erasure was not purged: {last:?}");
    }

    async fn job(&self) -> ErasureJob {
        self.job_on(LEDGER).await
    }

    async fn job_on(&self, ledger_id: &str) -> ErasureJob {
        let status = self.fluree.retention_status(ledger_id).await.unwrap();
        status.registration.unwrap().erasures.pop().unwrap()
    }

    /// The ids of the ledger's live branches.
    async fn branches(&self) -> Vec<String> {
        let records = self.fluree.nameservice().all_records().await.unwrap();
        let live = records.into_iter().filter(|record| !record.retracted);
        live.map(|record| record.ledger_id.to_string()).collect()
    }

    async fn branch(&self, name: &str) {
        let fluree = &self.fluree;
        fluree.create_branch("bk", name, None, None).await.unwrap();
    }

    async fn drop_branch(&self, name: &str) {
        self.fluree.drop_branch("bk", name).await.unwrap();
    }

    async fn reindex(&self, ledger_id: &str) {
        let options = ReindexOptions::default();
        self.fluree.reindex(ledger_id, options).await.unwrap();
    }

    async fn insert_email(&self, ledger_id: &str, subject: &str, email: &str) {
        let body = json!({
            "@context": {"ex": "http://example.org/"},
            "@id": format!("ex:{subject}"),
            "ex:email": email
        });
        self.insert(ledger_id, body).await;
    }

    async fn emails(&self, subject: &str) -> Vec<Value> {
        self.emails_at(LEDGER, subject).await.unwrap()
    }

    async fn emails_at(&self, from: &str, subject: &str) -> Result<Vec<Value>, String> {
        let query = json!({
            "@context": {"ex": "http://example.org/"},
            "from": from,
            "select": "?o",
            "where": {"@id": format!("ex:{subject}"), "ex:email": "?o"}
        });
        let rows = self.fluree.query_connection(&query).await;
        let rows = rows.map_err(|e| e.to_string())?;
        let ledger = self.fluree.ledger(LEDGER).await.unwrap();
        let rows = rows.to_jsonld(&ledger.snapshot).unwrap();
        Ok(rows.as_array().cloned().unwrap_or_default())
    }

    /// Each commit's id and the transaction document it names, oldest first.
    async fn commits(&self) -> Vec<(ContentId, Option<ContentId>)> {
        let ns = self.fluree.nameservice();
        let record = ns.lookup(LEDGER).await.unwrap().unwrap();
        let store = self.fluree.content_store(&record.storage_namespace());
        let head = record.commit_head_id.unwrap();
        let mut commits = collect_first_parent_cids(store.as_ref(), &head, 0)
            .await
            .unwrap();
        commits.reverse();
        let mut named = Vec::new();
        for (_, id) in commits {
            let envelope = load_commit_envelope_by_id(store.as_ref(), &id).await;
            named.push((id, envelope.unwrap().txn));
        }
        named
    }

    async fn t(&self) -> i64 {
        self.fluree.ledger(LEDGER).await.unwrap().t()
    }

    async fn live(&self) -> Arc<dyn ObjectStore> {
        folder(self.data.path(), self.key, Access::ReadLive).await
    }

    async fn target(&self) -> Arc<dyn ObjectStore> {
        folder(self.data.path(), self.key, Access::Write).await
    }

    async fn backed_up(&self, repo: &Repository) -> BackupReport {
        run_backup(self.live().await, repo, self, &BackupOptions::default())
            .await
            .unwrap()
    }

    async fn restored(&self, repo: &Repository, id: Option<String>) -> RestoreReport {
        let options = RestoreOptions {
            checkpoint: id,
            ..RestoreOptions::default()
        };
        run_restore(repo, self.target().await, self, &options)
            .await
            .unwrap()
    }
}

/// The store in the folder `at`, encrypted under `key` if there is one.
async fn folder(at: &Path, key: Option<&'static str>, access: Access) -> Arc<dyn ObjectStore> {
    let at = at.to_str().unwrap();
    let Some(key) = key else {
        return file_store(at, access);
    };
    let config = json!({
        "@context": {"@base": "https://example.org/", "@vocab": "https://ns.flur.ee/system#"},
        "@graph": [
            {"@id": "store", "@type": "Storage", "filePath": at, "AES256Key": key},
            {"@id": "connection", "@type": "Connection", "indexStorage": {"@id": "store"}}
        ]
    });
    config_store(&config, access).await.unwrap()
}

#[async_trait]
impl Cluster for Deployment {
    async fn checkpoint(&self) -> fluree_db_backup::Result<Vec<u8>> {
        let taken = checkpoint::capture(&self.integration.shared_state).await;
        Ok(taken.unwrap().to_json())
    }

    async fn reads_store_of(&self, operation: &str) -> fluree_db_backup::Result<bool> {
        self.admin.reads_store_of(operation).await
    }

    async fn restore(&self, operation: &str, file: &[u8]) -> fluree_db_backup::Result<u64> {
        checkpoint::install(&self.integration.raft, operation, file)
            .await
            .map_err(|e| Error::Cluster(e.to_string()))
    }

    async fn abort_restore(&self, operation: &str) -> fluree_db_backup::Result<RestoreAbort> {
        checkpoint::abort(&self.integration.raft, operation)
            .await
            .map_err(|e| Error::Cluster(e.to_string()))
    }
}

fn email_of(subject: &str, value: &str) -> FactSelector {
    FactSelector {
        subject: format!("http://example.org/{subject}"),
        predicate: "http://example.org/email".into(),
        graph: None,
        object: Some(json!(value)),
    }
}

fn emails() -> Value {
    json!({"@context": {"ex": "http://example.org/"}, "@graph": [
        {"@id": "ex:alice", "ex:email": SECRET, "ex:name": "Alice"},
        {"@id": "ex:bob", "ex:email": "b@kept.example"}
    ]})
}

/// A deployment whose ledger holds alice's email and bob's, indexed.
async fn with_emails() -> Deployment {
    with_emails_under(None).await
}

async fn with_emails_under(key: Option<&'static str>) -> Deployment {
    let deployment = Deployment::with_key(key).await;
    deployment.fluree.create_ledger("bk").await.unwrap();
    let context = json!({"ex": "http://example.org/"});
    deployment.insert(LEDGER, emails()).await;
    deployment
        .fluree
        .reindex(LEDGER, ReindexOptions::default())
        .await
        .unwrap();
    deployment
        .insert(
            LEDGER,
            json!({"@context": context, "@id": "ex:carol", "ex:email": "c@kept.example"}),
        )
        .await;
    deployment
}

struct Repo {
    dir: TempDir,
    repo: Repository,
}

async fn repository() -> Repo {
    repository_under(None).await
}

async fn repository_under(key: Option<&'static str>) -> Repo {
    let dir = TempDir::new().unwrap();
    let store = folder(dir.path(), key, Access::Write).await;
    let repo = Repository::init(store, Policy { keep_days: None })
        .await
        .unwrap()
        .with_verifier(verifier());
    Repo { dir, repo }
}

/// The files under `root` holding the erased value as it is.
fn files_holding(root: &Path) -> Vec<PathBuf> {
    files_with(root, SECRET)
}

fn files_with(root: &Path, value: &str) -> Vec<PathBuf> {
    let mut found = files(root);
    found.retain(|path| {
        // A log file may go once it is listed.
        std::fs::read(path)
            .unwrap_or_default()
            .windows(value.len())
            .any(|w| w == value.as_bytes())
    });
    found
}

/// The files under `root`, with what its write-ahead log held flushed.
fn files(root: &Path) -> Vec<PathBuf> {
    FileStorage::checkpoint_wal(root).unwrap();
    let mut found = Vec::new();
    let mut next = vec![root.to_path_buf()];
    while let Some(dir) = next.pop() {
        for entry in std::fs::read_dir(&dir).into_iter().flatten() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                next.push(path);
            } else {
                found.push(path);
            }
        }
    }
    found
}

/// `deployment` serves the ledger as if alice's email had never been there,
/// but refuses the history it is missing from.
async fn assert_erased(deployment: &Deployment) {
    assert_eq!(files_holding(deployment.data.path()), Vec::<PathBuf>::new());
    for _ in 0..2 {
        assert_eq!(deployment.emails("alice").await, Vec::<Value>::new());
        assert_eq!(deployment.emails("bob").await, [json!("b@kept.example")]);
        assert_eq!(deployment.emails("carol").await, [json!("c@kept.example")]);
        // And from an index of its own.
        deployment
            .fluree
            .reindex(LEDGER, ReindexOptions::default())
            .await
            .unwrap();
    }
    let past = deployment.emails_at("bk:main@t:1", "alice").await;
    assert!(past.is_err(), "history without the email: {past:?}");
    let context = json!({"ex": "http://example.org/"});
    let dave = json!({"@context": context, "@id": "ex:dave", "ex:email": "d@kept.example"});
    deployment.insert(LEDGER, dave).await;
    assert_eq!(deployment.emails("dave").await, [json!("d@kept.example")]);
}

/// An erasure made after a checkpoint, once synced, is applied to a restore
/// of that checkpoint: the value is current there, in its commits, its
/// transactions and its index, and none of them arrives.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_synced_erasure_is_applied_to_an_older_checkpoint() {
    let source = with_emails().await;
    let Repo { repo, .. } = &repository().await;
    let backup = source.backed_up(repo).await;
    assert!(backup.uncovered.is_empty(), "{:?}", backup.uncovered);
    assert_eq!(source.emails("alice").await, [json!(SECRET)]);
    source.erase().await;
    let synced = sync_erasures(source.live().await, repo, false)
        .await
        .unwrap();
    assert!(synced.commits >= 1, "{synced:?}");

    let restored = Deployment::start().await;
    let report = restored.restored(repo, None).await;
    assert_eq!(report.erased_commits, 1);
    assert_eq!(report.reindex, [LEDGER]);
    assert_eq!(report.erasures_synced_at_ms, Some(synced.synced_at_ms));
    assert_eq!(report.current_again, []);
    assert_erased(&restored).await;
    assert_backed_up_whole(&restored).await;
}

/// A backup of `restored` knows that its index holds nothing erased.
async fn assert_backed_up_whole(restored: &Deployment) {
    let Repo { dir, repo } = &repository().await;
    let report = restored.backed_up(repo).await;
    assert_eq!(report.uncovered, []);
    assert_eq!(files_holding(dir.path()), Vec::<PathBuf>::new());
    let state = repo.state().await.unwrap().erasures.unwrap();
    assert_eq!(state.known, state.purged);
    let again = Deployment::start().await;
    let report = again.restored(repo, None).await;
    assert_eq!(report.reindex, Vec::<String>::new());
    assert_erased(&again).await;
}

/// An erasure the repository never heard of is not applied, and the report
/// says how far it follows them.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_erasure_after_the_last_sync_is_not_known_to_a_restore() {
    let source = with_emails().await;
    let Repo { repo, .. } = &repository().await;
    source.backed_up(repo).await;
    let before = now_ms();
    source.erase().await;

    let restored = Deployment::start().await;
    let report = restored.restored(repo, None).await;
    assert_eq!(report.erased_commits, 0);
    assert!(report.erasures_synced_at_ms.unwrap() <= before);
    assert_eq!(restored.emails("alice").await, [json!(SECRET)]);
}

fn now_ms() -> i64 {
    let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH);
    now.unwrap().as_millis() as i64
}

/// A checkpoint taken after an erasure carries its state: a restored
/// cluster installs it and finishes the purge. Once the source purged its
/// own storage, a backup deletes what was erased from every checkpoint.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_backup_carries_an_erasure_and_deletes_what_it_removed() {
    let source = with_emails().await;
    let Repo { dir, repo } = &repository().await;
    let first = source.backed_up(repo).await.published.unwrap().id;
    assert!(!files_holding(dir.path()).is_empty());

    source.erase().await;
    let published = source.backed_up(repo).await;
    assert_eq!(published.uncovered.len(), 1, "{:?}", published.uncovered);
    assert!(
        !files_holding(dir.path()).is_empty(),
        "nothing goes before the cluster purged its own"
    );
    let second = published.published.unwrap().id;
    let restored = Deployment::start().await;
    let report = restored.restored(repo, Some(second)).await;
    assert_eq!(report.reindex, [LEDGER]);
    eventually("the restored cluster to install the erasure", async || {
        restored.integration.erasure.installed_through() == 1
    })
    .await;
    restored.purge().await;
    assert_erased(&restored).await;

    source.purge().await;
    let purged = source.backed_up(repo).await;
    assert_eq!(purged.uncovered, []);
    let collected = purged.collected.unwrap();
    assert_eq!(collected.unreadable, Vec::<String>::new());
    assert!(collected.erased_commits >= 1, "{collected:?}");
    assert_eq!(files_holding(dir.path()), Vec::<PathBuf>::new());
    let state = repo.state().await.unwrap().erasures.unwrap();
    assert_eq!(state.known, state.purged);

    // The newest checkpoint has a clean index; the first is rebuilt.
    let restored = Deployment::start().await;
    let report = restored.restored(repo, None).await;
    assert_eq!(report.reindex, Vec::<String>::new());
    assert_erased(&restored).await;
    let restored = Deployment::start().await;
    let report = restored.restored(repo, Some(first)).await;
    assert_eq!(report.reindex, [LEDGER]);
    assert_erased(&restored).await;

    // Nothing is left to do for it.
    let context = json!({"ex": "http://example.org/"});
    let erin = json!({"@context": context, "@id": "ex:erin", "ex:email": "e@kept.example"});
    source.insert(LEDGER, erin).await;
    let after = source.backed_up(repo).await;
    assert!(after.collected.is_none(), "{:?}", after.collected);
}

/// A second erasure of a commit supersedes the first one's replacement,
/// which still holds what it removes: that goes from the repository too.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_superseded_replacement_is_deleted_from_the_repository() {
    let source = with_emails().await;
    let Repo { dir, repo } = &repository().await;
    let first = source.backed_up(repo).await.published.unwrap().id;
    source.erase().await;
    source.purge().await;
    source.backed_up(repo).await;
    let bobs = "b@kept.example";
    assert!(!files_with(dir.path(), bobs).is_empty());

    source.erase_email("bob", bobs).await;
    let replacements = dir.path().join("objects/@retention/erasure/replacement");
    sync_erasures(source.live().await, repo, false)
        .await
        .unwrap();
    assert!(!files_with(&replacements, bobs).is_empty());
    let restored = Deployment::start().await;
    restored.restored(repo, Some(first)).await;
    assert_eq!(
        files_with(restored.data.path(), bobs),
        Vec::<PathBuf>::new()
    );
    assert_eq!(restored.emails("bob").await, Vec::<Value>::new());
    assert_eq!(restored.emails("carol").await, [json!("c@kept.example")]);

    source.purge().await;
    let report = source.backed_up(repo).await;
    assert_eq!(report.uncovered, []);
    assert_eq!(files_with(dir.path(), bobs), Vec::<PathBuf>::new());
    assert_eq!(files_holding(dir.path()), Vec::<PathBuf>::new());
}

/// A purge deletes an erased commit's transaction document. A later commit
/// of the same request names it too, and still holds the value: the erasure
/// named the first occurrence alone. That commit is backed up and restored
/// without the document.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_transaction_an_erased_commit_shares_is_not_missed() {
    let source = with_emails().await;
    let context = json!({"ex": "http://example.org/"});
    let alice = json!({"@id": "ex:alice", "ex:email": SECRET});
    let update = json!({"@context": context, "delete": alice, "where": alice});
    source
        .transact(LEDGER, TransactionBody::JsonLdUpdate(update))
        .await;
    source.insert(LEDGER, emails()).await;
    let commits = source.commits().await;
    let (first, transaction) = &commits[0];
    assert!(transaction.is_some() && *transaction == commits[3].1);
    let occurrence = OccurrenceRef {
        commit: first.to_string(),
        slot: 0,
    };
    source
        .erase_all(ErasureRequest {
            occurrences: vec![occurrence],
            ..Default::default()
        })
        .await;
    let last = commits[3].0.to_string();
    let erased = source.job().await.commits;
    assert!(erased.iter().all(|c| c.commit != last), "{erased:?}");
    source.purge().await;

    let Repo { repo, .. } = &repository().await;
    let report = source.backed_up(repo).await;
    assert_eq!(report.uncovered, []);
    let restored = Deployment::start().await;
    let report = restored.restored(repo, None).await;
    assert_eq!(report.reindex, Vec::<String>::new());
    assert_eq!(restored.emails("alice").await, [json!(SECRET)]);
}

/// An expiry schedule holds the values it is to retract. One from before an
/// erasure is not restored, and the worker builds it again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_expiry_schedule_from_before_an_erasure_is_not_restored() {
    let source = with_emails().await;
    let context = json!({"ex": "http://example.org/", "f": "https://ns.flur.ee/db#"});
    let zoe = json!({"@context": context, "f:ttl": 86400, "@graph": [
        {"@id": "ex:zoe", "ex:email": "z@secret.example"},
        {"@id": "ex:yan", "ex:email": "y@kept.example"}
    ]});
    source.insert(LEDGER, zoe).await;
    source.fluree.run_retention(LEDGER).await.unwrap();
    let registration = source.fluree.retention_status(LEDGER).await.unwrap();
    let registration = registration.registration.unwrap();
    assert!(registration.schedule.is_some(), "{registration:?}");
    let Repo { repo, .. } = &repository().await;
    source.backed_up(repo).await;
    source.erase_email("zoe", "z@secret.example").await;
    sync_erasures(source.live().await, repo, false)
        .await
        .unwrap();

    let restored = Deployment::start().await;
    restored.restored(repo, None).await;
    let held = files_with(restored.data.path(), "z@secret.example");
    assert_eq!(held, Vec::<PathBuf>::new());
    restored.fluree.run_retention(LEDGER).await.unwrap();
    let status = restored.fluree.retention_status(LEDGER).await.unwrap();
    let registration = status.registration.unwrap();
    assert_eq!(registration.pending, 1, "{registration:?}");
    assert_eq!(registration.problems, Vec::<String>::new());
    assert_eq!(restored.emails("yan").await, [json!("y@kept.example")]);
}

/// A ledger that was soft-dropped at the checkpoint, and erased from once
/// it was back, comes back in the restored cluster without the value.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_erasure_reaches_a_ledger_dropped_at_the_checkpoint() {
    let source = with_emails().await;
    let dropped = source.fluree.drop_ledger("bk", DropMode::Soft).await;
    let instance = dropped.unwrap().instance.unwrap().to_string();
    let Repo { repo, .. } = &repository().await;
    source.backed_up(repo).await;
    source.fluree.restore_dropped(&instance).await.unwrap();
    source.erase().await;
    sync_erasures(source.live().await, repo, false)
        .await
        .unwrap();

    let restored = Deployment::start().await;
    let report = restored.restored(repo, None).await;
    assert_eq!(report.erased_commits, 1);
    assert!(restored.fluree.ledger(LEDGER).await.is_err());
    restored.fluree.restore_dropped(&instance).await.unwrap();
    assert_erased(&restored).await;
    assert_backed_up_whole(&restored).await;
}

/// An original is deleted only on proof.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_erasure_that_does_not_verify_deletes_nothing_from_the_repository() {
    let source = with_emails().await;
    let Repo { dir, repo } = &repository().await;
    source.backed_up(repo).await;
    source.erase().await;
    source.purge().await;
    // The release's own verifier, which refuses fake receipts.
    let strict = repo.clone().with_verifier(Arc::default());
    let report = source.backed_up(&strict).await;
    let collected = report.collected.unwrap();
    assert!(!collected.unreadable.is_empty(), "{collected:?}");
    assert_eq!(collected.erased_commits, 0);
    assert!(!files_holding(dir.path()).is_empty());
    let state = strict.state().await.unwrap().erasures.unwrap();
    assert_ne!(state.known, state.purged);
}

/// A removal that is no erasure leaves the value in its commit. History it
/// had ended by the checkpoint is refused again; a value current then is
/// current again, and reported.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_removal_after_the_checkpoint_is_applied_or_reported() {
    let source = with_emails().await;
    let context = json!({"ex": "http://example.org/"});
    let old = json!({"@context": context, "@id": "ex:bob", "ex:email": "old@kept.example"});
    source.insert(LEDGER, old).await;
    let was = format!("bk:main@t:{}", source.t().await);
    let old = json!({"@id": "ex:bob", "ex:email": "old@kept.example"});
    let update = json!({"@context": context, "delete": old, "where": old});
    source
        .transact(LEDGER, TransactionBody::JsonLdUpdate(update))
        .await;
    let Repo { repo, .. } = &repository().await;
    source.backed_up(repo).await;
    let head = source.t().await;
    assert_eq!(source.emails_at(&was, "bob").await.unwrap().len(), 2);
    let writer = source.writer();
    for (subject, value) in [("bob", "old@kept.example"), ("alice", SECRET)] {
        let request = RemovalRequest {
            matching: vec![email_of(subject, value)],
            occurrences: Vec::new(),
        };
        let removed = source
            .fluree
            .remove_occurrences_with(&writer, LEDGER, request);
        removed.await.unwrap();
    }
    sync_erasures(source.live().await, repo, false)
        .await
        .unwrap();

    let restored = Deployment::start().await;
    let report = restored.restored(repo, None).await;
    assert_eq!(restored.t().await, head);
    assert_eq!(report.reindex, Vec::<String>::new());
    let [again] = report.current_again.as_slice() else {
        panic!("{:?}", report.current_again);
    };
    assert_eq!((again.ledger.as_str(), again.occurrences), (LEDGER, 1));
    assert_eq!(restored.emails("alice").await, [json!(SECRET)]);
    let past = restored.emails_at(&was, "bob").await;
    assert!(past.is_err(), "history the removal took out: {past:?}");
    assert_eq!(restored.emails("bob").await, [json!("b@kept.example")]);
}

/// A server reads an erased commit as its replacement only over files, so
/// the restore is refused before it takes the store.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn erased_history_is_not_restored_into_a_store_that_cannot_read_it() {
    let source = with_emails().await;
    let Repo { repo, .. } = &repository().await;
    source.backed_up(repo).await;
    source.erase().await;
    sync_erasures(source.live().await, repo, false)
        .await
        .unwrap();
    let restored = Deployment::start().await;
    let memory: Arc<dyn ObjectStore> = Arc::new(fluree_db_backup::StorageStore::new(
        fluree_db_core::MemoryStorage::new(),
    ));
    let options = RestoreOptions::default();
    let refused = run_restore(repo, Arc::clone(&memory), &restored, &options).await;
    assert!(matches!(refused, Err(Error::Restore(_))), "{refused:?}");
    assert!(memory.list("").await.unwrap().is_empty());
    assert!(repo.state().await.unwrap().jobs.is_empty());
}

/// Stages an install as a leader that stopped answering after it would.
struct Stopped<'a>(&'a Deployment);

#[async_trait]
impl Cluster for Stopped<'_> {
    async fn checkpoint(&self) -> fluree_db_backup::Result<Vec<u8>> {
        self.0.checkpoint().await
    }

    async fn reads_store_of(&self, operation: &str) -> fluree_db_backup::Result<bool> {
        self.0.reads_store_of(operation).await
    }

    async fn restore(&self, operation: &str, file: &[u8]) -> fluree_db_backup::Result<u64> {
        use fluree_db_consensus::raft::state_machine::RestoreCommand;
        let begin = RestoreCommand::Begin {
            operation: operation.to_string(),
            digest: checkpoint::checkpoint_digest(file),
            parts: 2,
        };
        let command = Command::Restore(begin);
        self.0.integration.raft.client_write(command).await.unwrap();
        Err(Error::Cluster("the leader stopped answering".to_string()))
    }

    async fn abort_restore(&self, operation: &str) -> fluree_db_backup::Result<RestoreAbort> {
        self.0.abort_restore(operation).await
    }
}

/// A restore that stopped had copied the originals. Resumed after the
/// repository heard of the erasure, it takes them away again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_restore_resumed_after_an_erasure_takes_back_what_it_copied() {
    let source = with_emails().await;
    let Repo { repo, .. } = &repository().await;
    source.backed_up(repo).await;
    let restored = Deployment::start().await;
    let options = RestoreOptions::default();
    run_restore(repo, restored.target().await, &Stopped(&restored), &options)
        .await
        .unwrap_err();
    assert!(!files_holding(restored.data.path()).is_empty());
    end_lease(repo).await;

    source.erase().await;
    sync_erasures(source.live().await, repo, false)
        .await
        .unwrap();
    let report = restored.restored(repo, None).await;
    assert_eq!(report.erased_commits, 1);
    assert_erased(&restored).await;
}

/// Have the lease of the repository's one job run out, as a stopped run's
/// does. Returns the job's id.
async fn end_lease(repo: &Repository) -> String {
    repo.update(|state| {
        state.jobs[0].lease_until_ms = 0;
        Ok(state.jobs[0].id.clone())
    })
    .await
    .unwrap()
}

/// A store that holds a run up the first time it reaches a step: a run
/// dropped there stopped at it.
#[derive(Debug)]
struct Held {
    store: Arc<dyn ObjectStore>,
    /// The prefix of the key it writes, or `None` for putting what it wrote
    /// on the device.
    step: Option<&'static str>,
    done: std::sync::atomic::AtomicBool,
    reached: tokio::sync::Notify,
    go_on: tokio::sync::Notify,
}

impl Held {
    fn at(step: Option<&'static str>, store: Arc<dyn ObjectStore>) -> Arc<Self> {
        Arc::new(Self {
            store,
            step,
            done: Default::default(),
            reached: Default::default(),
            go_on: Default::default(),
        })
    }

    async fn hold(&self) {
        if !self.done.swap(true, std::sync::atomic::Ordering::SeqCst) {
            self.reached.notify_one();
            self.go_on.notified().await;
        }
    }
}

#[async_trait]
impl ObjectStore for Held {
    async fn get(&self, key: &str) -> StoreResult<Option<Vec<u8>>> {
        self.store.get(key).await
    }

    async fn exists(&self, key: &str) -> StoreResult<bool> {
        self.store.exists(key).await
    }

    async fn list(&self, prefix: &str) -> StoreResult<Vec<String>> {
        self.store.list(prefix).await
    }

    async fn put(&self, key: &str, bytes: &[u8]) -> StoreResult<()> {
        if self.step.is_some_and(|step| key.starts_with(step)) {
            self.hold().await;
        }
        self.store.put(key, bytes).await
    }

    async fn create(&self, key: &str, bytes: &[u8]) -> StoreResult<bool> {
        self.store.create(key, bytes).await
    }

    async fn replace(&self, key: &str, was: Option<Vec<u8>>, bytes: Vec<u8>) -> StoreResult<bool> {
        self.store.replace(key, was, bytes).await
    }

    async fn delete(&self, key: &str) -> StoreResult<()> {
        self.store.delete(key).await
    }

    async fn sync(&self) -> StoreResult<()> {
        self.store.sync().await?;
        if self.step.is_none() {
            self.hold().await;
        }
        Ok(())
    }

    fn holds_erasures(&self) -> bool {
        self.store.holds_erasures()
    }
}

/// A restore that stopped before it recorded anything had copied the
/// originals all the same.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_restore_stopped_before_its_first_record_leaves_nothing_erased() {
    let source = with_emails().await;
    let Repo { repo, .. } = &repository().await;
    source.backed_up(repo).await;
    let restored = Deployment::start().await;
    let target = Held::at(None, restored.target().await);
    let options = RestoreOptions::default();
    tokio::select! {
        () = target.reached.notified() => {}
        ended = run_restore(repo, target.clone(), &restored, &options) => panic!("{ended:?}"),
    }
    assert!(!files_holding(restored.data.path()).is_empty());
    let job = end_lease(repo).await;
    let records = repo.store().list(&format!("jobs/{job}/")).await.unwrap();
    assert_eq!(records, Vec::<String>::new(), "it recorded nothing");

    source.erase().await;
    sync_erasures(source.live().await, repo, false)
        .await
        .unwrap();
    let report = restored.restored(repo, None).await;
    assert_eq!(report.erased_commits, 1);
    assert_erased(&restored).await;
}

/// Installs, and fails as a connection that closed before the answer did.
struct AnswerLost<'a>(&'a Deployment);

#[async_trait]
impl Cluster for AnswerLost<'_> {
    async fn checkpoint(&self) -> fluree_db_backup::Result<Vec<u8>> {
        self.0.checkpoint().await
    }

    async fn reads_store_of(&self, operation: &str) -> fluree_db_backup::Result<bool> {
        self.0.reads_store_of(operation).await
    }

    async fn restore(&self, operation: &str, file: &[u8]) -> fluree_db_backup::Result<u64> {
        self.0.restore(operation, file).await?;
        Err(Error::Cluster("the connection closed".to_string()))
    }

    async fn abort_restore(&self, operation: &str) -> fluree_db_backup::Result<RestoreAbort> {
        self.0.abort_restore(operation).await
    }
}

/// Once its cluster installed a restore, the store is a live deployment's.
/// A run that finishes the restore after the repository heard of an erasure
/// takes nothing from it, and says the erasure is not applied.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_restore_its_cluster_installed_is_finished_without_touching_the_store() {
    let source = with_emails().await;
    let Repo { repo, .. } = &repository().await;
    source.backed_up(repo).await;
    let restored = Deployment::start().await;
    let options = RestoreOptions::default();
    let target = restored.target().await;
    run_restore(repo, Arc::clone(&target), &AnswerLost(&restored), &options)
        .await
        .unwrap_err();
    end_lease(repo).await;
    assert_eq!(restored.emails("alice").await, [json!(SECRET)]);
    let context = json!({"ex": "http://example.org/"});
    let dave = json!({"@context": context, "@id": "ex:dave", "ex:email": "d@kept.example"});
    restored.insert(LEDGER, dave).await;

    source.erase().await;
    sync_erasures(source.live().await, repo, false)
        .await
        .unwrap();
    let mut before = target.list("").await.unwrap();
    before.retain(|key| !key.starts_with("@backup/"));
    before.sort();
    let report = restored.restored(repo, None).await;
    let mut after = target.list("").await.unwrap();
    after.sort();
    assert_eq!(after, before);
    assert!(report.erased_since, "{report:?}");
    assert_eq!(report.erased_commits, 0);
    assert_eq!(report.reindex, Vec::<String>::new());
    assert!(repo.state().await.unwrap().jobs.is_empty());
    restored
        .fluree
        .reindex(LEDGER, ReindexOptions::default())
        .await
        .unwrap();
    for (who, email) in [("alice", SECRET), ("dave", "d@kept.example")] {
        assert_eq!(restored.emails(who).await, [json!(email)]);
    }
}

/// A repository that lost its records of an erasure or a removal does not
/// restore as if there had been none. The deployment's own mend it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_repository_that_lost_its_erasure_records_restores_nothing() {
    let source = with_emails().await;
    let Repo { repo, .. } = &repository().await;
    source.backed_up(repo).await;
    source.erase().await;
    sync_erasures(source.live().await, repo, false)
        .await
        .unwrap();
    let store = repo.store();
    let restored = Deployment::start().await;
    let target = restored.target().await;
    let options = RestoreOptions::default();
    let [maps, journals] = ["erasure/map/", "journal/"].map(|p| format!("objects/@retention/{p}"));
    for prefix in [&maps, &journals, &"erasures/".to_string()] {
        for key in store.list(prefix).await.unwrap() {
            let bytes = store.get(&key).await.unwrap().unwrap();
            for damaged in [None, Some(b"[]")] {
                match damaged {
                    None => store.delete(&key).await.unwrap(),
                    Some(damaged) => store.put(&key, damaged).await.unwrap(),
                }
                let refused = run_restore(repo, Arc::clone(&target), &restored, &options).await;
                assert!(refused.is_err(), "{key} {damaged:?}: {refused:?}");
                assert_eq!(target.list("").await.unwrap(), Vec::<String>::new());
                assert!(repo.state().await.unwrap().jobs.is_empty());
            }
            store.put(&key, &bytes).await.unwrap();
        }
    }

    for prefix in [maps, journals, "erasures/".to_string()] {
        let keys = store.list(&prefix).await.unwrap();
        assert!(!keys.is_empty(), "{prefix}");
        store.delete_all(&keys).await.unwrap();
    }
    // Another deployment's store knows nothing of them.
    let other = sync_erasures(restored.live().await, repo, false).await;
    assert!(matches!(other, Err(Error::Corrupt { .. })), "{other:?}");
    sync_erasures(source.live().await, repo, false)
        .await
        .unwrap();
    let report = restored.restored(repo, None).await;
    assert_eq!(report.erased_commits, 1);
    assert_erased(&restored).await;
}

/// A sync may run beside a backup. Whichever ends last, the repository's
/// state is of everything both of them found.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_backup_keeps_what_a_sync_beside_it_recorded() {
    let source = with_emails().await;
    let Repo { repo, .. } = &repository().await;
    for step in [None, Some("seals/")] {
        let held = Held::at(step, Arc::clone(repo.store()));
        let slow = Repository::open(held.clone()).await.unwrap();
        let slow = slow.with_verifier(verifier());
        let beside = async {
            held.reached.notified().await;
            match step {
                None => source.erase().await,
                Some(_) => source.erase_email("bob", "b@kept.example").await,
            }
            let synced = sync_erasures(source.live().await, repo, false).await;
            held.go_on.notify_one();
            synced.unwrap()
        };
        let (synced, _) = tokio::join!(beside, source.backed_up(&slow));
        let state = repo.state().await.unwrap().erasures.unwrap();
        assert!(synced.commits > 0);
        assert_eq!(state.commits, synced.commits);
        assert_eq!(state.known, synced.known);
        assert!(state.synced_at_ms >= synced.synced_at_ms);
    }
}

/// A first backup that was given up had copied an index and an expiry
/// schedule that no checkpoint names. What is erased goes from them too.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_erasure_is_deleted_from_what_an_abandoned_backup_copied() {
    let secret = "z@secret.example";
    let source = with_emails().await;
    let context = json!({"ex": "http://example.org/", "f": "https://ns.flur.ee/db#"});
    let zoe = json!({"@context": context, "f:ttl": 86400, "@graph": [
        {"@id": "ex:zoe", "ex:email": secret},
        {"@id": "ex:yan", "ex:email": "y@kept.example"}
    ]});
    source.insert(LEDGER, zoe).await;
    source.fluree.run_retention(LEDGER).await.unwrap();
    source
        .fluree
        .reindex(LEDGER, ReindexOptions::default())
        .await
        .unwrap();
    let Repo { dir, repo } = &repository().await;
    let held = Held::at(Some("seals/"), Arc::clone(repo.store()));
    let slow = Repository::open(held.clone()).await.unwrap();
    tokio::select! {
        () = held.reached.notified() => {}
        _ = source.backed_up(&slow) => panic!("it was to stop"),
    }
    let copied = files_with(dir.path(), secret);
    let holding = |kind: &str| copied.iter().any(|f| f.to_string_lossy().contains(kind));
    assert!(holding("/dicts/") && holding("/retention/"), "{copied:?}");
    let job = end_lease(repo).await;
    abort_job(repo, &job, None).await.unwrap();

    source.erase_email("zoe", secret).await;
    source.purge().await;
    let report = source.backed_up(repo).await;
    assert_eq!(report.uncovered, []);
    assert_eq!(files_with(dir.path(), secret), Vec::<PathBuf>::new());
    let state = repo.state().await.unwrap().erasures.unwrap();
    assert_eq!(state.known, state.purged);
    let restored = Deployment::start().await;
    let report = restored.restored(repo, None).await;
    assert_eq!(report.reindex, Vec::<String>::new());
    assert_eq!(restored.emails("yan").await, [json!("y@kept.example")]);
    let status = restored.fluree.retention_status(LEDGER).await.unwrap();
    let registration = status.registration.unwrap();
    assert!(registration.schedule.is_some(), "{registration:?}");
    assert_eq!(registration.pending, 1);
}

/// The erasure, its purge and the older checkpoint, with the source, the
/// repository and the restored cluster each under a key of its own.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_erasure_is_followed_between_stores_encrypted_under_their_own_keys() {
    let source = with_emails_under(Some(KEYS[0])).await;
    let Repo { repo, .. } = &repository_under(Some(KEYS[1])).await;
    let first = source.backed_up(repo).await.published.unwrap().id;
    source.erase().await;
    sync_erasures(source.live().await, repo, false)
        .await
        .unwrap();
    source.purge().await;
    let collected = source.backed_up(repo).await.collected.unwrap();
    assert_eq!(collected.unreadable, Vec::<String>::new());
    assert!(collected.erased_commits >= 1, "{collected:?}");

    let restored = Deployment::with_key(Some(KEYS[2])).await;
    let report = restored.restored(repo, Some(first)).await;
    assert_eq!(report.erased_commits, 1);
    assert_erased(&restored).await;
}

/// The record of a request goes with the branch it was made on. A backup
/// that saw it purged remembers, so the other branches keep their indexes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_purge_a_backup_saw_is_remembered_once_its_branch_is_gone() {
    tokio::join!(
        branch_gone_after_a_purge(true),
        branch_gone_after_a_purge(false)
    );
}

/// `seen` says whether a backup ran between the purge and the drop.
async fn branch_gone_after_a_purge(seen: bool) {
    let source = with_emails().await;
    let Repo { dir, repo } = &repository().await;
    source.branch("dev").await;
    source.backed_up(repo).await;
    source.erase_on("bk:dev", "alice", SECRET).await;
    source.purge_on("bk:dev").await;
    if seen {
        let purged = source.backed_up(repo).await;
        assert_eq!(purged.uncovered, []);
    }
    source.drop_branch("dev").await;
    for i in 0..2 {
        let subject = format!("late{i}");
        source
            .insert_email(LEDGER, &subject, "l@kept.example")
            .await;
        source.reindex(LEDGER).await;
        let report = source.backed_up(repo).await;
        assert!(report.published.is_some());
        if seen {
            assert_eq!(report.uncovered, []);
        } else {
            assert_eq!(report.uncovered.len(), 1, "{:?}", report.uncovered);
            let why = &report.uncovered[0].why;
            assert!(
                why.contains("the branch it was requested on is gone"),
                "{why}"
            );
        }
    }
    assert_eq!(files_holding(dir.path()), Vec::<PathBuf>::new());
    let restored = Deployment::start().await;
    let report = restored.restored(repo, None).await;
    let reindex: &[&str] = if seen { &[] } else { &[LEDGER] };
    assert_eq!(report.reindex, reindex);
    assert_eq!(restored.emails("alice").await, Vec::<Value>::new());
}
