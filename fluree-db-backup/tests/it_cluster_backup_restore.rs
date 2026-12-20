//! A backup of a running Raft cluster under write load, restored into a new
//! cluster through the admin routes, which then takes a follower and writes.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use fluree_db_backup::open::{file_store, Access};
use fluree_db_backup::{
    run_backup, run_restore, AdminClient, BackupOptions, Policy, Repository, RestoreOptions,
};
use fluree_db_consensus::raft::admin::{
    AddLearnerRequest, ChangeMembershipRequest, ClusterStatus, InitializeRequest, NodeAddrs,
};
use fluree_db_consensus::NodeId;
use fluree_db_server::raft::{RaftBootstrapConfig, RaftIntegration};
use fluree_db_server::{AppState, FlureeServerBuilder, ServerConfig};
use serde_json::json;
use tempfile::TempDir;
use tokio::net::TcpListener;
use tokio::task::JoinHandle;

const LEDGER: &str = "bk";
const TIMEOUT: Duration = Duration::from_secs(30);

struct Node {
    id: NodeId,
    public_url: String,
    admin_url: String,
    state: Arc<AppState>,
    tasks: [JoinHandle<()>; 2],
    _raft_dir: TempDir,
}

impl Drop for Node {
    fn drop(&mut self) {
        for task in &self.tasks {
            task.abort();
        }
    }
}

impl Node {
    async fn start(id: NodeId, data: &std::path::Path) -> Self {
        let public = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let admin = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let public_addr = public.local_addr().unwrap();
        let admin_addr = admin.local_addr().unwrap();
        let raft_dir = TempDir::new().unwrap();
        let integration = Arc::new(
            RaftIntegration::bootstrap(RaftBootstrapConfig::new(id, raft_dir.path().to_path_buf()))
                .await
                .unwrap(),
        );
        let config = ServerConfig {
            storage_path: Some(data.to_path_buf()),
            ..ServerConfig::default()
        };
        let server = FlureeServerBuilder::for_config(config)
            .listen_addr(public_addr)
            .cors_enabled(false)
            .with_raft(Arc::clone(&integration), admin_addr)
            .build()
            .await
            .unwrap();
        let state = Arc::clone(server.state());
        let public_router = server.router();
        let admin_router = integration.private_router();
        drop(server);
        let tasks = [
            tokio::spawn(async move {
                let _ = axum::serve(public, public_router).await;
            }),
            tokio::spawn(async move {
                let _ = axum::serve(admin, admin_router).await;
            }),
        ];
        Self {
            id,
            public_url: format!("http://{public_addr}"),
            admin_url: format!("http://{admin_addr}"),
            state,
            tasks,
            _raft_dir: raft_dir,
        }
    }

    fn addrs(&self) -> NodeAddrs {
        NodeAddrs {
            raft_addr: format!("{}/raft", self.admin_url),
            client_addr: self.public_url.clone(),
        }
    }

    fn cluster_base(&self) -> String {
        format!("{}/cluster", self.admin_url)
    }

    async fn has_index(&self) -> bool {
        self.state
            .fluree
            .nameservice()
            .lookup(&format!("{LEDGER}:main"))
            .await
            .unwrap()
            .is_some_and(|record| record.index_head_id.is_some())
    }
}

fn client() -> reqwest::Client {
    reqwest::Client::builder()
        .timeout(Duration::from_secs(20))
        .build()
        .unwrap()
}

async fn expect_ok(response: reqwest::Response, what: &str) -> reqwest::Response {
    let status = response.status();
    if status.is_success() {
        return response;
    }
    panic!(
        "{what}: {status}: {}",
        response.text().await.unwrap_or_default()
    );
}

/// Make `seed` the leader of a one-voter cluster.
async fn initialize(http: &reqwest::Client, seed: &Node) {
    let body = InitializeRequest {
        members: BTreeMap::from([(seed.id, seed.addrs())]),
    };
    let response = http
        .post(format!("{}/initialize", seed.cluster_base()))
        .json(&body)
        .send()
        .await
        .unwrap();
    expect_ok(response, "initialize").await;
    wait_until("a leader", || async {
        status(http, seed).await.current_leader == Some(seed.id)
    })
    .await;
}

async fn add_learner(http: &reqwest::Client, leader: &Node, learner: &Node) {
    let body = AddLearnerRequest {
        node_id: learner.id,
        addrs: learner.addrs(),
        blocking: true,
    };
    let response = http
        .post(format!("{}/add-learner", leader.cluster_base()))
        .json(&body)
        .send()
        .await
        .unwrap();
    expect_ok(response, "add-learner").await;
}

async fn status(http: &reqwest::Client, node: &Node) -> ClusterStatus {
    http.get(format!("{}/status", node.cluster_base()))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap()
}

async fn wait_until<F, Fut>(what: &str, mut check: F)
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = bool>,
{
    let deadline = Instant::now() + TIMEOUT;
    while !check().await {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

async fn create_ledger(http: &reqwest::Client, node: &Node) {
    let response = http
        .post(format!("{}/v1/fluree/create", node.public_url))
        .json(&json!({ "ledger": LEDGER }))
        .send()
        .await
        .unwrap();
    expect_ok(response, "create").await;
}

async fn insert(http: &reqwest::Client, public_url: &str, name: &str) -> bool {
    http.post(format!("{public_url}/v1/fluree/insert"))
        .header("fluree-ledger", LEDGER)
        .json(&json!({
            "@context": { "ex": "http://example.org/" },
            "@id": format!("ex:{name}"),
            "ex:name": name,
        }))
        .send()
        .await
        .is_ok_and(|r| r.status().is_success())
}

async fn names(http: &reqwest::Client, node: &Node) -> BTreeSet<String> {
    let response = http
        .post(format!("{}/v1/fluree/query", node.public_url))
        .json(&json!({
            "@context": { "ex": "http://example.org/" },
            "from": LEDGER,
            "select": ["?name"],
            "where": { "@id": "?s", "ex:name": "?name" }
        }))
        .send()
        .await
        .unwrap();
    let rows: serde_json::Value = expect_ok(response, "query").await.json().await.unwrap();
    rows.as_array()
        .unwrap()
        .iter()
        .map(|row| {
            let value = row.get(0).unwrap_or(row);
            value.as_str().unwrap().to_string()
        })
        .collect()
}

fn name(i: usize) -> String {
    format!("n{i:05}")
}

/// The first `count` names the writer wrote.
fn first(count: usize) -> BTreeSet<String> {
    (0..count).map(name).collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cluster_backed_up_under_writes_restores_to_a_point_in_time_and_keeps_going() {
    let http = client();

    // The source cluster: a leader and a learner over one shared store.
    let source_data = TempDir::new().unwrap();
    let leader = Node::start(1, source_data.path()).await;
    let learner = Node::start(2, source_data.path()).await;
    initialize(&http, &leader).await;
    add_learner(&http, &leader, &learner).await;

    create_ledger(&http, &leader).await;
    for i in 0..20 {
        assert!(
            insert(&http, &leader.public_url, &name(i)).await,
            "insert {i}"
        );
    }
    wait_until("the first index", || leader.has_index()).await;

    // One writer keeps inserting, in order, while the backup runs.
    let acked = Arc::new(AtomicUsize::new(20));
    let stop = Arc::new(AtomicBool::new(false));
    let writer = {
        let (http, url, acked, stop) = (
            http.clone(),
            leader.public_url.clone(),
            Arc::clone(&acked),
            Arc::clone(&stop),
        );
        tokio::spawn(async move {
            while !stop.load(Ordering::SeqCst) {
                let i = acked.load(Ordering::SeqCst);
                if insert(&http, &url, &name(i)).await {
                    acked.fetch_add(1, Ordering::SeqCst);
                }
            }
        })
    };
    wait_until("writes under way", || async {
        acked.load(Ordering::SeqCst) >= 25
    })
    .await;

    let repo_dir = TempDir::new().unwrap();
    let repo = Repository::init(
        file_store(repo_dir.path().to_str().unwrap(), Access::Write),
        Policy { keep_days: None },
    )
    .await
    .unwrap();
    // The learner is listed first: it answers that it does not lead.
    let source = AdminClient::new(vec![learner.cluster_base(), leader.cluster_base()], None);
    let acked_before_backup = acked.load(Ordering::SeqCst);
    let report = run_backup(
        file_store(source_data.path().to_str().unwrap(), Access::ReadLive),
        &repo,
        &source,
        &BackupOptions::default(),
    )
    .await
    .unwrap();
    stop.store(true, Ordering::SeqCst);
    writer.await.unwrap();
    let published = report.published.expect("a checkpoint is published");
    assert_eq!(report.branches, 1);
    assert!(report.copied.objects_written > 0);

    // The new cluster: one node over an empty store.
    let target_data = TempDir::new().unwrap();
    let restored = Node::start(1, target_data.path()).await;
    initialize(&http, &restored).await;
    let target = AdminClient::new(vec![restored.cluster_base()], None);
    let outcome = run_restore(
        &repo,
        file_store(target_data.path().to_str().unwrap(), Access::Write),
        &target,
        &RestoreOptions::default(),
    )
    .await
    .unwrap();
    assert_eq!(outcome.checkpoint, published.id);
    assert!(outcome.log_index > 0);
    assert!(report.uncovered.is_empty(), "{:?}", report.uncovered);
    assert!(outcome.reindex.is_empty(), "{:?}", outcome.reindex);
    assert!(
        restored.has_index().await,
        "the index is restored with the ledger"
    );

    // The restored ledger holds every write acknowledged before the backup
    // began, and is the writer's history up to one point: nothing later.
    let found = names(&http, &restored).await;
    let count = found.len();
    assert!(
        count >= acked_before_backup,
        "{count} names restored; {acked_before_backup} were acknowledged before the backup"
    );
    assert_eq!(found, first(count), "the restore is a prefix of the writes");

    // The restored cluster takes a follower and accepts writes through it.
    let follower = Node::start(2, target_data.path()).await;
    add_learner(&http, &restored, &follower).await;
    let response = http
        .post(format!("{}/change-membership", restored.cluster_base()))
        .json(&ChangeMembershipRequest {
            members: BTreeSet::from([restored.id, follower.id]),
            retain: false,
        })
        .send()
        .await
        .unwrap();
    expect_ok(response, "change-membership").await;
    wait_until("the follower to see the restored ledger", || async {
        names(&http, &follower).await == found
    })
    .await;
    assert!(insert(&http, &follower.public_url, "after-restore").await);
    let mut expected = found.clone();
    expected.insert("after-restore".to_string());
    wait_until("the write to reach the leader", || async {
        names(&http, &restored).await == expected
    })
    .await;
}
