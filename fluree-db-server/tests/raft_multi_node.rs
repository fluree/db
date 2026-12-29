//! Multi-node Raft integration tests.
//!
//! Spins up a real 5-node cluster over the HTTP layer (one ephemeral
//! public listener + one ephemeral raft private listener per node),
//! bootstraps the membership through `/cluster/initialize` +
//! `/cluster/add-learner` + `/cluster/change-membership`, and then
//! exercises the write/query/failover paths end-to-end.
//!
//! Each test pays the cluster-spawn cost in full (~1–3s on a quiet
//! machine) so the scenarios stay independent — a failure in one test
//! never contaminates another's cluster state.

#![cfg(feature = "raft")]

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::{Duration, Instant};

use fluree_db_consensus::raft::admin::{
    AddLearnerRequest, ChangeMembershipRequest, ClusterStatus, InitializeRequest, NodeAddrs,
};
use fluree_db_consensus::raft::liveness_monitor::LivenessConfig;
use fluree_db_consensus::NodeId;
use fluree_db_server::raft::{RaftBootstrapConfig, RaftIntegration};
use fluree_db_server::{AppState, FlureeServerBuilder, ServerConfig};
use reqwest::StatusCode;
use serde_json::json;
use tempfile::TempDir;
use tokio::net::TcpListener;
use tokio::task::JoinHandle;

const CLUSTER_SIZE: u64 = 5;

/// Best-effort tracing init for debug runs. Honors `RUST_LOG`; safe
/// to call from every test (a second call is a no-op).
fn init_test_tracing() {
    use std::sync::Once;
    static INIT: Once = Once::new();
    INIT.call_once(|| {
        let _ = tracing_subscriber::fmt()
            .with_env_filter(
                tracing_subscriber::EnvFilter::try_from_default_env()
                    .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("warn")),
            )
            .with_test_writer()
            .try_init();
    });
}

/// Cap on how long any wait_for_* poll can run. Generous so slow CI
/// machines don't flake; tests that need a tighter bound override it
/// at the call site.
const DEFAULT_TIMEOUT: Duration = Duration::from_secs(20);

/// A live raft node in the test cluster.
struct TestNode {
    node_id: NodeId,
    public_url: String,
    raft_url: String,
    /// Shared with the routers; held here so the leader watcher and
    /// other background tasks keep running for the lifetime of the
    /// node (the public router's State extractor also holds it, so
    /// dropping a node by aborting just its listeners is enough).
    _state: Arc<AppState>,
    /// JoinHandles for the two listener tasks. Aborting both takes
    /// the node off the network entirely (other nodes' heartbeats and
    /// client requests both fail).
    public_task: JoinHandle<()>,
    raft_task: JoinHandle<()>,
    /// Per-node raft log directory. Kept on the node so it's cleaned
    /// up when the node is dropped, not before. (The data storage
    /// tree is shared across nodes — owned by `TestCluster`.)
    _raft_tmp: TempDir,
}

impl TestNode {
    /// True when the node's listener tasks are still running.
    /// `shutdown` flips this by aborting both tasks.
    fn is_alive(&self) -> bool {
        !self.public_task.is_finished() && !self.raft_task.is_finished()
    }

    /// Take the node off the cluster. Stops the raft loop (so it
    /// stops sending heartbeats to peers) and aborts both listener
    /// tasks (so peers and clients can't reach it). The combination
    /// is what triggers a fresh election on the surviving quorum.
    async fn shutdown(&mut self) {
        if let Some(raft) = self._state.raft.as_ref() {
            // shutdown() returns Err if the raft loop already exited;
            // either way the post-condition (raft no longer running)
            // holds, so ignore.
            let _ = raft.raft.shutdown().await;
        }
        self.public_task.abort();
        self.raft_task.abort();
    }
}

struct TestCluster {
    nodes: Vec<TestNode>,
    client: reqwest::Client,
    /// All nodes share a single data storage tree (commit blobs,
    /// index roots, etc.). Raft replicates nameservice state across
    /// nodes; commit bodies live in this shared directory so
    /// followers can read what the leader wrote. Held on the cluster
    /// so it lives at least as long as the nodes.
    _shared_data_tmp: TempDir,
}

impl TestCluster {
    /// Spawn `count` raft nodes on ephemeral ports with the default
    /// liveness monitor tuning. The cluster is not yet bootstrapped
    /// — call [`Self::bootstrap`] next.
    async fn spawn(count: u64) -> Self {
        Self::spawn_with_liveness(count, LivenessConfig::default()).await
    }

    /// Spawn `count` raft nodes wired up with the supplied
    /// [`LivenessConfig`]. Tests that exercise the
    /// monitor-driven demotion path pass sub-second thresholds so
    /// the demote / promote windows close inside the test budget.
    async fn spawn_with_liveness(count: u64, liveness_config: LivenessConfig) -> Self {
        Self::spawn_with_config(count, liveness_config, ServerConfig::default()).await
    }

    async fn spawn_with_config(
        count: u64,
        liveness_config: LivenessConfig,
        config: ServerConfig,
    ) -> Self {
        assert!(count >= 1, "cluster must have at least one node");

        // Single shared data directory across all nodes — the
        // commit worker (leader-only) writes blobs here; every node
        // (leader + followers) reads them back. The raft log itself
        // stays per-node so each node has its own persisted state.
        let shared_data_tmp = TempDir::new().expect("shared data tempdir");

        // Bind one public + one raft listener per node up front and
        // hold them across the build → serve handoff. Reserving the
        // port and dropping the listener (the "discover port" trick)
        // races against concurrent tests under `cargo test`'s default
        // parallelism — a sibling test snatches the port in the
        // drop-then-rebind window and the cluster fails to start.
        let mut listeners = Vec::with_capacity(count as usize);
        for _ in 0..count {
            let public = TcpListener::bind("127.0.0.1:0")
                .await
                .expect("bind public listener");
            let raft = TcpListener::bind("127.0.0.1:0")
                .await
                .expect("bind raft listener");
            listeners.push((public, raft));
        }

        let mut nodes = Vec::with_capacity(count as usize);
        for (i, (public_listener, raft_listener)) in listeners.into_iter().enumerate() {
            let node_id = (i as u64) + 1;
            nodes.push(
                spawn_node(
                    node_id,
                    public_listener,
                    raft_listener,
                    shared_data_tmp.path(),
                    liveness_config.clone(),
                    config.clone(),
                )
                .await,
            );
        }

        let client = reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(5))
            .timeout(Duration::from_secs(10))
            .build()
            .expect("build reqwest client");

        Self {
            nodes,
            client,
            _shared_data_tmp: shared_data_tmp,
        }
    }

    /// Bootstrap the cluster: initialize node 1 alone, add the rest
    /// as learners, then promote to voters. Waits for a stable
    /// leader before returning.
    async fn bootstrap(&self) {
        let leader = &self.nodes[0];

        // 1. Single-node initialize on node 1.
        let init_body = InitializeRequest {
            members: BTreeMap::from([(leader.node_id, leader.node_addrs())]),
        };
        let resp = self
            .client
            .post(format!("{}/cluster/initialize", leader.raft_url))
            .json(&init_body)
            .send()
            .await
            .expect("initialize request");
        assert!(
            resp.status().is_success(),
            "initialize failed: {}",
            resp.text().await.unwrap_or_default()
        );

        // Node 1 should win the immediate single-node election.
        let initial_leader = self.wait_for_leader(DEFAULT_TIMEOUT).await;
        assert_eq!(
            initial_leader, leader.node_id,
            "single-node bootstrap should elect node 1"
        );

        // 2. Add every other node as a learner. The leader replicates
        //    the existing log to each before returning.
        for node in self.nodes.iter().skip(1) {
            let body = AddLearnerRequest {
                node_id: node.node_id,
                addrs: node.node_addrs(),
                blocking: true,
            };
            let resp = self
                .client
                .post(format!("{}/cluster/add-learner", leader.raft_url))
                .json(&body)
                .send()
                .await
                .expect("add-learner request");
            assert!(
                resp.status().is_success(),
                "add-learner({}) failed: {}",
                node.node_id,
                resp.text().await.unwrap_or_default()
            );
        }

        // 3. Promote every learner to a voter.
        let voters: BTreeSet<NodeId> = self.nodes.iter().map(|n| n.node_id).collect();
        let body = ChangeMembershipRequest {
            members: voters.clone(),
            retain: false,
        };
        let resp = self
            .client
            .post(format!("{}/cluster/change-membership", leader.raft_url))
            .json(&body)
            .send()
            .await
            .expect("change-membership request");
        assert!(
            resp.status().is_success(),
            "change-membership failed: {}",
            resp.text().await.unwrap_or_default()
        );

        // Wait for every live node to agree on the same leader and
        // see the full voter set — guards against tests that look at
        // a node before it has caught up to membership.
        self.wait_for_cluster_consensus(&voters, DEFAULT_TIMEOUT)
            .await;
    }

    /// Poll `/cluster/status` on the first live node and return its
    /// current_leader, if any.
    async fn current_leader(&self) -> Option<NodeId> {
        for node in self.nodes.iter().filter(|n| n.is_alive()) {
            if let Ok(status) = self.cluster_status(node).await {
                if status.current_leader.is_some() {
                    return status.current_leader;
                }
            }
        }
        None
    }

    /// Poll `current_leader` until non-None or `timeout` elapses.
    async fn wait_for_leader(&self, timeout: Duration) -> NodeId {
        let deadline = Instant::now() + timeout;
        let mut last = None;
        while Instant::now() < deadline {
            if let Some(id) = self.current_leader().await {
                return id;
            }
            last = Some("none yet");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        panic!("timed out waiting for a leader (last: {last:?})");
    }

    /// Poll until every live node reports the same leader id and the
    /// expected voter set, or the timeout elapses.
    async fn wait_for_cluster_consensus(
        &self,
        expected_voters: &BTreeSet<NodeId>,
        timeout: Duration,
    ) {
        let deadline = Instant::now() + timeout;
        loop {
            let mut leaders = BTreeSet::new();
            let mut all_have_voters = true;
            for node in self.nodes.iter().filter(|n| n.is_alive()) {
                match self.cluster_status(node).await {
                    Ok(status) => {
                        if let Some(id) = status.current_leader {
                            leaders.insert(id);
                        } else {
                            all_have_voters = false;
                        }
                        if &status.voters != expected_voters {
                            all_have_voters = false;
                        }
                    }
                    Err(_) => {
                        all_have_voters = false;
                    }
                }
            }
            if all_have_voters && leaders.len() == 1 {
                return;
            }
            assert!(
                Instant::now() < deadline,
                "timed out waiting for consensus (leaders={leaders:?}, expected_voters={expected_voters:?})"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    /// Wait until every live node converges on the same leader and
    /// that leader is not `excluded_leader`. Returns the new leader's
    /// id. Use after killing the previous leader so a write through
    /// any surviving follower won't race the follower's local raft
    /// observing the new term — without this, the forward middleware
    /// returns `503 NoLeader` on a node that hasn't yet seen the
    /// election outcome even though a peer already has.
    async fn wait_for_leader_change(&self, excluded_leader: NodeId, timeout: Duration) -> NodeId {
        let deadline = Instant::now() + timeout;
        loop {
            let mut leaders = BTreeSet::new();
            let mut all_aligned = true;
            for node in self.nodes.iter().filter(|n| n.is_alive()) {
                match self.cluster_status(node).await {
                    Ok(status) => match status.current_leader {
                        Some(id) => {
                            leaders.insert(id);
                        }
                        None => all_aligned = false,
                    },
                    Err(_) => all_aligned = false,
                }
            }
            if all_aligned && leaders.len() == 1 {
                let id = *leaders.iter().next().expect("len checked above");
                if id != excluded_leader {
                    return id;
                }
            }
            assert!(
                Instant::now() < deadline,
                "timed out waiting for new leader (≠ {excluded_leader}) to converge across surviving nodes; \
                 leaders={leaders:?}"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    async fn cluster_status(&self, node: &TestNode) -> reqwest::Result<ClusterStatus> {
        self.client
            .get(format!("{}/cluster/status", node.raft_url))
            .send()
            .await?
            .error_for_status()?
            .json::<ClusterStatus>()
            .await
    }

    /// Find a node id that is not the current leader (any follower).
    /// Panics if the cluster has no leader or only one live node.
    async fn pick_follower(&self) -> NodeId {
        let leader = self.current_leader().await.expect("leader present");
        self.nodes
            .iter()
            .find(|n| n.is_alive() && n.node_id != leader)
            .map(|n| n.node_id)
            .expect("at least one follower")
    }

    /// Public URL for a specific node id.
    fn public_url(&self, node_id: NodeId) -> &str {
        &self
            .nodes
            .iter()
            .find(|n| n.node_id == node_id)
            .expect("node exists")
            .public_url
    }

    /// Shutdown a node by id — stops its raft loop and aborts its
    /// listeners so peers see it as gone.
    async fn shutdown_node(&mut self, node_id: NodeId) {
        let node = self
            .nodes
            .iter_mut()
            .find(|n| n.node_id == node_id)
            .expect("node exists");
        node.shutdown().await;
    }

    /// Create a ledger by posting to the chosen node. Follower-forward
    /// middleware on write routes relays to the leader transparently,
    /// so any live node works.
    async fn create_ledger(&self, via_node: NodeId, ledger: &str) {
        let url = format!("{}/v1/fluree/create", self.public_url(via_node));
        let resp = self
            .client
            .post(&url)
            .header("content-type", "application/json")
            .body(json!({ "ledger": ledger }).to_string())
            .send()
            .await
            .expect("create request");
        let status = resp.status();
        assert!(
            status == StatusCode::CREATED || status.is_success(),
            "create({ledger}) via node {via_node} returned {status}: {}",
            resp.text().await.unwrap_or_default()
        );
    }

    /// Insert a single `{subject, "ex:name", literal}` triple via
    /// the chosen node.
    async fn insert_subject(&self, via_node: NodeId, ledger: &str, subject: &str, name: &str) {
        let url = format!("{}/v1/fluree/insert", self.public_url(via_node));
        let body = json!({
            "@context": { "ex": "http://example.org/" },
            "@id": format!("ex:{subject}"),
            "ex:name": name,
        });
        let resp = self
            .client
            .post(&url)
            .header("content-type", "application/json")
            .header("fluree-ledger", ledger)
            .body(body.to_string())
            .send()
            .await
            .expect("insert request");
        assert!(
            resp.status().is_success(),
            "insert({subject}) via node {via_node} returned {}: {}",
            resp.status(),
            resp.text().await.unwrap_or_default()
        );
    }

    /// SPARQL-style JSON query against the chosen node. Returns the
    /// raw `?name` bindings as a sorted Vec for stable equality.
    async fn query_names(&self, via_node: NodeId, ledger: &str) -> Vec<String> {
        let url = format!("{}/v1/fluree/query", self.public_url(via_node));
        let body = json!({
            "@context": { "ex": "http://example.org/" },
            "from": ledger,
            "select": ["?name"],
            "where": { "@id": "?s", "ex:name": "?name" }
        });
        let resp = self
            .client
            .post(&url)
            .header("content-type", "application/json")
            .body(body.to_string())
            .send()
            .await
            .expect("query request");
        assert!(
            resp.status().is_success(),
            "query via node {via_node} returned {}: {}",
            resp.status(),
            resp.text().await.unwrap_or_default()
        );
        let json: serde_json::Value = resp.json().await.expect("query json");
        let mut names: Vec<String> = json
            .as_array()
            .map(|rows| {
                rows.iter()
                    .filter_map(|row| {
                        row.get("name")
                            .or_else(|| row.get(0))
                            .and_then(|v| v.as_str().map(str::to_string))
                    })
                    .collect()
            })
            .unwrap_or_default();
        names.sort();
        names
    }

    /// Poll `query_names` on `via_node` until it returns `expected`
    /// (sorted) or `timeout` elapses. Used to mask the bounded delay
    /// between a leader commit and a follower's apply.
    async fn wait_for_names(
        &self,
        via_node: NodeId,
        ledger: &str,
        expected: &[&str],
        timeout: Duration,
    ) {
        let want: Vec<String> = {
            let mut v: Vec<String> = expected.iter().map(|s| (*s).to_string()).collect();
            v.sort();
            v
        };
        let deadline = Instant::now() + timeout;
        let mut last = Vec::new();
        while Instant::now() < deadline {
            last = self.query_names(via_node, ledger).await;
            if last == want {
                return;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        panic!("timed out waiting for node {via_node} to see {want:?} on {ledger}; last={last:?}");
    }
}

impl TestNode {
    fn node_addrs(&self) -> NodeAddrs {
        NodeAddrs {
            raft_addr: format!("{}/raft", self.raft_url),
            client_addr: self.public_url.clone(),
        }
    }
}

/// Build a single raft-enabled `FlureeServer`, extract its routers,
/// and spawn both listeners. Caller provides the pre-bound listeners
/// so the public/raft addresses can be discovered ahead of building
/// the server (the server needs to know its self-addrs) without ever
/// dropping the listener (which would race with concurrent tests
/// for the same kernel-assigned port).
async fn spawn_node(
    node_id: NodeId,
    public_listener: TcpListener,
    raft_listener: TcpListener,
    shared_data_path: &std::path::Path,
    liveness_config: LivenessConfig,
    mut config: ServerConfig,
) -> TestNode {
    let public_addr = public_listener.local_addr().expect("public local_addr");
    let raft_addr = raft_listener.local_addr().expect("raft local_addr");

    let raft_tmp = TempDir::new().expect("raft tempdir");

    let integration = Arc::new(
        RaftIntegration::bootstrap(RaftBootstrapConfig::new(
            node_id,
            raft_tmp.path().to_path_buf(),
        ))
        .await
        .expect("raft bootstrap"),
    );

    // Build the server with its self-address baked in. All nodes
    // point at the same data directory so a follower can read commit
    // blobs the leader wrote. Indexing stays on so the indexer keeps
    // the index roots in shared storage current — the alternative
    // (indexing off) leaves the follower's query path hunting for
    // index roots that nobody has built.
    config.storage_path = Some(shared_data_path.to_path_buf());
    let server = FlureeServerBuilder::for_config(config)
        .listen_addr(public_addr)
        .cors_enabled(false)
        .with_raft(Arc::clone(&integration), raft_addr)
        .with_liveness_config(liveness_config)
        .build()
        .await
        .expect("server build");

    let state = Arc::clone(server.state());
    let public_router = server.router();
    let raft_router = integration.private_router();
    // Drop `server` here: that detaches `raft_leader_watcher` (still
    // running on the runtime) and drops the unused `raft_listener`
    // field. We serve both routers ourselves below so the
    // `shutdown_node` path can abort just the raft side without
    // losing the public side (or vice versa).
    drop(server);

    let public_task = tokio::spawn(async move {
        let _ = axum::serve(public_listener, public_router).await;
    });
    let raft_task = integration.serve_private(raft_listener, raft_router);

    let public_url = format!("http://{public_addr}");
    let raft_url = format!("http://{raft_addr}");

    TestNode {
        node_id,
        public_url,
        raft_url,
        _state: state,
        public_task,
        raft_task,
        _raft_tmp: raft_tmp,
    }
}

// ============================================================================
// Tests
// ============================================================================

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn delegated_policy_survives_follower_forwarding_and_the_raft_command_queue() {
    use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
    use ed25519_dalek::{Signer, SigningKey};

    let key = SigningKey::from_bytes(&[210; 32]);
    let issuer = fluree_db_credential::did_from_pubkey(&key.verifying_key().to_bytes());
    let audience = "raft-policy-test";
    let cluster = TestCluster::spawn_with_config(
        3,
        LivenessConfig::default(),
        ServerConfig {
            data_auth_mode: fluree_db_server::config::DataAuthMode::Optional,
            data_auth_trusted_issuers: vec![issuer.clone()],
            data_auth_policy_authorities: vec![issuer.clone()],
            data_auth_audience: Some(audience.into()),
            ..Default::default()
        },
    )
    .await;
    cluster.bootstrap().await;
    let follower = cluster.pick_follower().await;
    let leader = cluster.current_leader().await.unwrap();
    let ledger = "raft:delegation";
    cluster.create_ledger(follower, ledger).await;
    cluster
        .insert_subject(follower, ledger, "alice", "Alice")
        .await;
    let header = URL_SAFE_NO_PAD.encode(json!({
        "alg": "EdDSA", "jwk": {"kty": "OKP", "crv": "Ed25519", "x": URL_SAFE_NO_PAD.encode(key.verifying_key().to_bytes())}
    }).to_string());
    let exp = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs()
        + 300;
    for allow in [false, true] {
        let payload = URL_SAFE_NO_PAD.encode(json!({
            "iss": issuer, "aud": audience, "exp": exp,
            "sub": "http://example.org/application-user",
            "fluree.ledger.read.ledgers": [ledger], "fluree.ledger.write.ledgers": [ledger],
            "fluree.policy": {"policy": [
                {"f:action": "f:view", "f:allow": true},
                {"f:action": "f:modify", "f:allow": allow, "f:exMessage": "Delegated Raft write denied."}
            ], "default-allow": false}
        }).to_string());
        let signing_input = format!("{header}.{payload}");
        let token = format!(
            "{signing_input}.{}",
            URL_SAFE_NO_PAD.encode(key.sign(signing_input.as_bytes()).to_bytes())
        );
        let idempotency_key = if allow {
            "delegated-raft-allow"
        } else {
            "delegated-raft-deny"
        };
        let response = cluster.client.post(format!("{}/v1/fluree/insert/{ledger}", cluster.public_url(follower)))
            .bearer_auth(&token).header("idempotency-key", idempotency_key)
            .header("fluree-policy", r#"[{"f:allow":true}]"#)
            .json(&json!({
                "@context": {"ex": "http://example.org/"},
                "@id": "ex:bob", "@type": "ex:Person", "ex:name": "Bob",
                "opts": {"identity": "http://example.org/manager", "policy": [{"f:allow": true}], "default-allow": true}
            })).send().await.unwrap();
        // Conflicting caller selections fail at binding, before entering Raft.
        assert_eq!(response.status(), StatusCode::FORBIDDEN);
        let body: serde_json::Value = response.json().await.unwrap();
        assert!(
            body.to_string()
                .contains("Credential does not permit policy selection"),
            "{body}"
        );
        // A request without conflicts must still carry the token's full policy
        // through follower forwarding and the replicated transaction queue.
        let response = cluster
            .client
            .post(format!(
                "{}/v1/fluree/insert/{ledger}",
                cluster.public_url(follower)
            ))
            .bearer_auth(&token)
            .header("idempotency-key", idempotency_key)
            .json(&json!({
                "@context": {"ex": "http://example.org/"},
                "@id": "ex:bob", "@type": "ex:Person", "ex:name": "Bob"
            }))
            .send()
            .await
            .unwrap();
        let status = response.status();
        let body: serde_json::Value = response.json().await.unwrap();
        if allow {
            assert_eq!(status, StatusCode::OK, "{body}");
        } else {
            assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
            assert_eq!(body["status"], 403, "{body}");
            assert_eq!(body["@type"], "err:policy/AccessDenied", "{body}");
            assert!(
                body.to_string().contains("Delegated Raft write denied"),
                "{body}"
            );
        }
        // This route submits a serialized TransactionRequest to the replicated
        // command queue. Observe its terminal result through a different node.
        let response = cluster
            .client
            .get(format!(
                "{}/v1/fluree/submissions/{idempotency_key}/{ledger}",
                cluster.public_url(leader)
            ))
            .bearer_auth(&token)
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let body: serde_json::Value = response.json().await.unwrap();
        assert_eq!(
            body["state"],
            if allow { "committed" } else { "failed" },
            "{body}"
        );
        for node in &cluster.nodes {
            cluster
                .wait_for_names(
                    node.node_id,
                    ledger,
                    if allow { &["Alice", "Bob"] } else { &["Alice"] },
                    DEFAULT_TIMEOUT,
                )
                .await;
        }
    }

    #[cfg(feature = "graphql")]
    for node in [leader, follower] {
        // The runtime Raft check must protect both ingress nodes, including
        // anonymous callers on an intentionally optional-auth server.
        let url = format!("{}/v1/fluree/graphql/{ledger}", cluster.public_url(node));
        let response = cluster
            .client
            .post(&url)
            .json(&json!({"query": "mutation { createPerson(input: {name: \"Eve\"}) { id } }"}))
            .send()
            .await
            .unwrap();
        let status = response.status();
        let body: serde_json::Value = response.json().await.unwrap();
        assert_eq!(status, StatusCode::NOT_IMPLEMENTED, "{body}");
        assert!(
            body.to_string()
                .contains("GraphQL mutations are not supported in Raft mode"),
            "{body}"
        );
        let response = cluster
            .client
            .post(&url)
            .json(&json!({"query": "{ __typename }"}))
            .send()
            .await
            .unwrap();
        let status = response.status();
        let body: serde_json::Value = response.json().await.unwrap();
        assert_eq!(status, StatusCode::OK, "{body}");
        assert!(body.get("errors").is_none(), "{body}");
        cluster
            .wait_for_names(node, ledger, &["Alice", "Bob"], DEFAULT_TIMEOUT)
            .await;
    }
}

/// Diagnostic: single-node cluster, post directly to the leader.
/// Confirms the test harness produces a working HTTP path before the
/// multi-node forwarding tests run.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn single_node_round_trip_via_http() {
    let cluster = TestCluster::spawn(1).await;
    cluster.bootstrap().await;

    let leader = cluster.current_leader().await.expect("leader");
    let ledger = "raft:smoke";
    cluster.create_ledger(leader, ledger).await;
    cluster
        .insert_subject(leader, ledger, "smoke", "Smoke")
        .await;
    cluster
        .wait_for_names(leader, ledger, &["Smoke"], DEFAULT_TIMEOUT)
        .await;
}

/// A cluster member's builds stage under `--index-staging-dir`. Its first
/// build of a ledger is a full rebuild, which leaves
/// `{dir}/{name}/{branch}/tmp_import` behind once it has removed its session
/// directory.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cluster_members_builds_stage_under_the_index_staging_dir() {
    let staging = TempDir::new().expect("staging tempdir");
    let config = ServerConfig {
        index_staging_dir: Some(staging.path().to_path_buf()),
        ..Default::default()
    };
    let cluster = TestCluster::spawn_with_config(1, LivenessConfig::default(), config).await;
    cluster.bootstrap().await;

    let leader = cluster.current_leader().await.expect("leader");
    let ledger = "staging:main";
    cluster.create_ledger(leader, ledger).await;
    cluster.insert_subject(leader, ledger, "a", "A").await;

    let staged = staging.path().join("staging/main/tmp_import");
    let deadline = Instant::now() + DEFAULT_TIMEOUT;
    while !staged.is_dir() {
        assert!(
            Instant::now() < deadline,
            "no build staged under the index staging dir"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// Writes sent to a follower are forwarded to the leader, replicated,
/// and visible on every node.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn happy_path_follower_forwards_to_leader() {
    init_test_tracing();
    let cluster = TestCluster::spawn(CLUSTER_SIZE).await;
    cluster.bootstrap().await;

    let follower = cluster.pick_follower().await;
    let ledger = "raft:happy";

    cluster.create_ledger(follower, ledger).await;
    cluster
        .insert_subject(follower, ledger, "alice", "Alice")
        .await;
    cluster.insert_subject(follower, ledger, "bob", "Bob").await;

    // Verify all five nodes see both writes (with bounded wait for
    // followers to apply the committed log).
    for node in &cluster.nodes {
        cluster
            .wait_for_names(node.node_id, ledger, &["Alice", "Bob"], DEFAULT_TIMEOUT)
            .await;
    }
}

/// A TriG graph sync sent to a follower is forwarded, staged by the leader's
/// commit worker as an RDF sync body, and replicated: an identical resync
/// commits nothing, and a smaller payload retracts what it leaves out.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rdf_graph_sync_commits_through_the_raft_queue() {
    init_test_tracing();
    let cluster = TestCluster::spawn(3).await;
    cluster.bootstrap().await;

    let follower = cluster.pick_follower().await;
    let ledger = "raft:sync";
    let graph = "urn:example:tools";
    cluster.create_ledger(follower, ledger).await;

    let sync = |triples: &'static str| {
        let trig =
            format!("@prefix ex: <http://example.org/> .\nGRAPH <{graph}> {{ {triples} }}\n");
        let request = cluster
            .client
            .post(format!(
                "{}/v1/fluree/sync/{ledger}?graph={graph}",
                cluster.public_url(follower)
            ))
            .header("content-type", "application/trig")
            .body(trig);
        async move {
            let resp = request.send().await.expect("sync request");
            let status = resp.status();
            let body: serde_json::Value = resp.json().await.expect("sync json");
            assert!(status.is_success(), "sync returned {status}: {body}");
            body["t"].as_i64()
        }
    };
    let names_everywhere = |expected: serde_json::Value| {
        let query = json!({
            "@context": { "ex": "http://example.org/" },
            "from": format!("{ledger}#{graph}"),
            "select": "?name",
            "where": { "@id": "?s", "ex:name": "?name" },
            "orderBy": "?name"
        });
        let cluster = &cluster;
        async move {
            for node in &cluster.nodes {
                let deadline = Instant::now() + DEFAULT_TIMEOUT;
                let mut last = serde_json::Value::Null;
                while Instant::now() < deadline {
                    let resp = cluster
                        .client
                        .post(format!("{}/v1/fluree/query", node.public_url))
                        .header("content-type", "application/json")
                        .body(query.to_string())
                        .send()
                        .await
                        .expect("query request");
                    last = resp.json().await.expect("query json");
                    if last == expected {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
                assert_eq!(last, expected, "node {}", node.node_id);
            }
        }
    };

    let full = r#"ex:search ex:name "search" ; ex:param [ ex:name "q" ]"#;
    assert_eq!(sync(full).await, Some(1));
    // Same triples, different bytes: a byte-identical keyless resubmission
    // shares the first's content-addressed queue envelope, which the first's
    // apply releases, so the second's worker can find it gone (#1931).
    let resync = r#"ex:search  ex:name "search" ; ex:param [ ex:name "q" ]"#;
    assert_eq!(
        sync(resync).await,
        Some(1),
        "an identical resync must not commit"
    );
    names_everywhere(json!(["q", "search"])).await;

    assert_eq!(sync(r#"ex:search ex:name "search""#).await, Some(2));
    names_everywhere(json!(["search"])).await;

    // A block naming another graph fails identically on every attempt, so
    // the worker poisons it at once instead of retrying, and the queue moves
    // on to the next sync.
    let resp = cluster
        .client
        .post(format!(
            "{}/v1/fluree/sync/{ledger}?graph={graph}",
            cluster.public_url(follower)
        ))
        .header("content-type", "application/trig")
        .body("GRAPH <urn:example:other> { <urn:x> <urn:p> \"x\" }\n")
        .send()
        .await
        .expect("refused sync request");
    let status = resp.status();
    let body = resp.text().await.expect("refused sync body");
    assert_eq!(status.as_u16(), 422, "{body}");
    assert!(
        body.contains("BodyMalformed"),
        "refused without the retry budget: {body}"
    );
    assert_eq!(
        sync(r#"ex:search ex:name "search" ; ex:tag "t""#).await,
        Some(3)
    );
}

/// Graph Store Protocol writes sent to a follower are forwarded to the
/// leader (the forwarding layer sits on the write methods only), and the
/// graph-insert body stages through the leader's commit worker.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn graph_store_writes_forward_through_the_raft_queue() {
    init_test_tracing();
    let cluster = TestCluster::spawn(3).await;
    cluster.bootstrap().await;

    let follower = cluster.pick_follower().await;
    let ledger = "raft:gsp";
    cluster.create_ledger(follower, ledger).await;
    let uri = format!(
        "{}/v1/fluree/data/{ledger}?graph=urn:example:tools",
        cluster.public_url(follower)
    );
    let send = |method: reqwest::Method, body: &'static str| {
        let request = cluster
            .client
            .request(method, &uri)
            .header("content-type", "text/turtle")
            .body(body);
        async move {
            let resp = request.send().await.expect("graph store request");
            let status = resp.status();
            let body = resp.text().await.unwrap_or_default();
            (status, body)
        }
    };

    let (status, body) = send(
        reqwest::Method::PUT,
        "<http://example.org/search> <http://example.org/name> \"search\" .",
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    let (status, body) = send(
        reqwest::Method::POST,
        "<http://example.org/fetch> <http://example.org/name> \"fetch\" .",
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");

    for node in &cluster.nodes {
        let url = format!(
            "{}/v1/fluree/data/{ledger}?graph=urn:example:tools",
            node.public_url
        );
        let deadline = Instant::now() + DEFAULT_TIMEOUT;
        let mut last = String::new();
        while Instant::now() < deadline {
            let resp = cluster.client.get(&url).send().await.expect("GET");
            last = resp.text().await.unwrap_or_default();
            if last.contains("fetch") && last.contains("search") {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert!(
            last.contains("fetch") && last.contains("search"),
            "node {}: {last}",
            node.node_id
        );
    }

    let (status, body) = send(reqwest::Method::DELETE, "").await;
    assert_eq!(status, StatusCode::OK, "{body}");
}

/// Build, in a local in-memory instance, a main branch that ends in a
/// general merge of `dev`. Return the push a client would send for it: the
/// first-parent line plus the commit `dev` made.
async fn merged_history_push() -> fluree_db_api::PushCommitsRequest {
    use fluree_db_api::{Base64Bytes, ConflictStrategy, FlureeBuilder};
    use fluree_db_core::ContentStore;

    let local = FlureeBuilder::memory().build_memory();
    let insert = |ledger: &'static str, subject: &'static str, name: &'static str| {
        let local = &local;
        async move {
            let state = local.ledger(ledger).await.unwrap();
            let data = json!({
                "@context": { "ex": "http://example.org/" },
                "@id": format!("ex:{subject}"),
                "ex:name": name,
            });
            local.insert(state, &data).await.unwrap();
        }
    };
    local.create_ledger("mydb").await.unwrap();
    insert("mydb:main", "alice", "Alice").await;
    local
        .create_branch("mydb", "dev", None, None)
        .await
        .unwrap();
    // Dev's commit keeps its raw transaction, so it references a txn blob
    // that has to travel with the push.
    let dev = local.ledger("mydb:dev").await.unwrap();
    local
        .transact(
            dev,
            fluree_db_api::TxnType::Insert,
            &json!({
                "@context": { "ex": "http://example.org/" },
                "@id": "ex:bob",
                "ex:name": "Bob",
            }),
            fluree_db_api::TxnOpts::default().store_raw_txn(true),
            fluree_db_api::CommitOpts::default(),
            &fluree_db_api::IndexConfig {
                reindex_min_bytes: 100_000,
                reindex_max_bytes: 1_000_000_000,
            },
        )
        .await
        .unwrap();
    insert("mydb:main", "carol", "Carol").await;
    let report = local
        .merge_branch("mydb", "dev", None, ConflictStrategy::default())
        .await
        .unwrap();
    assert!(!report.fast_forward);

    let store = local.branched_content_store("mydb:main").await.unwrap();
    let head = local
        .ledger("mydb:main")
        .await
        .unwrap()
        .head_commit_id
        .clone()
        .unwrap();
    let plan = fluree_db_core::plan_commit_transfer(store.as_ref(), &head, None)
        .await
        .unwrap()
        .unwrap();

    let mut request = fluree_db_api::PushCommitsRequest::default();
    for (cids, out) in [
        (&plan.lineage, &mut request.commits),
        (&plan.merged, &mut request.merged_commits),
    ] {
        for cid in cids {
            let bytes = store.get(cid).await.unwrap();
            let commit = fluree_db_core::commit::codec::read_commit(&bytes).unwrap();
            if let Some(txn) = &commit.txn {
                let txn_bytes = store.get(txn).await.unwrap();
                request
                    .blobs
                    .insert(txn.to_string(), Base64Bytes(txn_bytes.into_vec()));
            }
            out.push(Base64Bytes(bytes.into_vec()));
        }
    }
    request
}

/// A push containing a merge, sent to a follower, is forwarded to the
/// leader and applied through the Raft queue's `PushWithMerges` envelope.
/// Every node then sees the merged data.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn push_with_merges_through_a_follower() {
    init_test_tracing();
    let cluster = TestCluster::spawn(3).await;
    cluster.bootstrap().await;

    let follower = cluster.pick_follower().await;
    let ledger = "raft:push-merges";
    cluster.create_ledger(follower, ledger).await;

    let request = merged_history_push().await;
    assert_eq!(request.merged_commits.len(), 1, "dev's commit");
    let resp = cluster
        .client
        .post(format!(
            "{}/v1/fluree/push-merges/{ledger}",
            cluster.public_url(follower)
        ))
        .header("content-type", "application/json")
        .body(serde_json::to_string(&request).unwrap())
        .send()
        .await
        .expect("push request");
    assert!(
        resp.status().is_success(),
        "push-merges via follower returned {}: {}",
        resp.status(),
        resp.text().await.unwrap_or_default()
    );

    for node in &cluster.nodes {
        cluster
            .wait_for_names(
                node.node_id,
                ledger,
                &["Alice", "Bob", "Carol"],
                DEFAULT_TIMEOUT,
            )
            .await;
    }

    // The worker also writes the merged-in commit's txn blob. Storage is
    // shared, so any node can read it.
    use fluree_db_core::ContentStore;
    let side = fluree_db_core::commit::codec::read_commit(&request.merged_commits[0].0).unwrap();
    let txn = side.txn.expect("dev's commit has a txn blob");
    let fluree = &cluster.nodes[0]._state.fluree;
    let stored = fluree
        .content_store(&fluree.storage_namespace(ledger).await.unwrap())
        .get(&txn)
        .await;
    assert!(
        stored.is_ok(),
        "txn blob {txn} of dev's commit is not stored"
    );
}

/// A no-op update on a ledger created with no commit, whose branch a
/// follower's worker runs: the follower completes the entry through the
/// leader, and the client gets the no-op's receipt at `t` 0, as outside a
/// cluster, on the first try and on a retry under the same key.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_no_op_on_a_ledger_with_no_commit_completes_through_the_leader() {
    use fluree_db_consensus::raft::ownership::owner;
    use fluree_db_consensus::raft::state_machine::RefKey;

    init_test_tracing();
    let cluster = TestCluster::spawn(3).await;
    cluster.bootstrap().await;
    let leader = cluster.current_leader().await.expect("leader");
    let mut voters = read_eligible_voters(&cluster, leader).await;
    if voters.is_empty() {
        voters = cluster.nodes.iter().map(|n| n.node_id).collect();
    }
    let name = (0..)
        .map(|i| format!("raft-noop-{i}"))
        .find(|name| owner(&RefKey::new(name, "main"), &voters).is_some_and(|o| o != leader))
        .expect("a name a follower owns");
    let ledger = format!("{name}:main");
    cluster.create_ledger(leader, &ledger).await;

    let update = json!({
        "ledger": ledger,
        "where": {"@id": "?s", "http://example.org/p": "?o"},
        "delete": {"@id": "?s", "http://example.org/p": "?o"}
    });
    for attempt in ["first", "retry"] {
        let resp = cluster
            .client
            .post(format!("{}/v1/fluree/update", cluster.public_url(leader)))
            .header("content-type", "application/json")
            .header("Idempotency-Key", "noop")
            .body(update.to_string())
            .send()
            .await
            .expect("update request");
        let status = resp.status();
        let body: serde_json::Value = resp.json().await.expect("json body");
        assert!(status.is_success(), "{attempt}: {status}: {body}");
        assert_eq!(body["t"], 0, "{attempt}: {body}");
    }

    cluster
        .insert_subject(leader, &ledger, "alice", "Alice")
        .await;
    for node in &cluster.nodes {
        cluster
            .wait_for_names(node.node_id, &ledger, &["Alice"], DEFAULT_TIMEOUT)
            .await;
    }
}

/// Writes that find novelty full, on a branch a follower's worker runs,
/// wait for the leader's indexer to drain it and then commit: every one is
/// answered with its commit. The worker's view has to take up each index
/// the leader publishes for a wait to end. (The embedded node's
/// `a_write_that_finds_novelty_full_commits_once_a_build_drains_it` holds
/// the build back past the staging retries; here the indexer is real and
/// usually faster.)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn writes_that_find_novelty_full_commit_once_the_indexer_drains_it() {
    use fluree_db_consensus::raft::ownership::owner;
    use fluree_db_consensus::raft::state_machine::RefKey;

    init_test_tracing();
    // A write below is about 34 KB of novelty: two do not fit.
    let config = ServerConfig {
        reindex_min_bytes: 1,
        reindex_max_bytes: Some(56_000),
        ..ServerConfig::default()
    };
    let cluster = TestCluster::spawn_with_config(3, LivenessConfig::default(), config).await;
    cluster.bootstrap().await;
    let leader = cluster.current_leader().await.expect("leader");
    let mut voters = read_eligible_voters(&cluster, leader).await;
    if voters.is_empty() {
        voters = cluster.nodes.iter().map(|n| n.node_id).collect();
    }
    let name = (0..)
        .map(|i| format!("raft-novelty-{i}"))
        .find(|name| owner(&RefKey::new(name, "main"), &voters).is_some_and(|o| o != leader))
        .expect("a name a follower owns");
    let ledger = format!("{name}:main");
    cluster.create_ledger(leader, &ledger).await;

    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(120))
        .build()
        .expect("client");
    let writes = (0..12).map(|round| {
        let graph: Vec<serde_json::Value> = (0..200)
            .map(|i| {
                json!({
                    "@id": format!("ex:r{round}-{i}"),
                    "ex:name": format!("Item {round}-{i}"),
                    "ex:rank": i
                })
            })
            .collect();
        let body = json!({
            "ledger": ledger,
            "@context": {"ex": "http://example.org/"},
            "insert": graph
        });
        let request = client
            .post(format!("{}/v1/fluree/update", cluster.public_url(leader)))
            .header("content-type", "application/json")
            .header("Idempotency-Key", format!("round-{round}"))
            .body(body.to_string());
        async move {
            let resp = request.send().await.expect("update request");
            let status = resp.status();
            (round, status, resp.text().await.unwrap_or_default())
        }
    });
    let mut ts = Vec::new();
    for (round, status, body) in futures::future::join_all(writes).await {
        assert!(status.is_success(), "round {round}: {status}: {body}");
        let body: serde_json::Value = serde_json::from_str(&body).expect("json");
        ts.push(body["t"].as_i64().expect("t"));
    }
    ts.sort_unstable();
    assert_eq!(ts, (1..=12).collect::<Vec<_>>());
}

/// Regression test for the event-bus wiring bug fixed in this branch.
///
/// Before the fix, the raft `StateMachineAdapter` emitted
/// `NameServiceEvent`s on `RaftIntegration::event_bus`, but the
/// `/v1/fluree/events` SSE endpoint subscribed on the *other* bus
/// (`Fluree::event_bus()`) — a distinct instance. Runtime commits
/// on the raft path therefore never surfaced to SSE subscribers
/// (peers, tooling). The snapshot the events endpoint sends on
/// connect still populated per-ledger records because it reads
/// straight from the nameservice, so the bug hid — connection-time
/// data appeared, subsequent inserts did not.
///
/// This test opens an SSE subscription BEFORE any inserts happen,
/// then does a live insert, and asserts an `ns-record` event with
/// `commit_t = 1` arrives on the stream within a short window.
/// Would fail against pre-fix code (stream stays silent).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sse_events_endpoint_emits_runtime_raft_commits() {
    init_test_tracing();
    let cluster = TestCluster::spawn(CLUSTER_SIZE).await;
    cluster.bootstrap().await;

    let ledger = "raft:sse-runtime";
    cluster
        .create_ledger(cluster.nodes[0].node_id, ledger)
        .await;

    // Subscribe against a follower — the interesting case, because
    // the state machine adapter applies on every node and we want
    // to verify the follower's SSE endpoint sees runtime events too.
    let follower = cluster.pick_follower().await;
    let follower_url = cluster
        .nodes
        .iter()
        .find(|n| n.node_id == follower)
        .map(|n| n.public_url.clone())
        .expect("follower node has a URL");

    // Long-timeout client for the SSE stream; the normal 10s
    // read-timeout on `cluster.client` would kill an idle stream
    // before we insert.
    let sse_client = reqwest::Client::builder()
        .connect_timeout(Duration::from_secs(10))
        .no_gzip()
        .build()
        .expect("build sse client");

    let events_url = format!("{follower_url}/v1/fluree/events?all=true");
    let resp = sse_client
        .get(&events_url)
        .header("accept", "text/event-stream")
        .send()
        .await
        .expect("SSE subscribe");
    assert!(
        resp.status().is_success(),
        "SSE endpoint returned {}: {}",
        resp.status(),
        resp.text().await.unwrap_or_default()
    );

    // Drive the byte stream on a background task, accumulating raw
    // bytes into a shared buffer that the main task can scan.
    let buffer = Arc::new(tokio::sync::Mutex::new(Vec::<u8>::new()));
    let buffer_bg = Arc::clone(&buffer);
    let stream_task = tokio::spawn(async move {
        use futures::StreamExt;
        let mut stream = resp.bytes_stream();
        while let Some(chunk) = stream.next().await {
            match chunk {
                Ok(bytes) => buffer_bg.lock().await.extend_from_slice(&bytes),
                Err(_) => break,
            }
        }
    });

    // Give the SSE endpoint a moment to emit its connection-time
    // snapshot (which contains the ledger at commit_t=0), so any
    // event we observe after this point is genuinely live.
    tokio::time::sleep(Duration::from_millis(500)).await;

    // Fire the runtime insert. Post-fix, this should produce an
    // `ns-record` event with commit_t=1 on the SSE stream.
    cluster
        .insert_subject(cluster.nodes[0].node_id, ledger, "alice", "Alice")
        .await;

    // Poll the accumulated bytes for the runtime event. Give it a
    // generous budget — raft apply + SSE emit is well under a
    // second on a quiet machine, but CI can be slow, and nextest
    // hard-kills a genuine hang at 360s regardless.
    let deadline = Instant::now() + Duration::from_secs(60);
    let mut saw_runtime_event = false;
    while Instant::now() < deadline {
        let buf = buffer.lock().await;
        let text = String::from_utf8_lossy(&buf);
        // Look for an ns-record event whose data payload includes
        // `"commit_t":1`. commit_t=0 is the snapshot state (the
        // create landing); commit_t=1 is the runtime insert.
        if text
            .split("event: ns-record")
            .skip(1)
            .any(|block| block.contains("\"commit_t\":1"))
        {
            saw_runtime_event = true;
            break;
        }
        drop(buf);
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    stream_task.abort();

    assert!(
        saw_runtime_event,
        "did not observe an ns-record event for commit_t=1 within 10s — the raft state-machine \
         adapter's event bus is not reaching the SSE endpoint. Captured stream so far:\n{}",
        String::from_utf8_lossy(&buffer.lock().await),
    );
}

/// Many transactions fan out to every node in parallel; the final
/// state matches the union of all writes and every node sees it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_writes_across_all_nodes() {
    init_test_tracing();
    let cluster = TestCluster::spawn(CLUSTER_SIZE).await;
    cluster.bootstrap().await;

    let ledger = "raft:concurrent";
    cluster
        .create_ledger(cluster.nodes[0].node_id, ledger)
        .await;

    // 5 writes per node, each to a distinct subject so there's no
    // intra-ledger CAS contention to muddy what we're testing.
    const PER_NODE: usize = 5;
    let mut handles = Vec::new();
    let client = cluster.client.clone();
    let urls: Vec<(NodeId, String)> = cluster
        .nodes
        .iter()
        .map(|n| (n.node_id, n.public_url.clone()))
        .collect();
    for (node_id, url) in urls {
        for i in 0..PER_NODE {
            let client = client.clone();
            let url = format!("{url}/v1/fluree/insert");
            let subject = format!("n{node_id}s{i}");
            let name = format!("Person-{node_id}-{i}");
            let body = json!({
                "@context": { "ex": "http://example.org/" },
                "@id": format!("ex:{subject}"),
                "ex:name": name,
            });
            handles.push(tokio::spawn(async move {
                let resp = client
                    .post(&url)
                    .header("content-type", "application/json")
                    .header("fluree-ledger", ledger)
                    .body(body.to_string())
                    .send()
                    .await
                    .expect("insert request");
                assert!(
                    resp.status().is_success(),
                    "insert via node {node_id} returned {}: {}",
                    resp.status(),
                    resp.text().await.unwrap_or_default()
                );
            }));
        }
    }
    for h in handles {
        h.await.expect("insert task");
    }

    let mut expected: Vec<String> = (0..CLUSTER_SIZE)
        .flat_map(|n| (0..PER_NODE).map(move |i| format!("Person-{}-{}", n + 1, i)))
        .collect();
    expected.sort();
    let expected_refs: Vec<&str> = expected.iter().map(String::as_str).collect();

    for node in &cluster.nodes {
        cluster
            .wait_for_names(node.node_id, ledger, &expected_refs, DEFAULT_TIMEOUT)
            .await;
    }

    // Every node applied every one of these submissions, but only the
    // node a client actually proposed through has a local waiter. A
    // node that tracked something per applied entry would sit at
    // CLUSTER_SIZE * PER_NODE here — the follower leak this design
    // replaces. All submissions have completed, so even the proposing
    // nodes are back to zero.
    for node in &cluster.nodes {
        let integration = node
            ._state
            .raft
            .as_ref()
            .expect("test node always has raft integration");
        assert_eq!(
            integration.waiter_map.len(),
            0,
            "node {} tracks {} waiters after {} completed submissions; \
             a node must track only its own in-flight proposals",
            node.node_id,
            integration.waiter_map.len(),
            CLUSTER_SIZE as usize * PER_NODE,
        );
    }
}

/// A write through node A is visible from a query against node B
/// after the bounded apply delay.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn read_your_write_across_nodes() {
    init_test_tracing();
    let cluster = TestCluster::spawn(CLUSTER_SIZE).await;
    cluster.bootstrap().await;

    let ledger = "raft:ryw";
    let writer = cluster.nodes[0].node_id;
    cluster.create_ledger(writer, ledger).await;
    cluster
        .insert_subject(writer, ledger, "carol", "Carol")
        .await;

    // Every other node should converge on the same view; each gets
    // its own bounded poll so a slow follower doesn't block the rest.
    for node in cluster.nodes.iter().filter(|n| n.node_id != writer) {
        cluster
            .wait_for_names(node.node_id, ledger, &["Carol"], DEFAULT_TIMEOUT)
            .await;
    }
}

/// Kill the current leader mid-workload, wait for a new election,
/// then resume writes through any surviving node and verify the full
/// history is intact on every surviving node.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn leader_failover_resumes_writes() {
    let mut cluster = TestCluster::spawn(CLUSTER_SIZE).await;
    cluster.bootstrap().await;

    let ledger = "raft:failover";
    cluster
        .create_ledger(cluster.nodes[0].node_id, ledger)
        .await;
    cluster
        .insert_subject(cluster.nodes[0].node_id, ledger, "dave", "Dave")
        .await;

    let old_leader = cluster.current_leader().await.expect("leader present");

    // Wait briefly so every node has a chance to apply the first
    // write before we kill the leader — failure here would mean
    // we're testing apply-after-leader-loss, not failover proper.
    cluster
        .wait_for_names(old_leader, ledger, &["Dave"], DEFAULT_TIMEOUT)
        .await;

    cluster.shutdown_node(old_leader).await;

    // emerge within a few election timeouts. Waiting for *every*
    // surviving node to observe the new leader — not just the first
    // peer we polled — is what closes the race the CI run exposed:
    // a follower whose local raft hasn't yet seen the new term
    // returns 503 NoLeader from its forward middleware even though
    // a peer already has, and the test write below picks any
    // surviving non-leader.
    let new_leader = cluster
        .wait_for_leader_change(old_leader, DEFAULT_TIMEOUT)
        .await;

    // Resume writes through a surviving non-leader to also exercise
    // the new leader's forward path.
    let surviving_follower = cluster
        .nodes
        .iter()
        .find(|n| n.is_alive() && n.node_id != new_leader)
        .map(|n| n.node_id)
        .expect("surviving follower");
    cluster
        .insert_subject(surviving_follower, ledger, "erin", "Erin")
        .await;

    // Every surviving node should see both writes.
    for node in cluster.nodes.iter().filter(|n| n.is_alive()) {
        cluster
            .wait_for_names(node.node_id, ledger, &["Dave", "Erin"], DEFAULT_TIMEOUT)
            .await;
    }
}

/// Submitting through any node with an idempotency key, then asking
/// any *other* node for the submission status, must return a
/// `Committed` answer — not the spurious `Unknown` a follower's empty
/// per-process cache used to return. The route is leader-forwarded
/// for exactly this reason.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn submission_status_reachable_from_any_node() {
    let cluster = TestCluster::spawn(CLUSTER_SIZE).await;
    cluster.bootstrap().await;

    let ledger = "raft:status";
    let writer = cluster.pick_follower().await;
    cluster.create_ledger(writer, ledger).await;

    // Idempotency-keyed insert through a follower (so the leader's
    // CachingCommitter is the cache holder, not this follower).
    let key = "01J5STATUSCHECK01";
    let insert_url = format!("{}/v1/fluree/insert", cluster.public_url(writer));
    let body = json!({
        "@context": { "ex": "http://example.org/" },
        "@id": "ex:status-check",
        "ex:name": "StatusCheck",
    });
    let resp = cluster
        .client
        .post(&insert_url)
        .header("content-type", "application/json")
        .header("fluree-ledger", ledger)
        .header("idempotency-key", key)
        .body(body.to_string())
        .send()
        .await
        .expect("insert request");
    assert!(
        resp.status().is_success(),
        "insert returned {}: {}",
        resp.status(),
        resp.text().await.unwrap_or_default()
    );

    // Every node — leader and every follower — should answer
    // `Committed` for that key. Without leader-forward, every node
    // except the leader would answer `Unknown`.
    for node in &cluster.nodes {
        let url = format!(
            "{}/v1/fluree/submissions/{key}/{ledger}",
            cluster.public_url(node.node_id),
        );
        let resp = cluster
            .client
            .get(&url)
            .send()
            .await
            .expect("status request");
        assert!(
            resp.status().is_success(),
            "status via node {} returned {}: {}",
            node.node_id,
            resp.status(),
            resp.text().await.unwrap_or_default()
        );
        let json: serde_json::Value = resp.json().await.expect("status json");
        let state = json.get("state").and_then(|v| v.as_str()).unwrap_or("");
        assert_eq!(
            state, "committed",
            "node {} should see the submission as committed, got {state:?} (full body: {json})",
            node.node_id
        );
    }
}

/// Submission status survives a leader transition: even after the
/// leader that served the original write is gone (taking its
/// in-process moka cache with it), the new leader can answer
/// `committed` from replicated idempotency state. The `detail`
/// block is `null` on this path because the per-op detail (conflict
/// counts, branch names, etc.) isn't replicated, but the canonical
/// kit (`commit_id`, `t`, `kind`) is — enough for clients verifying
/// "did my submission land?"
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn submission_status_survives_leader_transition() {
    let mut cluster = TestCluster::spawn(CLUSTER_SIZE).await;
    cluster.bootstrap().await;

    let ledger = "raft:status-transition";
    let original_leader = cluster.current_leader().await.expect("leader present");
    cluster.create_ledger(original_leader, ledger).await;

    let key = "01J5TRANSITIONSTATUS";
    let insert_url = format!("{}/v1/fluree/insert", cluster.public_url(original_leader));
    let body = json!({
        "@context": { "ex": "http://example.org/" },
        "@id": "ex:transition-check",
        "ex:name": "TransitionCheck",
    });
    let resp = cluster
        .client
        .post(&insert_url)
        .header("content-type", "application/json")
        .header("fluree-ledger", ledger)
        .header("idempotency-key", key)
        .body(body.to_string())
        .send()
        .await
        .expect("insert request");
    assert!(
        resp.status().is_success(),
        "insert via original leader returned {}: {}",
        resp.status(),
        resp.text().await.unwrap_or_default()
    );

    // Kill the leader so the surviving quorum elects a new one. The
    // new leader's per-process moka cache will be empty for the key
    // we just used — the replicated idempotency state is the only
    // source of truth post-transition.
    cluster.shutdown_node(original_leader).await;
    // Wait until *every* surviving node agrees on the same new
    // (non-original) leader. A bare `current_leader` poll would
    // return as soon as one node sees the election outcome; the
    // status loop below queries each alive node in turn, and any
    // follower still holding `current_leader = None` would have its
    // forwarder return 503 NoLeader. Full convergence here is what
    // closes the race the CI run exposed.
    let expected_voters: BTreeSet<NodeId> = (1..=CLUSTER_SIZE).collect();
    let deadline = Instant::now() + DEFAULT_TIMEOUT;
    let new_leader = loop {
        let mut leaders = BTreeSet::new();
        let mut all_aligned = true;
        for node in cluster.nodes.iter().filter(|n| n.is_alive()) {
            match cluster.cluster_status(node).await {
                Ok(status) => {
                    match status.current_leader {
                        Some(id) => {
                            leaders.insert(id);
                        }
                        None => all_aligned = false,
                    }
                    if status.voters != expected_voters {
                        all_aligned = false;
                    }
                }
                Err(_) => all_aligned = false,
            }
        }
        if all_aligned && leaders.len() == 1 {
            let id = *leaders.iter().next().expect("len checked above");
            if id != original_leader {
                break id;
            }
        }
        assert!(
            Instant::now() < deadline,
            "no new leader (≠ {original_leader}) converged within {DEFAULT_TIMEOUT:?}; leaders={leaders:?}"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    };
    assert_ne!(new_leader, original_leader);

    // Any surviving node should answer `committed`. The reply
    // carries the `minimal` operation variant because the typed
    // receipt died with the old leader.
    for node in cluster.nodes.iter().filter(|n| n.is_alive()) {
        let url = format!(
            "{}/v1/fluree/submissions/{key}/{ledger}",
            cluster.public_url(node.node_id),
        );
        let resp = cluster
            .client
            .get(&url)
            .send()
            .await
            .expect("status request");
        assert!(
            resp.status().is_success(),
            "status via node {} returned {}: {}",
            node.node_id,
            resp.status(),
            resp.text().await.unwrap_or_default()
        );
        let json: serde_json::Value = resp.json().await.expect("status json");
        let state = json.get("state").and_then(|v| v.as_str()).unwrap_or("");
        assert_eq!(
            state, "committed",
            "node {} should see the submission as committed after leader transition; got {state:?} (full body: {json})",
            node.node_id
        );
        // The per-op detail is gone post-transition; `detail` is
        // absent (`#[serde(skip_serializing_if = "Option::is_none")]`).
        // The canonical kit — `kind`, `commit_id`, `t` — is
        // preserved on the `committed` envelope.
        assert!(
            json.get("detail").is_none(),
            "expected detail to be absent post-transition; got {json}"
        );
        let kind = json.get("kind").and_then(|v| v.as_str()).unwrap_or("");
        assert_eq!(
            kind, "transact",
            "expected kind=transact, got {kind:?} (full body: {json})"
        );
        let commit_id = json.get("commit_id").and_then(|v| v.as_str()).unwrap_or("");
        assert!(
            !commit_id.is_empty(),
            "committed envelope should carry the commit_id; got {json}"
        );
    }
}

/// End-to-end liveness flow: when a follower goes silent for longer
/// than the monitor's `unreachable_after`, the leader-side liveness
/// monitor proposes `SetWorkerEligibility(eligible: false)`; the
/// state-machine apply removes the voter from
/// `worker_eligible_voters`; surviving voters' supervisors take
/// over ownership on their next reconcile tick. Verifies all three
/// stages end-to-end.
///
/// Uses fast monitor thresholds so the demote window closes inside
/// a tight test budget — production defaults are 15 s.
#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn liveness_monitor_demotes_killed_follower() {
    init_test_tracing();
    // Sub-second thresholds: a sample every 50 ms, demote after
    // 500 ms of unanswered replication, promote after 200 ms of
    // resumed advancement.
    let liveness_config = LivenessConfig {
        sample_interval: Duration::from_millis(50),
        unreachable_after: Duration::from_millis(500),
        gone_after: Duration::from_millis(500),
        contact_interval: Duration::from_millis(50),
        live_after: Duration::from_millis(200),
        refusal_backoff: Duration::from_millis(300),
        // Tiny lag window so the frozen follower trips within a
        // sample or two of the modest (~10-writes/s) progress loop —
        // any real gap counts as behind. (Production uses the far
        // larger DEFAULT_MAX_HEALTHY_LAG so normal pipelining is fine.)
        max_healthy_lag: 1,
    };
    let mut cluster = TestCluster::spawn_with_liveness(CLUSTER_SIZE, liveness_config).await;
    cluster.bootstrap().await;

    let leader_id = cluster.current_leader().await.expect("leader present");
    let expected_voters: BTreeSet<NodeId> = (1..=CLUSTER_SIZE).collect();
    // Under load, a voter still applying the membership change can lag past
    // `max_healthy_lag` for long enough to be demoted, and is promoted again
    // once it keeps pace. Wait that out rather than read the set once.
    let initial_eligible =
        wait_for_eligible_voters(&cluster, leader_id, &expected_voters, DEFAULT_TIMEOUT).await;
    assert_eq!(
        initial_eligible, expected_voters,
        "post-bootstrap eligible set must be the full voter set; got {initial_eligible:?}"
    );

    // Pick a follower (any of the four non-leaders) and shut it down.
    let target = cluster
        .nodes
        .iter()
        .find(|n| n.node_id != leader_id)
        .map(|n| n.node_id)
        .expect("at least one follower");
    cluster.shutdown_node(target).await;

    // Drive raft log advancement so the monitor has fresh
    // replication metrics to evaluate — without ongoing log
    // activity the leader's `last_log_index` stays put and the
    // "stuck while leader is ahead" signal never fires.
    let ledger = "raft:liveness";
    let alive_voter = pick_alive_voter(&cluster, leader_id, target);
    cluster.create_ledger(alive_voter, ledger).await;
    let progress_handle = spawn_log_progress(
        cluster.client.clone(),
        cluster.public_url(alive_voter).to_string(),
        ledger.to_string(),
    );

    // Poll the leader's `worker_eligible_voters` until the killed
    // follower drops out. With the 500 ms threshold + the 50 ms
    // sample loop this lands inside ~1 s under normal load. Other
    // voters' eligibility may flicker under heavy scheduler load
    // (a healthy peer paused past `unreachable_after` looks
    // identical to one going dark), so the test pins the load-
    // bearing invariant — the killed target IS demoted — rather
    // than asserting an exact post-demote set.
    wait_for_voter_demoted(&cluster, leader_id, target, Duration::from_secs(5)).await;

    // Every live node observes the same demotion — the state is
    // replicated, not leader-local. But replication + apply lag the
    // leader's commit, so each node must be POLLED to convergence,
    // not read once: reading a follower immediately after the leader
    // confirmed was the flake. Keep the progress loop running so
    // replication stays active while the followers catch up.
    let live: Vec<NodeId> = cluster
        .nodes
        .iter()
        .filter(|n| n.is_alive())
        .map(|n| n.node_id)
        .collect();
    for node_id in live {
        wait_for_voter_demoted(&cluster, node_id, target, Duration::from_secs(5)).await;
    }

    progress_handle.abort();
}

/// Time a dead member keeps its branches at the default settings. Well under
/// the 15 s a slow one gets, with room for a loaded machine.
const DEAD_MEMBER_BUDGET: Duration = Duration::from_secs(10);

/// Nothing is written after the member dies, so its log is not behind.
#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn a_dead_follower_loses_its_branches_on_a_quiet_cluster() {
    let mut cluster = TestCluster::spawn(3).await;
    cluster.bootstrap().await;
    let voters: BTreeSet<NodeId> = (1..=3).collect();
    let leader = cluster.current_leader().await.expect("leader present");
    wait_for_eligible_voters(&cluster, leader, &voters, DEFAULT_TIMEOUT).await;

    let target = pick_alive_voter(&cluster, leader, leader);
    cluster.shutdown_node(target).await;
    let died = Instant::now();
    wait_for_voter_demoted(&cluster, leader, target, DEAD_MEMBER_BUDGET).await;
    eprintln!("follower replaced after {:?}", died.elapsed());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn a_dead_leader_loses_its_branches_once_another_leads() {
    let mut cluster = TestCluster::spawn(3).await;
    cluster.bootstrap().await;
    let voters: BTreeSet<NodeId> = (1..=3).collect();
    let old = cluster.current_leader().await.expect("leader present");
    wait_for_eligible_voters(&cluster, old, &voters, DEFAULT_TIMEOUT).await;

    cluster.shutdown_node(old).await;
    let died = Instant::now();
    let new = cluster.wait_for_leader_change(old, DEFAULT_TIMEOUT).await;
    let elected = died.elapsed();
    wait_for_voter_demoted(&cluster, new, old, DEAD_MEMBER_BUDGET).await;
    eprintln!(
        "leader elected after {elected:?}, predecessor replaced after {:?}",
        died.elapsed()
    );
}

/// A follower asks the leader; the leader proposes it itself, and as leader
/// is also the one to take its share back.
#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn a_member_that_stops_hands_its_branches_over_until_it_is_back() {
    let config = LivenessConfig {
        live_after: Duration::from_secs(2),
        ..LivenessConfig::default()
    };
    let cluster = TestCluster::spawn_with_liveness(3, config).await;
    cluster.bootstrap().await;
    let voters: BTreeSet<NodeId> = (1..=3).collect();
    let leader = cluster.current_leader().await.expect("leader present");
    wait_for_eligible_voters(&cluster, leader, &voters, DEFAULT_TIMEOUT).await;

    for member in [pick_alive_voter(&cluster, leader, leader), leader] {
        let node = cluster
            .nodes
            .iter()
            .find(|n| n.node_id == member)
            .expect("node exists");
        let nameservice = node._state.raft.as_ref().expect("raft state").nameservice();
        nameservice.hand_over_work().await.expect("handed over");
        assert!(
            !read_eligible_voters(&cluster, leader)
                .await
                .contains(&member),
            "member {member} still owns branches"
        );
        assert_eq!(
            wait_for_eligible_voters(&cluster, leader, &voters, DEFAULT_TIMEOUT).await,
            voters,
            "member {member} never got its branches back"
        );
    }
}

/// Transactions that hold every thread stop no heartbeat: a quorum answers
/// the leader throughout. The nodes share the test's threads, so an election
/// would not show the difference: they would all stand still together.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn members_too_busy_to_do_anything_else_stay_in_the_cluster() {
    const BUSY: Duration = Duration::from_secs(5);
    let cluster = TestCluster::spawn(3).await;
    cluster.bootstrap().await;
    let voters: BTreeSet<NodeId> = (1..=3).collect();
    let leader = cluster.current_leader().await.expect("leader present");
    wait_for_eligible_voters(&cluster, leader, &voters, DEFAULT_TIMEOUT).await;
    let node = cluster
        .nodes
        .iter()
        .find(|n| n.node_id == leader)
        .expect("node exists");
    let raft = Arc::clone(&node._state.raft.as_ref().expect("raft state").raft);
    let term = raft.metrics().borrow().current_term;

    // All of them at once, or one left over would do the others' work.
    let workers = tokio::runtime::Handle::current().metrics().num_workers();
    let held = Arc::new(std::sync::Barrier::new(workers + 1));
    let busy: Vec<_> = (0..workers)
        .map(|_| {
            let held = Arc::clone(&held);
            tokio::spawn(async move {
                held.wait();
                std::thread::sleep(BUSY);
            })
        })
        .collect();
    held.wait();
    let begun = Instant::now();
    let mut answered = begun;
    let mut longest_silence = Duration::ZERO;
    while begun.elapsed() < BUSY {
        let quorum = raft.ensure_linearizable().await;
        longest_silence = longest_silence.max(answered.elapsed());
        if quorum.is_ok() {
            answered = Instant::now();
        }
        // No timer of this runtime's fires while its threads are held.
        std::thread::sleep(Duration::from_millis(50));
    }
    assert!(
        longest_silence < BUSY / 2,
        "no quorum answered the leader for {longest_silence:?}"
    );
    for task in busy {
        task.await.expect("held its thread");
    }

    let after = raft.metrics().borrow().clone();
    assert_eq!(
        (after.current_leader, after.current_term),
        (Some(leader), term),
        "a busy cluster held an election"
    );
    assert_eq!(read_eligible_voters(&cluster, leader).await, voters);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_only_member_keeps_its_branches_when_it_stops() {
    let cluster = TestCluster::spawn(1).await;
    cluster.bootstrap().await;
    let node = &cluster.nodes[0];
    let alone: BTreeSet<NodeId> = [node.node_id].into();
    wait_for_eligible_voters(&cluster, node.node_id, &alone, DEFAULT_TIMEOUT).await;
    let nameservice = node._state.raft.as_ref().expect("raft state").nameservice();
    nameservice.hand_over_work().await.expect("nothing to do");
    assert_eq!(read_eligible_voters(&cluster, node.node_id).await, alone);
}

/// Pick any live voter that's not the leader and not `excluded`.
/// Used as the target for ongoing log activity in the liveness
/// test so the leader's `last_log_index` advances even with one
/// follower offline.
fn pick_alive_voter(cluster: &TestCluster, leader_id: NodeId, excluded: NodeId) -> NodeId {
    cluster
        .nodes
        .iter()
        .find(|n| n.is_alive() && n.node_id != excluded && n.node_id != leader_id)
        .or_else(|| {
            cluster
                .nodes
                .iter()
                .find(|n| n.is_alive() && n.node_id != excluded)
        })
        .map(|n| n.node_id)
        .expect("at least one alive voter that isn't the excluded target")
}

/// Read the `worker_eligible_voters` set from a specific node's
/// shared state. Direct in-process read — bypasses the HTTP layer
/// because the field isn't part of the public status API.
async fn read_eligible_voters(cluster: &TestCluster, node_id: NodeId) -> BTreeSet<NodeId> {
    let node = cluster
        .nodes
        .iter()
        .find(|n| n.node_id == node_id)
        .expect("node exists");
    let integration = node
        ._state
        .raft
        .as_ref()
        .expect("test node always has raft integration");
    let state = integration.shared_state.read().await;
    state.worker_eligible_voters.clone()
}

/// Poll `worker_eligible_voters` on `via_node` until it is `expected`,
/// or `timeout` elapses. Returns the last set read.
async fn wait_for_eligible_voters(
    cluster: &TestCluster,
    via_node: NodeId,
    expected: &BTreeSet<NodeId>,
    timeout: Duration,
) -> BTreeSet<NodeId> {
    let deadline = Instant::now() + timeout;
    loop {
        let eligible = read_eligible_voters(cluster, via_node).await;
        if &eligible == expected || Instant::now() >= deadline {
            return eligible;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// Poll `worker_eligible_voters` on `via_node` until `voter` is
/// no longer in it, or `timeout` elapses.
async fn wait_for_voter_demoted(
    cluster: &TestCluster,
    via_node: NodeId,
    voter: NodeId,
    timeout: Duration,
) {
    let deadline = Instant::now() + timeout;
    let mut last = BTreeSet::new();
    while Instant::now() < deadline {
        last = read_eligible_voters(cluster, via_node).await;
        if !last.contains(&voter) {
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    // Dump leader-side raft metrics so a future flake says *why* the
    // demote never landed: leader/log advance and the per-peer match
    // indices the monitor reads. The pre-fix flake left
    // `peer_match_indices=[..., (target, Some(<old idx>)), ...]` with
    // the leader several entries ahead — visibly stuck without a
    // demote propose ever firing.
    let metrics_dump = leader_metrics_snapshot(cluster, via_node);
    panic!(
        "timed out waiting for voter {voter} to drop out of worker_eligible_voters; \
         last={last:?}; leader_metrics={metrics_dump}"
    );
}

/// Format the leader-side openraft metrics relevant to liveness
/// demotion decisions: current leader, last log index, and each
/// peer's last matched log index. Read directly from the in-process
/// raft handle on `via_node`.
fn leader_metrics_snapshot(cluster: &TestCluster, via_node: NodeId) -> String {
    let node = cluster
        .nodes
        .iter()
        .find(|n| n.node_id == via_node)
        .expect("node exists");
    let integration = node
        ._state
        .raft
        .as_ref()
        .expect("test node always has raft integration");
    let m = integration.raft.metrics().borrow().clone();
    let peer_states: Vec<(NodeId, Option<u64>)> = m
        .replication
        .as_ref()
        .map(|r| {
            r.iter()
                .map(|(id, log)| (*id, log.as_ref().map(|l| l.index)))
                .collect()
        })
        .unwrap_or_default();
    format!(
        "current_leader={:?}, last_log_index={:?}, peer_match_indices={peer_states:?}",
        m.current_leader, m.last_log_index,
    )
}

/// Drive log advancement on the leader. Submits a new insert every
/// 100 ms via the chosen alive node until aborted. The monitor's
/// "stuck while leader is ahead" signal depends on the leader's
/// last_log_index advancing past the dead follower's match log —
/// without ongoing activity, log indexes stand still and the
/// monitor has no demotion signal.
fn spawn_log_progress(
    client: reqwest::Client,
    public_url: String,
    ledger: String,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        let mut counter: usize = 0;
        loop {
            let body = json!({
                "@context": { "ex": "http://example.org/" },
                "@id": format!("ex:progress-{counter}"),
                "ex:name": format!("p{counter}"),
            });
            let _ = client
                .post(format!("{public_url}/v1/fluree/insert"))
                .header("content-type", "application/json")
                .header("fluree-ledger", ledger.as_str())
                .body(body.to_string())
                .send()
                .await;
            counter += 1;
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
}

/// Not a check: a measurement. Sequential inserts through the leader of a
/// three-node cluster on local disk, per-request wall time, so a change to
/// shared-payload durability can be read off this machine.
///
/// `cargo test -p fluree-db-server --features raft --release --test grp_raft -- --ignored --nocapture timing`
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore]
async fn timing_sequential_inserts_through_leader() {
    const WARM: usize = 10;
    const SAMPLES: usize = 100;

    let cluster = TestCluster::spawn(3).await;
    cluster.bootstrap().await;
    let leader = cluster.current_leader().await.expect("leader");
    let ledger = "raft:timing";
    cluster.create_ledger(leader, ledger).await;

    let mut samples = Vec::with_capacity(SAMPLES);
    for n in 0..WARM + SAMPLES {
        let started = std::time::Instant::now();
        cluster
            .insert_subject(leader, ledger, &format!("s{n}"), &format!("Name {n}"))
            .await;
        if n >= WARM {
            samples.push(started.elapsed());
        }
    }
    samples.sort();
    let at = |q: f64| samples[((samples.len() - 1) as f64 * q) as usize];
    let mean = samples.iter().sum::<Duration>() / samples.len() as u32;
    println!(
        "raft-3 sequential inserts={SAMPLES} median={:?} p95={:?} mean={:?}",
        at(0.5),
        at(0.95),
        mean
    );
}

/// Files whose path goes through a `commit` or `txn` directory: the source of
/// truth a node wrote to the shared root, as opposed to index output.
fn source_files(root: &std::path::Path) -> Vec<std::path::PathBuf> {
    let mut out = Vec::new();
    let mut dirs = vec![root.to_path_buf()];
    while let Some(dir) = dirs.pop() {
        let Ok(entries) = std::fs::read_dir(&dir) else {
            continue;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if path.file_name().is_some_and(|n| n == ".fluree-wal") {
                continue;
            }
            if path.is_dir() {
                dirs.push(path);
            } else if path
                .components()
                .any(|c| c.as_os_str() == "commit" || c.as_os_str() == "txn")
            {
                out.push(path);
            }
        }
    }
    out
}

/// Every node journals the shared payload root under its own log. A
/// follower forwards a write to the leader and stores nothing, so each node
/// is given a ledger whose commit worker it is, and stores that ledger's
/// commits. Every node then owns a log, and only its log directory carries
/// its lock.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_node_journals_the_shared_root_under_its_own_log() {
    use fluree_db_consensus::raft::{ownership, state_machine::RefKey};

    let cluster = TestCluster::spawn(3).await;
    cluster.bootstrap().await;
    let leader = cluster.current_leader().await.expect("leader");
    let voters: BTreeSet<NodeId> = cluster.nodes.iter().map(|n| n.node_id).collect();
    assert_eq!(
        wait_for_eligible_voters(&cluster, leader, &voters, DEFAULT_TIMEOUT).await,
        voters,
        "every voter takes commit workers"
    );
    for node in &cluster.nodes {
        let name = (0..64)
            .map(|k| format!("owners{k}"))
            .find(|name| {
                ownership::owner(&RefKey::new(name.as_str(), "main"), &voters) == Some(node.node_id)
            })
            .expect("a ledger whose worker is this node");
        let ledger = format!("{name}:main");
        cluster.create_ledger(node.node_id, &ledger).await;
        cluster
            .insert_subject(node.node_id, &ledger, "via", "via")
            .await;
    }
    let owners = cluster._shared_data_tmp.path().join(".fluree-wal/owners");
    for node in &cluster.nodes {
        let lock = owners.join(format!("node-{}", node.node_id)).join("LOCK");
        assert!(
            lock.exists(),
            "node {} stored a ledger's commits and must own a log at {}",
            node.node_id,
            lock.display()
        );
    }
    assert!(
        !cluster
            ._shared_data_tmp
            .path()
            .join(".fluree-wal/LOCK")
            .exists(),
        "no node may journal the shared root as if it were alone on it"
    );
}

/// A node's acknowledged payloads survive that node. The branch's commit
/// worker is whichever voter the rendezvous hash picked, so the test finds
/// it by the log that holds the commit keys, abandons that log as a crash
/// would, stops the node, and removes every commit file from the shared
/// root. A surviving node explicitly reads a missing payload through its
/// storage and gets it back from the stopped node's log, and serves the data. A query alone
/// may use cached state or an index without ever reading a missing commit.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_survivors_miss_applies_the_stopped_workers_log() {
    let mut cluster = TestCluster::spawn(3).await;
    cluster.bootstrap().await;
    let leader = cluster.current_leader().await.expect("leader");
    let shared = cluster._shared_data_tmp.path().to_path_buf();

    // Share every node's log through the process-wide registry: the same
    // owner on the same root is the same log. Keep their segments so the
    // records are still there to apply however slowly this test runs.
    let probes: Vec<(NodeId, fluree_db_core::FileStorage)> = cluster
        .nodes
        .iter()
        .map(|n| {
            let probe = fluree_db_core::FileStorage::new(&shared)
                .with_wal_owner(format!("node-{}", n.node_id));
            probe
                .hold_wal_segments_for_test()
                .expect("attach to the node's log");
            (n.node_id, probe)
        })
        .collect();

    let ledger = "raft:survives";
    cluster.create_ledger(leader, ledger).await;
    cluster.insert_subject(leader, ledger, "ann", "Ann").await;
    cluster.insert_subject(leader, ledger, "bo", "Bo").await;
    cluster
        .wait_for_names(leader, ledger, &["Ann", "Bo"], DEFAULT_TIMEOUT)
        .await;

    let commits: Vec<_> = source_files(&shared)
        .into_iter()
        .filter(|p| p.components().any(|c| c.as_os_str() == "commit"))
        .collect();
    assert!(
        !commits.is_empty(),
        "the worker wrote commits to the shared root"
    );
    // A log records each key verbatim, so the worker is the owner whose
    // segments mention a commit key.
    let keys: Vec<String> = commits
        .iter()
        .map(|p| {
            p.strip_prefix(&shared)
                .unwrap()
                .to_string_lossy()
                .into_owned()
        })
        .collect();
    let mut workers = Vec::new();
    for (node_id, _) in &probes {
        let dir = shared.join(format!(".fluree-wal/owners/node-{node_id}"));
        let mentions = std::fs::read_dir(&dir)
            .expect("every node owns a log")
            .flatten()
            .filter(|e| e.file_name().to_string_lossy().ends_with(".wal"))
            .any(|e| {
                let bytes = std::fs::read(e.path()).unwrap();
                keys.iter()
                    .any(|k| bytes.windows(k.len()).any(|w| w == k.as_bytes()))
            });
        if mentions {
            workers.push(*node_id);
        }
    }
    assert_eq!(
        workers.len(),
        1,
        "exactly one node wrote the commits: {workers:?}"
    );
    let worker = workers[0];

    // Lose the payloads while the worker's log is still live. Once it is
    // abandoned, any node's miss on the shared root applies it and retires its
    // segments; removing the files after that would lose them for good.
    let expected_payload = std::fs::read(&commits[0]).expect("read payload before simulated loss");
    for path in &commits {
        std::fs::remove_file(path).expect("remove a payload the crash lost");
    }
    let (_, probe) = probes.iter().find(|(id, _)| *id == worker).unwrap();
    probe.simulate_crash_for_test();
    let index = cluster
        .nodes
        .iter()
        .position(|n| n.node_id == worker)
        .expect("worker is a node");
    cluster.nodes[index].shutdown().await;

    // Read through a surviving node's actual storage, bypassing ledger/index
    // caches. Query success alone does not prove a storage miss occurred.
    let survivor = cluster
        .nodes
        .iter()
        .find(|n| n.node_id != worker && n.node_id != leader)
        .expect("three nodes leave one that is neither worker nor leader");
    let address = format!("fluree:file://{}", keys[0]);
    let recovered = survivor
        ._state
        .fluree
        .admin_storage()
        .expect("file-backed survivor has storage")
        .read_bytes(&address)
        .await
        .expect("a storage miss must replay the stopped worker's WAL");
    assert_eq!(recovered, expected_payload);
    cluster
        .wait_for_names(survivor.node_id, ledger, &["Ann", "Bo"], DEFAULT_TIMEOUT)
        .await;
    assert!(
        commits.iter().all(|p| p.exists()),
        "the survivor's miss applied the stopped worker's log and restored every commit"
    );
}

impl TestCluster {
    /// Insert `subject ex:name name` with a TTL of `ttl_secs` via the chosen
    /// node.
    async fn insert_expiring(
        &self,
        via_node: NodeId,
        ledger: &str,
        subject: &str,
        name: &str,
        ttl_secs: u64,
    ) {
        let url = format!("{}/v1/fluree/insert", self.public_url(via_node));
        let body = json!({
            "@context": { "ex": "http://example.org/" },
            "@id": format!("ex:{subject}"),
            "ex:name": { "@value": name, "@ttl": ttl_secs },
        });
        let resp = self
            .client
            .post(&url)
            .header("content-type", "application/json")
            .header("fluree-ledger", ledger)
            .body(body.to_string())
            .send()
            .await
            .expect("insert request");
        assert!(
            resp.status().is_success(),
            "insert({subject}) via node {via_node} returned {}: {}",
            resp.status(),
            resp.text().await.unwrap_or_default()
        );
    }

    async fn retention_status(&self, via_node: NodeId, ledger: &str) -> serde_json::Value {
        let url = format!("{}/v1/fluree/retention/{ledger}", self.public_url(via_node));
        let resp = self.client.get(&url).send().await.expect("status request");
        assert!(resp.status().is_success(), "status: {}", resp.status());
        resp.json().await.expect("status json")
    }
}

fn retention_config() -> ServerConfig {
    ServerConfig {
        retention_interval_secs: 1,
        indexer_catchup_interval_secs: 1,
        ..Default::default()
    }
}

/// A TTL write through a follower is committed by the queue, registered by
/// the leader's indexer, and expired by the leader's retention worker through
/// the cluster committer: every node sees the value go, and the value
/// without a lifetime stays.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ttl_expires_through_the_raft_queue() {
    init_test_tracing();
    let cluster =
        TestCluster::spawn_with_config(3, LivenessConfig::default(), retention_config()).await;
    cluster.bootstrap().await;
    let follower = cluster.pick_follower().await;
    let leader = cluster.current_leader().await.expect("leader");
    let ledger = "raft:ttl";
    cluster.create_ledger(follower, ledger).await;
    cluster
        .insert_subject(follower, ledger, "kept", "Kept")
        .await;
    cluster
        .insert_expiring(follower, ledger, "temp", "Temp", 1)
        .await;
    for node in &cluster.nodes {
        cluster
            .wait_for_names(node.node_id, ledger, &["Kept"], Duration::from_secs(30))
            .await;
    }
    let status = cluster.retention_status(leader, ledger).await;
    assert_eq!(status["active"], json!(true), "{status}");
    assert_eq!(status["maintenanceRunning"], json!(true), "{status}");
    // The registration is replicated: a follower reads it too.
    let status = cluster.retention_status(follower, ledger).await;
    assert_eq!(status["active"], json!(true), "{status}");
}

/// The schedule outlives its leader: a value written before the leader
/// stops is expired by the next leader's worker.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ttl_survives_leader_failover() {
    init_test_tracing();
    let mut cluster =
        TestCluster::spawn_with_config(3, LivenessConfig::default(), retention_config()).await;
    cluster.bootstrap().await;
    let ledger = "raft:ttl-failover";
    let first = cluster.nodes[0].node_id;
    cluster.create_ledger(first, ledger).await;
    cluster.insert_subject(first, ledger, "kept", "Kept").await;
    cluster
        .insert_expiring(first, ledger, "temp", "Temp", 4)
        .await;
    let old_leader = cluster.current_leader().await.expect("leader");
    cluster
        .wait_for_names(old_leader, ledger, &["Kept", "Temp"], DEFAULT_TIMEOUT)
        .await;
    cluster.shutdown_node(old_leader).await;
    let new_leader = cluster
        .wait_for_leader_change(old_leader, DEFAULT_TIMEOUT)
        .await;
    for node in cluster.nodes.iter().filter(|n| n.is_alive()) {
        cluster
            .wait_for_names(node.node_id, ledger, &["Kept"], Duration::from_secs(30))
            .await;
    }
    let status = cluster.retention_status(new_leader, ledger).await;
    assert_eq!(status["active"], json!(true), "{status}");
}

impl TestCluster {
    /// Remove every occurrence of `subject ex:name name` through the chosen
    /// node; the removal receipt.
    async fn remove_name(
        &self,
        via_node: NodeId,
        ledger: &str,
        subject: &str,
        name: &str,
    ) -> serde_json::Value {
        let url = format!("{}/v1/fluree/remove/{ledger}", self.public_url(via_node));
        let body = json!({ "matching": [{
            "subject": format!("http://example.org/{subject}"),
            "predicate": "http://example.org/name",
            "object": name,
        }]});
        let resp = self
            .client
            .post(&url)
            .timeout(Duration::from_secs(30))
            .json(&body)
            .send()
            .await
            .expect("remove request");
        assert!(resp.status().is_success(), "remove: {}", resp.status());
        resp.json().await.expect("receipt json")
    }

    /// `subject`'s names as of `t`, read on the chosen node: the status and
    /// body.
    async fn names_as_of(
        &self,
        via_node: NodeId,
        ledger: &str,
        subject: &str,
        t: i64,
    ) -> (StatusCode, serde_json::Value) {
        let url = format!("{}/v1/fluree/query", self.public_url(via_node));
        let body = json!({
            "@context": { "ex": "http://example.org/" },
            "from": format!("{ledger}@t:{t}"),
            "select": ["?name"],
            "where": { "@id": format!("ex:{subject}"), "ex:name": "?name" }
        });
        let resp = self
            .client
            .post(&url)
            .json(&body)
            .send()
            .await
            .expect("query request");
        let status = resp.status();
        (status, resp.json().await.unwrap_or_default())
    }
}

/// A removal returns once every replica has applied it, so each one then
/// refuses the removed history.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_replica_acknowledges_a_removal() {
    init_test_tracing();
    let cluster =
        TestCluster::spawn_with_config(3, LivenessConfig::default(), retention_config()).await;
    cluster.bootstrap().await;
    let ledger = "raft:remove";
    let follower = cluster.pick_follower().await;
    cluster.create_ledger(follower, ledger).await;
    cluster.insert_subject(follower, ledger, "a", "A1").await;
    cluster.insert_subject(follower, ledger, "b", "B").await;

    let receipt = cluster.remove_name(follower, ledger, "a", "A1").await;
    assert!(receipt.get("unacknowledgedReplicas").is_none(), "{receipt}");
    for node in &cluster.nodes {
        let (status, body) = cluster.names_as_of(node.node_id, ledger, "a", 1).await;
        assert_eq!(status, StatusCode::GONE, "node {}: {body}", node.node_id);
        // Another subject's history is still served.
        let (status, body) = cluster.names_as_of(node.node_id, ledger, "b", 2).await;
        assert_eq!(status, StatusCode::OK, "node {}: {body}", node.node_id);
    }
}

/// A removal names the replicas that did not apply it. A replica cut off
/// from the quorum serves history from the journal it has learned, waiting
/// on no leader: the removals it applied stay refused, and the rest of the
/// ledger's history is served.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replica_without_a_quorum_serves_history_from_its_journal() {
    init_test_tracing();
    let mut cluster =
        TestCluster::spawn_with_config(3, LivenessConfig::default(), retention_config()).await;
    cluster.bootstrap().await;
    let ledger = "raft:remove-lag";
    let leader = cluster.current_leader().await.expect("leader");
    cluster.create_ledger(leader, ledger).await;
    cluster.insert_subject(leader, ledger, "a", "A1").await;
    cluster.insert_subject(leader, ledger, "b", "B").await;
    cluster.insert_subject(leader, ledger, "c", "C").await;
    cluster.remove_name(leader, ledger, "a", "A1").await;

    let followers: Vec<NodeId> = cluster
        .nodes
        .iter()
        .map(|n| n.node_id)
        .filter(|id| *id != leader)
        .collect();
    let (down, last) = (followers[0], followers[1]);
    cluster
        .wait_for_names(last, ledger, &["B", "C"], DEFAULT_TIMEOUT)
        .await;
    cluster.shutdown_node(down).await;
    let receipt = cluster.remove_name(leader, ledger, "b", "B").await;
    let pending = receipt["unacknowledgedReplicas"]
        .as_array()
        .unwrap_or_else(|| panic!("{receipt}"));
    assert_eq!(pending.len(), 1, "{receipt}");
    assert!(
        pending[0]
            .as_str()
            .unwrap()
            .starts_with(&format!("node {down} ")),
        "{receipt}"
    );

    cluster.shutdown_node(leader).await;
    let (status, body) = cluster.names_as_of(last, ledger, "b", 3).await;
    assert_eq!(status, StatusCode::GONE, "{body}");
    let (status, body) = cluster.names_as_of(last, ledger, "c", 3).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(cluster.query_names(last, ledger).await, vec!["C"]);
}

/// The commit and index `t` `node`'s replicated state records for
/// `ledger_id`.
async fn replicated_heads(node: &TestNode, ledger_id: &str) -> (i64, i64) {
    node._state
        .fluree
        .nameservice()
        .lookup(ledger_id)
        .await
        .expect("lookup")
        .map_or((0, 0), |record| (record.commit_t, record.index_t))
}

/// Each branch's owner indexes it once novelty reaches
/// `--reindex-min-bytes`, and a follower publishes through the leader.
/// The leader does not build after every commit. With catch-up re-sweeps
/// off, the owner's publish is the only way the index can advance.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_follower_indexes_the_branch_it_owns_once_novelty_reaches_the_threshold() {
    use fluree_db_consensus::raft::ownership::owner;
    use fluree_db_consensus::raft::state_machine::RefKey;

    init_test_tracing();
    let cluster = TestCluster::spawn_with_config(
        3,
        LivenessConfig::default(),
        ServerConfig {
            reindex_min_bytes: 512 * 1024,
            indexer_catchup_interval_secs: 0,
            ..Default::default()
        },
    )
    .await;
    cluster.bootstrap().await;
    let leader = cluster.current_leader().await.expect("leader");
    let voters: Vec<NodeId> = cluster.nodes.iter().map(|n| n.node_id).collect();
    let ledger = (0..)
        .map(|i| format!("raft/owned-{i}"))
        .find(|name| owner(&RefKey::new(name, "main"), &voters).is_some_and(|o| o != leader))
        .expect("some ledger is owned by a follower");
    let ledger_id = format!("{ledger}:main");
    let leader_node = cluster
        .nodes
        .iter()
        .find(|n| n.node_id == leader)
        .expect("leader is a node");

    cluster.create_ledger(leader, &ledger).await;
    for i in 0..5 {
        cluster
            .insert_subject(leader, &ledger, &format!("small-{i}"), "small")
            .await;
    }
    tokio::time::sleep(Duration::from_secs(3)).await;
    assert_eq!(
        replicated_heads(leader_node, &ledger_id).await,
        (5, 0),
        "small commits stay below the threshold, so nothing indexes them"
    );

    let filler = "x".repeat(200);
    let graph: Vec<_> = (0..4000)
        .map(|i| json!({"@id": format!("ex:big-{i}"), "ex:name": format!("{filler}{i}")}))
        .collect();
    let resp = cluster
        .client
        .post(format!("{}/v1/fluree/insert", cluster.public_url(leader)))
        .header("content-type", "application/json")
        .header("fluree-ledger", &ledger)
        .body(json!({"@context": {"ex": "http://example.org/"}, "@graph": graph}).to_string())
        .send()
        .await
        .expect("insert request");
    assert!(resp.status().is_success(), "{}", resp.status());

    // The owner indexes through the commit that crossed the threshold, not
    // the head its own replicated state held when the leader answered.
    let deadline = Instant::now() + DEFAULT_TIMEOUT;
    loop {
        let heads = replicated_heads(leader_node, &ledger_id).await;
        if heads == (6, 6) {
            break;
        }
        if Instant::now() >= deadline {
            let id = fluree_db_core::LedgerId::parse(&ledger_id).expect("ledger id");
            let mut indexers = Vec::new();
            for node in &cluster.nodes {
                let status = match node._state.fluree.indexer_handle() {
                    Some(handle) => format!("{:?}", handle.status(&id).await),
                    None => "no indexer".to_string(),
                };
                indexers.push((node.node_id, status));
            }
            panic!(
                "the owner's index never reached the large commit: {heads:?}; leader {leader}, \
                 indexers {indexers:?}"
            );
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}
