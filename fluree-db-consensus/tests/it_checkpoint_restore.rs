//! Checkpoints through real Raft and HTTP: taken from a cluster under write
//! load, and restored into new clusters. One caps its append requests at
//! 1 MiB and takes a member that joins afterwards; one restarts from a
//! compacted log part way through; one changes leader part way through.
//!
//! Each checkpoint holds one record larger than an append request, so a
//! restore that sent a record whole would stall the joining member's
//! catch-up.

#![cfg(feature = "raft")]

use fluree_db_consensus::raft::checkpoint::{
    self, checkpoint_digest, InstallError, NameServiceCheckpoint, PART_BYTES,
};
use fluree_db_consensus::raft::integration::{RaftBootstrapConfig, RaftIntegration};
use fluree_db_consensus::raft::state_machine::{
    CheckpointData, Command, NewLedger, Response, RestoreCommand, RestoreRefusal, VersionedJson,
};
use fluree_db_consensus::raft::{ClusterNode, NodeId};
use fluree_db_consensus::{Raft, TypeConfig};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;

const APPEND_LIMIT: usize = 1024 * 1024;

async fn eventually(what: &str, mut check: impl AsyncFnMut() -> bool) {
    for _ in 0..3_000 {
        if check().await {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("timed out waiting for {what}");
}

struct Node {
    id: NodeId,
    integration: Arc<RaftIntegration>,
    member: ClusterNode,
    /// Base URL of the node's cluster admin routes.
    admin: String,
    server: tokio::task::JoinHandle<()>,
    dir: tempfile::TempDir,
}

/// A node serving its Raft routes, with append requests capped at
/// [`APPEND_LIMIT`] when `capped`.
async fn start(id: NodeId, capped: bool) -> Node {
    start_in(id, capped, tempfile::tempdir().expect("raft dir")).await
}

async fn start_in(id: NodeId, capped: bool, dir: tempfile::TempDir) -> Node {
    let mut config = RaftBootstrapConfig::new(id, dir.path());
    if capped {
        config
            .network_config
            .transport
            .append_entries_max_body_bytes = APPEND_LIMIT;
    }
    let integration = Arc::new(RaftIntegration::bootstrap(config).await.expect("bootstrap"));
    let app = integration.private_router();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let port = listener.local_addr().expect("addr").port();
    let server = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    let member = ClusterNode::new(
        format!("http://127.0.0.1:{port}/raft"),
        format!("http://127.0.0.1:{port}"),
    );
    Node {
        id,
        integration,
        member,
        admin: format!("http://127.0.0.1:{port}/cluster"),
        server,
        dir,
    }
}

/// Stop `node` and start it again over its Raft directory.
async fn restart(node: Node) -> Node {
    let Node {
        id,
        integration,
        server,
        dir,
        ..
    } = node;
    integration.raft.shutdown().await.expect("shutdown");
    server.abort();
    drop(integration);
    let node = start_in(id, false, dir).await;
    eventually("the restarted node to lead", async || {
        node.integration.raft.current_leader().await == Some(id)
    })
    .await;
    node
}

async fn lead_alone(node: &Node) {
    node.integration
        .raft
        .initialize(BTreeMap::from([(node.id, node.member.clone())]))
        .await
        .expect("initialize");
    eventually("self-election", async || {
        node.integration.raft.current_leader().await == Some(node.id)
    })
    .await;
}

fn create_ledger(name: &str) -> Command {
    Command::CreateLedger(NewLedger {
        ledger_id: name.into(),
        branch: "main".into(),
        created_at_millis: 1_000,
    })
}

async fn write(raft: &Raft<TypeConfig>, command: RestoreCommand) -> (Response, u64) {
    let written = raft
        .client_write(Command::Restore(command))
        .await
        .expect("restore command");
    (written.data, written.log_id.index)
}

/// Every ledger a checkpoint holds was created at or before its source
/// entry, and every ledger created by then is in it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_checkpoint_under_write_load_is_the_state_at_its_entry() {
    let source = start(1, false).await;
    lead_alone(&source).await;

    let raft = Arc::clone(&source.integration.raft);
    let writer = tokio::spawn(async move {
        let mut created = Vec::new();
        for n in 0..300 {
            let name = format!("load-{n}/db");
            let written = raft
                .client_write(create_ledger(&name))
                .await
                .expect("create ledger");
            created.push((name, written.log_id.index));
        }
        created
    });
    let mut checkpoints = Vec::new();
    while !writer.is_finished() {
        checkpoints.push(
            checkpoint::capture(&source.integration.shared_state)
                .await
                .expect("capture"),
        );
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    let created = writer.await.expect("writer");
    assert!(checkpoints.len() > 3, "captures must overlap the writes");

    for checkpoint in checkpoints {
        let held: BTreeSet<&str> = checkpoint
            .data
            .ledgers
            .iter()
            .map(|(name, _)| name.as_str())
            .collect();
        let by_then: BTreeSet<&str> = created
            .iter()
            .filter(|(_, index)| *index <= checkpoint.source.index)
            .map(|(name, _)| name.as_str())
            .collect();
        assert_eq!(held, by_then, "at {:?}", checkpoint.source);
    }
}

/// A checkpoint file of a real capture, with one dropped-ledger record of
/// about `record_bytes` added.
async fn checkpoint_file(id: NodeId, record_bytes: usize) -> Vec<u8> {
    let source = start(id, false).await;
    lead_alone(&source).await;
    for name in ["restored/db", "other/db"] {
        source
            .integration
            .raft
            .client_write(create_ledger(name))
            .await
            .expect("create ledger");
    }
    let mut taken = checkpoint::capture(&source.integration.shared_state)
        .await
        .expect("capture");
    let record = format!(
        r#"{{"name":"gone/db","note":"{}"}}"#,
        "x".repeat(record_bytes)
    );
    taken.data.dropped.push((
        "i-gone".into(),
        VersionedJson {
            version: 1,
            json: Some(record),
        },
    ));
    let file = taken.to_json();
    assert_eq!(NameServiceCheckpoint::from_json(&file).unwrap(), taken);
    file
}

/// `file`'s data as a group that installed it at `log_index` holds it.
fn installed_at(file: &[u8], log_index: u64) -> CheckpointData {
    let mut data = NameServiceCheckpoint::from_json(file).unwrap().data;
    for (_, entry) in &mut data.refs {
        entry.last_advanced_index = log_index;
    }
    for (_, ledger) in &mut data.ledgers {
        ledger.created_index = log_index;
    }
    data
}

async fn installed(node: &Node) -> Option<CheckpointData> {
    let state = node.integration.shared_state.read().await.clone();
    state.restore.restored.as_ref()?;
    Some(CheckpointData::capture(state).unwrap())
}

/// The parts `node` has staged.
async fn staged(node: &Node) -> Option<BTreeSet<u32>> {
    let state = node.integration.shared_state.read().await;
    let staging = state.restore.staging.as_ref()?;
    Some(staging.received.keys().copied().collect())
}

/// Begin restoring `file` and stage the first half of its parts, as an
/// install stopped part way does: the parts staged, and the log index of
/// the last.
async fn stage_first_half(
    raft: &Raft<TypeConfig>,
    operation: &str,
    file: &[u8],
) -> (BTreeSet<u32>, u64) {
    let pieces: Vec<&[u8]> = file.chunks(PART_BYTES).collect();
    assert!(pieces.len() >= 4, "{} parts", pieces.len());
    let begin = RestoreCommand::Begin {
        operation: operation.into(),
        digest: checkpoint_digest(file),
        parts: pieces.len() as u32,
    };
    let (response, mut last) = write(raft, begin).await;
    assert_eq!(
        response,
        Response::RestoreStaging {
            received: Vec::new()
        }
    );
    let half = pieces.len() / 2;
    for (number, piece) in pieces.into_iter().enumerate().take(half) {
        let part = RestoreCommand::Part {
            operation: operation.into(),
            number: number as u32,
            bytes: piece.to_vec(),
        };
        last = write(raft, part).await.1;
    }
    ((0..half as u32).collect(), last)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_restore_larger_than_an_append_request_reaches_a_joining_member() {
    let file = checkpoint_file(1, 5 * APPEND_LIMIT).await;

    // The new cluster: one voter, which receives the restore.
    let first = start(11, true).await;
    lead_alone(&first).await;
    let raft = &first.integration.raft;

    // A restore stopped part way resumes, and only with its own file.
    stage_first_half(raft, "restore-1", &file).await;
    let mut other = NameServiceCheckpoint::from_json(&file).unwrap();
    other.data.ledgers.pop();
    assert!(matches!(
        checkpoint::install(raft, "restore-1", &other.to_json()).await,
        Err(InstallError::Refused(RestoreRefusal::OtherCheckpoint))
    ));
    let committed = checkpoint::install(raft, "restore-1", &file)
        .await
        .expect("install");
    assert_eq!(
        checkpoint::install(raft, "restore-1", &file)
            .await
            .expect("install again"),
        committed,
        "a repeated install reports the first commit"
    );
    let expected = installed_at(&file, committed);
    assert!(
        installed(&first).await == Some(expected.clone()),
        "the restored member holds the checkpoint"
    );

    // A member joining afterwards catches up across the whole restore.
    let second = start(12, true).await;
    // A part too large for an append request would stall the catch-up
    // for good.
    tokio::time::timeout(Duration::from_secs(60), async {
        raft.add_learner(12, second.member.clone(), true)
            .await
            .expect("add learner");
        raft.change_membership([11, 12], false)
            .await
            .expect("change membership");
        while installed(&second).await.is_none() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the joining member catches up across the restore");
    assert!(
        installed(&second).await == Some(expected),
        "the joining member holds the checkpoint"
    );

    // And the group goes on taking writes.
    let written = raft
        .client_write(create_ledger("after/db"))
        .await
        .expect("a write after the restore");
    assert!(matches!(written.data, Response::Created { .. }));
}

/// The parts staged before a stop come back from the snapshot alone: the
/// log that staged them is compacted away.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_restore_resumes_after_a_restart_from_a_compacted_log() {
    let file = checkpoint_file(2, 2 * APPEND_LIMIT).await;
    let node = start(31, false).await;
    lead_alone(&node).await;
    let raft = &node.integration.raft;
    let (half, last) = stage_first_half(raft, "restore-1", &file).await;

    raft.trigger().snapshot().await.expect("snapshot");
    eventually("the snapshot", async || {
        raft.metrics()
            .borrow()
            .snapshot
            .is_some_and(|id| id.index >= last)
    })
    .await;
    let through = raft.metrics().borrow().snapshot.expect("a snapshot").index;
    raft.trigger().purge_log(through).await.expect("purge");
    eventually("the purge", async || {
        raft.metrics()
            .borrow()
            .purged
            .is_some_and(|id| id.index >= last)
    })
    .await;

    let node = restart(node).await;
    assert_eq!(staged(&node).await, Some(half), "staged across the restart");
    let committed = checkpoint::install(&node.integration.raft, "restore-1", &file)
        .await
        .expect("the install resumes");
    assert!(installed(&node).await == Some(installed_at(&file, committed)));
}

/// The next leader holds what the last one staged, and every member
/// installs the same data.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_restore_resumes_on_the_next_leader() {
    let file = checkpoint_file(3, 2 * APPEND_LIMIT).await;
    let nodes = [
        start(21, false).await,
        start(22, false).await,
        start(23, false).await,
    ];
    let [first, next, other] = &nodes;
    lead_alone(first).await;
    let raft = &first.integration.raft;
    for node in [next, other] {
        raft.add_learner(node.id, node.member.clone(), true)
            .await
            .expect("add learner");
    }
    raft.change_membership([21, 22, 23], false)
        .await
        .expect("change membership");
    let (half, _) = stage_first_half(raft, "restore-1", &file).await;

    // The leader goes quiet, and the member meant to lead next is elected.
    raft.runtime_config().elect(false);
    raft.runtime_config().heartbeat(false);
    other.integration.raft.runtime_config().elect(false);
    eventually("a new leader", async || {
        let led = next.integration.raft.metrics().borrow().current_leader;
        let deposed = raft.metrics().borrow().current_leader != Some(21);
        led == Some(22) && deposed
    })
    .await;
    eventually("the parts staged on the new leader", async || {
        staged(next).await.as_ref() == Some(&half)
    })
    .await;

    let committed = checkpoint::install(&next.integration.raft, "restore-1", &file)
        .await
        .expect("the install resumes on the new leader");
    let expected = installed_at(&file, committed);
    for node in &nodes {
        eventually("every member to install the checkpoint", async || {
            installed(node).await.is_some()
        })
        .await;
        assert!(
            installed(node).await == Some(expected.clone()),
            "member {} holds the checkpoint",
            node.id
        );
    }
}

/// The admin routes take a checkpoint on the leader and install it into an
/// empty group; a member that does not lead names the leader.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_admin_routes_take_a_checkpoint_and_restore_it() {
    use fluree_db_consensus::raft::checkpoint::{Restored, CHECKPOINT_PATH, RESTORE_PATH};
    let http = reqwest::Client::new();
    let source = start(51, false).await;
    lead_alone(&source).await;
    for name in ["first/db", "second/db"] {
        source
            .integration
            .raft
            .client_write(create_ledger(name))
            .await
            .expect("create ledger");
    }
    let learner = start(52, false).await;
    source
        .integration
        .raft
        .add_learner(52, learner.member.clone(), true)
        .await
        .expect("add learner");

    let taken = http
        .get(format!("{}{CHECKPOINT_PATH}", source.admin))
        .send()
        .await
        .expect("checkpoint");
    assert_eq!(taken.status(), reqwest::StatusCode::OK);
    let file = taken.bytes().await.expect("body").to_vec();
    let checkpoint = NameServiceCheckpoint::from_json(&file).expect("a checkpoint file");
    let ledgers: Vec<&str> = checkpoint
        .data
        .ledgers
        .iter()
        .map(|(name, _)| name.as_str())
        .collect();
    assert_eq!(ledgers, ["first/db", "second/db"]);

    let elsewhere = http
        .get(format!("{}{CHECKPOINT_PATH}", learner.admin))
        .send()
        .await
        .expect("checkpoint from a learner");
    assert_eq!(elsewhere.status(), reqwest::StatusCode::MISDIRECTED_REQUEST);
    assert!(elsewhere.text().await.unwrap().contains("try node 51"));

    let target = start(61, false).await;
    lead_alone(&target).await;
    let restore = |node: &Node| {
        http.post(format!("{}{RESTORE_PATH}?operation=restore-1", node.admin))
            .body(file.clone())
            .send()
    };
    let answer = restore(&target).await.expect("restore");
    assert_eq!(answer.status(), reqwest::StatusCode::OK);
    let Restored { log_index } = answer.json().await.expect("answer");
    let again: Restored = restore(&target)
        .await
        .expect("restore again")
        .json()
        .await
        .expect("answer");
    assert_eq!(
        again.log_index, log_index,
        "a repeat reports the first commit"
    );
    assert!(installed(&target).await == Some(installed_at(&file, log_index)));

    let refused = restore(&source).await.expect("restore into the source");
    assert_eq!(refused.status(), reqwest::StatusCode::CONFLICT);
    assert!(refused.text().await.unwrap().contains("holds data"));
}
