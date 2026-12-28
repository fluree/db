//! `fluree server` as a member of a Raft cluster, configured each way an
//! operator can: flags, environment variables, and the project's config file.
#![cfg(all(feature = "server", feature = "raft", unix))]

use serde_json::{json, Value};
use std::fs::File;
use std::net::{SocketAddr, TcpListener};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output, Stdio};
use std::time::{Duration, Instant};
use tempfile::TempDir;

const LEDGER: &str = "cluster:main";

fn free_addr() -> SocketAddr {
    TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
}

/// `fluree <args>` in `cwd`, seeing none of the caller's Fluree settings.
fn fluree(cwd: &Path, home: &Path, args: &[&str]) -> Command {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_fluree"));
    for (var, _) in std::env::vars_os() {
        let name = var.to_string_lossy();
        if name.starts_with("FLUREE_") || name.starts_with("XDG_") {
            cmd.env_remove(&var);
        }
    }
    cmd.args(args)
        .current_dir(cwd)
        .env("HOME", home)
        .stdin(Stdio::null());
    cmd
}

fn run(cmd: &mut Command) -> Output {
    let out = cmd.output().unwrap();
    assert!(
        out.status.success(),
        "{cmd:?}: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    out
}

/// One member: a project directory of its own, over the shared store.
struct Member {
    id: u64,
    project: TempDir,
    home: PathBuf,
    client: SocketAddr,
    raft: SocketAddr,
    /// The process, unless `fluree server start` detached it.
    child: Option<Child>,
}

impl Member {
    fn new(id: u64, home: &Path) -> Self {
        let project = TempDir::new().unwrap();
        run(&mut fluree(project.path(), home, &["init"]));
        Self {
            id,
            project,
            home: home.to_path_buf(),
            client: free_addr(),
            raft: free_addr(),
            child: None,
        }
    }

    fn log(&self) -> PathBuf {
        self.project.path().join("run.log")
    }

    fn raft_storage(&self) -> PathBuf {
        self.project.path().join("raft")
    }

    fn server(&self, action: &str, shared: &Path) -> Command {
        let mut cmd = fluree(self.project.path(), &self.home, &["server", action]);
        let log = File::create(self.log()).unwrap();
        cmd.arg("--listen-addr")
            .arg(self.client.to_string())
            .arg("--storage-path")
            .arg(shared)
            .stdout(log.try_clone().unwrap())
            .stderr(log);
        cmd
    }

    fn with_flags(mut self, shared: &Path) -> Self {
        let mut cmd = self.server("run", shared);
        cmd.args(["--", "--raft-enabled", "--raft-node-id"])
            .arg(self.id.to_string())
            .arg("--raft-storage-path")
            .arg(self.raft_storage())
            .arg("--raft-listen-addr")
            .arg(self.raft.to_string());
        self.child = Some(cmd.spawn().unwrap());
        self
    }

    fn with_env(mut self, shared: &Path) -> Self {
        let mut cmd = self.server("run", shared);
        cmd.env("FLUREE_RAFT_ENABLED", "true")
            .env("FLUREE_RAFT_NODE_ID", self.id.to_string())
            .env("FLUREE_RAFT_STORAGE_PATH", self.raft_storage())
            .env("FLUREE_RAFT_LISTEN_ADDR", self.raft.to_string());
        self.child = Some(cmd.spawn().unwrap());
        self
    }

    /// `[server.raft]` in the project's config, run by `server start`.
    fn with_config_file(self, shared: &Path) -> Self {
        let config = self.project.path().join(".fluree/config.toml");
        let mut text = std::fs::read_to_string(&config).unwrap();
        text.push_str(&format!(
            "\n[server.raft]\nenabled = true\nnode_id = {}\nstorage_path = {:?}\nlisten_addr = \"{}\"\n",
            self.id,
            self.raft_storage(),
            self.raft,
        ));
        std::fs::write(&config, text).unwrap();
        assert!(self.server("start", shared).status().unwrap().success());
        self
    }

    fn admin(&self) -> String {
        format!("http://{}", self.raft)
    }

    fn rpc(&self) -> String {
        format!("http://{}/raft", self.raft)
    }

    fn url(&self, path: &str) -> String {
        format!("http://{}{path}", self.client)
    }

    async fn ready(&self) {
        let deadline = Instant::now() + Duration::from_secs(60);
        while reqwest::get(format!("{}/cluster/status", self.admin()))
            .await
            .is_err()
        {
            assert!(
                Instant::now() < deadline,
                "member {} never served its Raft listener:\n{}\n{}",
                self.id,
                std::fs::read_to_string(self.log()).unwrap_or_default(),
                std::fs::read_to_string(self.project.path().join(".fluree/server.log"))
                    .unwrap_or_default(),
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    async fn names(&self) -> Value {
        let resp = reqwest::Client::new()
            .post(self.url(&format!("/v1/fluree/query/{LEDGER}")))
            .header("content-type", "application/sparql-query")
            .body("SELECT ?name WHERE { ?s <http://example.org/name> ?name }")
            .send()
            .await
            .unwrap();
        resp.json().await.unwrap_or(Value::Null)
    }
}

impl Drop for Member {
    fn drop(&mut self) {
        match self.child.take() {
            Some(mut child) => {
                let _ = child.kill();
                let _ = child.wait();
            }
            None => {
                let _ = fluree(
                    self.project.path(),
                    &self.home,
                    &["server", "stop", "--force"],
                )
                .output();
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn members_configured_each_way_form_one_cluster() {
    let home = TempDir::new().unwrap();
    let shared = TempDir::new().unwrap();
    let members = [
        Member::new(1, home.path()).with_flags(shared.path()),
        Member::new(2, home.path()).with_env(shared.path()),
        Member::new(3, home.path()).with_config_file(shared.path()),
    ];
    for member in &members {
        member.ready().await;
    }

    let cluster = |args: &[&str]| run(&mut fluree(home.path(), home.path(), args));
    let [seed, joining @ ..] = &members;
    let leader = seed.admin();
    cluster(&[
        "cluster",
        "init",
        "--addr",
        &leader,
        "--node-id",
        "1",
        "--raft-url",
        &seed.rpc(),
        "--client-url",
        &seed.url(""),
    ]);
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let status: Value = reqwest::get(format!("{leader}/cluster/status"))
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        if status["current_leader"] == json!(1) {
            break;
        }
        assert!(Instant::now() < deadline, "the seed never led: {status}");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    for member in joining {
        cluster(&[
            "cluster",
            "add",
            "--leader",
            &leader,
            "--node-id",
            &member.id.to_string(),
            "--raft-url",
            &member.rpc(),
            "--client-url",
            &member.url(""),
        ]);
    }
    cluster(&[
        "cluster",
        "promote",
        "--leader",
        &leader,
        "--members",
        "1,2,3",
    ]);

    // Each write goes to a follower, which forwards it to the leader.
    let client = reqwest::Client::new();
    let resp = client
        .post(members[1].url("/v1/fluree/create"))
        .json(&json!({ "ledger": LEDGER }))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 201, "{}", resp.text().await.unwrap());
    let resp = client
        .post(members[2].url(&format!("/v1/fluree/insert/{LEDGER}")))
        .json(&json!({
            "@context": { "ex": "http://example.org/" },
            "@id": "ex:alice",
            "ex:name": "Alice"
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200, "{}", resp.text().await.unwrap());

    // Every member serves it from its own replica.
    for member in &members {
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            let names = member.names().await;
            if names.to_string().contains("Alice") {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "member {} never saw the write: {names}",
                member.id
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }
}

/// The project's own `.fluree/storage`, where any other server keeps its data
/// when none is named, would give each member a store the others never see.
#[test]
fn a_member_that_names_no_shared_storage_is_refused() {
    let home = TempDir::new().unwrap();
    let project = TempDir::new().unwrap();
    run(&mut fluree(project.path(), home.path(), &["init"]));
    let raft = project.path().join("raft");

    for action in ["run", "start"] {
        let mut child = fluree(project.path(), home.path(), &["server", action])
            .env("FLUREE_RAFT_ENABLED", "true")
            .env("FLUREE_RAFT_NODE_ID", "1")
            .env("FLUREE_RAFT_STORAGE_PATH", &raft)
            .env("FLUREE_RAFT_LISTEN_ADDR", free_addr().to_string())
            .env("FLUREE_LISTEN_ADDR", free_addr().to_string())
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        // Accepting it would run a server; don't wait on one.
        let deadline = Instant::now() + Duration::from_secs(60);
        while child.try_wait().unwrap().is_none() {
            if Instant::now() >= deadline {
                let _ = child.kill();
                panic!("`server {action}` ran without shared storage");
            }
            std::thread::sleep(Duration::from_millis(50));
        }
        let out = child.wait_with_output().unwrap();
        if out.status.success() {
            let stop = ["server", "stop", "--force"];
            let _ = fluree(project.path(), home.path(), &stop).output();
            panic!("`server {action}` started without shared storage");
        }
        let err = String::from_utf8_lossy(&out.stderr);
        assert!(err.contains("shared storage"), "{action}: {err}");
        assert!(!raft.exists(), "{action} opened a Raft log");
    }
}
