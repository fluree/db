//! Commands sent through a `fluree server run` on the project's storage,
//! rather than opening that storage beside it.
#![cfg(all(feature = "server", unix))]

use assert_cmd::cargo_bin_cmd;
use assert_cmd::Command;
use predicates::prelude::*;
use std::fs::File;
use std::net::TcpListener;
use std::path::Path;
use std::process::{Child, Stdio};
use std::time::{Duration, Instant};
use tempfile::TempDir;

/// A `fluree server run` child in a project directory.
struct ProjectServer {
    child: Child,
    base: String,
    log: std::path::PathBuf,
}

impl ProjectServer {
    /// Start in `project` with `extra` server flags, and wait for `/health`.
    async fn start(project: &Path, extra: &[&str]) -> Self {
        let addr = {
            let probe = TcpListener::bind("127.0.0.1:0").unwrap();
            probe.local_addr().unwrap()
        };
        let log = project.join(format!("server-{}.log", addr.port()));
        let log_file = File::create(&log).unwrap();
        let mut cmd = std::process::Command::new(env!("CARGO_BIN_EXE_fluree"));
        cmd.args(["server", "run", "--listen-addr"])
            .arg(addr.to_string())
            .args(extra)
            .current_dir(project)
            .env("HOME", project)
            .stdin(Stdio::null())
            .stdout(Stdio::from(log_file.try_clone().unwrap()))
            .stderr(Stdio::from(log_file));
        clear_fluree_env(&mut cmd);
        let mut server = Self {
            child: cmd.spawn().unwrap(),
            base: format!("http://{addr}"),
            log,
        };

        let deadline = Instant::now() + Duration::from_secs(60);
        loop {
            if let Some(status) = server.child.try_wait().unwrap() {
                panic!("server exited early ({status}):\n{}", server.output());
            }
            let health = reqwest::get(format!("{}/health", server.base)).await;
            let meta = project.join(".fluree").join("server.meta.json");
            if health.is_ok_and(|r| r.status().is_success()) && meta.exists() {
                return server;
            }
            assert!(
                Instant::now() < deadline,
                "server never became healthy:\n{}",
                server.output()
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    fn output(&self) -> String {
        std::fs::read_to_string(&self.log).unwrap_or_default()
    }

    async fn has_ledger(&self, ledger: &str) -> bool {
        reqwest::get(format!("{}/v1/fluree/exists/{ledger}", self.base))
            .await
            .unwrap()
            .text()
            .await
            .unwrap()
            .contains("true")
    }
}

impl Drop for ProjectServer {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn clear_fluree_env(cmd: &mut std::process::Command) {
    for (var, _) in std::env::vars_os() {
        let name = var.to_string_lossy();
        if name.starts_with("FLUREE_") || name.starts_with("XDG_") {
            cmd.env_remove(&var);
        }
    }
}

fn fluree(project: &Path) -> Command {
    let mut cmd = cargo_bin_cmd!("fluree");
    cmd.current_dir(project)
        .env("HOME", project)
        .env("NO_COLOR", "1");
    for (var, _) in std::env::vars_os() {
        let name = var.to_string_lossy();
        if name.starts_with("FLUREE_") || name.starts_with("XDG_") {
            cmd.env_remove(&var);
        }
    }
    cmd
}

fn project() -> TempDir {
    let dir = TempDir::new().unwrap();
    fluree(dir.path()).arg("init").assert().success();
    dir
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn create_and_use_go_through_the_server() {
    let dir = project();
    let server = ProjectServer::start(dir.path(), &[]).await;

    fluree(dir.path())
        .args(["create", "people"])
        .assert()
        .success()
        .stderr(predicate::str::contains("routing through local server"));
    assert!(
        server.has_ledger("people:main").await,
        "{}",
        server.output()
    );

    fluree(dir.path())
        .args(["use", "people"])
        .assert()
        .success()
        .stderr(predicate::str::contains("routing through local server"));
    fluree(dir.path())
        .args([
            "insert",
            r#"{"@id": "http://example.org/a", "http://example.org/n": 1}"#,
        ])
        .assert()
        .success()
        .stderr(predicate::str::contains("routing through local server"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_server_on_other_storage_is_not_routed_to() {
    let dir = project();
    let elsewhere = TempDir::new().unwrap();
    let elsewhere_path = elsewhere.path().to_string_lossy().to_string();
    let _server = ProjectServer::start(dir.path(), &["--storage-path", &elsewhere_path]).await;

    fluree(dir.path())
        .arg("list")
        .assert()
        .success()
        .stderr(predicate::str::contains("not this project's"))
        .stderr(predicate::str::contains("routing through local server").not());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_command_that_meets_the_servers_lock_is_told_why_at_once() {
    let dir = project();
    let _server = ProjectServer::start(dir.path(), &[]).await;
    fluree(dir.path())
        .args(["create", "people"])
        .assert()
        .success();

    let started = Instant::now();
    fluree(dir.path())
        .args(["--direct", "query", "people", "SELECT * WHERE { ?s ?p ?o }"])
        .assert()
        .failure()
        .stderr(predicate::str::contains("drop --direct"));
    fluree(dir.path())
        .args(["verify", "people"])
        .assert()
        .failure()
        .stderr(predicate::str::contains("does not go through a server yet"));
    assert!(
        started.elapsed() < Duration::from_secs(20),
        "a server's lock was waited for"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_connection_query_without_an_active_ledger_goes_through_the_server() {
    let dir = project();
    let _server = ProjectServer::start(dir.path(), &[]).await;
    fluree(dir.path())
        .args(["create", "people"])
        .assert()
        .success();
    std::fs::remove_file(dir.path().join(".fluree").join("active")).unwrap();

    fluree(dir.path())
        .args([
            "query",
            "--connection",
            "SELECT * FROM <people:main> WHERE { ?s ?p ?o }",
        ])
        .assert()
        .success()
        .stderr(predicate::str::contains("routing through local server"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_relative_server_storage_path_is_routed_to_from_a_subdirectory() {
    let dir = project();
    let _server = ProjectServer::start(dir.path(), &["--storage-path", ".fluree/storage"]).await;
    let sub = dir.path().join("sub");
    std::fs::create_dir(&sub).unwrap();

    fluree(&sub)
        .env("HOME", dir.path())
        .arg("list")
        .assert()
        .success()
        .stderr(predicate::str::contains("routing through local server"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_graph_source_the_server_holds_wins_over_a_tracked_remote_of_its_name() {
    let dir = project();
    let storage = dir.path().join(".fluree").join("storage");
    {
        let fluree = fluree_db_api::FlureeBuilder::file(storage.to_string_lossy().to_string())
            .without_indexing()
            .build()
            .unwrap();
        fluree
            .publisher()
            .unwrap()
            .publish_graph_source(
                "shared",
                "main",
                fluree_db_nameservice::GraphSourceType::R2rml,
                "{}",
                &[],
            )
            .await
            .unwrap();
    }
    let shared = fluree_db_api::LedgerId::parse("shared:main").unwrap();
    fluree_db_cli::config::TomlSyncConfigStore::new(dir.path().join(".fluree"))
        .add_tracked(fluree_db_cli::config::TrackedLedgerConfig {
            local_alias: shared.clone(),
            remote: "origin".to_string(),
            remote_alias: shared,
            mode: Default::default(),
        })
        .unwrap();
    let _server = ProjectServer::start(dir.path(), &[]).await;

    fluree(dir.path())
        .args(["query", "shared", "SELECT * WHERE { ?s ?p ?o }"])
        .assert()
        .stderr(predicate::str::contains("routing through local server"));
}

/// Sorted N-Triples lines of a CONSTRUCT over everything in `ledger`.
fn statements_of(project: &Path, ledger: &str) -> Vec<String> {
    let out = fluree(project)
        .args([
            "query",
            ledger,
            "--format",
            "nt",
            "CONSTRUCT { ?s ?p ?o } WHERE { ?s ?p ?o }",
        ])
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let mut lines: Vec<String> = String::from_utf8(out.stdout)
        .unwrap()
        .lines()
        .filter(|l| !l.trim().is_empty())
        .map(str::to_string)
        .collect();
    lines.sort();
    lines
}

/// Through the server, an RDF/XML file goes as `application/rdf+xml` on
/// insert, upsert and sync and lands what its Turtle twin lands, and a
/// CONSTRUCT comes back as graph text by `Accept`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rdf_xml_writes_and_graph_text_go_through_the_server() {
    let dir = project();
    std::fs::write(
        dir.path().join("pets.owl"),
        include_str!("fixtures/pets.owl"),
    )
    .unwrap();
    std::fs::write(
        dir.path().join("pets.rdf"),
        include_str!("fixtures/pets.owl"),
    )
    .unwrap();
    std::fs::write(
        dir.path().join("pets.ttl"),
        include_str!("fixtures/pets.ttl"),
    )
    .unwrap();
    let server = ProjectServer::start(dir.path(), &[]).await;

    for ledger in ["ttl", "ins", "ups", "syn"] {
        fluree(dir.path())
            .args(["create", ledger])
            .assert()
            .success();
    }
    for (verb, ledger, file) in [
        ("insert", "ttl", "pets.ttl"),
        ("insert", "ins", "pets.owl"),
        ("upsert", "ups", "pets.owl"),
        ("sync", "syn", "pets.rdf"),
    ] {
        fluree(dir.path())
            .args([verb, ledger, "-f", file])
            .assert()
            .success()
            .stderr(predicate::str::contains("routing through local server"))
            .stderr(predicate::str::contains("converted").not());
    }

    let expected = statements_of(dir.path(), "ttl");
    assert!(expected.len() >= 10, "{expected:#?}\n{}", server.output());
    for ledger in ["ins", "ups", "syn"] {
        assert_eq!(statements_of(dir.path(), ledger), expected, "{ledger}");
    }

    let xml = fluree(dir.path())
        .args([
            "query",
            "ins",
            "--format",
            "rdfxml",
            "PREFIX ex: <http://example.org/>\nCONSTRUCT { ?s ex:name ?n } WHERE { ?s ex:name ?n }",
        ])
        .output()
        .unwrap();
    assert!(xml.status.success());
    assert!(
        String::from_utf8_lossy(&xml.stdout).contains("rdf:RDF"),
        "{}",
        String::from_utf8_lossy(&xml.stdout)
    );
}

/// Four people, three of whom a stored datalog rule derives as
/// `ex:HighEarner`, so a budget of one fact caps the run.
const EARNERS: &str = r#"@prefix ex: <http://example.org/> .
@prefix f: <https://ns.flur.ee/db#> .
ex:p0 ex:name "P0" ; ex:salary 150000 .
ex:p1 ex:name "P1" ; ex:salary 250000 .
ex:p2 ex:name "P2" ; ex:salary 300000 .
ex:p3 ex:name "P3" ; ex:salary 400000 .
ex:highEarnerRule f:rule "PREFIX ex: <http://example.org/> CONSTRUCT { ?p a ex:HighEarner } WHERE { ?p ex:salary ?s FILTER(?s > 200000) }"^^f:sparql ."#;

/// `--track` with `--format csv` / `tsv` against a server: the CLI sends the
/// tracking headers with `Accept: text/csv`, writes the body as the untracked
/// query writes it, and prints the tally the server put in the `x-fdb-*`
/// headers on its stderr footer, a capped reasoning run included. The CLI
/// refused the combination before the server could answer it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_tracked_csv_query_through_the_server_prints_the_tally() {
    let dir = project();
    let _server = ProjectServer::start(dir.path(), &[]).await;
    fluree(dir.path())
        .args(["create", "earners"])
        .assert()
        .success();
    fluree(dir.path())
        .args(["insert", "-e", EARNERS])
        .assert()
        .success();

    let run = |args: &[&str]| {
        let out = fluree(dir.path()).args(args).output().unwrap();
        let stderr = String::from_utf8(out.stderr).unwrap();
        assert!(out.status.success(), "{args:?}: {stderr}");
        assert!(stderr.contains("routing through local server"), "{stderr}");
        (String::from_utf8(out.stdout).unwrap(), stderr)
    };
    let select = "SELECT ?n ?s WHERE { ?p <http://example.org/name> ?n ; \
                  <http://example.org/salary> ?s } ORDER BY ?n";
    for format in ["csv", "tsv"] {
        let (untracked, _) = run(&["query", "--sparql", "--format", format, "-e", select]);
        let (tracked, footer) = run(&[
            "query", "--sparql", "--format", format, "--track", "-e", select,
        ]);
        assert_eq!(
            tracked, untracked,
            "{format}: stdout is the untracked output"
        );
        assert!(untracked.contains("P3"), "{format}: {untracked}");
        assert!(
            footer.contains("fuel ") && footer.contains("time "),
            "{format}: {footer}"
        );
    }

    let names = "PREFIX ex: <http://example.org/>\n\
                 SELECT ?n WHERE { ?p a ex:HighEarner ; ex:name ?n } ORDER BY ?n";
    let capped = format!("# PRAGMA reasoning: datalog\n# PRAGMA reasoning-max-facts: 1\n{names}");
    let (_, footer) = run(&[
        "query", "--sparql", "--format", "csv", "--track", "-e", &capped,
    ]);
    assert!(
        footer.contains("reasoning capped (facts): results may be incomplete"),
        "{footer}"
    );
    let complete = format!("# PRAGMA reasoning: datalog\n{names}");
    let (_, footer) = run(&[
        "query", "--sparql", "--format", "csv", "--track", "-e", &complete,
    ]);
    assert!(!footer.contains("reasoning capped"), "{footer}");
}

/// A JSON-LD query through the server in `--format csv` / `tsv`: the CLI
/// asks the ledger route for the text (which serves JSON-LD CSV and TSV as
/// it does SPARQL's), tracked or not, and a tracked run's footer carries the
/// tally from the `x-fdb-*` headers, a capped reasoning run included. The
/// CLI refused JSON-LD there as SPARQL-only. With `--at` it still refuses,
/// saying why: the server answers a time-pinned JSON-LD query in JSON only.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_jsonld_csv_query_through_the_server_is_answered_in_csv() {
    let dir = project();
    let _server = ProjectServer::start(dir.path(), &[]).await;
    fluree(dir.path())
        .args(["create", "jsonld-csv"])
        .assert()
        .success();
    fluree(dir.path())
        .args(["insert", "-e", EARNERS])
        .assert()
        .success();

    let run = |args: &[&str]| {
        let out = fluree(dir.path()).args(args).output().unwrap();
        let stderr = String::from_utf8(out.stderr).unwrap();
        assert!(out.status.success(), "{args:?}: {stderr}");
        assert!(stderr.contains("routing through local server"), "{stderr}");
        (String::from_utf8(out.stdout).unwrap(), stderr)
    };
    let select = r#"{"@context": {"ex": "http://example.org/"}, "select": ["?n", "?s"],
                     "where": {"@id": "?p", "ex:name": "?n", "ex:salary": "?s"}, "orderBy": "?n"}"#;
    for (format, header) in [("csv", "n,s"), ("tsv", "n\ts")] {
        let (untracked, footer) = run(&["query", "--jsonld", "--format", format, "-e", select]);
        assert_eq!(
            untracked.lines().next(),
            Some(header),
            "{format}: {untracked}"
        );
        assert_eq!(untracked.lines().count(), 5, "{format}: {untracked}");
        assert!(untracked.contains("P3"), "{format}: {untracked}");
        assert!(!footer.contains("fuel "), "{format}: untracked: {footer}");
        let (tracked, footer) = run(&[
            "query", "--jsonld", "--format", format, "--track", "-e", select,
        ]);
        assert_eq!(
            tracked, untracked,
            "{format}: stdout is the untracked output"
        );
        assert!(
            footer.contains("fuel ") && footer.contains("time "),
            "{format}: {footer}"
        );
    }

    let names = |budget: &str| {
        format!(
            r#"{{"@context": {{"ex": "http://example.org/"}}, "select": ["?n"],
                "where": {{"@id": "?p", "@type": "ex:HighEarner", "ex:name": "?n"}},
                "reasoning": "datalog"{budget}}}"#
        )
    };
    let (_, footer) = run(&[
        "query",
        "--jsonld",
        "--format",
        "csv",
        "--track",
        "-e",
        &names(r#", "reasoningBudget": {"maxFacts": 1}"#),
    ]);
    assert!(
        footer.contains("reasoning capped (facts): results may be incomplete"),
        "{footer}"
    );
    let (rows, footer) = run(&[
        "query",
        "--jsonld",
        "--format",
        "csv",
        "--track",
        "-e",
        &names(""),
    ]);
    assert!(!footer.contains("reasoning capped"), "{footer}");
    assert_eq!(
        rows.lines().count(),
        4,
        "the header and three earners: {rows}"
    );

    // No route answers a query pinned to a time in CSV or TSV, in either
    // language, so both are refused before a request is sent.
    let sparql = "PREFIX ex: <http://example.org/> SELECT ?n WHERE { ?p ex:name ?n }";
    for (what, args) in [
        (
            "jsonld",
            [
                "query", "--jsonld", "--format", "csv", "--at", "1", "-e", select,
            ],
        ),
        (
            "sparql",
            [
                "query", "--sparql", "--format", "csv", "--at", "1", "-e", sparql,
            ],
        ),
    ] {
        let out = fluree(dir.path()).args(args).output().unwrap();
        let stderr = String::from_utf8(out.stderr).unwrap();
        assert!(!out.status.success(), "{what}: {stderr}");
        assert!(
            stderr.contains("--at is not supported on remote ledgers"),
            "{what}: {stderr}"
        );
    }
}

/// #1833's ledger: `ex:secret` is hidden by a required view policy only an
/// `ex:Admin` identity passes, everything else is allowed, and
/// `ex:userIdentity` selects both policies through `f:policyClass`.
const BUG_REPRO: &str = r#"{
  "@context": {"f": "https://ns.flur.ee/db#", "ex": "http://example.org/"},
  "@graph": [
    {"@id": "ex:alice", "ex:name": "Alice", "ex:secret": "alice-ssn-123"},
    {"@id": "ex:bob",   "ex:name": "Bob",   "ex:secret": "bob-ssn-456"},
    {"@id": "ex:hide-secret", "@type": ["f:AccessPolicy", "ex:TestPolicy"],
     "f:required": true, "f:onProperty": [{"@id": "ex:secret"}],
     "f:action": [{"@id": "f:view"}],
     "f:query": {"@type": "https://ns.flur.ee/db#sparql",
                 "@value": "ASK { $identity a <http://example.org/Admin> }"}},
    {"@id": "ex:allow-all", "@type": ["f:AccessPolicy", "ex:TestPolicy"],
     "f:action": [{"@id": "f:view"}], "f:allow": true},
    {"@id": "ex:adminIdentity", "@type": "ex:Admin",
     "f:policyClass": [{"@id": "ex:TestPolicy"}]},
    {"@id": "ex:userIdentity", "f:policyClass": [{"@id": "ex:TestPolicy"}]}
  ]
}"#;

const AS_USER: [&str; 4] = [
    "--as",
    "http://example.org/userIdentity",
    "--policy-class",
    "http://example.org/TestPolicy",
];

/// #2534 through a server: a query that names another ledger goes to the
/// connection route (`POST /query`), which used to carry none of the policy
/// flags, so `--as` / `--policy-class` previewed the token's own view and
/// `--no-default-allow` read everything. Every route now carries them, and the
/// tracking flags too.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn policy_and_tracking_flags_reach_the_server_on_every_query_route() {
    let dir = project();
    let server = ProjectServer::start(dir.path(), &[]).await;
    for (ledger, data) in [
        ("bug-repro", BUG_REPRO),
        (
            "people",
            r#"{"@context":{"ex":"http://example.org/"},"@graph":[
                {"@id":"ex:Alice","ex:name":"Alice"},{"@id":"ex:Bob","ex:name":"Bob"}]}"#,
        ),
    ] {
        fluree(dir.path())
            .args(["create", ledger])
            .assert()
            .success();
        fluree(dir.path())
            .args(["insert", "-l", ledger, "-e", data])
            .assert()
            .success()
            .stderr(predicate::str::contains("routing through local server"));
    }

    let run = |query: &str, format: &str, flags: &[&str]| {
        let out = fluree(dir.path())
            .args([
                "query",
                "bug-repro",
                format,
                "--format",
                "json",
                "-e",
                query,
            ])
            .args(flags)
            .output()
            .unwrap();
        let stderr = String::from_utf8_lossy(&out.stderr).to_string();
        assert!(
            out.status.success(),
            "{query} {flags:?}: {stderr}\n{}",
            server.output()
        );
        assert!(stderr.contains("routing through local server"), "{stderr}");
        (String::from_utf8(out.stdout).unwrap(), stderr)
    };
    let sparql = |from: &str| {
        format!(
            "PREFIX ex: <http://example.org/> SELECT ?name ?secret {from} \
             WHERE {{ ?s ex:name ?name . OPTIONAL {{ ?s ex:secret ?secret }} }}"
        )
    };
    let both = sparql("FROM <bug-repro:main> FROM <people:main>");

    // Controls: unrestricted, the secret reads on both routes.
    let (control, _) = run(&both, "--sparql", &[]);
    assert!(control.contains("alice-ssn-123"), "control: {control}");

    // The single-ledger route always applied the flags.
    let (single, _) = run(&sparql(""), "--sparql", &AS_USER);
    assert!(
        single.contains("Alice") && !single.contains("ssn-"),
        "{single}"
    );

    // The connection route: SPARQL FROM, a JSON-LD from list, --connection.
    let (across, _) = run(&both, "--sparql", &AS_USER);
    assert!(
        across.contains("Alice") && !across.contains("ssn-"),
        "{across}"
    );

    let jsonld = r#"{"@context":{"ex":"http://example.org/"},"from":["bug-repro:main","people:main"],
        "select":["?name","?secret"],
        "where":[{"@id":"?s","ex:name":"?name"},["optional",{"@id":"?s","ex:secret":"?secret"}]]}"#;
    let (from_list, _) = run(jsonld, "--jsonld", &AS_USER);
    assert!(
        from_list.contains("Alice") && !from_list.contains("ssn-"),
        "{from_list}"
    );

    let mut connection = vec!["--connection"];
    connection.extend(AS_USER);
    let (forced, _) = run(&sparql("FROM <bug-repro:main>"), "--sparql", &connection);
    assert!(
        forced.contains("Alice") && !forced.contains("ssn-"),
        "{forced}"
    );

    // `--no-default-allow` with no matching policy reads nothing.
    let (denied, _) = run(
        &sparql("FROM <people:main>"),
        "--sparql",
        &[
            "--policy-class",
            "http://example.org/NoSuchPolicy",
            "--no-default-allow",
        ],
    );
    let denied: serde_json::Value = serde_json::from_str(&denied).unwrap();
    assert_eq!(
        denied
            .pointer("/results/bindings")
            .and_then(|b| b.as_array())
            .map(Vec::len),
        Some(0),
        "{denied}"
    );

    // Tracking on the connection route reports its tally.
    let (_, tracked) = run(&both, "--sparql", &["--track-fuel"]);
    assert!(tracked.contains(", fuel "), "{tracked}");

    // A body whose `opts` is null cannot shed the flags. The transport could
    // put nothing into it and the server reads it as "no options", so the
    // query ran with none and read the secret; a write committed past
    // `--no-default-allow`.
    let nulled = r#"{"@context":{"ex":"http://example.org/"},"select":["?name","?secret"],
        "where":[{"@id":"?s","ex:name":"?name"},["optional",{"@id":"?s","ex:secret":"?secret"}]],
        "opts":null}"#;
    let out = fluree(dir.path())
        .args([
            "query",
            "bug-repro",
            "--jsonld",
            "--format",
            "json",
            "-e",
            nulled,
        ])
        .args(AS_USER)
        .output()
        .unwrap();
    let stdout = String::from_utf8_lossy(&out.stdout);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        !out.status.success() && !stdout.contains("ssn-"),
        "a null opts shed --as: {stdout}"
    );
    assert!(
        stderr.contains("--as") && stderr.contains("null"),
        "{stderr}"
    );

    let out = fluree(dir.path())
        .args([
            "insert",
            "-l",
            "people",
            "--no-default-allow",
            "-e",
            r#"{"@context":{"ex":"http://example.org/"},"@graph":[{"@id":"ex:Mallory","ex:name":"Mallory"}],"opts":null}"#,
        ])
        .output()
        .unwrap();
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        !out.status.success(),
        "a null opts shed --no-default-allow on a write: {}",
        String::from_utf8_lossy(&out.stdout)
    );
    assert!(
        stderr.contains("--no-default-allow") && stderr.contains("null"),
        "{stderr}"
    );
}

/// Who has a secret, in both languages, for the CSV / TSV tests below.
const SECRETS: [(&str, &str); 2] = [
    (
        "--sparql",
        "PREFIX ex: <http://example.org/> SELECT ?name ?secret \
         WHERE { ?s ex:name ?name . OPTIONAL { ?s ex:secret ?secret } }",
    ),
    (
        "--jsonld",
        r#"{"@context":{"ex":"http://example.org/"},"select":["?name","?secret"],
            "where":[{"@id":"?s","ex:name":"?name"},["optional",{"@id":"?s","ex:secret":"?secret"}]]}"#,
    ),
];

/// The JSON-LD query of [`SECRETS`] with a null the policy flags disagree
/// with, and the flags and the flag its refusal names.
fn nulled_secrets() -> [(String, &'static [&'static str], &'static str); 3] {
    let with = |opts: &str| {
        let query = SECRETS[1].1.strip_suffix('}').unwrap();
        format!(r#"{query},"opts":{opts}}}"#)
    };
    [
        (with("null"), &AS_USER, "--as"),
        (with(r#"{"identity":null}"#), &AS_USER, "--as"),
        (
            with(r#"{"default-allow":null}"#),
            &["--no-default-allow"],
            "--no-default-allow",
        ),
    ]
}

/// The policy flags hold when a query is asked for in CSV or TSV through a
/// server. The ledger route serves neither under a policy, so each such
/// request is refused; none is answered without the policy. A null in the
/// query's `opts` cannot clear a flag there either.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn policy_flags_hold_on_a_csv_or_tsv_query_through_the_server() {
    let dir = project();
    let _server = ProjectServer::start(dir.path(), &[]).await;
    fluree(dir.path())
        .args(["create", "bug-repro"])
        .assert()
        .success();
    fluree(dir.path())
        .args(["insert", "-e", BUG_REPRO])
        .assert()
        .success()
        .stderr(predicate::str::contains("routing through local server"));

    let run = |language: &str, format: &str, query: &str, flags: &[&str]| {
        let out = fluree(dir.path())
            .args(["query", language, "--format", format, "-e", query])
            .args(flags)
            .output()
            .unwrap();
        (
            out.status.success(),
            String::from_utf8(out.stdout).unwrap(),
            String::from_utf8(out.stderr).unwrap(),
        )
    };
    for format in ["csv", "tsv"] {
        for (language, query) in SECRETS {
            for track in [&[][..], &["--track"]] {
                let what = format!("{language} {format} {track:?}");
                let (ok, stdout, stderr) = run(language, format, query, track);
                assert!(ok && stdout.contains("ssn-"), "{what}: control: {stderr}");

                for flags in [&AS_USER[..], &["--no-default-allow"]] {
                    let flags = [flags, track].concat();
                    let (ok, stdout, stderr) = run(language, format, query, &flags);
                    assert!(!ok, "{what} {flags:?}: {stdout}");
                    assert!(!stdout.contains("ssn-"), "{what} {flags:?}: {stdout}");
                    assert!(
                        stderr.contains("not supported for identity-scoped"),
                        "{what} {flags:?}: {stderr}"
                    );
                }
            }
        }
        for (query, flags, named) in nulled_secrets() {
            let (ok, stdout, stderr) = run("--jsonld", format, &query, flags);
            assert!(
                !ok && !stdout.contains("ssn-"),
                "{format} {query}: {stdout}"
            );
            assert!(
                stderr.contains(named) && stderr.contains("null"),
                "{format} {query}: {stderr}"
            );
        }
    }
}

/// The same locally, where CSV and TSV are answered under a policy: the rows
/// the policy shows, tracked or not, and a null cannot clear a flag.
#[test]
fn policy_flags_hold_on_a_local_csv_or_tsv_query() {
    let dir = project();
    fluree(dir.path())
        .args(["create", "bug-repro"])
        .assert()
        .success();
    fluree(dir.path())
        .args(["insert", "-e", BUG_REPRO])
        .assert()
        .success();

    let run = |language: &str, format: &str, query: &str, flags: &[&str]| {
        let out = fluree(dir.path())
            .args(["query", language, "--format", format, "-e", query])
            .args(flags)
            .output()
            .unwrap();
        (
            out.status.success(),
            String::from_utf8(out.stdout).unwrap(),
            String::from_utf8(out.stderr).unwrap(),
        )
    };
    for format in ["csv", "tsv"] {
        for (language, query) in SECRETS {
            for track in [&[][..], &["--track"]] {
                let what = format!("{language} {format} {track:?}");
                let (ok, stdout, stderr) = run(language, format, query, track);
                assert!(ok && stdout.contains("ssn-"), "{what}: control: {stderr}");

                let flags = [&AS_USER[..], track].concat();
                let (ok, stdout, stderr) = run(language, format, query, &flags);
                assert!(ok, "{what}: {stderr}");
                assert!(
                    stdout.contains("Alice") && !stdout.contains("ssn-"),
                    "{what}: {stdout}"
                );
            }
        }
        for (query, flags, named) in nulled_secrets() {
            let (ok, stdout, stderr) = run("--jsonld", format, &query, flags);
            assert!(
                !ok && !stdout.contains("ssn-"),
                "{format} {query}: {stdout}"
            );
            assert!(
                stderr.contains(named) && stderr.contains("null"),
                "{format} {query}: {stderr}"
            );
        }
    }
}

/// A tracked query on the connection route says when a reasoning budget cut
/// the run short, through a server and locally, as the ledger route does.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_tracked_connection_query_says_when_reasoning_was_capped() {
    for served in [true, false] {
        let dir = project();
        let _server = if served {
            Some(ProjectServer::start(dir.path(), &[]).await)
        } else {
            None
        };
        fluree(dir.path())
            .args(["create", "earners"])
            .assert()
            .success();
        fluree(dir.path())
            .args(["insert", "-e", EARNERS])
            .assert()
            .success();

        let sparql = |budget: &str| {
            format!(
                "# PRAGMA reasoning: datalog\n{budget}PREFIX ex: <http://example.org/>\n\
                 SELECT ?n FROM <earners:main> WHERE {{ ?p a ex:HighEarner ; ex:name ?n }}"
            )
        };
        let jsonld = |budget: &str| {
            format!(
                r#"{{"@context": {{"ex": "http://example.org/"}}, "from": "earners:main",
                    "select": ["?n"], "where": {{"@id": "?p", "@type": "ex:HighEarner", "ex:name": "?n"}},
                    "reasoning": "datalog"{budget}}}"#
            )
        };
        for (language, capped, complete) in [
            (
                "--sparql",
                sparql("# PRAGMA reasoning-max-facts: 1\n"),
                sparql(""),
            ),
            (
                "--jsonld",
                jsonld(r#", "reasoningBudget": {"maxFacts": 1}"#),
                jsonld(""),
            ),
        ] {
            for (query, is_capped) in [(capped, true), (complete, false)] {
                let what = format!("served {served}, {language}, capped {is_capped}");
                let out = fluree(dir.path())
                    .args(["query", "--connection", language, "--format", "json"])
                    .args(["--track", "-e", &query])
                    .output()
                    .unwrap();
                let footer = String::from_utf8(out.stderr).unwrap();
                assert!(out.status.success(), "{what}: {footer}");
                assert_eq!(
                    footer.contains("routing through local server"),
                    served,
                    "{what}: {footer}"
                );
                assert!(footer.contains("fuel "), "{what}: {footer}");
                assert_eq!(
                    footer.contains("reasoning capped (facts): results may be incomplete"),
                    is_capped,
                    "{what}: {footer}"
                );
            }
        }
    }
}
