//! `fluree api map`, and a query through the source it makes, against a small
//! HTTP server of the test's own.

#![cfg(feature = "http")]

use std::io::{BufRead, BufReader, Write};
use std::net::TcpListener;

use assert_cmd::cargo_bin_cmd;
use assert_cmd::Command;
use predicates::prelude::*;
use tempfile::TempDir;

const MAPPING: &str = r#"{
  "version": 1,
  "@context": {"ex": "http://ex/"},
  "subject": {"@type": "ex:Payee"},
  "request": {"get": "/payees/{id}"},
  "node": {"@id": "http://ex/payee/{id}", "ex:status": "$.status"}
}"#;

/// Answers every request that carries the key with an active status, and any
/// other with 401.
fn serve() -> String {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let mut stream = stream.unwrap();
            let lines = BufReader::new(stream.try_clone().unwrap()).lines();
            let head: Vec<String> = lines
                .map_while(Result::ok)
                .take_while(|line| !line.is_empty())
                .collect();
            let known = head
                .iter()
                .any(|l| l.eq_ignore_ascii_case("x-api-key: from-the-environment"));
            let (status, body) = match known {
                true => ("200 OK", r#"{"status": "ACTIVE"}"#),
                false => ("401 Unauthorized", ""),
            };
            let _ = write!(
                stream,
                "HTTP/1.1 {status}\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                body.len()
            );
        }
    });
    format!("http://{address}")
}

fn fluree(dir: &TempDir) -> Command {
    let mut cmd = cargo_bin_cmd!("fluree");
    cmd.current_dir(dir.path());
    cmd.env("HOME", dir.path());
    cmd.env("NO_COLOR", "1");
    cmd.env("TEST_PAYEE_API_KEY", "from-the-environment");
    cmd
}

#[test]
fn a_mapped_api_answers_a_query_and_is_dropped() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("payees.json"), MAPPING).unwrap();
    fluree(&dir).arg("init").assert().success();
    fluree(&dir).args(["create", "payments"]).assert().success();
    let turtle = "<http://ex/payee/1> a <http://ex/Payee> ; <http://ex/name> \"Ada\" .";
    fluree(&dir)
        .args(["insert", "payments", turtle])
        .assert()
        .success();

    let base = serve();
    let map = |name: &str, more: &[&str]| {
        let mut cmd = fluree(&dir);
        cmd.args([
            "api",
            "map",
            name,
            "--base-url",
            &base,
            "--mapping",
            "payees.json",
        ]);
        cmd.args(more);
        cmd.assert()
    };
    map(
        "payee-api",
        &[
            "--ledger",
            "payments:main",
            "--ledger-policy",
            "--header-env",
            "X-Api-Key=TEST_PAYEE_API_KEY",
        ],
    )
    .success()
    .stdout(
        predicate::str::contains("Mapped API as graph source 'payee-api:main'")
            .and(predicate::str::contains("Mapping:     payees ("))
            .and(predicate::str::contains("Ledger:      payments:main")),
    );

    let query = "SELECT ?name ?status FROM <payments:main> FROM NAMED <payee-api:main> WHERE { \
                 ?payee <http://ex/name> ?name \
                 GRAPH <payee-api:main> { ?payee <http://ex/status> ?status } }";
    fluree(&dir)
        .args(["query", "--sparql", query])
        .assert()
        .success()
        .stdout(predicate::str::contains("Ada").and(predicate::str::contains("ACTIVE")));

    fluree(&dir)
        .args(["api", "list"])
        .assert()
        .success()
        .stdout(predicate::str::contains("payee-api").and(predicate::str::contains("API")));
    fluree(&dir)
        .args(["api", "info", "payee-api"])
        .assert()
        .success()
        .stdout(predicate::str::contains("TEST_PAYEE_API_KEY"));
    fluree(&dir)
        .args(["api", "drop", "payee-api", "--force"])
        .assert()
        .success();
    fluree(&dir)
        .args(["query", "--sparql", query])
        .assert()
        .failure();

    // The CLI's own queries are nobody's session.
    map(
        "own-api",
        &[
            "--ledger",
            "payments:main",
            "--session-header",
            "Authorization=Bearer {session.accessToken}",
        ],
    )
    .success();
    fluree(&dir)
        .args(["query", "--sparql", &query.replace("payee-api", "own-api")])
        .assert()
        .failure()
        .stderr(predicate::str::contains("needs `session.accessToken`"));

    for (more, why) in [
        (&[][..], "must name the ledger"),
        (&["--ledger-policy"][..], "--ledger <LEDGER>"),
        (
            &["--ledger", "payments", "--ledger-policy", "--model", "m"][..],
            "cannot be used with '--model",
        ),
        (
            &["--ledger", "payments", "--limit", "calls=3"][..],
            "no limit named 'calls'",
        ),
        (
            &["--ledger", "payments", "--header", "X-Api-Key"][..],
            "--header expects NAME=",
        ),
        (
            &["--ledger", "payments", "--session-header", "Authorization"][..],
            "--session-header expects NAME=",
        ),
        (
            &["--ledger", "payments", "--session-header", "X-Key=fixed"][..],
            "takes nothing from the session",
        ),
    ] {
        map("other", more)
            .failure()
            .stderr(predicate::str::contains(why));
    }
}
