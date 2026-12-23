//! `fluree api test`: what an author sees of a mapping, without a server, a
//! ledger or a call.

use std::path::PathBuf;

use assert_cmd::cargo::cargo_bin_cmd;
use predicates::prelude::*;

fn fixture(name: &str) -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../fluree-db-http/tests/fixtures")
        .join(name)
}

/// Runs in an empty directory, so nothing can depend on a project.
fn api(args: &[&str]) -> assert_cmd::assert::Assert {
    let dir = tempfile::tempdir().unwrap();
    cargo_bin_cmd!("fluree")
        .current_dir(dir.path())
        .arg("api")
        .args(args)
        .assert()
}

#[test]
fn prints_the_request_and_the_triples() {
    let (mapping, response) = (fixture("payee.json"), fixture("payee.response.json"));
    api(&[
        "test",
        mapping.to_str().unwrap(),
        "--response",
        response.to_str().unwrap(),
        "--input",
        "payeeId=8f2",
        "--input",
        "session.customerId=42",
    ])
    .success()
    .stdout(
        predicate::str::contains("payeeId             the subject's IRI")
            .and(predicate::str::contains(
                "GET /v1/payees/8f2\n  X-Customer: 42\n",
            ))
            .and(predicate::str::contains("Triples (10)"))
            .and(predicate::str::contains(
                "<https://example.org/pay#dailyLimit> \"3000.10\"^^",
            )),
    );

    let (mapping, response) = (
        fixture("transfers.json"),
        fixture("transfers.response.json"),
    );
    api(&[
        "test",
        mapping.to_str().unwrap(),
        "--response",
        response.to_str().unwrap(),
        "--input",
        "branch=0042",
        "--input",
        "account=7",
    ])
    .success()
    .stdout(
        predicate::str::contains("POST /v1/transfers/search")
            .and(predicate::str::contains(
                r#"{"account":{"branch":"0042","number":"7"}}"#,
            ))
            .and(predicate::str::contains("Triples (2)")),
    );
}

#[test]
fn says_what_is_still_needed() {
    let mapping = fixture("payee.json");
    let mapping = mapping.to_str().unwrap();
    api(&["test", mapping]).success().stdout(
        predicate::str::contains("The mapping is valid")
            .and(predicate::str::contains("--input payeeId=…"))
            .and(predicate::str::contains("new.uuid=").not()),
    );
    api(&["test", mapping, "--input", "payeeId=8f2"])
        .failure()
        .stderr(predicate::str::contains("--input session.customerId=…"));
    api(&["test", mapping, "--input", "payeId=8f2"])
        .failure()
        .stderr(predicate::str::contains(
            "no input 'payeId'; it has: payeeId,",
        ));
}

#[test]
fn a_fault_names_the_file_and_the_place() {
    let dir = tempfile::tempdir().unwrap();
    let mapping = dir.path().join("broken.json");
    std::fs::write(
        &mapping,
        r#"{"version": 1, "subject": "any", "request": {"get": "/p/{id}"},
            "node": {"@id": "http://ex.org/{id}", "http://ex.org/a": {"@value": "$.a b"}}}"#,
    )
    .unwrap();
    api(&["test", mapping.to_str().unwrap()]).failure().stderr(
        predicate::str::contains("broken.json: mapping, at `node > http://ex.org/a`")
            .and(predicate::str::contains("`['a b']`")),
    );
}

/// The library's message leaves the code out, since it may reach a caller who
/// may not see it. This one is for the mapping's author.
#[test]
fn a_code_that_is_not_listed_is_shown() {
    let dir = tempfile::tempdir().unwrap();
    let response = dir.path().join("wire.json");
    std::fs::write(
        &response,
        r#"{"data": {"status": {"code": "ACTIVE"}, "methods": [{"id": "m1", "type": "WIRE"}]}}"#,
    )
    .unwrap();
    api(&[
        "test",
        fixture("payee.json").to_str().unwrap(),
        "--response",
        response.to_str().unwrap(),
        "--input",
        "payeeId=8f2",
        "--input",
        "session.customerId=42",
    ])
    .failure()
    .stderr(
        predicate::str::contains("wire.json: response, at `$.data.methods[0].type`: is a code")
            .and(predicate::str::contains("`WIRE`")),
    );
}

#[test]
fn prints_the_schema() {
    api(&["schema"]).success().stdout(predicate::str::contains(
        "\"title\": \"Fluree API mapping, version 1\"",
    ));
}
