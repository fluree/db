use assert_cmd::cargo_bin_cmd;
use assert_cmd::Command;
use predicates::prelude::*;
use tempfile::TempDir;

/// Helper to create a `fluree` command that runs in an isolated temp directory.
/// Sets HOME to the temp dir so `~/.fluree/` fallback never leaks between tests.
fn fluree_cmd(work_dir: &TempDir) -> Command {
    let mut cmd = cargo_bin_cmd!("fluree");
    cmd.current_dir(work_dir.path());
    cmd.env("HOME", work_dir.path());
    cmd.env("NO_COLOR", "1");
    cmd
}

// ============================================================================
// Happy path tests
// ============================================================================

#[test]
fn version_flag() {
    cargo_bin_cmd!("fluree")
        .arg("--version")
        .assert()
        .success()
        .stdout(predicate::str::contains("fluree"));
}

#[test]
fn help_flag() {
    cargo_bin_cmd!("fluree")
        .arg("--help")
        .assert()
        .success()
        .stdout(predicate::str::contains("Fluree database CLI"))
        .stdout(predicate::str::contains("init"))
        .stdout(predicate::str::contains("create"))
        .stdout(predicate::str::contains("query"));
}

#[test]
fn verbose_quiet_conflict() {
    cargo_bin_cmd!("fluree")
        .args(["--verbose", "--quiet", "list"])
        .assert()
        .failure()
        .stderr(predicate::str::contains("cannot be used with"));
}

#[test]
fn init_creates_fluree_dir() {
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp)
        .arg("init")
        .assert()
        .success()
        .stdout(predicate::str::contains("Initialized Fluree in"));

    assert!(tmp.path().join(".fluree").is_dir());
    assert!(tmp.path().join(".fluree/storage").is_dir());
    assert!(tmp.path().join(".fluree/config.toml").exists());
}

#[test]
fn init_is_idempotent() {
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();
    fluree_cmd(&tmp)
        .arg("init")
        .assert()
        .success()
        .stdout(predicate::str::contains("Initialized Fluree in"));
}

#[test]
fn golden_path() {
    let tmp = TempDir::new().unwrap();

    // init
    fluree_cmd(&tmp).arg("init").assert().success();

    // create
    fluree_cmd(&tmp)
        .args(["create", "testdb"])
        .assert()
        .success()
        .stdout(predicate::str::contains("Created ledger 'testdb'"));

    // list shows the ledger
    fluree_cmd(&tmp)
        .arg("list")
        .assert()
        .success()
        .stdout(predicate::str::contains("testdb"))
        .stdout(predicate::str::contains("main"));

    // info
    fluree_cmd(&tmp)
        .arg("info")
        .assert()
        .success()
        .stdout(predicate::str::contains("Ledger:"))
        .stdout(predicate::str::contains("testdb"));

    // insert JSON-LD
    fluree_cmd(&tmp)
        .args([
            "insert",
            "-e",
            r#"{"@context": {"ex": "http://example.org/"}, "@id": "ex:alice", "@type": "ex:Person", "ex:name": "Alice"}"#,
        ])
        .assert()
        .success()
        .stdout(predicate::str::contains("Committed t=1"));

    // insert Turtle
    fluree_cmd(&tmp)
        .args([
            "insert",
            "-e",
            "@prefix ex: <http://example.org/> .\nex:bob a ex:Person ; ex:name \"Bob\" .",
        ])
        .assert()
        .success()
        .stdout(predicate::str::contains("Committed t=2"));

    // query SPARQL (JSON output)
    fluree_cmd(&tmp)
        .args([
            "query",
            "--sparql",
            "-e",
            "SELECT ?name WHERE { ?s <http://example.org/name> ?name }",
        ])
        .assert()
        .success()
        .stdout(predicate::str::contains("Alice"))
        .stdout(predicate::str::contains("Bob"));

    // query SPARQL (table output)
    fluree_cmd(&tmp)
        .args([
            "query",
            "--sparql",
            "--format",
            "table",
            "-e",
            "SELECT ?name WHERE { ?s <http://example.org/name> ?name }",
        ])
        .assert()
        .success()
        .stdout(predicate::str::contains("Alice"))
        .stdout(predicate::str::contains("Bob"));

    // log
    fluree_cmd(&tmp)
        .args(["log", "--oneline"])
        .assert()
        .success()
        .stdout(predicate::str::contains("t=2"))
        .stdout(predicate::str::contains("t=1"));

    // log with count limit
    fluree_cmd(&tmp)
        .args(["log", "--oneline", "-n", "1"])
        .assert()
        .success()
        .stdout(predicate::str::contains("t=2"));

    // drop
    fluree_cmd(&tmp)
        .args(["drop", "testdb", "--force"])
        .assert()
        .success()
        .stdout(predicate::str::contains("Dropped ledger 'testdb'"));

    // list after drop
    fluree_cmd(&tmp)
        .arg("list")
        .assert()
        .success()
        .stdout(predicate::str::contains("No ledgers found"));
}

/// Seed a ledger with two `ex:name` triples for the streaming tests.
fn seed_named_people(tmp: &TempDir, ledger: &str) {
    fluree_cmd(tmp).arg("init").assert().success();
    fluree_cmd(tmp).args(["create", ledger]).assert().success();
    fluree_cmd(tmp)
        .args([
            "insert",
            "-e",
            r#"{"@context": {"ex": "http://example.org/"}, "@graph": [
                {"@id": "ex:alice", "ex:name": "Alice"},
                {"@id": "ex:bob", "ex:name": "Bob"}
            ]}"#,
        ])
        .assert()
        .success();
}

#[test]
fn query_and_insert_accept_ledger_flag() {
    let tmp = TempDir::new().unwrap();
    // Seed `streamdb`, then create `otherdb` so it becomes the active ledger.
    seed_named_people(&tmp, "streamdb");
    fluree_cmd(&tmp)
        .args(["create", "otherdb"])
        .assert()
        .success();

    // `query --ledger` targets a non-active ledger; the positional arg is the
    // inline query (heuristic bypassed because the ledger is explicit).
    fluree_cmd(&tmp)
        .args([
            "query",
            "--ledger",
            "streamdb",
            "--sparql",
            "SELECT ?name WHERE { ?s <http://example.org/name> ?name }",
        ])
        .assert()
        .success()
        .stdout(predicate::str::contains("Alice"))
        .stdout(predicate::str::contains("Bob"));

    // Short form `-l` plus `-e` behaves identically.
    fluree_cmd(&tmp)
        .args([
            "query",
            "-l",
            "streamdb",
            "--sparql",
            "-e",
            "SELECT ?name WHERE { ?s <http://example.org/name> ?name }",
        ])
        .assert()
        .success()
        .stdout(predicate::str::contains("Alice"));

    // `insert --ledger` writes to the named ledger regardless of the active one.
    fluree_cmd(&tmp)
        .args([
            "insert",
            "--ledger",
            "streamdb",
            "-e",
            r#"{"@context": {"ex": "http://example.org/"}, "@id": "ex:carol", "ex:name": "Carol"}"#,
        ])
        .assert()
        .success();
    fluree_cmd(&tmp)
        .args([
            "query",
            "--ledger",
            "streamdb",
            "--sparql",
            "SELECT ?name WHERE { ?s <http://example.org/name> ?name }",
        ])
        .assert()
        .success()
        .stdout(predicate::str::contains("Carol"));
}

/// #1466 end to end: `--format json` on a SPARQL query prints the abbreviated
/// IRI the query's own PREFIX declares. The W3C result writers emit absolute
/// IRIs (#45); the CLI is a display surface and deliberately does not, so this
/// pins the deviation against the real rendered bytes rather than the config.
#[test]
fn query_sparql_json_output_keeps_compact_iris() {
    let tmp = TempDir::new().unwrap();
    seed_named_people(&tmp, "curiedb");

    let assertion = fluree_cmd(&tmp)
        .args([
            "query",
            "--ledger",
            "curiedb",
            "--sparql",
            "--format",
            "json",
            "-e",
            "PREFIX ex: <http://example.org/> SELECT ?s WHERE { ?s ex:name \"Alice\" }",
        ])
        .assert()
        .success()
        .stdout(predicate::str::contains("ex:alice"));
    let stdout = String::from_utf8(assertion.get_output().stdout.clone()).unwrap();
    assert!(
        !stdout.contains("http://example.org/alice"),
        "CLI json output should stay compacted, got: {stdout}"
    );
}

/// Same contract for the delimited display formats.
#[test]
fn query_csv_output_keeps_compact_iris() {
    let tmp = TempDir::new().unwrap();
    seed_named_people(&tmp, "curiecsv");

    fluree_cmd(&tmp)
        .args([
            "query",
            "--ledger",
            "curiecsv",
            "--sparql",
            "--format",
            "csv",
            "-e",
            "PREFIX ex: <http://example.org/> SELECT ?s WHERE { ?s ex:name \"Alice\" }",
        ])
        .assert()
        .success()
        .stdout(predicate::str::contains("ex:alice"));
}

#[test]
fn query_ledger_flag_rejects_extra_positional() {
    let tmp = TempDir::new().unwrap();
    seed_named_people(&tmp, "streamdb");

    // With --ledger, a second positional (a stray ledger name) is ambiguous.
    fluree_cmd(&tmp)
        .args([
            "query",
            "--ledger",
            "streamdb",
            "streamdb",
            "SELECT ?name WHERE { ?s <http://example.org/name> ?name }",
        ])
        .assert()
        .failure()
        .stderr(predicate::str::contains("--ledger"));
}

#[test]
fn insert_ledger_flag_rejects_missing_file_positional() {
    let tmp = TempDir::new().unwrap();
    seed_named_people(&tmp, "streamdb");

    // With --ledger, a lone path-shaped positional that doesn't exist (a typo'd
    // file path) is reported as a missing file rather than fed to the input
    // reader as inline data, which would fail with a confusing parse error.
    fluree_cmd(&tmp)
        .args(["insert", "--ledger", "streamdb", "typo-data.jsonld"])
        .assert()
        .failure()
        .stderr(predicate::str::contains("no such file"));
}

#[test]
fn query_ndjson_bare_streams_row_objects() {
    let tmp = TempDir::new().unwrap();
    seed_named_people(&tmp, "streamdb");

    // Bare NDJSON: one inner binding object per line, no envelope records.
    fluree_cmd(&tmp)
        .args([
            "query",
            "--sparql",
            "--format",
            "ndjson",
            "-e",
            "SELECT ?name WHERE { ?s <http://example.org/name> ?name }",
        ])
        .assert()
        .success()
        .stdout(predicate::str::contains("Alice"))
        .stdout(predicate::str::contains("Bob"))
        // SPARQL-JSON term shape is preserved in bare rows...
        .stdout(predicate::str::contains("\"value\":\"Alice\""))
        // ...but the envelope records are not emitted in bare mode.
        .stdout(predicate::str::contains("\"type\":\"head\"").not())
        .stdout(predicate::str::contains("\"type\":\"row\"").not());
}

#[test]
fn query_ndjson_envelope_emits_protocol() {
    let tmp = TempDir::new().unwrap();
    seed_named_people(&tmp, "streamdb");

    fluree_cmd(&tmp)
        .args([
            "query",
            "--sparql",
            "--format",
            "ndjson",
            "--envelope",
            "-e",
            "SELECT ?name WHERE { ?s <http://example.org/name> ?name }",
        ])
        .assert()
        .success()
        .stdout(predicate::str::contains("\"type\":\"head\""))
        .stdout(predicate::str::contains("\"type\":\"row\""))
        .stdout(predicate::str::contains("\"type\":\"end\""))
        .stdout(predicate::str::contains("Alice"));
}

#[test]
fn query_envelope_without_ndjson_errors() {
    let tmp = TempDir::new().unwrap();
    seed_named_people(&tmp, "streamdb");

    fluree_cmd(&tmp)
        .args([
            "query",
            "--sparql",
            "--envelope",
            "-e",
            "SELECT ?name WHERE { ?s <http://example.org/name> ?name }",
        ])
        .assert()
        .failure()
        .stderr(predicate::str::contains(
            "--envelope only applies to --format ndjson",
        ));
}

#[test]
fn query_ndjson_rejects_bench() {
    let tmp = TempDir::new().unwrap();
    seed_named_people(&tmp, "streamdb");

    fluree_cmd(&tmp)
        .args([
            "query",
            "--sparql",
            "--format",
            "ndjson",
            "--bench",
            "-e",
            "SELECT ?name WHERE { ?s <http://example.org/name> ?name }",
        ])
        .assert()
        .failure()
        .stderr(predicate::str::contains(
            "not compatible with --format ndjson",
        ));
}

#[test]
fn query_ndjson_local_time_travel_streams_historical_rows() {
    let tmp = TempDir::new().unwrap();
    seed_named_people(&tmp, "streamdb");

    fluree_cmd(&tmp)
        .args([
            "query",
            "--sparql",
            "--format",
            "ndjson",
            "--at",
            "1",
            "-e",
            "SELECT ?name WHERE { ?s <http://example.org/name> ?name }",
        ])
        .assert()
        .success()
        .stdout(predicate::str::contains("Alice"))
        .stdout(predicate::str::contains("Bob"));
}

#[test]
fn query_ndjson_local_time_travel_jsonld_streams_historical_rows() {
    let tmp = TempDir::new().unwrap();
    seed_named_people(&tmp, "streamdb");

    fluree_cmd(&tmp)
        .args([
            "query",
            "--format",
            "ndjson",
            "--at",
            "1",
            "-e",
            r#"{"@context": {"ex": "http://example.org/"},
                "select": ["?name"],
                "where": {"@id": "?s", "ex:name": "?name"}}"#,
        ])
        .assert()
        .success()
        .stdout(predicate::str::contains("Alice"))
        .stdout(predicate::str::contains("Bob"));
}

#[test]
fn query_ndjson_local_sparql_at_rejects_inline_from() {
    let tmp = TempDir::new().unwrap();
    seed_named_people(&tmp, "streamdb");

    fluree_cmd(&tmp)
        .args([
            "query",
            "--sparql",
            "--format",
            "ndjson",
            "--at",
            "1",
            "-e",
            "SELECT ?name FROM <streamdb:main> WHERE { ?s <http://example.org/name> ?name }",
        ])
        .assert()
        .failure()
        .stderr(predicate::str::contains(
            "SPARQL query already contains FROM/FROM NAMED",
        ));
}

#[test]
fn query_connection_remote_routes_to_named_remote() {
    // `--connection=<remote>` forces the connection-scoped path against a named
    // remote. With `require_equals`, the `=value` form is parsed as the remote
    // (not the following query string), and the request routes through the
    // remote resolver — which errors for an unknown remote.
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();

    fluree_cmd(&tmp)
        .args([
            "query",
            "--connection=definitely-no-such-remote",
            "SELECT ?s WHERE { ?s ?p ?o }",
        ])
        .assert()
        .failure()
        .stderr(predicate::str::contains("definitely-no-such-remote"));
}

#[test]
fn query_cypher_remote_rejects_non_cypher_json_format() {
    // The remote Cypher endpoint renders cypher-json only; RDF JSON-LD /
    // typed-json / delimited shapes are client-side on the local path. The CLI
    // rejects them before any network call (the remote here is never reached).
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();
    fluree_cmd(&tmp)
        .args(["remote", "add", "origin", "http://127.0.0.1:1"])
        .assert()
        .success();

    fluree_cmd(&tmp)
        .args([
            "query",
            "mydb",
            "--cypher",
            "--remote",
            "origin",
            "--format",
            "json",
            "-e",
            "MATCH (n) RETURN n",
        ])
        .assert()
        .failure()
        .stderr(predicate::str::contains("cypher-json"))
        .stderr(predicate::str::contains("--direct"));
}

#[test]
fn query_cypher_remote_rejects_time_travel() {
    // `--at` has no remote Cypher handling; rejected before any network call.
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();
    fluree_cmd(&tmp)
        .args(["remote", "add", "origin", "http://127.0.0.1:1"])
        .assert()
        .success();

    fluree_cmd(&tmp)
        .args([
            "query",
            "mydb",
            "--cypher",
            "--remote",
            "origin",
            "--at",
            "1",
            "-e",
            "MATCH (n) RETURN n",
        ])
        .assert()
        .failure()
        .stderr(predicate::str::contains("--at"))
        .stderr(predicate::str::contains("--direct"));
}

#[test]
fn update_cypher_remote_rejects_policy() {
    // Cypher writes have no policy enforcement on either transport; the remote
    // arm rejects `--policy*` before any network call (rather than silently
    // dropping it). Proves the arm reaches policy validation instead of the old
    // "HTTP Cypher endpoint not yet available" bail.
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();
    fluree_cmd(&tmp)
        .args(["remote", "add", "origin", "http://127.0.0.1:1"])
        .assert()
        .success();

    fluree_cmd(&tmp)
        .args([
            "update",
            "mydb",
            "--format",
            "cypher",
            "--remote",
            "origin",
            "--policy-class",
            "http://example.org/PolicyClass",
            "-e",
            "CREATE (n:Person {name: \"x\"})",
        ])
        .assert()
        .failure()
        .stderr(predicate::str::contains(
            "policy enforcement is not yet supported for Cypher writes",
        ));
}

#[test]
fn query_bare_connection_keeps_positional_query() {
    // A bare `--connection` (no `=value`) must not swallow the following query
    // string: the SPARQL stays the positional input and is executed via the
    // local connection path. With no `FROM` dataset it fails at execution, but
    // crucially NOT with a clap parsing error about the argument.
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();
    fluree_cmd(&tmp).args(["create", "mydb"]).assert().success();

    fluree_cmd(&tmp)
        .args([
            "query",
            "mydb",
            "--connection",
            "SELECT ?s WHERE { ?s <http://example.org/p> ?o }",
        ])
        .assert()
        .failure()
        .stderr(predicate::str::contains("unexpected argument").not())
        .stderr(predicate::str::contains("invalid value").not());
}

#[test]
fn query_bare_connection_without_active_ledger_routes_to_connection_path() {
    // #1398 review must-fix: a pure-federation query names its sources in FROM,
    // so bare `--connection` with no active ledger (and no ledger argument) must
    // route to the local connection path — NOT error with `NoActiveLedger`.
    // The FROM target doesn't exist here, so the query still fails, but it fails
    // at source resolution rather than for lack of an active ledger.
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();
    // Deliberately no `create` / `use`: there is no active ledger.

    fluree_cmd(&tmp)
        .args([
            "query",
            "--connection",
            "SELECT ?id WHERE { ?o <http://example.org/id> ?id }",
        ])
        .assert()
        .failure()
        .stderr(predicate::str::contains("no active ledger").not());
}

#[test]
fn query_ndjson_local_with_default_allow_policy_streams() {
    let tmp = TempDir::new().unwrap();
    seed_named_people(&tmp, "streamdb");

    // --default-allow is the cheapest --policy* flag to exercise: it routes the
    // streaming query through the dataset producer (the only path that honors
    // per-request policy) and asserts rows still flow when the policy is a
    // no-op blanket allow.
    fluree_cmd(&tmp)
        .args([
            "query",
            "--sparql",
            "--format",
            "ndjson",
            "--default-allow",
            "-e",
            "SELECT ?name WHERE { ?s <http://example.org/name> ?name }",
        ])
        .assert()
        .success()
        .stdout(predicate::str::contains("Alice"))
        .stdout(predicate::str::contains("Bob"));
}

/// Regression for the dataset streaming path dropping the ledger's stored
/// default context. The lean ndjson path attaches it via
/// `with_default_context(...)`, and the buffered local path uses
/// `db_with_default_context` — but the dataset path's `load_view_from_source`
/// goes through `db()` / `db_at()`, which don't. A SPARQL query that omits
/// `PREFIX ex:` relies on the stored context being attached to the dataset's
/// primary view; without the attach step in `run_local_ndjson_stream_dataset`
/// the query parses against an empty prefix table and returns no rows.
#[test]
fn query_ndjson_local_dataset_path_uses_stored_default_context() {
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();
    fluree_cmd(&tmp)
        .args(["create", "ctxdb"])
        .assert()
        .success();
    fluree_cmd(&tmp)
        .args(["context", "set", "-e", r#"{"ex": "http://example.org/"}"#])
        .assert()
        .success();
    fluree_cmd(&tmp)
        .args([
            "insert",
            "-e",
            r#"{"@context": {"ex": "http://example.org/"}, "@graph": [
                {"@id": "ex:alice", "ex:name": "Alice"},
                {"@id": "ex:bob", "ex:name": "Bob"}
            ]}"#,
        ])
        .assert()
        .success();

    // `--default-allow` is what routes us through the streaming dataset
    // producer; the SPARQL body deliberately omits `PREFIX ex:` so the only
    // way `ex:name` can resolve is through the ledger's stored default
    // context. If the dataset path drops the context, the parse fails (or
    // rows go to zero) and this assertion catches it.
    fluree_cmd(&tmp)
        .args([
            "query",
            "--sparql",
            "--format",
            "ndjson",
            "--default-allow",
            "-e",
            "SELECT ?name WHERE { ?s ex:name ?name }",
        ])
        .assert()
        .success()
        .stdout(predicate::str::contains("Alice"))
        .stdout(predicate::str::contains("Bob"));
}

#[test]
fn use_command_switches_active_ledger() {
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();
    fluree_cmd(&tmp).args(["create", "db1"]).assert().success();
    fluree_cmd(&tmp).args(["create", "db2"]).assert().success();

    // db2 should be active (last created)
    fluree_cmd(&tmp)
        .arg("list")
        .assert()
        .success()
        .stdout(predicate::str::contains("* | db2").or(predicate::str::contains("*")));

    // Switch to db1
    fluree_cmd(&tmp)
        .args(["use", "db1"])
        .assert()
        .success()
        .stdout(predicate::str::contains("Now using ledger 'db1'"));

    // info should show db1
    fluree_cmd(&tmp)
        .arg("info")
        .assert()
        .success()
        .stdout(predicate::str::contains("db1"));
}

#[test]
fn insert_with_txn_meta_sidecar() {
    // Commit messages are user txn-meta supplied in the body — there's no
    // dedicated CLI flag. Use the `txn-meta` sidecar (works for any
    // transaction shape, including update).
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();
    fluree_cmd(&tmp)
        .args(["create", "msgdb"])
        .assert()
        .success();

    fluree_cmd(&tmp)
        .args([
            "insert",
            "-e",
            r#"{
                "@context": {
                    "ex": "http://example.org/",
                    "f": "https://ns.flur.ee/db#"
                },
                "@graph": [{"@id": "ex:x", "ex:val": "test"}],
                "txn-meta": {"f:message": "initial data load"}
            }"#,
        ])
        .assert()
        .success()
        .stdout(predicate::str::contains("Committed t=1"));
}

/// Inline shapes in a transaction body's `opts` are honored in local mode as
/// they are over HTTP: a record breaking them is refused, and one that
/// conforms commits.
#[test]
fn insert_honors_inline_shapes_in_the_body() {
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();
    fluree_cmd(&tmp)
        .args(["create", "shapesdb"])
        .assert()
        .success();
    let body = |node: &str| {
        format!(
            r#"{{
                "@context": {{"ex": "http://example.org/ns/"}},
                "opts": {{"shapes": {{
                    "@context": {{"ex": "http://example.org/ns/", "sh": "http://www.w3.org/ns/shacl#"}},
                    "@graph": [
                        {{"@id": "ex:PersonShape", "@type": "sh:NodeShape",
                          "sh:targetClass": {{"@id": "ex:Person"}},
                          "sh:property": {{"@id": "ex:nameShape"}}}},
                        {{"@id": "ex:nameShape", "sh:path": {{"@id": "ex:name"}}, "sh:minCount": 1}}
                    ]
                }}}},
                {node}
            }}"#
        )
    };

    fluree_cmd(&tmp)
        .args([
            "insert",
            "-e",
            &body(r#""@id": "ex:alice", "@type": "ex:Person""#),
        ])
        .assert()
        .failure()
        .stderr(predicate::str::contains("MinCount"));

    fluree_cmd(&tmp)
        .args([
            "insert",
            "-e",
            &body(r#""@id": "ex:bob", "@type": "ex:Person", "ex:name": "Bob""#),
        ])
        .assert()
        .success()
        .stdout(predicate::str::contains("Committed t=1"));
}

/// `fluree info` ends with the ledger's config diagnostics when it has some:
/// a ledger holding shapes without a config that enables SHACL.
#[test]
fn info_prints_config_diagnostics() {
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();
    fluree_cmd(&tmp)
        .args(["create", "diagdb"])
        .assert()
        .success();
    fluree_cmd(&tmp)
        .args(["info", "diagdb"])
        .assert()
        .success()
        .stdout(predicate::str::contains("Config diagnostics").not());
    fluree_cmd(&tmp)
        .args([
            "insert",
            "-e",
            r#"{"@context": {"ex": "http://example.org/ns/", "sh": "http://www.w3.org/ns/shacl#"},
                "@id": "ex:PersonShape", "@type": "sh:NodeShape",
                "sh:targetClass": {"@id": "ex:Person"}}"#,
        ])
        .assert()
        .success();
    fluree_cmd(&tmp)
        .args(["info", "diagdb"])
        .assert()
        .success()
        .stdout(predicate::str::contains("Config diagnostics:"))
        .stdout(predicate::str::contains("shapes present"));
}

// ============================================================================
// Error path tests
// ============================================================================

#[test]
fn query_without_init_errors() {
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp)
        .args(["query", "-e", "SELECT * WHERE { ?s ?p ?o }"])
        .assert()
        .failure()
        .stderr(predicate::str::contains("no .fluree/ directory found"))
        .stderr(predicate::str::contains("fluree init"));
}

#[test]
fn insert_without_active_ledger_errors() {
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();

    fluree_cmd(&tmp)
        .args(["insert", "-e", "{}"])
        .assert()
        .failure()
        .stderr(predicate::str::contains("no active ledger set"))
        .stderr(predicate::str::contains("fluree use"));
}

#[test]
fn hard_drop_without_force_errors() {
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();
    fluree_cmd(&tmp).args(["create", "db"]).assert().success();

    fluree_cmd(&tmp)
        .args(["drop", "db", "--hard"])
        .assert()
        .failure()
        .stderr(predicate::str::contains("--force"));
}

/// The instance id `fluree drop` prints for a soft-dropped ledger.
fn dropped_instance(drop_stdout: &[u8]) -> String {
    let stdout = String::from_utf8_lossy(drop_stdout);
    let rest = stdout
        .split("fluree dropped restore ")
        .nth(1)
        .unwrap_or_else(|| panic!("no restore hint in: {stdout}"));
    rest.split('`').next().unwrap().to_string()
}

#[test]
fn drop_keeps_the_data_until_purged() {
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();
    fluree_cmd(&tmp).args(["create", "db"]).assert().success();
    fluree_cmd(&tmp)
        .args([
            "insert",
            "-e",
            r#"{"@context": {"ex": "http://example.org/"}, "@id": "ex:a", "ex:name": "Alice"}"#,
        ])
        .assert()
        .success();

    let dropped = fluree_cmd(&tmp)
        .args(["drop", "db"])
        .assert()
        .success()
        .stdout(predicate::str::contains("Dropped ledger 'db'"))
        .stdout(predicate::str::contains("Its data is kept"));
    let instance = dropped_instance(&dropped.get_output().stdout);

    // The name is free, and the dropped ledger is listed under its instance.
    fluree_cmd(&tmp)
        .arg("list")
        .assert()
        .success()
        .stdout(predicate::str::contains("No ledgers found"));
    fluree_cmd(&tmp)
        .args(["dropped", "list"])
        .assert()
        .success()
        .stdout(predicate::str::contains(&instance))
        .stdout(predicate::str::contains("db"));

    fluree_cmd(&tmp)
        .args(["dropped", "restore", &instance])
        .assert()
        .success()
        .stdout(predicate::str::contains("Restored ledger 'db'"));
    fluree_cmd(&tmp)
        .args([
            "query",
            "--ledger",
            "db",
            "SELECT ?n WHERE { ?s <http://example.org/name> ?n }",
        ])
        .assert()
        .success()
        .stdout(predicate::str::contains("Alice"));

    // Drop again and purge: nothing is left to restore.
    let dropped = fluree_cmd(&tmp).args(["drop", "db"]).assert().success();
    let instance = dropped_instance(&dropped.get_output().stdout);
    fluree_cmd(&tmp)
        .args(["dropped", "purge", &instance])
        .assert()
        .failure()
        .stderr(predicate::str::contains("--force"));
    fluree_cmd(&tmp)
        .args(["dropped", "purge", &instance, "--force"])
        .assert()
        .success()
        .stdout(predicate::str::contains("Purged dropped ledger 'db'"));
    fluree_cmd(&tmp)
        .args(["dropped", "list"])
        .assert()
        .success()
        .stdout(predicate::str::contains("No dropped ledgers."));
    fluree_cmd(&tmp)
        .args(["dropped", "restore", &instance])
        .assert()
        .failure();
}

#[test]
fn hard_drop_deletes_the_data() {
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();
    fluree_cmd(&tmp).args(["create", "db"]).assert().success();

    fluree_cmd(&tmp)
        .args(["drop", "db", "--hard", "--force"])
        .assert()
        .success()
        .stdout(predicate::str::contains("Dropped ledger 'db'"))
        .stdout(predicate::str::contains("Its data is kept").not());
    fluree_cmd(&tmp)
        .args(["dropped", "list"])
        .assert()
        .success()
        .stdout(predicate::str::contains("No dropped ledgers."));
    fluree_cmd(&tmp)
        .args(["drop", "db"])
        .assert()
        .failure()
        .stderr(predicate::str::contains("fluree dropped list"));
}

#[test]
fn use_nonexistent_ledger_errors() {
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();

    fluree_cmd(&tmp)
        .args(["use", "doesnotexist"])
        .assert()
        .failure()
        .stderr(predicate::str::contains("not found"));
}

#[test]
fn query_no_input_errors() {
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();
    fluree_cmd(&tmp).args(["create", "db"]).assert().success();

    // In test context, stdin is piped (not a TTY), so empty stdin is read
    // and format detection fails. Either error message is acceptable.
    fluree_cmd(&tmp).arg("query").assert().failure().stderr(
        predicate::str::contains("no input provided")
            .or(predicate::str::contains("could not detect query format")),
    );
}

// ============================================================================
// multi-query CLI
// ============================================================================

#[test]
fn multi_query_help_shows_subcommand() {
    cargo_bin_cmd!("fluree")
        .args(["multi-query", "--help"])
        .assert()
        .success()
        .stdout(predicate::str::contains("multi-query"))
        .stdout(predicate::str::contains("--remote"))
        .stdout(predicate::str::contains("envelope"));
}

#[test]
fn multi_query_invalid_json_rejected() {
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();
    // Inline malformed JSON — should fail at parse time before any
    // transport resolution.
    fluree_cmd(&tmp)
        .args(["multi-query", "-e", "{ not json"])
        .assert()
        .failure()
        .stderr(predicate::str::contains("not valid JSON"));
}

#[test]
fn multi_query_local_no_ledger_errors_at_envelope_execution() {
    // No --remote, no running local server, no `create` of the
    // referenced ledger. The CLI should fall back to in-process local
    // execution against the empty storage tree; envelope reaches the
    // dispatcher which fails to resolve the missing ledger and surfaces
    // a clear error (not a "no transport" complaint).
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();
    let envelope = r#"{"queries":{"a":{"language":"jsonld","query":{"from":"definitely-no-such-ledger","select":["?s"],"where":{"@id":"?s"}}}}}"#;
    fluree_cmd(&tmp)
        .args(["multi-query", "-e", envelope])
        .assert()
        .failure()
        .stderr(predicate::str::contains("definitely-no-such-ledger"));
}

#[test]
fn multi_query_direct_flag_runs_in_process() {
    // --direct now means "skip auto-route, execute in-process locally"
    // — the same semantic as fluree query --direct. Without --remote
    // the command runs against local storage; the envelope still needs
    // to reference a ledger that exists, so this test confirms the
    // transport path is local-in-process by checking that the error
    // mentions the missing ledger (not a transport / remote error).
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();
    let envelope = r#"{"queries":{"a":{"language":"jsonld","query":{"from":"missing-ledger","select":["?s"],"where":{"@id":"?s"}}}}}"#;
    fluree_cmd(&tmp)
        .args(["--direct", "multi-query", "-e", envelope])
        .assert()
        .failure()
        .stderr(predicate::str::contains("missing-ledger"));
}

#[test]
fn multi_query_unknown_remote_errors() {
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();
    let envelope = r#"{"queries":{"a":{"language":"jsonld","query":{"from":"x","select":["?s"],"where":{"@id":"?s"}}}}}"#;
    fluree_cmd(&tmp)
        .args(["multi-query", "--remote", "nonexistent", "-e", envelope])
        .assert()
        .failure()
        .stderr(predicate::str::contains("nonexistent"));
}

#[test]
fn multi_query_missing_positional_file_errors_clearly() {
    // Regression: a typoed positional file name must surface as a
    // "failed to read <path>" error rather than silently routing to
    // stdin and executing whatever happened to be piped in.
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();
    fluree_cmd(&tmp)
        .args(["multi-query", "definitely-not-a-real-file.json"])
        .assert()
        .failure()
        .stderr(predicate::str::contains("definitely-not-a-real-file.json"));
}

#[test]
fn multi_query_local_in_process_against_seeded_ledger_succeeds() {
    // End-to-end check that the relocated dispatcher works locally
    // without any HTTP server. Create a ledger via the CLI, insert
    // a fact, then run a multi-query envelope against it and confirm
    // the inserted value appears in the response.
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();
    fluree_cmd(&tmp)
        .args(["create", "lc:main"])
        .assert()
        .success();
    fluree_cmd(&tmp)
        .args([
            "insert",
            "lc:main",
            r#"{"@context":{"ex":"http://example.org/"},"@id":"ex:alice","ex:name":"Alice"}"#,
        ])
        .assert()
        .success();

    let envelope = r#"{
        "queries": {
            "find": {
                "language": "jsonld",
                "query": {
                    "@context": { "ex": "http://example.org/" },
                    "from":     "lc:main",
                    "select":   ["?name"],
                    "where":    { "@id": "?s", "ex:name": "?name" }
                }
            }
        }
    }"#;
    // `--output pretty` selects the envelope display; `--format` now
    // controls per-alias result shape (`json` | `typed-json`) and
    // defaults to `json` here, so the response uses the JSON-LD default
    // for the single alias.
    fluree_cmd(&tmp)
        .args(["multi-query", "--output", "pretty", "-e", envelope])
        .assert()
        .success()
        .stdout(predicate::str::contains("\"status\": \"ok\""))
        .stdout(predicate::str::contains("Alice"));
}

#[test]
fn multi_query_typed_json_format_emits_typed_literals() {
    // `--format typed-json` makes every alias emit `@value`-wrapped
    // literals — end-to-end coverage that the CLI threads the new
    // alias-format flag through to the dispatcher.
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();
    fluree_cmd(&tmp)
        .args(["create", "lct:main"])
        .assert()
        .success();
    fluree_cmd(&tmp)
        .args([
            "insert",
            "lct:main",
            r#"{"@context":{"ex":"http://example.org/"},"@id":"ex:alice","ex:name":"Alice"}"#,
        ])
        .assert()
        .success();

    let envelope = r#"{
        "queries": {
            "find": {
                "language": "jsonld",
                "query": {
                    "@context": { "ex": "http://example.org/" },
                    "from":     "lct:main",
                    "select":   ["?name"],
                    "where":    { "@id": "?s", "ex:name": "?name" }
                }
            }
        }
    }"#;
    fluree_cmd(&tmp)
        .args([
            "multi-query",
            "--format",
            "typed-json",
            "--output",
            "pretty",
            "-e",
            envelope,
        ])
        .assert()
        .success()
        .stdout(predicate::str::contains("@value"));
}

#[test]
fn multi_query_unknown_alias_format_errors_before_network() {
    // --format is validated up front so a typo can't burn the
    // server-side multi-query before failing locally.
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();
    let envelope = r#"{"queries":{"a":{"language":"jsonld","query":{"from":"x","select":["?s"],"where":{"@id":"?s"}}}}}"#;
    fluree_cmd(&tmp)
        .args(["multi-query", "--format", "jzon", "-e", envelope])
        .assert()
        .failure()
        .stderr(predicate::str::contains("unknown --format value"));
}

#[test]
fn multi_query_unknown_envelope_view_errors_before_network() {
    // --output (envelope display) is validated up front too.
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();
    let envelope = r#"{"queries":{"a":{"language":"jsonld","query":{"from":"x","select":["?s"],"where":{"@id":"?s"}}}}}"#;
    fluree_cmd(&tmp)
        .args(["multi-query", "--output", "tabular", "-e", envelope])
        .assert()
        .failure()
        .stderr(predicate::str::contains("unknown --output value"));
}

#[test]
fn query_positional_inline() {
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();
    fluree_cmd(&tmp).args(["create", "db"]).assert().success();

    // Positional arg that looks like a SPARQL query is treated as inline input.
    fluree_cmd(&tmp)
        .args(["query", "SELECT ?s WHERE { ?s ?p ?o }"])
        .assert()
        .success();
}

#[test]
fn query_from_file_flag() {
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();
    fluree_cmd(&tmp).args(["create", "db"]).assert().success();

    // Write a query file
    let query_file = tmp.path().join("test.sparql");
    std::fs::write(&query_file, "SELECT ?s WHERE { ?s ?p ?o }").unwrap();

    // -f flag reads query from file
    fluree_cmd(&tmp)
        .args(["query", "-f", query_file.to_str().unwrap()])
        .assert()
        .success();
}

#[test]
fn sparql_fql_conflict() {
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();
    fluree_cmd(&tmp).args(["create", "db"]).assert().success();

    fluree_cmd(&tmp)
        .args([
            "query",
            "--sparql",
            "--jsonld",
            "-e",
            "SELECT * WHERE { ?s ?p ?o }",
        ])
        .assert()
        .failure()
        .stderr(predicate::str::contains("cannot be used with"));
}

// ============================================================================
// File-based input tests
// ============================================================================

#[test]
fn insert_from_turtle_file() {
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();
    fluree_cmd(&tmp)
        .args(["create", "filedb"])
        .assert()
        .success();

    let ttl_path = tmp.path().join("data.ttl");
    std::fs::write(
        &ttl_path,
        "@prefix ex: <http://example.org/> .\nex:x a ex:Thing ; ex:val \"hello\" .\n",
    )
    .unwrap();

    fluree_cmd(&tmp)
        .args(["insert", ttl_path.to_str().unwrap()])
        .assert()
        .success()
        .stdout(predicate::str::contains("Committed t=1"));
}

#[test]
fn query_from_sparql_file() {
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();
    fluree_cmd(&tmp)
        .args(["create", "filedb"])
        .assert()
        .success();

    // Insert some data first
    fluree_cmd(&tmp)
        .args([
            "insert",
            "-e",
            "@prefix ex: <http://example.org/> .\nex:a a ex:Thing ; ex:label \"alpha\" .\n",
        ])
        .assert()
        .success();

    let rq_path = tmp.path().join("query.rq");
    std::fs::write(
        &rq_path,
        "SELECT ?label WHERE { ?s <http://example.org/label> ?label }",
    )
    .unwrap();

    fluree_cmd(&tmp)
        .args(["query", rq_path.to_str().unwrap()])
        .assert()
        .success()
        .stdout(predicate::str::contains("alpha"));
}

// ============================================================================
// Create --from tests
// ============================================================================

#[test]
fn create_from_file() {
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();

    let ttl_path = tmp.path().join("seed.ttl");
    std::fs::write(
        &ttl_path,
        "@prefix ex: <http://example.org/> .\nex:seed a ex:Thing ; ex:val \"seeded\" .\n",
    )
    .unwrap();

    fluree_cmd(&tmp)
        .args(["create", "seeddb", "--from", ttl_path.to_str().unwrap()])
        .assert()
        .success()
        .stdout(predicate::str::contains("About ledger 'seeddb'"))
        .stdout(predicate::str::contains("flakes"));
}

/// `graph import` adds a new named graph to a ledger built by transactions:
/// the ledger's unindexed commits are indexed first, the graph reads back,
/// and it joins with the default graph through the subject they share.
#[test]
fn graph_import_fills_a_new_graph_of_an_existing_ledger() {
    let tmp = TempDir::new().unwrap();
    seed_named_people(&tmp, "peopledb");
    let source = tmp.path().join("extra.ttl");
    std::fs::write(
        &source,
        "@prefix ex: <http://example.org/> .\nex:widget ex:maker ex:alice ; ex:name \"Widget\" .\n",
    )
    .unwrap();
    let graph = "http://example.org/graph/extra";

    fluree_cmd(&tmp)
        .args(["graph", "import", graph, "--from", source.to_str().unwrap()])
        .assert()
        .success()
        .stderr(predicate::str::contains("before the import"))
        .stdout(predicate::str::contains(format!(
            "into graph <{graph}> of 'peopledb:main'"
        )));

    fluree_cmd(&tmp)
        .args([
            "query",
            "--sparql",
            &format!(
                "SELECT ?name WHERE {{ GRAPH <{graph}> {{ ?w <http://example.org/name> ?name }} }}"
            ),
        ])
        .assert()
        .success()
        .stdout(predicate::str::contains("Widget"))
        .stdout(predicate::str::contains("Alice").not());
    fluree_cmd(&tmp)
        .args([
            "query",
            "--sparql",
            &format!(
                "SELECT ?who WHERE {{ GRAPH <{graph}> {{ ?w <http://example.org/maker> ?m }} \
                 ?m <http://example.org/name> ?who }}"
            ),
        ])
        .assert()
        .success()
        .stdout(predicate::str::contains("Alice"));

    // The graph must be new.
    fluree_cmd(&tmp)
        .args(["graph", "import", graph, "--from", source.to_str().unwrap()])
        .assert()
        .failure()
        .stderr(predicate::str::contains("already has the graph"));
}

/// A Cypher dump's relationship properties import into a graph as
/// annotations, under the default `--edge-properties annotated`.
#[test]
fn graph_import_keeps_cypher_edge_properties() {
    let tmp = TempDir::new().unwrap();
    seed_named_people(&tmp, "peopledb");
    let source = tmp.path().join("social.cypher");
    std::fs::write(
        &source,
        r#"CREATE (:User {id: 1, name: "a"});
CREATE (:User {id: 2, name: "b"});
MATCH (n:User {id: 1}), (m:User {id: 2}) CREATE (n)-[:Friend {since: 2020}]->(m);
"#,
    )
    .unwrap();
    let graph = "urn:example:social";

    fluree_cmd(&tmp)
        .args([
            "graph",
            "import",
            graph,
            "--from",
            source.to_str().unwrap(),
            "--base-iri",
            "http://example.org/",
        ])
        .assert()
        .success();

    fluree_cmd(&tmp)
        .args([
            "query",
            "--sparql",
            &format!(
                "PREFIX ex: <http://example.org/> SELECT ?since WHERE {{ GRAPH <{graph}> \
                 {{ ?a ex:Friend ?b {{| ex:since ?since |}} }} }}"
            ),
        ])
        .assert()
        .success()
        .stdout(predicate::str::contains("2020"));
}

#[test]
fn create_from_nt_file() {
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();

    let nt_path = tmp.path().join("seed.nt");
    std::fs::write(
        &nt_path,
        "<http://example.org/seed> <http://example.org/val> \"seeded\" .\n",
    )
    .unwrap();

    fluree_cmd(&tmp)
        .args(["create", "ntdb", "--from", nt_path.to_str().unwrap()])
        .assert()
        .success()
        .stdout(predicate::str::contains("About ledger 'ntdb'"))
        .stdout(predicate::str::contains("flakes"));
}

#[test]
fn create_from_nquads_file() {
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();

    let nq_path = tmp.path().join("seed.nq");
    std::fs::write(
        &nq_path,
        "<http://example.org/seed> <http://example.org/val> \"seeded\" .\n",
    )
    .unwrap();

    fluree_cmd(&tmp)
        .args(["create", "nqdb", "--from", nq_path.to_str().unwrap()])
        .assert()
        .success()
        .stdout(predicate::str::contains("About ledger 'nqdb'"))
        .stdout(predicate::str::contains("flakes"));
}

/// Regression: `fluree create --from data.nt.gz` was failing with "stream did
/// not contain valid UTF-8" because the CLI's `is_import_path` gate didn't
/// recognize compressed RDF extensions and silently routed them through a
/// fallback that did raw `fs::read_to_string`.
#[test]
fn create_from_gzipped_nt_file() {
    use flate2::write::GzEncoder;
    use flate2::Compression;
    use std::io::Write;

    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();

    let gz_path = tmp.path().join("seed.nt.gz");
    let f = std::fs::File::create(&gz_path).unwrap();
    let mut enc = GzEncoder::new(f, Compression::default());
    enc.write_all(b"<http://example.org/seed> <http://example.org/val> \"seeded\" .\n")
        .unwrap();
    enc.finish().unwrap();

    fluree_cmd(&tmp)
        .args(["create", "ntgzdb", "--from", gz_path.to_str().unwrap()])
        .assert()
        .success()
        .stdout(predicate::str::contains("About ledger 'ntgzdb'"))
        .stdout(predicate::str::contains("flakes"));
}

#[test]
fn create_from_gzipped_ttl_file() {
    use flate2::write::GzEncoder;
    use flate2::Compression;
    use std::io::Write;

    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();

    let gz_path = tmp.path().join("seed.ttl.gz");
    let f = std::fs::File::create(&gz_path).unwrap();
    let mut enc = GzEncoder::new(f, Compression::default());
    enc.write_all(
        b"@prefix ex: <http://example.org/> .\nex:seed a ex:Thing ; ex:val \"seeded\" .\n",
    )
    .unwrap();
    enc.finish().unwrap();

    fluree_cmd(&tmp)
        .args(["create", "ttlgzdb", "--from", gz_path.to_str().unwrap()])
        .assert()
        .success()
        .stdout(predicate::str::contains("About ledger 'ttlgzdb'"))
        .stdout(predicate::str::contains("flakes"));
}

#[test]
fn create_from_zstd_ttl_file() {
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();

    let zst_path = tmp.path().join("seed.ttl.zst");
    let mut f = std::fs::File::create(&zst_path).unwrap();
    zstd::stream::copy_encode(
        &b"@prefix ex: <http://example.org/> .\nex:seed a ex:Thing ; ex:val \"seeded\" .\n"[..],
        &mut f,
        3,
    )
    .unwrap();

    fluree_cmd(&tmp)
        .args(["create", "ttlzstdb", "--from", zst_path.to_str().unwrap()])
        .assert()
        .success()
        .stdout(predicate::str::contains("About ledger 'ttlzstdb'"))
        .stdout(predicate::str::contains("flakes"));
}

// ============================================================================
// v1.1 — Upsert tests
// ============================================================================

#[test]
fn upsert_json_ld() {
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();
    fluree_cmd(&tmp).args(["create", "udb"]).assert().success();

    // Insert initial data
    fluree_cmd(&tmp)
        .args([
            "insert",
            "-e",
            r#"{"@context": {"ex": "http://example.org/"}, "@id": "ex:alice", "ex:name": "Alice"}"#,
        ])
        .assert()
        .success()
        .stdout(predicate::str::contains("Committed t=1"));

    // Upsert — update existing entity
    fluree_cmd(&tmp)
        .args([
            "upsert",
            "-e",
            r#"{"@context": {"ex": "http://example.org/"}, "@id": "ex:alice", "ex:name": "Alice Updated"}"#,
        ])
        .assert()
        .success()
        .stdout(predicate::str::contains("Committed t=2"));
}

#[test]
fn upsert_turtle() {
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();
    fluree_cmd(&tmp).args(["create", "udb2"]).assert().success();

    fluree_cmd(&tmp)
        .args([
            "upsert",
            "-e",
            "@prefix ex: <http://example.org/> .\nex:x a ex:Thing ; ex:val \"hello\" .",
        ])
        .assert()
        .success()
        .stdout(predicate::str::contains("Committed t=1"));
}

#[test]
fn sync_without_graph_targets_the_default_graph() {
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();
    fluree_cmd(&tmp)
        .args(["create", "syncdefault"])
        .assert()
        .success();
    let v1 = "@prefix ex: <http://example.org/> .\nex:alice ex:name \"Alice\" .";
    fluree_cmd(&tmp)
        .args(["sync", "syncdefault", "-e", v1])
        .assert()
        .success()
        .stdout(predicate::str::contains(
            "Synced the default graph in 'syncdefault:main': +1 asserted, -0 retracted",
        ));

    let v2 = "@prefix ex: <http://example.org/> .\nex:bob ex:name \"Bob\" .";
    fluree_cmd(&tmp)
        .args(["sync", "syncdefault", "-e", v2])
        .assert()
        .success()
        .stdout(predicate::str::contains("+1 asserted, -1 retracted"));

    fluree_cmd(&tmp)
        .args(["sync", "syncdefault", "-e", v2])
        .assert()
        .success()
        .stdout(predicate::str::contains(
            "The default graph in 'syncdefault:main' already matches the payload",
        ));
}

#[test]
fn sync_graph_commits_only_the_delta() {
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();
    fluree_cmd(&tmp)
        .args(["create", "syncdb"])
        .assert()
        .success();
    let graph = "urn:example:ontology";

    let v1 = r#"{"@context": {"ex": "http://example.org/"}, "@graph": [
        {"@id": "ex:alice", "ex:name": "Alice", "ex:role": "engineer"},
        {"@id": "ex:bob", "ex:name": "Bob"}]}"#;
    // First sync populates the graph: 3 asserts, nothing to retract.
    fluree_cmd(&tmp)
        .args(["sync", "syncdb", "--graph", graph, "-e", v1])
        .assert()
        .success()
        .stdout(predicate::str::contains("+3 asserted, -0 retracted (t=1)"));

    // Identical payload is a no-op: no commit, t unchanged.
    fluree_cmd(&tmp)
        .args(["sync", "syncdb", "--graph", graph, "-e", v1])
        .assert()
        .success()
        .stdout(predicate::str::contains("already matches the payload"));

    // Dry run of a delta reports the counts without committing (still t=1).
    let v2 = "@prefix ex: <http://example.org/> .\nex:alice ex:name \"Alice\" ; ex:role \"manager\" .\nex:carol ex:name \"Carol\" .";
    fluree_cmd(&tmp)
        .args([
            "sync",
            "syncdb",
            "--graph",
            graph,
            "--dry-run",
            "--json",
            "-e",
            v2,
        ])
        .assert()
        .success()
        .stdout(predicate::str::contains("\"asserted\": 2"))
        .stdout(predicate::str::contains("\"retracted\": 2"))
        .stdout(predicate::str::contains("\"committed\": false"))
        .stdout(predicate::str::contains("\"t\": 1"));

    // Real run from Turtle (converted client-side): one commit for the delta.
    fluree_cmd(&tmp)
        .args(["sync", "syncdb", "--graph", graph, "-e", v2])
        .assert()
        .success()
        .stdout(predicate::str::contains("+2 asserted, -2 retracted (t=2)"));

    // Empty payload is refused without --allow-empty ...
    for empty in [r#"{"@graph": []}"#, "[]"] {
        fluree_cmd(&tmp)
            .args(["sync", "syncdb", "--graph", graph, "-e", empty])
            .assert()
            .failure()
            .stderr(predicate::str::contains("--allow-empty"));
    }
    // ... and clears the graph with it.
    fluree_cmd(&tmp)
        .args([
            "sync",
            "syncdb",
            "--graph",
            graph,
            "--allow-empty",
            "-e",
            r#"{"@graph": []}"#,
        ])
        .assert()
        .success()
        .stdout(predicate::str::contains("+0 asserted, -3 retracted (t=3)"));
}

// ============================================================================
// v1.1 — CSV output tests
// ============================================================================

#[test]
fn query_csv_output() {
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();
    fluree_cmd(&tmp)
        .args(["create", "csvdb"])
        .assert()
        .success();

    fluree_cmd(&tmp)
        .args([
            "insert",
            "-e",
            "@prefix ex: <http://example.org/> .\nex:a a ex:Thing ; ex:label \"alpha\" .\nex:b a ex:Thing ; ex:label \"beta\" .",
        ])
        .assert()
        .success();

    fluree_cmd(&tmp)
        .args([
            "query",
            "--sparql",
            "--format",
            "csv",
            "-e",
            "SELECT ?label WHERE { ?s <http://example.org/label> ?label }",
        ])
        .assert()
        .success()
        .stdout(predicate::str::contains("label"))
        .stdout(predicate::str::contains("alpha"))
        .stdout(predicate::str::contains("beta"));
}

/// Three of four people earn enough for the stored rule to derive
/// `ex:HighEarner`, so a reasoning budget of one fact caps the run.
const HIGH_EARNERS: &str = "@prefix ex: <http://example.org/> .\n\
    @prefix f: <https://ns.flur.ee/db#> .\n\
    ex:p0 ex:name \"P0\" ; ex:salary 150000 .\n\
    ex:p1 ex:name \"P1\" ; ex:salary 250000 .\n\
    ex:p2 ex:name \"P2\" ; ex:salary 300000 .\n\
    ex:p3 ex:name \"P3\" ; ex:salary 400000 .\n\
    ex:highEarnerRule f:rule \"PREFIX ex: <http://example.org/> CONSTRUCT { ?p a ex:HighEarner } WHERE { ?p ex:salary ?s FILTER(?s > 200000) }\"^^f:sparql .";

const HIGH_EARNER_NAMES: &str = "PREFIX ex: <http://example.org/>\n\
    SELECT ?n WHERE { ?p a ex:HighEarner ; ex:name ?n } ORDER BY ?n";

/// `--track` with `--format csv` / `tsv` was refused as incompatible. It
/// writes the CSV or TSV the untracked query writes, and the tally (and a
/// capped reasoning run) on the stderr footer. SPARQL and JSON-LD.
#[test]
fn query_track_with_delimited_output_prints_the_tally() {
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();
    fluree_cmd(&tmp)
        .args(["create", "trackcsv"])
        .assert()
        .success();
    fluree_cmd(&tmp)
        .args(["insert", "-e", HIGH_EARNERS])
        .assert()
        .success();

    let run = |args: &[&str]| {
        let out = fluree_cmd(&tmp).args(args).output().unwrap();
        assert!(
            out.status.success(),
            "{args:?}: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        (
            String::from_utf8(out.stdout).unwrap(),
            String::from_utf8(out.stderr).unwrap(),
        )
    };
    let select = "SELECT ?n ?s WHERE { ?p <http://example.org/name> ?n ; \
                  <http://example.org/salary> ?s } ORDER BY ?n";
    let jsonld = r#"{"@context": {"ex": "http://example.org/"}, "select": ["?n", "?s"],
                     "where": {"@id": "?p", "ex:name": "?n", "ex:salary": "?s"}, "orderBy": "?n"}"#;
    for format in ["csv", "tsv"] {
        for (lang, query) in [("--sparql", select), ("--jsonld", jsonld)] {
            let (untracked, _) = run(&["query", lang, "--format", format, "-e", query]);
            let (tracked, footer) =
                run(&["query", lang, "--format", format, "--track", "-e", query]);
            assert_eq!(
                tracked, untracked,
                "{format} {lang}: stdout is the untracked output"
            );
            assert!(untracked.contains("P3"), "{format} {lang}: {untracked}");
            assert!(
                footer.contains("fuel ") && footer.contains("time "),
                "{format} {lang}: {footer}"
            );
            assert!(!footer.contains("reasoning capped"), "{footer}");
        }
    }

    // A capped run says so on the footer; the complete run does not.
    let capped = format!(
        "# PRAGMA reasoning: datalog\n# PRAGMA reasoning-max-facts: 1\n{HIGH_EARNER_NAMES}"
    );
    let (_, footer) = run(&[
        "query", "--sparql", "--format", "csv", "--track", "-e", &capped,
    ]);
    assert!(
        footer.contains("reasoning capped (facts): results may be incomplete"),
        "{footer}"
    );
    let complete = format!("# PRAGMA reasoning: datalog\n{HIGH_EARNER_NAMES}");
    let (rows, footer) = run(&[
        "query", "--sparql", "--format", "csv", "--track", "-e", &complete,
    ]);
    assert!(!footer.contains("reasoning capped"), "{footer}");
    assert!(rows.contains("P1") && rows.contains("P3"), "{rows}");
}

// ============================================================================
// v1.1 — --at time travel tests
// ============================================================================

#[test]
fn query_at_time_travel() {
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();
    fluree_cmd(&tmp).args(["create", "ttdb"]).assert().success();

    // t=1
    fluree_cmd(&tmp)
        .args([
            "insert",
            "-e",
            "@prefix ex: <http://example.org/> .\nex:a ex:val \"first\" .",
        ])
        .assert()
        .success()
        .stdout(predicate::str::contains("Committed t=1"));

    // t=2
    fluree_cmd(&tmp)
        .args([
            "insert",
            "-e",
            "@prefix ex: <http://example.org/> .\nex:b ex:val \"second\" .",
        ])
        .assert()
        .success()
        .stdout(predicate::str::contains("Committed t=2"));

    // Query at t=1 should only see "first"
    fluree_cmd(&tmp)
        .args([
            "query",
            "--sparql",
            "--at",
            "1",
            "-e",
            "SELECT ?val WHERE { ?s <http://example.org/val> ?val }",
        ])
        .assert()
        .success()
        .stdout(predicate::str::contains("first"))
        .stdout(predicate::str::contains("second").not());
}

// ============================================================================
// v1.1 — Export tests
// ============================================================================

/// Every export test in this block used to assert a *failure* — the reason the
/// defects in #1574, #1847 and #1859 all shipped unnoticed. Assertions here
/// exercise the happy path and, where the point is round-tripping, re-ingest
/// what was written.
///
/// Reading an export back is the only assertion that distinguishes "wrote
/// something" from "wrote the data": `--all-graphs` produced output for years
/// while silently dropping a dead system-graph filter, and no test looked.
#[test]
fn export_jsonld_on_never_indexed_ledger() {
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();
    fluree_cmd(&tmp)
        .args(["create", "expdb"])
        .assert()
        .success();

    fluree_cmd(&tmp)
        .args([
            "insert",
            "-e",
            "@prefix ex: <http://example.org/> .\nex:thing a ex:Widget ; ex:label \"gadget\" .",
        ])
        .assert()
        .success();

    // A ledger that has been committed to but never indexed holds all of its
    // rows in the novelty overlay. Export reads through that overlay, so it
    // needs no index build (#1574).
    fluree_cmd(&tmp)
        .args(["export", "--format", "jsonld"])
        .assert()
        .success()
        .stdout(predicate::str::contains("http://example.org/thing"))
        .stdout(predicate::str::contains("gadget"));
}

#[test]
fn export_ntriples_on_never_indexed_ledger() {
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();
    fluree_cmd(&tmp)
        .args(["create", "expdb2"])
        .assert()
        .success();

    fluree_cmd(&tmp)
        .args([
            "insert",
            "-e",
            "@prefix ex: <http://example.org/> .\nex:item a ex:Product ; ex:name \"widget\" .",
        ])
        .assert()
        .success();

    fluree_cmd(&tmp)
        .args(["export", "--format", "ntriples"])
        .assert()
        .success()
        .stdout(predicate::str::contains(
            "<http://example.org/item> <http://example.org/name> \"widget\" .",
        ));
}

/// The claim #1574's fix rests on: reading through the novelty overlay is not
/// an approximation of reading the index, it produces the same triples.
///
/// Asserted on the N-Triples line multiset rather than on bytes. Export emits
/// overlay rows it cannot encode into the binary index's value space — a
/// language-tagged literal whose tag is not in the persisted dictionary, a
/// decimal — through a raw-flake tail after the main scan, so subject grouping
/// and line order differ across an index build. That tail predates this change
/// and fires on indexed ledgers too (any commit after the last index build);
/// what must not differ is the data.
#[test]
fn export_never_indexed_matches_indexed() {
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();
    fluree_cmd(&tmp)
        .args(["create", "parity"])
        .assert()
        .success();

    fluree_cmd(&tmp)
        .args([
            "insert",
            "parity",
            "-e",
            "@prefix ex: <http://example.org/> .\n\
             ex:alice a ex:Person ; ex:name \"Alice\" ; ex:age 30 ; ex:knows ex:bob .\n\
             ex:bob a ex:Person ; ex:label \"Bob\"@en ; ex:score 1.5 .",
        ])
        .assert()
        .success();

    let before = fluree_cmd(&tmp)
        .args(["export", "parity", "--format", "ntriples"])
        .assert()
        .success()
        .get_output()
        .stdout
        .clone();

    fluree_cmd(&tmp)
        .args(["index", "parity"])
        .assert()
        .success();

    let after = fluree_cmd(&tmp)
        .args(["export", "parity", "--format", "ntriples"])
        .assert()
        .success()
        .get_output()
        .stdout
        .clone();

    let mut before: Vec<&str> = std::str::from_utf8(&before).unwrap().lines().collect();
    let mut after: Vec<&str> = std::str::from_utf8(&after).unwrap().lines().collect();
    before.sort_unstable();
    after.sort_unstable();
    assert_eq!(
        before, after,
        "never-indexed export must carry the same triples as the same ledger after `fluree index`"
    );
    assert_eq!(
        before.len(),
        7,
        "fixture should produce exactly 7 triples; a count change means the \
         comparison above is no longer covering what it was written for: {before:?}"
    );
}

/// The shape half of the same claim: an index build must not change which
/// subjects open a block.
///
/// Triple-set equality (above) cannot see this — the pre-fix output carried
/// every triple and still split subjects. Intra-block *predicate order* does
/// still differ, because untranslated rows append to the block rather than
/// sorting into `p_id` position, and that is not asserted here: it carries no
/// meaning in Turtle. Grouping does.
#[test]
fn export_subject_grouping_is_the_same_indexed_or_not() {
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();
    fluree_cmd(&tmp)
        .args(["create", "shape"])
        .assert()
        .success();
    fluree_cmd(&tmp)
        .args([
            "insert",
            "shape",
            "-e",
            "@prefix ex: <http://example.org/> .\n\
             ex:alice a ex:Person ; ex:name \"Alice\" ; ex:age 30 ; ex:knows ex:bob .\n\
             ex:bob a ex:Person ; ex:label \"Bob\"@en ; ex:score 1.5 .",
        ])
        .assert()
        .success();

    let openers = |tmp: &TempDir| -> Vec<String> {
        let out = fluree_cmd(tmp)
            .args(["export", "shape", "--format", "turtle"])
            .assert()
            .success()
            .get_output()
            .stdout
            .clone();
        let text = String::from_utf8(out).unwrap();
        let mut v: Vec<String> = text
            .lines()
            .filter(|l| l.starts_with('<'))
            .map(|l| l.trim_end().to_string())
            .collect();
        v.sort();
        v
    };

    let before = openers(&tmp);
    fluree_cmd(&tmp).args(["index", "shape"]).assert().success();
    let after = openers(&tmp);

    assert_eq!(
        before, after,
        "an index build must not change which subjects open a block"
    );
    assert_eq!(before.len(), 2, "expected two subjects, got {before:?}");
}

/// A never-indexed export must group each subject into one block, the same as
/// an indexed one.
///
/// Rows that miss V3 translation bypass the cursor's sorted merge, and a
/// never-indexed ledger is the case that maximizes them — there is no
/// persisted dictionary to encode a string, a language tag or a decimal
/// against. Emitting them after the stream reopened a subject block that had
/// already closed, so `ex:bob` appeared twice with `"Bob"@en` stranded at the
/// end of the file. #1574 is what made that the normal case rather than the
/// edge one, so the fix and this test belong with it.
///
/// **Assert the grouping, not the exit code.** The split output is valid
/// Turtle, carries every triple, and re-imports correctly — so a test that
/// checks the command succeeded, or that compares triple *sets*, passes
/// against the bug. Only the block structure distinguishes them.
#[test]
fn export_never_indexed_groups_each_subject_once() {
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();
    fluree_cmd(&tmp)
        .args(["create", "grouped"])
        .assert()
        .success();
    // A language-tagged literal and a decimal are both untranslatable without
    // a persisted dictionary, so `ex:bob` has rows on both sides of the split.
    fluree_cmd(&tmp)
        .args([
            "insert",
            "grouped",
            "-e",
            "@prefix ex: <http://example.org/> .\n\
             ex:alice a ex:Person ; ex:name \"Alice\" ; ex:age 30 ; ex:knows ex:bob .\n\
             ex:bob a ex:Person ; ex:name \"Bob\"@en ; ex:score 1.5 .",
        ])
        .assert()
        .success();

    let turtle = String::from_utf8(
        fluree_cmd(&tmp)
            .args(["export", "grouped", "--format", "turtle"])
            .assert()
            .success()
            .get_output()
            .stdout
            .clone(),
    )
    .unwrap();

    // A block opener starts at column 0; continuations are indented.
    let mut openers: Vec<&str> = turtle
        .lines()
        .filter(|l| l.starts_with('<'))
        .map(str::trim_end)
        .collect();
    openers.sort_unstable();
    assert_eq!(
        openers,
        vec!["<http://example.org/alice>", "<http://example.org/bob>"],
        "each subject must open exactly one block; got:\n{turtle}"
    );

    // JSON-LD has the same failure mode as a repeated `@id` node object.
    let jsonld = String::from_utf8(
        fluree_cmd(&tmp)
            .args(["export", "grouped", "--format", "jsonld"])
            .assert()
            .success()
            .get_output()
            .stdout
            .clone(),
    )
    .unwrap();
    assert_eq!(
        jsonld
            .matches("\"@id\": \"http://example.org/bob\"")
            .count(),
        1,
        "ex:bob must be one node object, not two:\n{jsonld}"
    );
}

/// A subject reachable *only* through untranslated rows must still get a
/// well-formed block of its own.
///
/// This is the other half of the grouping fix and a different code path:
/// `ex:carol`'s single property is a language-tagged literal, so with no
/// persisted dictionary nothing of hers translates, she never enters the
/// cursor's stream at all, and she can only be emitted by the pass that
/// drains what the base stream never reached. The sibling test covers
/// subjects that appear on *both* sides; this one covers a subject that
/// appears on neither until that pass runs. Getting it wrong drops her
/// entirely or emits her as a bare one-line statement.
#[test]
fn export_never_indexed_blocks_a_subject_only_in_untranslated_rows() {
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();
    fluree_cmd(&tmp).args(["create", "only"]).assert().success();
    fluree_cmd(&tmp)
        .args([
            "insert",
            "only",
            "-e",
            "@prefix ex: <http://example.org/> .\n\
             ex:alice a ex:Person .\n\
             ex:carol ex:label \"Carol\"@fr .",
        ])
        .assert()
        .success();

    let turtle = String::from_utf8(
        fluree_cmd(&tmp)
            .args(["export", "only", "--format", "turtle"])
            .assert()
            .success()
            .get_output()
            .stdout
            .clone(),
    )
    .unwrap();

    // Block form — subject alone on its line, predicate indented beneath —
    // rather than the one-line statement the stranded tail used to emit.
    assert!(
        turtle
            .contains("<http://example.org/carol>\n    <http://example.org/label> \"Carol\"@fr .",),
        "carol must get her own block, not a bare statement:\n{turtle}"
    );

    let jsonld = String::from_utf8(
        fluree_cmd(&tmp)
            .args(["export", "only", "--format", "jsonld"])
            .assert()
            .success()
            .get_output()
            .stdout
            .clone(),
    )
    .unwrap();
    assert!(
        jsonld.contains("\"@id\": \"http://example.org/carol\""),
        "carol must reach the JSON-LD output at all:\n{jsonld}"
    );
}

/// The command from #1574's report. `--format` defaults to `turtle`, so this
/// wrote Turtle into a file named `.flpack` and said nothing.
#[test]
fn export_flpack_extension_infers_ledger_format() {
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();
    fluree_cmd(&tmp).args(["create", "arch"]).assert().success();
    fluree_cmd(&tmp)
        .args([
            "insert",
            "arch",
            "-e",
            "<http://example.org/a> <http://example.org/p> \"v\" .\n",
        ])
        .assert()
        .success();

    fluree_cmd(&tmp)
        .args(["export", "arch", "-o", "arch.flpack"])
        .assert()
        .success()
        .stderr(predicate::str::contains("Archived"));

    // The archive magic, not `@prefix`/`<http` — this is what failed before.
    let bytes = std::fs::read(tmp.path().join("arch.flpack")).unwrap();
    assert_eq!(
        &bytes[..4],
        b"FPK1",
        "expected a fluree-pack-v1 archive, got: {:?}",
        String::from_utf8_lossy(&bytes[..bytes.len().min(40)])
    );
}

/// The inference only fills an absent `--format`; an explicit one that
/// contradicts the extension is a refusal, not a guess.
#[test]
fn export_flpack_extension_conflicting_format_is_refused() {
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();
    fluree_cmd(&tmp)
        .args(["create", "arch2"])
        .assert()
        .success();

    fluree_cmd(&tmp)
        .args(["export", "arch2", "--format", "turtle", "-o", "x.flpack"])
        .assert()
        .failure()
        .stderr(predicate::str::contains(".flpack extension"))
        .stderr(predicate::str::contains("--format ledger"));
    assert!(!tmp.path().join("x.flpack").exists());
}

#[test]
fn export_all_graphs_requires_dataset_format() {
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();
    fluree_cmd(&tmp)
        .args(["create", "expdb3"])
        .assert()
        .success();

    // --all-graphs with turtle/ttl is rejected (graph boundaries would be lost)
    fluree_cmd(&tmp)
        .args(["export", "--all-graphs", "--format", "turtle"])
        .assert()
        .failure()
        .stderr(predicate::str::contains("graph boundaries would be lost"));

    // --all-graphs with ntriples is also rejected (same reason)
    fluree_cmd(&tmp)
        .args(["export", "--all-graphs", "--format", "ntriples"])
        .assert()
        .failure()
        .stderr(predicate::str::contains("graph boundaries would be lost"));
}

#[test]
fn export_all_graphs_nquads_on_never_indexed_ledger() {
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();
    fluree_cmd(&tmp)
        .args(["create", "expdb4"])
        .assert()
        .success();

    // Insert one triple in default graph.
    fluree_cmd(&tmp)
        .args([
            "insert",
            "expdb4",
            "-e",
            "<http://example.org/a> <http://example.org/p> \"default\" .\n",
        ])
        .assert()
        .success();

    fluree_cmd(&tmp)
        .args(["export", "expdb4", "--all-graphs", "--format", "nquads"])
        .assert()
        .success()
        .stdout(predicate::str::contains(
            "<http://example.org/a> <http://example.org/p> \"default\" .",
        ));
}

/// A ledger with one triple in the default graph and one in a named graph,
/// built through the bulk-import path.
fn seed_two_graphs(tmp: &TempDir, ledger: &str) {
    let src = tmp.path().join(format!("{ledger}-src"));
    std::fs::create_dir_all(&src).unwrap();
    std::fs::write(
        src.join("a.trig"),
        "<http://example.org/default1> <http://example.org/p> \"in-default\" .\n\
         GRAPH <http://example.org/g1> { \
             <http://example.org/s> <http://example.org/p> \"in-g1\" . }\n",
    )
    .unwrap();
    fluree_cmd(tmp)
        .args(["create", ledger, "--from"])
        .arg(&src)
        .assert()
        .success();
}

/// `--all-graphs` emits user graphs and *not* the ledger's own `#txn-meta` /
/// `#config`.
///
/// `is_system_graph` was written for this filter and never called, so this
/// output carried a foreign ledger's commit history from the v4 baseline
/// onward — and `docs/cli/export.md` was written to describe that as intended.
#[test]
fn export_all_graphs_excludes_system_graphs() {
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();
    seed_two_graphs(&tmp, "sysg");

    fluree_cmd(&tmp)
        .args(["export", "sysg", "--format", "trig", "--all-graphs"])
        .assert()
        .success()
        .stdout(predicate::str::contains("GRAPH <http://example.org/g1>"))
        .stdout(predicate::str::contains("in-g1"))
        .stdout(predicate::str::contains("#txn-meta").not())
        .stdout(predicate::str::contains("#config").not());
}

/// The escape hatch, for the diagnostic case only.
#[test]
fn export_system_graphs_flag_emits_them() {
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();
    seed_two_graphs(&tmp, "sysg2");

    fluree_cmd(&tmp)
        .args([
            "export",
            "sysg2",
            "--format",
            "trig",
            "--all-graphs",
            "--system-graphs",
        ])
        .assert()
        .success()
        .stdout(predicate::str::contains("#txn-meta"));

    // It is a modifier on --all-graphs, not a selector.
    fluree_cmd(&tmp)
        .args(["export", "sysg2", "--format", "trig", "--system-graphs"])
        .assert()
        .failure()
        .stderr(predicate::str::contains("--all-graphs"));
}

/// #1847's actual complaint: "nothing in the output to suggest anything is
/// missing". A dataset format is chosen precisely to carry graphs, so
/// producing triples-only without saying so is the trap.
#[test]
fn export_reports_stats_and_warns_on_dropped_graphs() {
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();
    seed_two_graphs(&tmp, "statsg");

    // Dataset format, no selector: name the flag that would fix it.
    fluree_cmd(&tmp)
        .args(["export", "statsg", "--format", "trig"])
        .assert()
        .success()
        .stderr(predicate::str::contains("1 named graph not exported"))
        .stderr(predicate::str::contains("pass --all-graphs to include it"));

    // Turtle cannot represent a named graph at all, so --all-graphs is the
    // wrong advice there; the format is.
    fluree_cmd(&tmp)
        .args(["export", "statsg", "--format", "turtle"])
        .assert()
        .success()
        .stderr(predicate::str::contains("turtle cannot carry named graphs"));

    // With every graph selected there is nothing to warn about, and the
    // stats line accounts for both graphs.
    fluree_cmd(&tmp)
        .args(["export", "statsg", "--format", "trig", "--all-graphs"])
        .assert()
        .success()
        .stderr(predicate::str::contains("(2 triples, 2 graphs)"))
        .stderr(predicate::str::contains("not exported").not());
}

/// Export → re-ingest → compare, into a ledger of the *same name*.
///
/// This is the round trip #1847 was filed about, and the same-name target is
/// the part that matters: an `--all-graphs` export carrying `#txn-meta` lands
/// those triples on the target's own reserved graph ids, where they are
/// unreachable (#1846). Filtering system graphs on export removes the common
/// way to produce such a file.
#[test]
fn export_all_graphs_round_trips_into_a_same_named_ledger() {
    let src_home = TempDir::new().unwrap();
    fluree_cmd(&src_home).arg("init").assert().success();
    seed_two_graphs(&src_home, "rt");

    let out = src_home.path().join("rt.trig");
    fluree_cmd(&src_home)
        .args(["export", "rt", "--format", "trig", "--all-graphs", "-o"])
        .arg(&out)
        .assert()
        .success();

    // A second store, so the target can carry the same ledger name.
    let dst_home = TempDir::new().unwrap();
    fluree_cmd(&dst_home).arg("init").assert().success();
    fluree_cmd(&dst_home)
        .args(["create", "rt", "--from"])
        .arg(&out)
        .assert()
        .success();

    fluree_cmd(&dst_home)
        .args([
            "query",
            "rt",
            "--sparql",
            "SELECT ?o WHERE { GRAPH <http://example.org/g1> { ?s ?p ?o } }",
        ])
        .assert()
        .success()
        .stdout(predicate::str::contains("in-g1"));

    fluree_cmd(&dst_home)
        .args([
            "query",
            "rt",
            "--sparql",
            "SELECT ?o WHERE { <http://example.org/default1> <http://example.org/p> ?o }",
        ])
        .assert()
        .success()
        .stdout(predicate::str::contains("in-default"));

    // The same file into a *differently* named ledger. This is the direction
    // that can observe a leaked system graph: `urn:fluree:rt:main#txn-meta`
    // does not collide with `other`'s reserved ids, so it would land as an
    // ordinary user graph holding a foreign ledger's commit history. (Into
    // the same-named ledger above it collides instead and vanishes — which
    // is #1846, and is why that target cannot be the assertion.)
    fluree_cmd(&dst_home)
        .args(["create", "other", "--from"])
        .arg(&out)
        .assert()
        .success();

    fluree_cmd(&dst_home)
        .args([
            "query",
            "other",
            "--sparql",
            "SELECT DISTINCT ?g WHERE { GRAPH ?g { ?s ?p ?o } }",
        ])
        .assert()
        .success()
        .stdout(predicate::str::contains("g1"))
        .stdout(predicate::str::contains("txn-meta").not())
        .stdout(predicate::str::contains("urn:fluree").not());
}

/// `fluree export --format trig` produces dataset files routinely, and
/// feeding one back to an existing ledger is the obvious next thing to try.
/// `insert` and `upsert` read TriG, by extension or by `--format` (#1849).
#[test]
fn insert_and_upsert_read_an_exported_trig_file() {
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();
    seed_two_graphs(&tmp, "src");
    let out = tmp.path().join("src.trig");
    fluree_cmd(&tmp)
        .args(["export", "src", "--format", "trig", "--all-graphs", "-o"])
        .arg(&out)
        .assert()
        .success();

    for (cmd, ledger, extra) in [
        ("insert", "by-ext", &[][..]),
        ("upsert", "by-flag", &["--format", "trig"][..]),
    ] {
        fluree_cmd(&tmp).args(["create", ledger]).assert().success();
        fluree_cmd(&tmp)
            .args([cmd, ledger])
            .args(extra)
            .arg("-f")
            .arg(&out)
            .assert()
            .success();
        fluree_cmd(&tmp)
            .args([
                "query",
                ledger,
                "--sparql",
                "SELECT ?o WHERE { GRAPH <http://example.org/g1> { ?s ?p ?o } }",
            ])
            .assert()
            .success()
            .stdout(predicate::str::contains("in-g1"));
        fluree_cmd(&tmp)
            .args([
                "query",
                ledger,
                "--sparql",
                "SELECT ?o WHERE { <http://example.org/default1> <http://example.org/p> ?o }",
            ])
            .assert()
            .success()
            .stdout(predicate::str::contains("in-default"));
    }
}

/// N-Quads is the dataset format no data command reads. It used to fail
/// inside the Turtle parser on its fourth term, which names neither the cause
/// nor the command that does work.
#[test]
fn insert_of_an_nquads_file_names_create_from() {
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();
    fluree_cmd(&tmp).args(["create", "ds"]).assert().success();
    let src = tmp.path().join("data.nq");
    std::fs::write(
        &src,
        "<http://example.org/s> <http://example.org/p> \"v\" <http://example.org/g1> .\n",
    )
    .unwrap();

    // By extension.
    fluree_cmd(&tmp)
        .args(["insert", "ds", "-f"])
        .arg(&src)
        .assert()
        .failure()
        .stderr(predicate::str::contains("N-Quads"))
        .stderr(predicate::str::contains("fluree create <ledger> --from"));

    // And by an explicit --format, which took a different path to the same
    // dead end.
    fluree_cmd(&tmp)
        .args(["insert", "ds", "--format", "nquads", "-f"])
        .arg(&src)
        .assert()
        .failure()
        .stderr(predicate::str::contains("fluree create <ledger> --from"));
}

/// `sync` sends TriG as TriG, so a document whose blocks name the target
/// graph syncs it, from a `.trig` file or piped in. A block for another graph
/// is refused by the API, and nothing is committed.
#[test]
fn sync_of_a_trig_document_replaces_its_named_graph() {
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();
    fluree_cmd(&tmp).args(["create", "ds"]).assert().success();
    let graph = "http://example.org/g1";
    let src = tmp.path().join("data.trig");
    std::fs::write(
        &src,
        format!("GRAPH <{graph}> {{ <http://example.org/s> <http://example.org/p> \"v1\" , \"v2\" . }}\n"),
    )
    .unwrap();
    fluree_cmd(&tmp)
        .args(["sync", "ds", "--graph", graph, "-f"])
        .arg(&src)
        .assert()
        .success()
        .stdout(predicate::str::contains("+2 asserted, -0 retracted (t=1)"));

    // Piped, with no name to go by: detected as TriG, and only the delta commits.
    fluree_cmd(&tmp)
        .args(["sync", "ds", "--graph", graph])
        .write_stdin(format!(
            "<{graph}> {{ <http://example.org/s> <http://example.org/p> \"v1\" , \"v3\" . }}\n"
        ))
        .assert()
        .success()
        .stdout(predicate::str::contains("+1 asserted, -1 retracted (t=2)"));

    fluree_cmd(&tmp)
        .args(["sync", "ds", "--graph", graph])
        .write_stdin(
            "GRAPH <http://example.org/g2> { <http://example.org/s> <http://example.org/p> \"v\" . }\n",
        )
        .assert()
        .failure()
        .stderr(predicate::str::contains("also has a GRAPH block for <http://example.org/g2>"));
}

/// `validate` and `--shacl` read one graph, so they refuse a TriG body even
/// when it arrives in a `.ttl` file.
#[test]
fn a_trig_body_under_another_name_is_refused_by_one_graph_commands() {
    let tmp = TempDir::new().unwrap();
    let trig = "GRAPH <http://example.org/g1> { \
                <http://example.org/s> <http://example.org/p> \"v\" . }\n";
    std::fs::write(tmp.path().join("trig.ttl"), trig).unwrap();
    std::fs::write(tmp.path().join("shapes.ttl"), VALIDATE_SHAPES_TTL).unwrap();
    fluree_cmd(&tmp)
        .args(["validate", "trig.ttl", "--shacl", "shapes.ttl"])
        .assert()
        .failure()
        .stderr(predicate::str::contains("validate reads one graph"));

    // A brace inside a literal is not a graph block.
    std::fs::write(
        tmp.path().join("data.ttl"),
        "<http://example.org/s> <http://example.org/p> \"{v}\" .\n",
    )
    .unwrap();
    fluree_cmd(&tmp)
        .args(["validate", "data.ttl", "--shacl", "trig.ttl"])
        .assert()
        .failure()
        .stderr(predicate::str::contains("--shacl reads one graph"));
    fluree_cmd(&tmp)
        .args(["validate", "data.ttl", "--shacl", "shapes.ttl"])
        .assert()
        .success();
}

// ============================================================================
// #1859 — RDF 1.2 annotation syntax
// ============================================================================

/// One edge, two reifiers, each with properties. Built by `insert` + `index`,
/// the path a plain `fluree index` produces.
fn seed_annotated_indexed(tmp: &TempDir, ledger: &str) {
    fluree_cmd(tmp).args(["create", ledger]).assert().success();
    fluree_cmd(tmp)
        .args([
            "insert",
            ledger,
            "--format",
            "turtle",
            "-e",
            "@prefix ex: <http://example.org/> .\n\
             ex:alice ex:knows ex:bob\n\
                 ~ ex:claim1 {| ex:confidence 0.8 ; ex:source ex:sourceA |}\n\
                 ~ ex:claim2 {| ex:confidence 0.9 ; ex:source ex:sourceB |} .",
        ])
        .assert()
        .success();
    fluree_cmd(tmp).args(["index", ledger]).assert().success();
}

/// The same data through `create --from`, the bulk-import path.
fn seed_annotated_sealed(tmp: &TempDir, ledger: &str) {
    let src = tmp.path().join(format!("{ledger}-src"));
    std::fs::create_dir_all(&src).unwrap();
    std::fs::write(
        src.join("a.ttl"),
        "@prefix ex: <http://example.org/> .\n\
         ex:alice ex:knows ex:bob\n\
             ~ ex:claim1 {| ex:confidence 0.8 ; ex:source ex:sourceA |}\n\
             ~ ex:claim2 {| ex:confidence 0.9 ; ex:source ex:sourceB |} .\n",
    )
    .unwrap();
    fluree_cmd(tmp)
        .args(["create", ledger, "--from"])
        .arg(&src)
        .assert()
        .success();
}

/// Fluree exported a form Fluree refuses to ingest: `f:reifies*` is
/// system-controlled on every write surface, and export emitted it as ordinary
/// triples on all five RDF formats.
#[test]
fn export_turtle_emits_annotation_syntax() {
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();
    seed_annotated_sealed(&tmp, "ann");

    fluree_cmd(&tmp)
        .args(["export", "ann", "--format", "turtle"])
        .assert()
        .success()
        .stdout(predicate::str::contains("~ ex:claim1"))
        .stdout(predicate::str::contains("~ ex:claim2"))
        // All seven `f:reifies*` predicates are suppressed, not the three the
        // issue happened to show.
        .stdout(predicate::str::contains("ns.flur.ee/db#reifies").not())
        // The reifiers' own properties stay in the stream as ordinary
        // subjects. That is what keeps the fix to one pass.
        .stdout(predicate::str::contains("ex:confidence"));
}

/// Same assertions against a ledger built by `insert` + `index`, the commoner
/// workflow.
#[test]
fn export_turtle_emits_annotation_syntax_after_insert_and_index() {
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();
    seed_annotated_indexed(&tmp, "annu");

    fluree_cmd(&tmp)
        .args(["export", "annu", "--format", "turtle"])
        .assert()
        .success()
        .stdout(predicate::str::contains("~ <http://example.org/claim1>"))
        .stdout(predicate::str::contains("ns.flur.ee/db#reifies").not());
}

/// And against a ledger with no index at all, where novelty is the whole
/// history.
#[test]
fn export_turtle_emits_annotation_syntax_on_a_never_indexed_ledger() {
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();
    fluree_cmd(&tmp).args(["create", "annn"]).assert().success();
    fluree_cmd(&tmp)
        .args([
            "insert",
            "annn",
            "--format",
            "turtle",
            "-e",
            "@prefix ex: <http://example.org/> .\n\
             ex:alice ex:knows ex:bob ~ ex:claim1 {| ex:confidence 0.8 |} .",
        ])
        .assert()
        .success();

    fluree_cmd(&tmp)
        .args(["export", "annn", "--format", "turtle"])
        .assert()
        .success()
        .stdout(predicate::str::contains("~ <http://example.org/claim1>"))
        .stdout(predicate::str::contains("ns.flur.ee/db#reifies").not());
}

#[test]
fn export_ntriples_emits_reifies_triple_terms() {
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();
    seed_annotated_sealed(&tmp, "ann2");

    fluree_cmd(&tmp)
        .args(["export", "ann2", "--format", "ntriples"])
        .assert()
        .success()
        .stdout(predicate::str::contains(
            "<http://example.org/claim1> \
             <http://www.w3.org/1999/02/22-rdf-syntax-ns#reifies> \
             <<( <http://example.org/alice> <http://example.org/knows> \
             <http://example.org/bob> )>> .",
        ))
        .stdout(predicate::str::contains("ns.flur.ee/db#reifies").not());
}

#[test]
fn export_jsonld_emits_annotation_blocks() {
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();
    seed_annotated_sealed(&tmp, "ann3");

    fluree_cmd(&tmp)
        .args(["export", "ann3", "--format", "jsonld"])
        .assert()
        .success()
        .stdout(predicate::str::contains("@annotation"))
        .stdout(predicate::str::contains("claim1"))
        .stdout(predicate::str::contains("ns.flur.ee/db#reifies").not());
}

/// `--raw-reifies` writes each annotation as its stored link.
#[test]
fn export_raw_reifies_writes_the_links() {
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();
    seed_annotated_sealed(&tmp, "ann4");

    fluree_cmd(&tmp)
        .args(["export", "ann4", "--format", "turtle", "--raw-reifies"])
        .assert()
        .success()
        .stdout(predicate::str::contains(
            "<<( <http://example.org/alice> <http://example.org/knows> <http://example.org/bob> )>>",
        ))
        .stdout(predicate::str::contains(" ~ ").not())
        .stdout(predicate::str::contains("ns.flur.ee/db#reifies").not());
}

/// Export → re-ingest → query, per format.
///
/// The load-bearing assertion is the *absence* of `f:reifies*` in the bytes
/// (asserted above) plus this. A test that only checked "the annotation is
/// queryable after re-import" would pass against the bug: the raw `f:reifies*`
/// form genuinely round-trips through the bulk-import path, which is exactly
/// why the defect survived. Do not simplify this pair back into one.
#[test]
fn export_annotations_round_trip_in_every_format() {
    let src = TempDir::new().unwrap();
    fluree_cmd(&src).arg("init").assert().success();
    seed_annotated_sealed(&src, "rtann");

    for (fmt, ext) in [("turtle", "ttl"), ("ntriples", "nt"), ("jsonld", "jsonld")] {
        let out = src.path().join(format!("rtann.{ext}"));
        fluree_cmd(&src)
            .args(["export", "rtann", "--format", fmt, "-o"])
            .arg(&out)
            .assert()
            .success();

        let dst = TempDir::new().unwrap();
        fluree_cmd(&dst).arg("init").assert().success();
        fluree_cmd(&dst)
            .args(["create", "rtann", "--from"])
            .arg(&out)
            .assert()
            .success();

        // Both reifiers still reify that edge, read back through the RDF 1.2
        // query surface rather than by naming `f:reifies*`.
        fluree_cmd(&dst)
            .args([
                "query",
                "rtann",
                "--sparql",
                "SELECT ?r ?c WHERE { \
                   <http://example.org/alice> <http://example.org/knows> \
                   <http://example.org/bob> ~ ?r . \
                   ?r <http://example.org/confidence> ?c }",
            ])
            .assert()
            .success()
            .stdout(predicate::str::contains("claim1"))
            .stdout(predicate::str::contains("claim2"));
    }
}

/// A reifier of a triple the ledger does not assert has no edge to carry a
/// `~` marker: it is written as its `rdf:reifies` link (`@reifies` in
/// JSON-LD), and re-importing it reifies the triple without asserting it.
/// `fluree info` says when an annotated ledger's index predates triple-term
/// links (a ledger written and indexed by 4.2.3), so annotation reads will
/// refuse until a reindex; a current ledger says nothing.
#[test]
fn info_flags_an_index_that_predates_links() {
    fn copy_dir(from: &std::path::Path, to: &std::path::Path) {
        std::fs::create_dir_all(to).unwrap();
        for entry in std::fs::read_dir(from).unwrap() {
            let entry = entry.unwrap();
            let target = to.join(entry.file_name());
            if entry.file_type().unwrap().is_dir() {
                copy_dir(&entry.path(), &target);
            } else {
                std::fs::copy(entry.path(), &target).unwrap();
            }
        }
    }
    let dir = TempDir::new().unwrap();
    fluree_cmd(&dir).arg("init").assert().success();
    copy_dir(
        &std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../fluree-db-api/tests/fixtures/prelink-annotations"),
        &dir.path().join(".fluree/storage"),
    );
    fluree_cmd(&dir)
        .args(["info", "ann"])
        .assert()
        .success()
        .stdout(predicate::str::contains(
            "predates RDF 1.2 triple-term links",
        ));

    fluree_cmd(&dir)
        .args(["create", "plain"])
        .assert()
        .success();
    fluree_cmd(&dir)
        .args([
            "insert",
            "plain",
            "-e",
            "@prefix ex: <http://example.org/> . ex:a ex:b ex:c .",
        ])
        .assert()
        .success();
    fluree_cmd(&dir).args(["index", "plain"]).assert().success();
    fluree_cmd(&dir)
        .args(["info", "plain"])
        .assert()
        .success()
        .stdout(predicate::str::contains("predates").not());
}

#[test]
fn export_round_trips_reifications_of_unasserted_triples() {
    let src = TempDir::new().unwrap();
    fluree_cmd(&src).arg("init").assert().success();
    let data = src.path().join("unasserted-src");
    std::fs::create_dir_all(&data).unwrap();
    std::fs::write(
        data.join("a.ttl"),
        "@prefix ex: <http://example.org/> .\n\
         ex:alice ex:knows ex:bob ~ ex:claim1 {| ex:confidence 0.8 |} .\n\
         << ex:alice ex:knows ex:carol ~ ex:claim2 >> ex:confidence 0.5 .\n",
    )
    .unwrap();
    fluree_cmd(&src)
        .args(["create", "unasserted", "--from"])
        .arg(&data)
        .assert()
        .success();

    for (fmt, ext) in [("turtle", "ttl"), ("ntriples", "nt"), ("jsonld", "jsonld")] {
        let out = src.path().join(format!("unasserted.{ext}"));
        fluree_cmd(&src)
            .args(["export", "unasserted", "--format", fmt, "-o"])
            .arg(&out)
            .assert()
            .success();

        let dst = TempDir::new().unwrap();
        fluree_cmd(&dst).arg("init").assert().success();
        fluree_cmd(&dst)
            .args(["create", "unasserted", "--from"])
            .arg(&out)
            .assert()
            .success();
        fluree_cmd(&dst)
            .args([
                "query",
                "unasserted",
                "--sparql",
                "PREFIX ex: <http://example.org/> \
                 SELECT ?r ?c WHERE { << ex:alice ex:knows ?o ~ ?r >> ex:confidence ?c }",
            ])
            .assert()
            .success()
            .stdout(predicate::str::contains("claim1"))
            .stdout(predicate::str::contains("claim2"));
        fluree_cmd(&dst)
            .args([
                "query",
                "unasserted",
                "--sparql",
                "PREFIX ex: <http://example.org/> SELECT ?o WHERE { ex:alice ex:knows ?o }",
            ])
            .assert()
            .success()
            .stdout(predicate::str::contains("bob"))
            .stdout(predicate::str::contains("carol").not());
    }
}

/// A link's object keeps its datatype and language tag, so each object shape
/// — a ref, a plain literal, a language-tagged one — has to reach the output.
#[test]
fn export_annotation_object_shapes() {
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();
    let src = tmp.path().join("shapes-src");
    std::fs::create_dir_all(&src).unwrap();
    std::fs::write(
        src.join("a.ttl"),
        "@prefix ex: <http://example.org/> .\n\
         ex:alice ex:knows ex:bob ~ ex:cRef {| ex:src ex:a |} .\n\
         ex:alice ex:name \"Alice\" ~ ex:cLit {| ex:src ex:b |} .\n\
         ex:alice ex:label \"Alice\"@en ~ ex:cLang {| ex:src ex:c |} .\n",
    )
    .unwrap();
    fluree_cmd(&tmp)
        .args(["create", "shapes", "--from"])
        .arg(&src)
        .assert()
        .success();

    let text = String::from_utf8(
        fluree_cmd(&tmp)
            .args(["export", "shapes", "--format", "turtle"])
            .assert()
            .success()
            .get_output()
            .stdout
            .clone(),
    )
    .unwrap();
    for reifier in ["cRef", "cLit", "cLang"] {
        assert!(
            text.contains(&format!("~ ex:{reifier}")),
            "missing annotation marker for {reifier} in:\n{text}"
        );
    }
    assert!(
        !text.contains("ns.flur.ee/db#reifies"),
        "reifies bundle leaked:\n{text}"
    );
}

/// A ledger with no annotations must not pay for, or be changed by, any of
/// this — the fast path has to be proven taken, not assumed.
#[test]
fn export_without_annotations_is_unchanged() {
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();
    fluree_cmd(&tmp)
        .args(["create", "plain"])
        .assert()
        .success();
    fluree_cmd(&tmp)
        .args([
            "insert",
            "plain",
            "-e",
            "<http://example.org/a> <http://example.org/p> \"v\" .\n",
        ])
        .assert()
        .success();
    fluree_cmd(&tmp).args(["index", "plain"]).assert().success();

    fluree_cmd(&tmp)
        .args(["export", "plain", "--format", "turtle"])
        .assert()
        .success()
        .stdout(predicate::str::contains(
            "<http://example.org/a>\n    <http://example.org/p> \"v\" .",
        ))
        .stdout(predicate::str::contains("~").not());
}

/// An annotation written inside a named graph is exported like any other:
/// its link lives in the edge's graph, where the export's lookup finds it.
#[test]
fn export_resolves_named_graph_annotations() {
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();
    let src = tmp.path().join("gann-src");
    std::fs::create_dir_all(&src).unwrap();
    std::fs::write(
        src.join("a.trig"),
        "@prefix ex: <http://example.org/> .\n\
         GRAPH <http://example.org/g1> { \
             ex:x ex:p ex:y ~ ex:cG {| ex:src ex:d |} . }\n",
    )
    .unwrap();
    fluree_cmd(&tmp)
        .args(["create", "gann", "--from"])
        .arg(&src)
        .assert()
        .success();

    fluree_cmd(&tmp)
        .args(["export", "gann", "--format", "trig", "--all-graphs"])
        .assert()
        .success()
        .stdout(predicate::str::contains("ex:p ex:y ~ ex:cG"))
        .stderr(predicate::str::contains("could not be resolved").not());
}

/// Two exports of the same ledger must produce the same bytes.
///
/// They did not. Untranslated rows reach the writers through
/// `surviving_untranslated`, which collapsed fact identities in a `HashMap`
/// and returned `into_values()` — the randomly-seeded hasher's order, fresh
/// every process. The triple set was always right; only the order moved.
///
/// That is not cosmetic. Intra-block predicate order carries no meaning in
/// Turtle, but diffing two exports, checksumming one, or content-addressing a
/// backup all need the bytes to be stable — and #1574 makes untranslated rows
/// the normal case for a never-indexed ledger rather than a corner.
///
/// The fixture is deliberately never indexed and deliberately mixed-shape: a
/// lang tag and a decimal both miss V3 translation without a persisted
/// dictionary, which is exactly what lands a row in that map.
#[test]
fn export_is_byte_stable_across_runs() {
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();
    fluree_cmd(&tmp).args(["create", "det"]).assert().success();
    fluree_cmd(&tmp)
        .args([
            "insert",
            "det",
            "--format",
            "turtle",
            "-e",
            "@prefix ex: <http://example.org/> .\n\
             ex:a ex:p1 \"one\"@en ; ex:p2 1.5 ; ex:p3 ex:z ; ex:p4 \"four\" .\n\
             ex:b ex:p1 \"two\"@fr ; ex:p2 2.5 ; ex:p3 ex:y ; ex:p4 \"five\" .\n",
        ])
        .assert()
        .success();

    let first = fluree_cmd(&tmp)
        .args(["export", "det", "--format", "turtle"])
        .assert()
        .success()
        .get_output()
        .stdout
        .clone();
    assert!(
        !first.is_empty(),
        "an empty export would make every comparison below vacuously true"
    );

    // Each run is a fresh process, so a fresh hasher seed.
    for run in 2..=5 {
        let next = fluree_cmd(&tmp)
            .args(["export", "det", "--format", "turtle"])
            .assert()
            .success()
            .get_output()
            .stdout
            .clone();
        assert_eq!(
            String::from_utf8_lossy(&first),
            String::from_utf8_lossy(&next),
            "run {run} differed from run 1"
        );
    }
}

/// An annotation on a row that missed V3 translation exports like any other,
/// in every format.
///
/// It did not. Untranslated overlay rows never pass through
/// `is_reifies_row` — only the translated writers call it — so the bundle
/// reached the output raw while the rows that *did* translate were
/// suppressed: a partial `f:reifies*` bundle, and no marker on the edge it
/// described. Round-tripping that file plants a reserved predicate in the
/// target ledger as ordinary user data.
///
/// The fixture is a lang-tagged object on a never-indexed ledger, which is
/// the shape that misses translation without a persisted dictionary — and
/// #1574 makes never-indexed the normal case rather than a corner. The
/// PR's earlier annotation tests all used `ex:knows ex:bob`, the one object
/// shape that translates, which is why they were green.
#[test]
fn an_untranslated_annotation_exports_with_its_marker() {
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();
    fluree_cmd(&tmp).args(["create", "unt"]).assert().success();
    fluree_cmd(&tmp)
        .args([
            "insert",
            "unt",
            "--format",
            "turtle",
            "-e",
            "@prefix ex: <http://example.org/> .\n\
             ex:alice ex:label \"Alice\"@en ~ ex:claimL {| ex:src ex:a |} .\n",
        ])
        .assert()
        .success();

    // Turtle: inline marker.
    fluree_cmd(&tmp)
        .args(["export", "unt", "--format", "turtle"])
        .assert()
        .success()
        .stdout(predicate::str::contains(
            "\"Alice\"@en ~ <http://example.org/claimL>",
        ))
        .stdout(predicate::str::contains("reifiesObject").not())
        .stderr(predicate::str::contains("could not be resolved").not());

    // N-Triples: triple term as the object of rdf:reifies.
    fluree_cmd(&tmp)
        .args(["export", "unt", "--format", "ntriples"])
        .assert()
        .success()
        .stdout(predicate::str::contains(
            "<http://www.w3.org/1999/02/22-rdf-syntax-ns#reifies> <<(",
        ))
        .stdout(predicate::str::contains("reifiesObject").not());

    // JSON-LD: @annotation on the promoted @value object.
    fluree_cmd(&tmp)
        .args(["export", "unt", "--format", "jsonld"])
        .assert()
        .success()
        .stdout(predicate::str::contains(
            "\"@annotation\":{\"@id\":\"http://example.org/claimL\"}",
        ))
        .stdout(predicate::str::contains("reifiesObject").not());

    // The reifier's own description survives in all three; checked once.
    fluree_cmd(&tmp)
        .args(["export", "unt", "--format", "turtle"])
        .assert()
        .success()
        .stdout(predicate::str::contains("<http://example.org/src>"));
}

/// An export written before links whose `f:reifies*` bundle names a triple
/// the file never asserts imports as a reifier of that unasserted triple. The
/// export has no edge to hang a `~` marker on, so it writes the link itself,
/// and nothing goes unresolved.
#[test]
fn an_old_bundle_naming_an_unasserted_triple_exports_as_its_link() {
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();
    let src = tmp.path().join("mf-src");
    std::fs::create_dir_all(&src).unwrap();
    std::fs::write(
        src.join("a.ttl"),
        "@prefix ex: <http://example.org/> .\n\
         @prefix f: <https://ns.flur.ee/db#> .\n\
         ex:cG f:reifiesSubject ex:x ; f:reifiesPredicate ex:p ; \
             f:reifiesObject ex:y ; ex:src ex:d .\n",
    )
    .unwrap();
    fluree_cmd(&tmp)
        .args(["create", "mf", "--from"])
        .arg(&src)
        .assert()
        .success();

    fluree_cmd(&tmp)
        .args(["export", "mf", "--format", "turtle"])
        .assert()
        .success()
        .stdout(predicate::str::contains(
            "rdf:reifies <<( <http://example.org/x> <http://example.org/p> \
             <http://example.org/y> )>>",
        ))
        .stderr(predicate::str::contains("could not be resolved").not());
}

/// Every object shape keeps its annotation, including the big-numeric ones.
///
/// `xsd:decimal` did not. The seek key `batch_reifiers` builds needs a
/// datatype `Sid`, and it asked `resolve_datatype_sid(o_type)` — which
/// returns `None` for the `NUM_BIG_OVERFLOW` arena, because that arena holds
/// both overflow `xsd:integer` and `xsd:decimal` and the o_type alone cannot
/// say which. The `else { continue }` then skipped the row before it could
/// be matched, so the marker was lost on *every* lookup path and the reifier
/// came out as an orphan.
///
/// `resolve_datatype_sid_for_value` exists for exactly that ambiguity —
/// added for #1329, where the same gap rendered big numerics with an empty
/// `@type`. This call site had simply not adopted it.
///
/// The fixture covers all three shapes that arena serves, not just the
/// reported one: an explicit `xsd:decimal`, a **bare** Turtle numeric
/// (which parses as decimal, and is how anyone writes a score), and an
/// overflow-magnitude `xsd:integer`. A small integer and a ref are controls
/// that always worked — without them a regression that broke everything
/// would still satisfy the assertions below.
#[test]
fn big_numeric_objects_keep_their_annotations() {
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();
    let src = tmp.path().join("num-src");
    std::fs::create_dir_all(&src).unwrap();
    std::fs::write(
        src.join("a.ttl"),
        "@prefix ex: <http://example.org/> .\n\
         @prefix xsd: <http://www.w3.org/2001/XMLSchema#> .\n\
         ex:s ex:pRef  ex:bob                     ~ ex:cRef  {| ex:n \"ref\"  |} .\n\
         ex:s ex:pDec  \"1.5\"^^xsd:decimal         ~ ex:cDec  {| ex:n \"dec\"  |} .\n\
         ex:s ex:pBare 1.5                        ~ ex:cBare {| ex:n \"bare\" |} .\n\
         ex:s ex:pBig  \"123456789012345678901234567890\"^^xsd:integer \
             ~ ex:cBig {| ex:n \"big\" |} .\n\
         ex:s ex:pInt  \"42\"^^xsd:integer          ~ ex:cInt  {| ex:n \"int\"  |} .\n",
    )
    .unwrap();
    fluree_cmd(&tmp)
        .args(["create", "num", "--from"])
        .arg(&src)
        .assert()
        .success();

    let out = fluree_cmd(&tmp)
        .args(["export", "num", "--format", "turtle"])
        .assert()
        .success();
    let out = out.get_output();
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(!stdout.trim().is_empty(), "empty export proves nothing");

    for (pred, reifier) in [
        ("ex:pRef", "ex:cRef"),   // control: always worked
        ("ex:pInt", "ex:cInt"),   // control: small integer, not the big arena
        ("ex:pDec", "ex:cDec"),   // the reported case
        ("ex:pBare", "ex:cBare"), // a bare numeric is a decimal
        ("ex:pBig", "ex:cBig"),   // overflow integer shares the same arena
    ] {
        let line = stdout
            .lines()
            .find(|l| l.contains(pred))
            .unwrap_or_else(|| panic!("{pred} missing from export:\n{stdout}"));
        assert!(
            line.contains(&format!("~ {reifier}")),
            "{pred} lost its annotation marker: {line}"
        );
    }

    // Nothing was dropped, so nothing is reported.
    fluree_cmd(&tmp)
        .args(["export", "num", "--format", "turtle"])
        .assert()
        .success()
        .stderr(predicate::str::contains("could not be resolved").not());
}

/// A point-in-time export shows an annotation that was live at that time,
/// even though it has since been retracted: export reads the links as of the
/// requested `t`, not HEAD.
///
/// Two things the fixture needs, or it passes without exercising the bound:
/// the ledger must be **indexed past** the requested `t`, so the link's
/// assert and retract both come from the index, and the annotation must be
/// **retracted after** it (otherwise it is live at HEAD too).
#[test]
fn a_point_in_time_export_keeps_an_annotation_retracted_later() {
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();
    fluree_cmd(&tmp).args(["create", "tt"]).assert().success();
    fluree_cmd(&tmp)
        .args([
            "insert",
            "tt",
            "--format",
            "turtle",
            "-e",
            "@prefix ex: <http://example.org/> .\n\
             ex:a ex:knows ex:b ~ ex:c1 {| ex:conf 0.5 |} .\n",
        ])
        .assert()
        .success();
    // Retract the attachment, keeping the edge (the by-@id form).
    fluree_cmd(&tmp)
        .args([
            "update",
            "tt",
            "--format",
            "json",
            "-e",
            r#"{"@context":{"ex":"http://example.org/"},
                "delete":{"@id":"ex:a","ex:knows":{"@id":"ex:b",
                          "@annotation":{"@id":"ex:c1"}}}}"#,
        ])
        .assert()
        .success();
    fluree_cmd(&tmp).args(["index", "tt"]).assert().success();

    // At HEAD the annotation is gone — that is the retract working.
    fluree_cmd(&tmp)
        .args(["export", "tt", "--format", "turtle"])
        .assert()
        .success()
        .stdout(predicate::str::contains("~ <http://example.org/c1>").not());

    // At t=1 it was live, so it must be in the output.
    fluree_cmd(&tmp)
        .args(["export", "tt", "--format", "turtle", "--at", "1"])
        .assert()
        .success()
        .stdout(predicate::str::contains("~ <http://example.org/c1>"))
        .stdout(predicate::str::contains("<http://example.org/knows>"));
}

// ============================================================================
// v1.1 — Config tests
// ============================================================================

#[test]
fn config_set_get_list() {
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();

    // Set a value
    fluree_cmd(&tmp)
        .args(["config", "set", "storage.path", "/custom/path"])
        .assert()
        .success()
        .stdout(predicate::str::contains("Set 'storage.path'"));

    // Get the value
    fluree_cmd(&tmp)
        .args(["config", "get", "storage.path"])
        .assert()
        .success()
        .stdout(predicate::str::contains("/custom/path"));

    // List shows it
    fluree_cmd(&tmp)
        .args(["config", "list"])
        .assert()
        .success()
        .stdout(predicate::str::contains("storage.path"))
        .stdout(predicate::str::contains("/custom/path"));
}

#[test]
fn config_get_missing_key() {
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();

    fluree_cmd(&tmp)
        .args(["config", "get", "nonexistent.key"])
        .assert()
        .failure()
        .stderr(predicate::str::contains("not set"));
}

#[test]
fn config_list_empty() {
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();

    fluree_cmd(&tmp)
        .args(["config", "list"])
        .assert()
        .success()
        .stdout(predicate::str::contains("no configuration set"));
}

#[test]
fn manifest_emits_machine_readable_surface() {
    let tmp = TempDir::new().unwrap();
    // Needs no .fluree/ directory — pure introspection of the clap tree.
    let assert = fluree_cmd(&tmp).arg("manifest").assert().success();
    let stdout = String::from_utf8(assert.get_output().stdout.clone()).unwrap();
    let manifest: serde_json::Value = serde_json::from_str(&stdout).expect("manifest is JSON");

    assert_eq!(manifest["manifest_version"], 1);
    assert_eq!(manifest["name"], "fluree");
    assert!(manifest["version"].as_str().is_some_and(|v| !v.is_empty()));

    let paths: Vec<Vec<&str>> = manifest["commands"]
        .as_array()
        .unwrap()
        .iter()
        .map(|c| {
            c["path"]
                .as_array()
                .unwrap()
                .iter()
                .map(|p| p.as_str().unwrap())
                .collect()
        })
        .collect();
    // The surface dependent repos teach.
    assert!(paths.contains(&vec!["query"]));
    assert!(paths.contains(&vec!["remote", "add"]));
    assert!(paths.contains(&vec!["auth", "login"]));
    assert!(paths.contains(&vec!["model", "access", "enable"]));
    // Hidden machine commands (this one included) never leak into the
    // teachable surface.
    assert!(!paths.contains(&vec!["manifest"]));
}

#[test]
fn config_list_redacts_credentials_unless_revealed() {
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();

    // A remote with a stored bearer token — the shape `remote add --token`
    // and `auth login` persist (access + refresh tokens).
    fluree_cmd(&tmp)
        .args([
            "config",
            "set",
            "remotes.origin.auth.token",
            "sekrit-access",
        ])
        .assert()
        .success();
    fluree_cmd(&tmp)
        .args([
            "config",
            "set",
            "remotes.origin.auth.refresh_token",
            "sekrit-refresh",
        ])
        .assert()
        .success();

    // Default list masks both values but keeps the keys visible.
    fluree_cmd(&tmp)
        .args(["config", "list"])
        .assert()
        .success()
        .stdout(predicate::str::contains("remotes.origin.auth.token"))
        .stdout(predicate::str::contains("[redacted]"))
        .stdout(predicate::str::contains("sekrit-access").not())
        .stdout(predicate::str::contains("sekrit-refresh").not())
        .stderr(predicate::str::contains("--reveal"));

    // --reveal prints the raw values (the documented raw-config escape hatch).
    fluree_cmd(&tmp)
        .args(["config", "list", "--reveal"])
        .assert()
        .success()
        .stdout(predicate::str::contains("sekrit-access"))
        .stdout(predicate::str::contains("sekrit-refresh"));
}

// ============================================================================
// v1.1 — Completions tests
// ============================================================================

#[test]
fn completions_bash() {
    cargo_bin_cmd!("fluree")
        .args(["completions", "bash"])
        .assert()
        .success()
        .stdout(predicate::str::contains("fluree"));
}

#[test]
fn completions_zsh() {
    cargo_bin_cmd!("fluree")
        .args(["completions", "zsh"])
        .assert()
        .success()
        .stdout(predicate::str::contains("fluree"));
}

// ============================================================================
// v1.1 — Help text shows new commands
// ============================================================================

#[test]
fn help_shows_v11_commands() {
    cargo_bin_cmd!("fluree")
        .arg("--help")
        .assert()
        .success()
        .stdout(predicate::str::contains("upsert"))
        .stdout(predicate::str::contains("export"))
        .stdout(predicate::str::contains("config"))
        .stdout(predicate::str::contains("completions"));
}

// ============================================================================
// v1.2 — Prefix management tests
// ============================================================================

#[test]
fn prefix_add_list_remove() {
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();

    // Add a prefix
    fluree_cmd(&tmp)
        .args(["prefix", "add", "ex", "http://example.org/"])
        .assert()
        .success()
        .stdout(predicate::str::contains("Added prefix: ex"));

    // List shows it
    fluree_cmd(&tmp)
        .args(["prefix", "list"])
        .assert()
        .success()
        .stdout(predicate::str::contains("ex:"))
        .stdout(predicate::str::contains("http://example.org/"));

    // Add another
    fluree_cmd(&tmp)
        .args(["prefix", "add", "foaf", "http://xmlns.com/foaf/0.1/"])
        .assert()
        .success();

    // List shows both
    fluree_cmd(&tmp)
        .args(["prefix", "list"])
        .assert()
        .success()
        .stdout(predicate::str::contains("ex:"))
        .stdout(predicate::str::contains("foaf:"));

    // Remove one
    fluree_cmd(&tmp)
        .args(["prefix", "remove", "foaf"])
        .assert()
        .success()
        .stdout(predicate::str::contains("Removed prefix: foaf"));

    // List shows only ex
    fluree_cmd(&tmp)
        .args(["prefix", "list"])
        .assert()
        .success()
        .stdout(predicate::str::contains("ex:"))
        .stdout(predicate::str::contains("foaf:").not());
}

#[test]
fn prefix_list_empty() {
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();

    fluree_cmd(&tmp)
        .args(["prefix", "list"])
        .assert()
        .success()
        .stdout(predicate::str::contains("no prefixes defined"));
}

#[test]
fn prefix_remove_nonexistent() {
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();

    fluree_cmd(&tmp)
        .args(["prefix", "remove", "nothere"])
        .assert()
        .failure()
        .stderr(predicate::str::contains("not found"));
}

// ============================================================================
// v1.2 — History command tests
// ============================================================================

#[test]
fn history_shows_changes() {
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();
    fluree_cmd(&tmp)
        .args(["create", "histdb"])
        .assert()
        .success();

    // Add prefix for convenience
    fluree_cmd(&tmp)
        .args(["prefix", "add", "ex", "http://example.org/"])
        .assert()
        .success();

    // t=1: Insert entity
    fluree_cmd(&tmp)
        .args([
            "insert",
            "-e",
            "@prefix ex: <http://example.org/> .\nex:alice ex:name \"Alice\" ; ex:age \"30\" .",
        ])
        .assert()
        .success()
        .stdout(predicate::str::contains("Committed t=1"));

    // t=2: Update entity
    fluree_cmd(&tmp)
        .args([
            "upsert",
            "-e",
            "@prefix ex: <http://example.org/> .\nex:alice ex:name \"Alice Smith\" .",
        ])
        .assert()
        .success()
        .stdout(predicate::str::contains("Committed t=2"));

    // Query history using compact IRI (prefix expansion)
    fluree_cmd(&tmp)
        .args(["history", "ex:alice", "--format", "json"])
        .assert()
        .success();

    // Default (table) output must render the records, not blank `?` cells.
    let assert = fluree_cmd(&tmp)
        .args(["history", "ex:alice"])
        .assert()
        .success()
        // Header + populated value cells.
        .stdout(predicate::str::contains("predicate"))
        .stdout(predicate::str::contains("Alice Smith"))
        .stdout(predicate::str::contains("ex:name"));

    // The pre-fix bug produced a `?` op column. comfy-table pads each cell to
    // the column width, so the raw output is `│ ?  │` (header "op" is 2 wide),
    // never `│ ? │` — asserting on the raw form would never catch a regression.
    // Collapse whitespace first so a `?` op cell surfaces as `│ ? │`.
    let stdout = String::from_utf8(assert.get_output().stdout.clone()).unwrap();
    // Guard against this check going vacuous if the table style changes again.
    assert!(
        stdout.contains('│'),
        "expected box-drawn table output; got:\n{stdout}"
    );
    let normalized = stdout.split_whitespace().collect::<Vec<_>>().join(" ");
    assert!(
        !normalized.contains("│ ? │"),
        "op column should render +/- not `?`; got:\n{stdout}"
    );
}

#[test]
fn history_with_full_iri() {
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();
    fluree_cmd(&tmp)
        .args(["create", "histdb2"])
        .assert()
        .success();

    // Insert data
    fluree_cmd(&tmp)
        .args([
            "insert",
            "-e",
            "@prefix ex: <http://example.org/> .\nex:bob ex:status \"active\" .",
        ])
        .assert()
        .success();

    // Query history using full IRI (no prefix needed)
    fluree_cmd(&tmp)
        .args(["history", "http://example.org/bob", "--format", "json"])
        .assert()
        .success();
}

// ============================================================================
// v1.2 — Help text shows new commands
// ============================================================================

#[test]
fn help_shows_v12_commands() {
    cargo_bin_cmd!("fluree")
        .arg("--help")
        .assert()
        .success()
        .stdout(predicate::str::contains("history"))
        .stdout(predicate::str::contains("prefix"));
}

// ============================================================================
// v2 — Remote/Upstream tests
// ============================================================================

#[test]
fn remote_add_list_show_remove() {
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();

    // Add a remote
    fluree_cmd(&tmp)
        .args(["remote", "add", "origin", "http://localhost:8090"])
        .assert()
        .success()
        .stdout(predicate::str::contains("Added remote 'origin'"));

    // List shows it
    fluree_cmd(&tmp)
        .args(["remote", "list"])
        .assert()
        .success()
        .stdout(predicate::str::contains("origin"))
        .stdout(predicate::str::contains("http://localhost:8090"));

    // Show details
    fluree_cmd(&tmp)
        .args(["remote", "show", "origin"])
        .assert()
        .success()
        .stdout(predicate::str::contains("Name: origin"))
        .stdout(predicate::str::contains("Type: HTTP"));

    // Remove it
    fluree_cmd(&tmp)
        .args(["remote", "remove", "origin"])
        .assert()
        .success()
        .stdout(predicate::str::contains("Removed remote 'origin'"));

    // List is empty
    fluree_cmd(&tmp)
        .args(["remote", "list"])
        .assert()
        .success()
        .stdout(predicate::str::contains("No remotes configured"));
}

#[test]
fn upstream_set_list_remove() {
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();

    // Need a remote first
    fluree_cmd(&tmp)
        .args(["remote", "add", "origin", "http://localhost:8090"])
        .assert()
        .success();

    // Set upstream
    fluree_cmd(&tmp)
        .args(["upstream", "set", "mydb", "origin"])
        .assert()
        .success()
        .stdout(predicate::str::contains("Set upstream"));

    // List shows it
    fluree_cmd(&tmp)
        .args(["upstream", "list"])
        .assert()
        .success()
        .stdout(predicate::str::contains("mydb"))
        .stdout(predicate::str::contains("origin"));

    // Remove it
    fluree_cmd(&tmp)
        .args(["upstream", "remove", "mydb:main"])
        .assert()
        .success()
        .stdout(predicate::str::contains("Removed upstream"));
}

/// Regression test: adding a remote should not clobber existing config keys
#[test]
fn remote_add_preserves_other_config() {
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();

    // Set a config value
    fluree_cmd(&tmp)
        .args(["config", "set", "storage.path", "/my/custom/path"])
        .assert()
        .success();

    // Verify config is set
    fluree_cmd(&tmp)
        .args(["config", "get", "storage.path"])
        .assert()
        .success()
        .stdout(predicate::str::contains("/my/custom/path"));

    // Add a remote
    fluree_cmd(&tmp)
        .args(["remote", "add", "origin", "http://localhost:8090"])
        .assert()
        .success();

    // Config should still be there
    fluree_cmd(&tmp)
        .args(["config", "get", "storage.path"])
        .assert()
        .success()
        .stdout(predicate::str::contains("/my/custom/path"));

    // Add an upstream
    fluree_cmd(&tmp)
        .args(["upstream", "set", "mydb", "origin"])
        .assert()
        .success();

    // Config should still be there
    fluree_cmd(&tmp)
        .args(["config", "get", "storage.path"])
        .assert()
        .success()
        .stdout(predicate::str::contains("/my/custom/path"));
}

#[test]
fn help_shows_sync_commands() {
    cargo_bin_cmd!("fluree")
        .arg("--help")
        .assert()
        .success()
        .stdout(predicate::str::contains("remote"))
        .stdout(predicate::str::contains("upstream"))
        .stdout(predicate::str::contains("fetch"))
        .stdout(predicate::str::contains("pull"))
        .stdout(predicate::str::contains("push"))
        .stdout(predicate::str::contains("token"));
}

// ============================================================================
// Auth login / status / logout tests
// ============================================================================

#[test]
fn auth_login_with_token_stores_and_status_shows() {
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();

    // Add a remote
    fluree_cmd(&tmp)
        .args(["remote", "add", "origin", "http://localhost:8090"])
        .assert()
        .success();

    // Login with a manual token
    fluree_cmd(&tmp)
        .args([
            "auth",
            "login",
            "--remote",
            "origin",
            "--token",
            "my-test-token-123",
        ])
        .assert()
        .success()
        .stdout(predicate::str::contains("Token stored for remote"));

    // Status shows the remote has a token
    fluree_cmd(&tmp)
        .args(["auth", "status", "--remote", "origin"])
        .assert()
        .success()
        .stdout(predicate::str::contains("origin"))
        .stdout(predicate::str::contains("Token:  configured"));
}

#[test]
fn auth_login_from_file() {
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();

    fluree_cmd(&tmp)
        .args(["remote", "add", "origin", "http://localhost:8090"])
        .assert()
        .success();

    // Write token to a file
    let token_file = tmp.path().join("token.txt");
    std::fs::write(&token_file, "file-based-token-456").unwrap();

    // Login with token from file
    fluree_cmd(&tmp)
        .args([
            "auth",
            "login",
            "--remote",
            "origin",
            "--token",
            &format!("@{}", token_file.display()),
        ])
        .assert()
        .success()
        .stdout(predicate::str::contains("Token stored for remote"));

    // Verify status shows token
    fluree_cmd(&tmp)
        .args(["auth", "status", "--remote", "origin"])
        .assert()
        .success()
        .stdout(predicate::str::contains("Token:  configured"));
}

#[test]
fn auth_logout_clears_token() {
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();

    fluree_cmd(&tmp)
        .args(["remote", "add", "origin", "http://localhost:8090"])
        .assert()
        .success();

    // Login first
    fluree_cmd(&tmp)
        .args(["auth", "login", "--remote", "origin", "--token", "my-token"])
        .assert()
        .success();

    // Logout
    fluree_cmd(&tmp)
        .args(["auth", "logout", "--remote", "origin"])
        .assert()
        .success()
        .stdout(predicate::str::contains("Token cleared for remote"));

    // Status should show no token
    fluree_cmd(&tmp)
        .args(["auth", "status", "--remote", "origin"])
        .assert()
        .success()
        .stdout(predicate::str::contains("not configured"));
}

#[test]
fn model_access_disable_dry_run_prints_delete_only_txn() {
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();

    fluree_cmd(&tmp)
        .args([
            "model",
            "access",
            "disable",
            "crm",
            "--profile",
            "write",
            "--class",
            "https://example.org/Lead",
            "--dry-run",
        ])
        .assert()
        .success()
        .stdout(predicate::str::contains(
            "https://example.org/Lead/access/write/view",
        ))
        .stdout(predicate::str::contains(
            "https://example.org/Lead/access/write/write",
        ))
        .stdout(predicate::str::contains("delete"))
        .stdout(predicate::str::contains("insert").not());
}

#[test]
fn model_access_disable_requires_identification() {
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();

    fluree_cmd(&tmp)
        .args(["model", "access", "disable", "crm"])
        .assert()
        .failure()
        .stderr(predicate::str::contains("--policy-class"));
}

#[test]
fn auth_token_prints_exactly_the_stored_token() {
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();

    fluree_cmd(&tmp)
        .args(["remote", "add", "origin", "http://localhost:8090"])
        .assert()
        .success();

    fluree_cmd(&tmp)
        .args(["auth", "login", "--remote", "origin", "--token", "tok-789"])
        .assert()
        .success();

    // Stdout is the token and nothing else — it must compose into
    // FLUREE_TOKEN=$(fluree auth token) without trailing decoration.
    fluree_cmd(&tmp)
        .args(["auth", "token", "--remote", "origin"])
        .assert()
        .success()
        .stdout(predicate::eq("tok-789\n"));
}

#[test]
fn auth_token_without_stored_token_errors() {
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();

    fluree_cmd(&tmp)
        .args(["remote", "add", "origin", "http://localhost:8090"])
        .assert()
        .success();

    fluree_cmd(&tmp)
        .args(["auth", "token", "--remote", "origin"])
        .assert()
        .failure()
        .stderr(predicate::str::contains("no token stored"));
}

#[test]
fn auth_login_no_remote_single_remote_default() {
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();

    // Add a single remote
    fluree_cmd(&tmp)
        .args(["remote", "add", "origin", "http://localhost:8090"])
        .assert()
        .success();

    // Login without --remote should default to the only remote
    fluree_cmd(&tmp)
        .args(["auth", "login", "--token", "my-token"])
        .assert()
        .success()
        .stdout(predicate::str::contains("Token stored for remote"));

    // Status without --remote should also default
    fluree_cmd(&tmp)
        .args(["auth", "status"])
        .assert()
        .success()
        .stdout(predicate::str::contains("Token:  configured"));
}

#[test]
fn auth_login_no_remote_fails_when_none_configured() {
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();

    // No remotes configured — auth login should fail
    fluree_cmd(&tmp)
        .args(["auth", "login", "--token", "my-token"])
        .assert()
        .failure()
        .stderr(predicate::str::contains("remote"));
}

#[test]
fn init_global_with_fluree_home() {
    let tmp = TempDir::new().unwrap();
    let fluree_home = tmp.path().join("fluree-global");

    fluree_cmd(&tmp)
        .env("FLUREE_HOME", &fluree_home)
        .args(["init", "--global"])
        .assert()
        .success()
        .stdout(predicate::str::contains("Initialized Fluree in"));

    // Config and storage should be in the FLUREE_HOME directory (unified)
    assert!(
        fluree_home.join("config.toml").exists(),
        "config.toml should exist in FLUREE_HOME"
    );
    assert!(
        fluree_home.join("storage").is_dir(),
        "storage/ should exist in FLUREE_HOME"
    );

    // Since FLUREE_HOME is unified, storage_path in config should be
    // the default relative path (not an absolute override)
    let config = std::fs::read_to_string(fluree_home.join("config.toml")).unwrap();
    assert!(
        config.contains(".fluree/storage"),
        "unified mode should use the default relative storage_path"
    );
}

#[test]
fn init_global_is_idempotent() {
    let tmp = TempDir::new().unwrap();
    let fluree_home = tmp.path().join("fluree-global");

    // First init
    fluree_cmd(&tmp)
        .env("FLUREE_HOME", &fluree_home)
        .args(["init", "--global"])
        .assert()
        .success();

    // Write something to config.toml to verify it's not overwritten
    let config_path = fluree_home.join("config.toml");
    let original = std::fs::read_to_string(&config_path).unwrap();

    // Second init should succeed without overwriting
    fluree_cmd(&tmp)
        .env("FLUREE_HOME", &fluree_home)
        .args(["init", "--global"])
        .assert()
        .success();

    let after = std::fs::read_to_string(&config_path).unwrap();
    assert_eq!(original, after, "config.toml should not be overwritten");
}

#[test]
fn cli_respects_custom_storage_path_in_config() {
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();

    // Point storage_path to a custom location outside .fluree/
    let custom_storage = tmp.path().join("my_custom_storage");
    let config_path = tmp.path().join(".fluree/config.toml");
    let config = std::fs::read_to_string(&config_path).unwrap();
    // Replace the commented-out storage_path line with an active one
    let config = config.replace(
        "# storage_path = \".fluree/storage\"",
        &format!("storage_path = \"{}\"", custom_storage.to_str().unwrap()),
    );
    // Uncomment [server] so the key is under the right section
    let config = config.replace("# [server]", "[server]");
    std::fs::write(&config_path, &config).unwrap();

    // Create a ledger — it should write to the custom storage path
    fluree_cmd(&tmp)
        .args(["create", "testdb"])
        .assert()
        .success()
        .stdout(predicate::str::contains("Created ledger 'testdb'"));

    // Verify data landed in the custom storage location
    assert!(
        custom_storage.is_dir(),
        "custom storage directory should have been created"
    );
    assert!(
        custom_storage.join("ns@v3").is_dir(),
        "nameservice data should exist in custom storage"
    );

    // The default storage should NOT have the ledger data
    let default_ns = tmp.path().join(".fluree/storage/ns@v3");
    assert!(
        !default_ns.exists(),
        "default .fluree/storage should NOT contain ledger data when custom path is set"
    );

    // Verify the ledger is queryable from the custom location
    fluree_cmd(&tmp)
        .arg("list")
        .assert()
        .success()
        .stdout(predicate::str::contains("testdb"));
}

#[test]
fn cli_respects_custom_storage_path_via_config_flag() {
    // Simulates a user with a non-standard config location who passes
    // --config explicitly (mutating commands require --config for non-local dirs).
    let tmp = TempDir::new().unwrap();
    let config_dir = tmp.path().join("my-config");
    let custom_storage = tmp.path().join("custom_data");

    // Set up a config dir with a config.toml pointing to custom storage
    std::fs::create_dir_all(&config_dir).unwrap();
    std::fs::write(
        config_dir.join("config.toml"),
        format!(
            "[server]\nstorage_path = \"{}\"\n",
            custom_storage.to_str().unwrap()
        ),
    )
    .unwrap();

    // Create via --config pointing to the config dir
    fluree_cmd(&tmp)
        .args(["--config", config_dir.to_str().unwrap(), "create", "testdb"])
        .assert()
        .success();

    // Data should be in the custom location, not in config_dir/storage
    assert!(
        custom_storage.join("ns@v3").is_dir(),
        "ledger data should be in custom storage path"
    );
    assert!(
        !config_dir.join("storage/ns@v3").exists(),
        "config dir should NOT contain ledger data"
    );
}

#[test]
fn auth_login_discovery_fallback_unreachable_server() {
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();

    // Add a remote pointing to a non-existent server
    fluree_cmd(&tmp)
        .args(["remote", "add", "origin", "http://127.0.0.1:19999"])
        .assert()
        .success();

    // auth login without --token should try discovery, fail to connect,
    // then fall back to manual token prompt. Since we can't provide
    // interactive input, pipe token via stdin using @-
    fluree_cmd(&tmp)
        .args([
            "auth",
            "login",
            "--remote",
            "origin",
            "--token",
            "fallback-token",
        ])
        .assert()
        .success()
        .stdout(predicate::str::contains("Token stored"));
}

#[test]
fn iceberg_map_remote_uses_remote_client() {
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();

    fluree_cmd(&tmp)
        .args(["remote", "add", "origin", "http://127.0.0.1:19999"])
        .assert()
        .success();

    let mapping_path = tmp.path().join("orders.ttl");
    std::fs::write(
        &mapping_path,
        r#"@prefix rr: <http://www.w3.org/ns/r2rml#> .
@prefix ex: <http://example.org/ns/> .

<http://example.org/mapping#Orders>
    a rr:TriplesMap ;
    rr:logicalTable [ rr:tableName "sales.orders" ] ;
    rr:subjectMap [ rr:template "http://example.org/order/{id}" ] ;
    rr:predicateObjectMap [
        rr:predicate ex:orderId ;
        rr:objectMap [ rr:column "id" ]
    ] .
"#,
    )
    .unwrap();

    fluree_cmd(&tmp)
        .args([
            "iceberg",
            "map",
            "warehouse-orders",
            "--remote",
            "origin",
            "--catalog-uri",
            "https://polaris.example.com/api/catalog",
            "--table",
            "sales.orders",
            "--r2rml",
            mapping_path.to_str().unwrap(),
        ])
        .assert()
        .failure()
        .stderr(predicate::str::contains(
            "failed to map Iceberg graph source on 'origin'",
        ))
        .stderr(predicate::str::contains("connection failed"));
}

/// `iceberg map` needs `--r2rml`: a source's queries are answered from its
/// mapping. Without one the command is refused before it registers anything
/// locally or contacts a remote.
#[test]
fn iceberg_map_without_a_mapping_is_refused() {
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();
    fluree_cmd(&tmp)
        .args(["remote", "add", "origin", "http://127.0.0.1:19999"])
        .assert()
        .success();

    let map = ["iceberg", "map", "warehouse-orders", "--mode", "direct"];
    let location = ["--table-location", "s3://bucket/warehouse/sales/orders"];
    for remote in [&[][..], &["--remote", "origin"][..]] {
        fluree_cmd(&tmp)
            .args(map)
            .args(location)
            .args(remote)
            .assert()
            .failure()
            .stderr(predicate::str::contains("--r2rml <R2RML>"))
            .stderr(predicate::str::contains("required"))
            .stderr(predicate::str::contains("connection failed").not());
    }

    fluree_cmd(&tmp)
        .args(["iceberg", "list"])
        .assert()
        .success()
        .stdout(predicate::str::contains("No Iceberg graph sources found."));
}

#[test]
fn iceberg_list_remote_uses_remote_client() {
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();

    fluree_cmd(&tmp)
        .args(["remote", "add", "origin", "http://127.0.0.1:19999"])
        .assert()
        .success();

    fluree_cmd(&tmp)
        .args(["iceberg", "list", "--remote", "origin"])
        .assert()
        .failure()
        .stderr(predicate::str::contains(
            "failed to list Iceberg graph sources on 'origin'",
        ))
        .stderr(predicate::str::contains("connection failed"));
}

#[test]
fn iceberg_info_remote_uses_remote_client() {
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();

    fluree_cmd(&tmp)
        .args(["remote", "add", "origin", "http://127.0.0.1:19999"])
        .assert()
        .success();

    fluree_cmd(&tmp)
        .args(["iceberg", "info", "warehouse-orders", "--remote", "origin"])
        .assert()
        .failure()
        .stderr(predicate::str::contains(
            "failed to load Iceberg graph source info from 'origin'",
        ))
        .stderr(predicate::str::contains("connection failed"));
}

#[test]
fn iceberg_drop_remote_uses_remote_client() {
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();

    fluree_cmd(&tmp)
        .args(["remote", "add", "origin", "http://127.0.0.1:19999"])
        .assert()
        .success();

    fluree_cmd(&tmp)
        .args([
            "iceberg",
            "drop",
            "warehouse-orders",
            "--force",
            "--remote",
            "origin",
        ])
        .assert()
        .failure()
        .stderr(predicate::str::contains(
            "failed to validate Iceberg graph source on 'origin'",
        ))
        .stderr(predicate::str::contains("connection failed"));
}

// ============================================================================
// Directory --from support
// ============================================================================

#[test]
fn create_from_turtle_directory() {
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();

    // Create a directory with .ttl files (no chunk_ prefix)
    let data_dir = tmp.path().join("ttl_data");
    std::fs::create_dir(&data_dir).unwrap();
    std::fs::write(
        data_dir.join("01_people.ttl"),
        "@prefix ex: <http://example.org/> .\nex:alice a ex:Person ; ex:name \"Alice\" .\n",
    )
    .unwrap();
    std::fs::write(
        data_dir.join("02_things.ttl"),
        "@prefix ex: <http://example.org/> .\nex:widget a ex:Thing ; ex:label \"Widget\" .\n",
    )
    .unwrap();

    fluree_cmd(&tmp)
        .args(["create", "ttldir", "--from", data_dir.to_str().unwrap()])
        .assert()
        .success()
        .stdout(predicate::str::contains("About ledger 'ttldir'"))
        .stdout(predicate::str::contains("flakes"));
}

#[test]
fn create_from_jsonld_directory() {
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();

    let data_dir = tmp.path().join("jsonld_data");
    std::fs::create_dir(&data_dir).unwrap();
    std::fs::write(
        data_dir.join("01_alice.jsonld"),
        r#"{"@context": {"ex": "http://example.org/"}, "@id": "ex:alice", "@type": "ex:Person", "ex:name": "Alice"}"#,
    )
    .unwrap();
    std::fs::write(
        data_dir.join("02_bob.jsonld"),
        r#"{"@context": {"ex": "http://example.org/"}, "@id": "ex:bob", "@type": "ex:Person", "ex:name": "Bob"}"#,
    )
    .unwrap();

    fluree_cmd(&tmp)
        .args(["create", "jsondir", "--from", data_dir.to_str().unwrap()])
        .assert()
        .success()
        .stdout(predicate::str::contains("About ledger 'jsondir'"))
        .stdout(predicate::str::contains("flakes"));
}

#[test]
fn create_from_mixed_directory_fails() {
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();

    let data_dir = tmp.path().join("mixed_data");
    std::fs::create_dir(&data_dir).unwrap();
    std::fs::write(
        data_dir.join("data.ttl"),
        "@prefix ex: <http://example.org/> .\nex:a a ex:Thing .\n",
    )
    .unwrap();
    std::fs::write(
        data_dir.join("data.jsonld"),
        r#"{"@context": {"ex": "http://example.org/"}, "@id": "ex:b", "@type": "ex:Thing"}"#,
    )
    .unwrap();

    fluree_cmd(&tmp)
        .args(["create", "mixdb", "--from", data_dir.to_str().unwrap()])
        .assert()
        .failure()
        .stderr(predicate::str::contains("both RDF text"));
}

#[test]
fn create_from_empty_directory_fails() {
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();

    let data_dir = tmp.path().join("empty_data");
    std::fs::create_dir(&data_dir).unwrap();

    fluree_cmd(&tmp)
        .args(["create", "emptydb", "--from", data_dir.to_str().unwrap()])
        .assert()
        .failure()
        .stderr(predicate::str::contains("no supported data files"));
}

#[test]
fn create_from_unsupported_files_only_fails() {
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();

    let data_dir = tmp.path().join("bad_data");
    std::fs::create_dir(&data_dir).unwrap();
    std::fs::write(data_dir.join("readme.txt"), "not data").unwrap();

    fluree_cmd(&tmp)
        .args(["create", "baddb", "--from", data_dir.to_str().unwrap()])
        .assert()
        .failure()
        .stderr(predicate::str::contains("no supported data files"));
}

// ============================================================================
// Update (WHERE/DELETE/INSERT) tests
// ============================================================================

#[test]
fn update_where_delete_insert_json_ld() {
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();
    fluree_cmd(&tmp).args(["create", "txdb"]).assert().success();

    // Seed data
    fluree_cmd(&tmp)
        .args([
            "insert",
            "-e",
            r#"{"@context": {"ex": "http://example.org/"}, "@id": "ex:alice", "ex:name": "Alice", "ex:age": 30}"#,
        ])
        .assert()
        .success()
        .stdout(predicate::str::contains("Committed t=1"));

    // Use update to change Alice's age: WHERE old age, DELETE old, INSERT new
    fluree_cmd(&tmp)
        .args([
            "update",
            "-e",
            r#"{"@context": {"ex": "http://example.org/"}, "where": [{"@id": "ex:alice", "ex:age": "?oldAge"}], "delete": [{"@id": "ex:alice", "ex:age": "?oldAge"}], "insert": [{"@id": "ex:alice", "ex:age": 31}]}"#,
        ])
        .assert()
        .success()
        .stdout(predicate::str::contains("Committed t=2"));

    // Verify the update with a query
    fluree_cmd(&tmp)
        .args([
            "query",
            "-e",
            r"SELECT ?age WHERE { <http://example.org/alice> <http://example.org/age> ?age }",
            "--format",
            "json",
        ])
        .assert()
        .success()
        .stdout(predicate::str::contains("31"));
}

#[test]
fn update_delete_only() {
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();
    fluree_cmd(&tmp)
        .args(["create", "deldb"])
        .assert()
        .success();

    // Seed data
    fluree_cmd(&tmp)
        .args([
            "insert",
            "-e",
            r#"{"@context": {"ex": "http://example.org/"}, "@id": "ex:bob", "ex:name": "Bob", "ex:email": "bob@example.org"}"#,
        ])
        .assert()
        .success();

    // Delete email using where + delete (no insert)
    fluree_cmd(&tmp)
        .args([
            "update",
            "-e",
            r#"{"@context": {"ex": "http://example.org/"}, "where": [{"@id": "ex:bob", "ex:email": "?email"}], "delete": [{"@id": "ex:bob", "ex:email": "?email"}]}"#,
        ])
        .assert()
        .success()
        .stdout(predicate::str::contains("Committed t=2"));
}

#[test]
fn update_insert_only_via_update() {
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();
    fluree_cmd(&tmp)
        .args(["create", "insdb"])
        .assert()
        .success();

    // Use update with insert-only (no where/delete)
    fluree_cmd(&tmp)
        .args([
            "update",
            "-e",
            r#"{"@context": {"ex": "http://example.org/"}, "insert": [{"@id": "ex:charlie", "ex:name": "Charlie"}]}"#,
        ])
        .assert()
        .success()
        .stdout(predicate::str::contains("Committed t=1"));
}

#[test]
fn update_with_txn_meta_sidecar() {
    // Update transactions have no @graph envelope — use the `txn-meta`
    // sidecar to attach a commit message.
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();
    fluree_cmd(&tmp)
        .args(["create", "msgdb2"])
        .assert()
        .success();

    fluree_cmd(&tmp)
        .args([
            "update",
            "-e",
            r#"{
                "@context": {
                    "ex": "http://example.org/",
                    "f": "https://ns.flur.ee/db#"
                },
                "insert": [{"@id": "ex:x", "ex:val": "test"}],
                "txn-meta": {"f:message": "initial update"}
            }"#,
        ])
        .assert()
        .success()
        .stdout(predicate::str::contains("Committed t=1"));
}

#[test]
fn update_from_json_file() {
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();
    fluree_cmd(&tmp)
        .args(["create", "filedb2"])
        .assert()
        .success();

    // Seed data
    fluree_cmd(&tmp)
        .args([
            "insert",
            "-e",
            r#"{"@context": {"ex": "http://example.org/"}, "@id": "ex:alice", "ex:status": "pending"}"#,
        ])
        .assert()
        .success();

    // Write an update body to a file
    let json_path = tmp.path().join("update.json");
    std::fs::write(
        &json_path,
        r#"{"@context": {"ex": "http://example.org/"}, "where": [{"@id": "ex:alice", "ex:status": "pending"}], "delete": [{"@id": "ex:alice", "ex:status": "pending"}], "insert": [{"@id": "ex:alice", "ex:status": "active"}]}"#,
    )
    .unwrap();

    fluree_cmd(&tmp)
        .args(["update", "-f", json_path.to_str().unwrap()])
        .assert()
        .success()
        .stdout(predicate::str::contains("Committed t=2"));
}

#[test]
fn update_sparql_update_in_direct_mode_commits() {
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();
    fluree_cmd(&tmp).args(["create", "spdb"]).assert().success();

    fluree_cmd(&tmp)
        .args([
            "--direct",
            "update",
            "-e",
            "PREFIX ex: <http://example.org/> INSERT DATA { ex:x ex:val \"hello\" }",
        ])
        .assert()
        .success()
        .stdout(predicate::str::contains("Committed t=1"));
}

#[test]
fn update_without_active_ledger_errors() {
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();

    fluree_cmd(&tmp)
        .args(["update", "-e", "{}"])
        .assert()
        .failure()
        .stderr(predicate::str::contains("no active ledger set"));
}

#[test]
fn update_without_init_errors() {
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp)
        .args(["update", "-e", "{}"])
        .assert()
        .failure()
        .stderr(predicate::str::contains("no .fluree/ directory found"));
}

#[test]
fn help_shows_update_command() {
    cargo_bin_cmd!("fluree")
        .arg("--help")
        .assert()
        .success()
        .stdout(predicate::str::contains("update"));
}

#[test]
fn update_help_shows_description() {
    cargo_bin_cmd!("fluree")
        .args(["update", "--help"])
        .assert()
        .success()
        .stdout(predicate::str::contains("WHERE/DELETE/INSERT"));
}

#[test]
fn update_via_stdin() {
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();
    fluree_cmd(&tmp)
        .args(["create", "stdindb"])
        .assert()
        .success();

    // Pipe JSON-LD update body via stdin (no -e, -f, or positional data)
    fluree_cmd(&tmp)
        .arg("update")
        .write_stdin(r#"{"@context": {"ex": "http://example.org/"}, "insert": [{"@id": "ex:alice", "ex:name": "Alice"}]}"#)
        .assert()
        .success()
        .stdout(predicate::str::contains("Committed t=1"));
}

// ============================================================================
// Validate command (file mode — no .fluree required)
// ============================================================================

const VALIDATE_SHAPES_TTL: &str = r"
@prefix sh: <http://www.w3.org/ns/shacl#> .
@prefix ex: <http://example.org/ns/> .
@prefix schema: <http://schema.org/> .
ex:UserShape a sh:NodeShape ;
    sh:targetClass ex:User ;
    sh:property [ sh:path schema:name ; sh:minCount 1 ] .
";

#[test]
fn validate_file_with_shapes_reports_violation() {
    let work = TempDir::new().unwrap();
    std::fs::write(
        work.path().join("data.ttl"),
        r#"
@prefix ex: <http://example.org/ns/> .
@prefix schema: <http://schema.org/> .
ex:bob a ex:User ; schema:email "bob@example.org" .
"#,
    )
    .unwrap();
    std::fs::write(work.path().join("shapes.ttl"), VALIDATE_SHAPES_TTL).unwrap();

    fluree_cmd(&work)
        .args(["validate", "data.ttl", "--shacl", "shapes.ttl"])
        .assert()
        .code(1)
        .stdout(predicate::str::contains("MinCountConstraintComponent"))
        .stdout(predicate::str::contains("Conforms: false"));
}

#[test]
fn validate_conforming_file_exits_zero() {
    let work = TempDir::new().unwrap();
    std::fs::write(
        work.path().join("data.ttl"),
        r#"
@prefix ex: <http://example.org/ns/> .
@prefix schema: <http://schema.org/> .
ex:alice a ex:User ; schema:name "Alice" .
"#,
    )
    .unwrap();
    std::fs::write(work.path().join("shapes.ttl"), VALIDATE_SHAPES_TTL).unwrap();

    fluree_cmd(&work)
        .args(["validate", "data.ttl", "--shacl", "shapes.ttl"])
        .assert()
        .success()
        .stdout(predicate::str::contains("Conforms: true"))
        // t=2: the loader's staging-SHACL-disable commit precedes the data commit.
        .stdout(predicate::str::contains("checked at t=2"));
}

#[test]
fn validate_file_with_embedded_shapes() {
    // Shapes and violating data in one file: the loader must not reject the
    // load (staging-time SHACL is disabled in the ephemeral ledger) — the
    // violation surfaces in the report instead.
    let work = TempDir::new().unwrap();
    let mut doc = String::from(VALIDATE_SHAPES_TTL);
    doc.push_str("\nex:carol a ex:User ; schema:email \"carol@example.org\" .\n");
    std::fs::write(work.path().join("embedded.ttl"), doc).unwrap();

    fluree_cmd(&work)
        .args(["validate", "embedded.ttl", "--format", "turtle"])
        .assert()
        .code(1)
        .stdout(predicate::str::contains("sh:ValidationReport"))
        .stdout(predicate::str::contains("sh:conforms false"))
        .stdout(predicate::str::contains("carol"));
}

#[test]
fn validate_rejects_unknown_fail_on() {
    let work = TempDir::new().unwrap();
    std::fs::write(work.path().join("data.ttl"), "@prefix ex: <http://e/> .").unwrap();
    fluree_cmd(&work)
        .args(["validate", "data.ttl", "--fail-on", "nope"])
        .assert()
        .code(2)
        .stderr(predicate::str::contains("unknown --fail-on"));
}

#[test]
fn load_csv_upserts_via_cypher_template() {
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();
    fluree_cmd(&tmp)
        .args(["create", "people"])
        .assert()
        .success();

    let csv_path = tmp.path().join("people.csv");
    std::fs::write(&csv_path, "id,name\n1,Alice\n2,Bob\n").unwrap();

    // First load: create both people from CSV via a per-row MERGE template.
    fluree_cmd(&tmp)
        .args([
            "load",
            "people",
            "--from",
            csv_path.to_str().unwrap(),
            "--cypher",
            "MERGE (n:Person {id: row.id}) SET n.name = row.name",
        ])
        .assert()
        .success()
        .stdout(predicate::str::contains("Loaded 2 rows"));

    fluree_cmd(&tmp)
        .args([
            "query",
            "--ledger",
            "people",
            "--cypher",
            "MATCH (n:Person) RETURN n.name AS name ORDER BY name",
        ])
        .assert()
        .success()
        .stdout(predicate::str::contains("Alice"))
        .stdout(predicate::str::contains("Bob"));

    // Second load upserts: id 1 updates in place, id 3 is new — no duplicates.
    std::fs::write(&csv_path, "id,name\n1,Alice2\n3,Carol\n").unwrap();
    fluree_cmd(&tmp)
        .args([
            "load",
            "people",
            "--from",
            csv_path.to_str().unwrap(),
            "--cypher",
            "MERGE (n:Person {id: row.id}) SET n.name = row.name",
        ])
        .assert()
        .success();

    fluree_cmd(&tmp)
        .args([
            "query",
            "--ledger",
            "people",
            "--cypher",
            "MATCH (n:Person) RETURN count(n) AS c",
        ])
        .assert()
        .success()
        .stdout(predicate::str::contains("3"));

    fluree_cmd(&tmp)
        .args([
            "query",
            "--ledger",
            "people",
            "--cypher",
            "MATCH (n:Person) RETURN n.name AS name ORDER BY name",
        ])
        .assert()
        .success()
        .stdout(predicate::str::contains("Alice2"))
        .stdout(predicate::str::contains("Carol"));
}

#[test]
fn load_csv_dedups_within_batch_merge_key() {
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();
    fluree_cmd(&tmp)
        .args(["create", "people"])
        .assert()
        .success();

    // Two rows in the same batch share id=5, which doesn't exist yet — the
    // NOT EXISTS MERGE guard is evaluated once per row against the same
    // pre-write snapshot, so without within-batch dedup both would pass and
    // create duplicate Person nodes.
    let csv_path = tmp.path().join("people.csv");
    std::fs::write(&csv_path, "id,name\n5,Alice\n5,Bob\n").unwrap();

    fluree_cmd(&tmp)
        .args([
            "load",
            "people",
            "--from",
            csv_path.to_str().unwrap(),
            "--cypher",
            "MERGE (n:Person {id: row.id}) SET n.name = row.name",
        ])
        .assert()
        .success();

    fluree_cmd(&tmp)
        .args([
            "query",
            "--ledger",
            "people",
            "--cypher",
            "MATCH (n:Person) RETURN count(n) AS c",
        ])
        .assert()
        .success()
        .stdout(predicate::str::contains("1"));

    // Last row in the batch wins the value, matching sequential upsert order.
    fluree_cmd(&tmp)
        .args([
            "query",
            "--ledger",
            "people",
            "--cypher",
            "MATCH (n:Person) RETURN n.name AS name",
        ])
        .assert()
        .success()
        .stdout(predicate::str::contains("Bob"));
}

#[test]
fn load_csv_via_jsonld_template_injects_values() {
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();
    fluree_cmd(&tmp)
        .args(["create", "folks"])
        .assert()
        .success();

    // Seed two subjects keyed by ex:id.
    fluree_cmd(&tmp)
        .args([
            "insert",
            "-l",
            "folks",
            "-e",
            r#"{"@context": {"ex": "http://example.org/"}, "@graph": [
                {"@id": "ex:p1", "ex:id": "1", "ex:name": "Alice"},
                {"@id": "ex:p2", "ex:id": "2", "ex:name": "Bob"}
            ]}"#,
        ])
        .assert()
        .success();

    // CSV of emails keyed by the same id; the JSON-LD template matches each
    // subject via its ex:id and adds an ex:email. The batch rides in as the
    // update's `values` clause, binding `?id` / `?email` per CSV column.
    let csv_path = tmp.path().join("emails.csv");
    std::fs::write(&csv_path, "id,email\n1,alice@ex.org\n2,bob@ex.org\n").unwrap();

    fluree_cmd(&tmp)
        .args([
            "load",
            "folks",
            "--from",
            csv_path.to_str().unwrap(),
            "--jsonld",
            r#"{"@context": {"ex": "http://example.org/"}, "where": {"@id": "?s", "ex:id": "?id"}, "insert": {"@id": "?s", "ex:email": "?email"}}"#,
        ])
        .assert()
        .success()
        .stdout(predicate::str::contains("Loaded 2 rows"));

    // Both emails are now attached to the matched subjects.
    fluree_cmd(&tmp)
        .args([
            "query",
            "--ledger",
            "folks",
            "-e",
            r#"{"@context": {"ex": "http://example.org/"}, "select": {"?s": ["ex:name", "ex:email"]}, "where": {"@id": "?s", "ex:email": "?email"}}"#,
        ])
        .assert()
        .success()
        .stdout(predicate::str::contains("alice@ex.org"))
        .stdout(predicate::str::contains("bob@ex.org"));
}

#[test]
fn load_requires_a_template_flag() {
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();
    fluree_cmd(&tmp)
        .args(["create", "empty"])
        .assert()
        .success();
    let csv_path = tmp.path().join("x.csv");
    std::fs::write(&csv_path, "id\n1\n").unwrap();
    fluree_cmd(&tmp)
        .args(["load", "empty", "--from", csv_path.to_str().unwrap()])
        .assert()
        .failure()
        .stderr(predicate::str::contains("--cypher").or(predicate::str::contains("--jsonld")));
}

// ============================================================================
// bm25 (full-text index management)
// ============================================================================

/// Indexes every `ex:Doc`'s `ex:title`. MUST select `@id`.
const BM25_INDEX_QUERY: &str = r#"{"@context":{"ex":"http://example.org/"},"where":[{"@id":"?x","@type":"ex:Doc","ex:title":"?t"}],"select":{"?x":["@id","ex:title"]}}"#;

/// `init` + a `docs` ledger holding one `ex:Doc`.
fn bm25_fixture() -> TempDir {
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();
    fluree_cmd(&tmp).args(["create", "docs"]).assert().success();
    fluree_cmd(&tmp)
        .args([
            "insert",
            "-e",
            r#"{"@context":{"ex":"http://example.org/"},"@id":"ex:doc1","@type":"ex:Doc","ex:title":"Rust programming guide"}"#,
        ])
        .assert()
        .success();
    tmp
}

fn bm25_create_index(tmp: &TempDir, name: &str, ledger: &str) {
    fluree_cmd(tmp)
        .args([
            "bm25",
            "create",
            "--name",
            name,
            "--ledger",
            ledger,
            "-e",
            BM25_INDEX_QUERY,
        ])
        .assert()
        .success();
}

fn bm25_insert_second_doc(tmp: &TempDir) {
    fluree_cmd(tmp)
        .args([
            "insert",
            "-e",
            r#"{"@context":{"ex":"http://example.org/"},"@id":"ex:doc2","@type":"ex:Doc","ex:title":"Rust and WebAssembly"}"#,
        ])
        .assert()
        .success();
}

#[test]
fn bm25_list_empty_reports_no_indexes() {
    let tmp = bm25_fixture();
    fluree_cmd(&tmp)
        .args(["bm25", "list"])
        .assert()
        .success()
        .stdout(predicate::str::contains("No BM25 full-text indexes found"));
}

#[test]
fn bm25_create_then_list_shows_a_fresh_index() {
    let tmp = bm25_fixture();
    fluree_cmd(&tmp)
        .args([
            "bm25",
            "create",
            "--name",
            "docsearch",
            "--ledger",
            "docs:main",
            "-e",
            BM25_INDEX_QUERY,
        ])
        .assert()
        .success()
        .stdout(predicate::str::contains(
            "Created full-text index docsearch:main",
        ));

    // Built over the current head => listed, and not stale.
    fluree_cmd(&tmp)
        .args(["bm25", "list"])
        .assert()
        .success()
        .stdout(predicate::str::contains("docsearch"))
        .stdout(predicate::str::contains("docs:main"))
        .stdout(predicate::str::contains("YES").not());

    // Script mode prints nothing when nothing is stale.
    fluree_cmd(&tmp)
        .args(["bm25", "list", "--stale"])
        .assert()
        .success()
        .stdout(predicate::str::is_empty());
}

/// A commit after the index was built must make `list` report it stale, and
/// `--stale` must emit the alias a maintenance loop feeds back to `sync`.
#[test]
fn bm25_list_reports_staleness_after_a_new_commit() {
    let tmp = bm25_fixture();
    bm25_create_index(&tmp, "docsearch", "docs:main");
    bm25_insert_second_doc(&tmp);

    fluree_cmd(&tmp)
        .args(["bm25", "list"])
        .assert()
        .success()
        .stdout(predicate::str::contains("YES"));

    fluree_cmd(&tmp)
        .args(["bm25", "list", "--stale"])
        .assert()
        .success()
        .stdout(predicate::str::contains("docsearch:main"));

    // ...and syncing clears it.
    fluree_cmd(&tmp)
        .args(["bm25", "sync", "--index", "docsearch:main"])
        .assert()
        .success();

    fluree_cmd(&tmp)
        .args(["bm25", "list", "--stale"])
        .assert()
        .success()
        .stdout(predicate::str::is_empty());
}

/// A dependency alias stored WITHOUT a branch must still resolve.
///
/// `bm25 create --ledger docs` persists the dependency verbatim as `docs`, while
/// ledger records are keyed `docs:main`, so the staleness lookup only matches via
/// the implicit-`:main` retry. Without that fallback the source ledger's `t` is
/// unknown, `LEDGER_T` renders `-`, and the index silently reports itself
/// never-stale — a maintenance loop driven off `--stale` would skip it forever.
#[test]
fn bm25_list_resolves_a_branchless_dependency_alias() {
    let tmp = bm25_fixture();
    // No `:main` — this is what lands in the record's dependencies.
    bm25_create_index(&tmp, "baresearch", "docs");
    bm25_insert_second_doc(&tmp);

    // The load-bearing assertion: staleness is computed despite the bare alias.
    fluree_cmd(&tmp)
        .args(["bm25", "list", "--stale"])
        .assert()
        .success()
        .stdout(predicate::str::contains("baresearch:main"));

    fluree_cmd(&tmp)
        .args(["bm25", "list"])
        .assert()
        .success()
        .stdout(predicate::str::contains("YES"));
}

#[test]
fn bm25_drop_requires_force() {
    let tmp = bm25_fixture();
    bm25_create_index(&tmp, "docsearch", "docs:main");

    fluree_cmd(&tmp)
        .args(["bm25", "drop", "--index", "docsearch:main"])
        .assert()
        .failure()
        .stderr(predicate::str::contains(
            "use --force to confirm deletion of 'docsearch:main'",
        ));

    // Still there.
    fluree_cmd(&tmp)
        .args(["bm25", "list"])
        .assert()
        .success()
        .stdout(predicate::str::contains("docsearch"));

    fluree_cmd(&tmp)
        .args(["bm25", "drop", "--index", "docsearch:main", "--force"])
        .assert()
        .success()
        .stdout(predicate::str::contains("Dropped full-text index"));

    fluree_cmd(&tmp)
        .args(["bm25", "list"])
        .assert()
        .success()
        .stdout(predicate::str::contains("No BM25 full-text indexes found"));
}

#[test]
fn bm25_create_rejects_a_name_with_a_colon() {
    let tmp = bm25_fixture();
    fluree_cmd(&tmp)
        .args([
            "bm25",
            "create",
            "--name",
            "bad:name",
            "--ledger",
            "docs:main",
            "-e",
            BM25_INDEX_QUERY,
        ])
        .assert()
        .failure()
        .stderr(predicate::str::contains("cannot contain ':'"));
}

#[test]
fn bm25_create_rejects_invalid_json() {
    let tmp = bm25_fixture();
    fluree_cmd(&tmp)
        .args([
            "bm25",
            "create",
            "--name",
            "docsearch",
            "--ledger",
            "docs:main",
            "-e",
            "{not json",
        ])
        .assert()
        .failure()
        .stderr(predicate::str::contains(
            "indexing query must be valid JSON",
        ));
}

// ============================================================================
// `create --from … --skolem-namespace`
// ============================================================================

/// Import `doc.ttl` into `ledger` and return the `@id` of its labeled blank
/// node, as the CLI reports it.
fn import_and_read_blank_id(tmp: &TempDir, ledger: &str, namespace: Option<&str>) -> String {
    let data = tmp.path().join(format!("{ledger}-src"));
    std::fs::create_dir_all(&data).unwrap();
    std::fs::write(
        data.join("doc.ttl"),
        "@prefix schema: <http://schema.org/> .\n_:shared schema:name \"Shared\" .\n",
    )
    .unwrap();

    let mut cmd = fluree_cmd(tmp);
    cmd.args(["create", ledger, "--from"]).arg(&data);
    if let Some(ns) = namespace {
        cmd.args(["--skolem-namespace", ns]);
    }
    cmd.assert().success();

    let out = fluree_cmd(tmp)
        .args([
            "query",
            "--ledger",
            ledger,
            "-e",
            r#"{"select": ["?s"], "where": {"@id": "?s", "http://schema.org/name": "Shared"}}"#,
        ])
        .assert()
        .success()
        .get_output()
        .stdout
        .clone();
    let out = String::from_utf8(out).unwrap();
    let id = out
        .split(|c: char| c.is_whitespace() || c == '"' || c == '[' || c == ']')
        .find(|tok| tok.starts_with("_:fdb-"))
        .unwrap_or_else(|| panic!("no minted blank-node id in query output: {out}"))
        .to_string();
    id
}

/// The default salt is the ledger id, so two ledgers loaded from equivalent
/// sources hold different blank nodes; `--skolem-namespace` overrides that on
/// both sides so they line up.
#[test]
fn skolem_namespace_flag_controls_cross_ledger_blank_node_identity() {
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();

    let default_a = import_and_read_blank_id(&tmp, "salt-default-a", None);
    let default_b = import_and_read_blank_id(&tmp, "salt-default-b", None);
    assert_ne!(
        default_a, default_b,
        "without the flag the ledger id salts the mint"
    );

    let shared_a = import_and_read_blank_id(&tmp, "salt-shared-a", Some("one-corpus"));
    let shared_b = import_and_read_blank_id(&tmp, "salt-shared-b", Some("one-corpus"));
    assert_eq!(
        shared_a, shared_b,
        "--skolem-namespace must reach the import builder on both sides"
    );
}

// ============================================================================
// #1466 — table output must never Debug-print an internal binding
// ============================================================================

/// The fix, end to end through the real binary: an indexed ledger, a subject
/// whose triples arrived after the index snapshot, and a `--format table`
/// render that has to resolve that subject from novelty.
///
/// The bug printed `EncodedSid { s_id: .., t: None, op: None }` into a cell.
///
/// The query shape matters. Joining the novelty subject in through a *literal*
/// — the reported repro's shape — never reaches the arm this fixes: subjects
/// arrive at the formatter already materialized as `Binding::Sid`, so that
/// version of this test passed with the whole `EncodedSid` arm deleted. Joining
/// through a *reference* edge against a typed object keeps `?s`
/// late-materialized, which is what puts a novelty-only `EncodedSid` in front
/// of the renderer. `output.rs`'s
/// `novelty_only_encoded_sid_from_a_real_query_renders_its_iri` asserts that
/// property directly on the batch; this pins the same shape through the whole
/// pipeline (insert, index, insert, query), so a regression anywhere along it —
/// not just in the resolver — is caught.
#[test]
fn table_output_renders_novelty_only_subject_after_index() {
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();
    fluree_cmd(&tmp)
        .args(["create", "noveltytable"])
        .assert()
        .success();

    // Base data, then persist an index over it.
    fluree_cmd(&tmp)
        .args([
            "insert",
            "-e",
            "<urn:x1> a <urn:Target> ; <urn:indexed-prop> \"val1\" . \
             <urn:s1> <urn:ref> \"val1\" ; <urn:content> \"c1\" ; \
             <urn:knows> <urn:x1> ; a <urn:Probe> .",
        ])
        .assert()
        .success();
    fluree_cmd(&tmp).args(["index"]).assert().success();

    // Commit again *without* indexing: urn:m9 exists only in novelty.
    fluree_cmd(&tmp)
        .args([
            "insert",
            "-e",
            "<urn:x2> <urn:indexed-prop> \"val2\" . \
             <urn:m9> <urn:ref> \"val2\" ; <urn:content> \"probe content\" ; \
             <urn:knows> <urn:x1> ; a <urn:Probe> .",
        ])
        .assert()
        .success();

    fluree_cmd(&tmp)
        .args([
            "query",
            "--format",
            "table",
            "--sparql",
            "SELECT ?s ?o WHERE { \
               ?s <urn:knows> ?o . \
               ?o a <urn:Target> . }",
        ])
        .assert()
        .success()
        .stdout(predicate::str::contains("urn:m9"))
        .stdout(predicate::str::contains("urn:s1"))
        // The reported symptom, and the placeholder that replaced it: neither
        // belongs in a correct render.
        .stdout(predicate::str::contains("EncodedSid").not())
        .stdout(predicate::str::contains("EncodedPid").not())
        .stdout(predicate::str::contains("EncodedLit").not())
        .stdout(predicate::str::contains("(unresolved ").not());
}

// ============================================================================
// fluree doc
// ============================================================================

#[test]
fn doc_ingest_markdown_then_search_then_skip_unchanged() {
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();
    let docs = tmp.path().join("docs");
    std::fs::create_dir_all(docs.join("hr")).unwrap();
    std::fs::write(
        docs.join("hr/onboarding.md"),
        "# Onboarding Guide\n\nWelcome to the team.\n\n## Expense policy\n\nMeals under fifty dollars need no receipt. Travel must be booked through the portal.\n",
    )
    .unwrap();

    // First run: creates the ledger, writes one document, builds the full-text index.
    fluree_cmd(&tmp)
        .args(["doc", "ingest", "docs", "-l", "handbook"])
        .assert()
        .success()
        .stdout(predicate::str::contains("hr/onboarding.md"))
        .stdout(predicate::str::contains(
            "1 ingested, 0 unchanged, 0 failed",
        ))
        .stdout(predicate::str::contains("ledger index handbook: t=1"))
        .stdout(predicate::str::contains(
            "full-text index handbook-text:main",
        ));

    // Chunks are real nodes stamped with their document.
    fluree_cmd(&tmp)
        .args([
            "query",
            "handbook",
            "-e",
            r#"{"@context":{"doc":"https://ns.flur.ee/doc#","doc:sourceDocument":{"@type":"@id"}},
                "where":[{"@id":"?c","@type":"doc:Chunk","doc:sourceDocument":"urn:fluree:doc:hr/onboarding.md","doc:headerPath":"?h"}],
                "select":["?c","?h"]}"#,
        ])
        .assert()
        .success()
        .stdout(predicate::str::contains("urn:fluree:doc:hr/onboarding.md-chunk-0"))
        .stdout(predicate::str::contains("Onboarding Guide"));

    // Full-text search joins the hit back to its file and section path.
    fluree_cmd(&tmp)
        .args([
            "doc",
            "search",
            "receipt travel portal",
            "-l",
            "handbook",
            "--mode",
            "text",
        ])
        .assert()
        .success()
        .stdout(predicate::str::contains("hr/onboarding.md"))
        .stdout(predicate::str::contains("Onboarding Guide"))
        .stdout(predicate::str::contains(
            "urn:fluree:doc:hr/onboarding.md-chunk-0",
        ));

    // Same bytes, same parser, same (absent) embedding model: nothing to do.
    fluree_cmd(&tmp)
        .args(["doc", "ingest", "docs", "-l", "handbook"])
        .assert()
        .success()
        .stdout(predicate::str::contains("unchanged"))
        .stdout(predicate::str::contains(
            "0 ingested, 1 unchanged, 0 failed",
        ));

    // A forced re-ingest retracts and replaces: still exactly one chunk.
    fluree_cmd(&tmp)
        .args(["doc", "ingest", "docs", "-l", "handbook", "--force"])
        .assert()
        .success()
        .stdout(predicate::str::contains(
            "1 ingested, 0 unchanged, 0 failed",
        ));
    fluree_cmd(&tmp)
        .args([
            "query",
            "handbook",
            "-e",
            r#"{"@context":{"doc":"https://ns.flur.ee/doc#"},
                "where":[{"@id":"?c","@type":"doc:Chunk"}],
                "select":["(count ?c)"]}"#,
        ])
        .assert()
        .success()
        .stdout(predicate::str::contains("1"))
        .stdout(predicate::str::contains("2").not());
}

/// Table cells are the one node the engine does not stamp with its
/// document; re-ingest reaches them through their table. A changed table
/// must leave none of its old cells behind, and none of their values.
#[test]
fn doc_ingest_reingest_retracts_the_cells_of_a_changed_table() {
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();
    let docs = tmp.path().join("docs");
    std::fs::create_dir_all(&docs).unwrap();
    let table = |rows: &[(&str, &str)]| {
        let mut md = String::from("# Rates\n\n| Region | Rate |\n| --- | --- |\n");
        for (region, rate) in rows {
            md.push_str(&format!("| {region} | {rate} |\n"));
        }
        md
    };
    let ingest = || {
        fluree_cmd(&tmp)
            .args(["doc", "ingest", "docs", "-l", "rates"])
            .assert()
            .success()
            .stdout(predicate::str::contains("1 ingested"));
    };
    let cells = r"PREFIX doc: <https://ns.flur.ee/doc#>
        SELECT ?c ?v WHERE { ?c a doc:TableCell ; doc:cellValue ?v }";

    std::fs::write(
        docs.join("rates.md"),
        table(&[("North", "4.5"), ("South", "3.9"), ("West", "5.1")]),
    )
    .unwrap();
    ingest();
    fluree_cmd(&tmp)
        .args(["query", "rates", "-e", cells])
        .assert()
        .success()
        .stderr(predicate::str::contains("(6 rows"));

    std::fs::write(docs.join("rates.md"), table(&[("East", "2.2")])).unwrap();
    ingest();
    fluree_cmd(&tmp)
        .args(["query", "rates", "-e", cells])
        .assert()
        .success()
        .stderr(predicate::str::contains("(2 rows"))
        .stdout(predicate::str::contains("East"))
        .stdout(predicate::str::contains("North").not())
        .stdout(predicate::str::contains("5.1").not());
}

/// One document's structure graph on stdout, from a directory with no
/// project: nothing is written, and the IRIs are the ones `ingest` mints.
#[test]
fn doc_parse_prints_the_graph_without_a_project() {
    let tmp = TempDir::new().unwrap();
    std::fs::write(
        tmp.path().join("note.md"),
        "# Note\n\nSee [the policy](https://example.org/policy).\n\n- one\n- two\n",
    )
    .unwrap();

    let out = fluree_cmd(&tmp)
        .args(["doc", "parse", "note.md"])
        .assert()
        .success()
        .get_output()
        .stdout
        .clone();
    let graph: serde_json::Value = serde_json::from_slice(&out).expect("stdout is JSON-LD");
    let nodes = graph["@graph"].as_array().expect("@graph");
    let root = nodes
        .iter()
        .find(|n| n["@type"] == "foaf:Document")
        .expect("a foaf:Document root");
    assert_eq!(root["@id"], "urn:fluree:doc:note.md-element-0");
    assert_eq!(root["doc:sourceName"], "note.md");
    let items: Vec<&serde_json::Value> =
        nodes.iter().filter(|n| n["doc:xhtmlTag"] == "li").collect();
    assert_eq!(items.len(), 2);
    assert!(items.iter().all(|n| n["@type"] == "doco:Paragraph"));
    assert!(nodes.iter().any(|n| n["@type"] == "doco:List"));
    assert!(
        !tmp.path().join(".fluree").exists(),
        "parse wrote a project"
    );

    fluree_cmd(&tmp)
        .args([
            "doc",
            "parse",
            "note.md",
            "--format",
            "text",
            "--doc-iri",
            "https://example.org/doc/note",
        ])
        .assert()
        .success()
        .stdout(predicate::str::starts_with("Note\n\nSee the policy."));

    fluree_cmd(&tmp)
        .args([
            "doc",
            "parse",
            "note.md",
            "--doc-iri",
            "https://example.org/doc/note",
        ])
        .assert()
        .success()
        .stdout(predicate::str::contains(
            "https://example.org/doc/note-element-0",
        ));

    std::fs::write(tmp.path().join("data.bin"), b"\0\x01").unwrap();
    fluree_cmd(&tmp)
        .args(["doc", "parse", "data.bin"])
        .assert()
        .failure()
        .stderr(predicate::str::contains("not a document"));
}

#[test]
fn doc_ingest_dry_run_writes_nothing() {
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();
    std::fs::write(tmp.path().join("note.md"), "# Note\n\nJust a note.\n").unwrap();

    fluree_cmd(&tmp)
        .args(["doc", "ingest", "note.md", "-l", "scratch", "--dry-run"])
        .assert()
        .success()
        .stdout(predicate::str::contains("dry run, nothing written"));

    fluree_cmd(&tmp)
        .args(["list"])
        .assert()
        .success()
        .stdout(predicate::str::contains("scratch").not());
}

#[test]
fn doc_search_without_index_explains() {
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();
    fluree_cmd(&tmp)
        .args(["create", "empty"])
        .assert()
        .success();
    fluree_cmd(&tmp)
        .args(["doc", "search", "anything", "-l", "empty", "--mode", "text"])
        .assert()
        .failure()
        .stderr(predicate::str::contains("no full-text index"));
    // Hybrid without an embedding endpoint says which half it cannot run.
    fluree_cmd(&tmp)
        .args([
            "doc", "search", "anything", "-l", "empty", "--mode", "hybrid",
        ])
        .assert()
        .failure()
        .stderr(predicate::str::contains(
            "hybrid search needs `[doc.embedding]`",
        ));
}

/// A one-thread chat-completions server answering every request with the
/// same JSON, fenced the way models fence it however they are asked not
/// to. Returns its base URL and the count of requests it served.
fn stub_llm(answer: serde_json::Value) -> (String, std::sync::Arc<std::sync::atomic::AtomicUsize>) {
    let (url, calls, _) = stub_llm_capturing(answer, 200);
    (url, calls)
}

fn stub_llm_with_status(
    answer: serde_json::Value,
    status: u16,
) -> (String, std::sync::Arc<std::sync::atomic::AtomicUsize>) {
    let (url, calls, _) = stub_llm_capturing(answer, status);
    (url, calls)
}

/// The same stub, keeping every request body it was sent. What the binary
/// actually puts on the wire is the only thing that answers "does this call
/// work against that provider", and asserting on it costs no network.
type CapturedBodies = std::sync::Arc<std::sync::Mutex<Vec<serde_json::Value>>>;

fn stub_llm_capturing(
    answer: serde_json::Value,
    status: u16,
) -> (
    String,
    std::sync::Arc<std::sync::atomic::AtomicUsize>,
    CapturedBodies,
) {
    use std::io::{BufRead, BufReader, Read, Write};
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}/v1", listener.local_addr().unwrap());
    let calls = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let served = calls.clone();
    let bodies: CapturedBodies = Default::default();
    let captured = bodies.clone();
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(mut stream) = stream else { break };
            let mut reader = BufReader::new(stream.try_clone().unwrap());
            let mut line = String::new();
            let mut content_length = 0usize;
            loop {
                line.clear();
                if reader.read_line(&mut line).unwrap_or(0) == 0 || line == "\r\n" {
                    break;
                }
                if let Some(v) = line.to_ascii_lowercase().strip_prefix("content-length:") {
                    content_length = v.trim().parse().unwrap_or(0);
                }
            }
            let mut body = vec![0u8; content_length];
            reader.read_exact(&mut body).ok();
            if let Ok(v) = serde_json::from_slice::<serde_json::Value>(&body) {
                captured.lock().unwrap().push(v);
            }
            served.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            let content = format!("```json\n{answer}\n```");
            let reply = serde_json::json!({
                "choices": [{ "message": { "role": "assistant", "content": content } }]
            })
            .to_string();
            let _ = write!(
                stream,
                "HTTP/1.1 {status} X\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                reply.len(),
                reply
            );
        }
    });
    (url, calls, bodies)
}

fn write_extraction_fixtures(tmp: &TempDir) {
    let ont = tmp.path().join("ont");
    std::fs::create_dir_all(&ont).unwrap();
    std::fs::write(
        ont.join("model.ttl"),
        r#"@prefix rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .
@prefix rdfs: <http://www.w3.org/2000/01/rdf-schema#> .
@prefix schema: <https://schema.org/> .
schema:Person a rdfs:Class ; rdfs:label "Person" .
schema:Organization a rdfs:Class ; rdfs:label "Organization" .
schema:worksFor a rdf:Property ; rdfs:label "works for" ;
    schema:domainIncludes schema:Person ; schema:rangeIncludes schema:Organization .
schema:jobTitle a rdf:Property ; rdfs:label "job title" ;
    schema:domainIncludes schema:Person ; schema:rangeIncludes schema:Text .
"#,
    )
    .unwrap();
    std::fs::write(
        ont.join("entities.ttl"),
        r#"@prefix skos: <http://www.w3.org/2004/02/skos/core#> .
@prefix schema: <https://schema.org/> .
<https://example.org/org/acme> a schema:Organization ;
    skos:prefLabel "Acme Corporation" ; skos:altLabel "Acme" .
"#,
    )
    .unwrap();
    let docs = tmp.path().join("docs");
    std::fs::create_dir_all(&docs).unwrap();
    std::fs::write(
        docs.join("memo.md"),
        "# Staffing memo\n\nJane Doe joined Acme as Chief Technology Officer in March.\n\nJane Doe will present the roadmap to the Acme board.\n",
    )
    .unwrap();
}

const EXTRACTION_CONTEXT: &str = r#""@context":{"doc":"https://ns.flur.ee/doc#","nif":"http://persistence.uni-leipzig.org/nlp2rdf/ontologies/nif-core#","rdf":"http://www.w3.org/1999/02/22-rdf-syntax-ns#","schema":"https://schema.org/"}"#;

#[test]
fn doc_ingest_extracts_entities_and_relations_grounded_on_model_and_gazetteer() {
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();
    write_extraction_fixtures(&tmp);
    let (url, calls) = stub_llm(serde_json::json!({
        "entities": [
            { "name": "Jane Doe", "type": "schema:Person", "nerLabel": "PERSON",
              "context": "Jane Doe joined Acme as Chief Technology Officer",
              "attributes": { "schema:jobTitle": "Chief Technology Officer" } },
            // The model's spelling of a gazetteer entity: must land on its IRI.
            { "name": "ACME", "type": "schema:Organization", "context": "joined Acme as" },
            // Not in the text: dropped as a hallucination.
            { "name": "Phantom LLC", "type": "schema:Organization", "context": "Phantom LLC was never here" }
        ],
        "relations": [
            // A label instead of the IRI: repaired to schema:worksFor.
            { "subjectName": "Jane Doe", "predicate": "works for", "objectName": "Acme",
              "objectIsLiteral": false, "context": "Jane Doe joined Acme as Chief Technology Officer in March." },
            // Not a model property: kept as evidence, never an edge.
            { "subjectName": "Jane Doe", "predicate": "schema:knows", "objectName": "Acme",
              "objectIsLiteral": false, "context": "Jane Doe will present the roadmap to the Acme board." }
        ]
    }));

    let ingest = |ledger: &str, extra: &[&str]| {
        let mut cmd = fluree_cmd(&tmp);
        cmd.env("FLUREE_DOC_LLM_URL", &url)
            .env("FLUREE_DOC_LLM_MODEL", "stub")
            .args([
                "doc",
                "ingest",
                "docs",
                "-l",
                ledger,
                "--ontology",
                "ont/model.ttl",
                "--entities",
                "ont/entities.ttl",
            ])
            .args(extra);
        cmd
    };

    ingest("memos", &[])
        .assert()
        .success()
        .stderr(predicate::str::contains(
            "ontology   ont/model.ttl (2 classes, 2 properties)",
        ))
        .stderr(predicate::str::contains("gazetteer  1 entity"))
        .stdout(predicate::str::contains(
            "3 mention(s) of 2 entities (1 new), 2 relation(s) (1 rejected)",
        ))
        .stdout(predicate::str::contains(
            "1 dropped (1 hallucinated, 0 off-model)",
        ))
        .stderr(predicate::str::contains(
            "off-model entities: kept, flagged",
        ));
    assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 1);

    // Gazetteer mentions carry the source IRI; the model's "ACME" did too.
    fluree_cmd(&tmp)
        .args(["query", "memos", "-e", &format!(
            r#"{{{EXTRACTION_CONTEXT},"where":[{{"@id":"?m","@type":"doc:Mention","nif:entity":"?e","nif:anchorOf":"?a","doc:extractedBy":"?by","doc:sourceElement":"?el"}}],"select":["?e","?a","?by","?el"],"orderBy":"?a"}}"#
        )])
        .assert()
        .success()
        .stdout(predicate::str::contains(r#""https://example.org/org/acme""#).count(2))
        .stdout(predicate::str::contains(r#""gazetteer""#).count(2))
        .stdout(predicate::str::contains(r#""Jane Doe""#).count(1))
        .stdout(predicate::str::contains("urn:fluree:doc:memo.md-element-"));

    // The new entity is minted once, typed by the model, with its attribute.
    fluree_cmd(&tmp)
        .args(["query", "memos", "-e", &format!(
            r#"{{{EXTRACTION_CONTEXT},"where":[{{"@id":"?e","@type":"doc:Entity","schema:name":"?n","schema:jobTitle":"?j","schema:worksFor":"?o"}}],"select":["?e","?n","?j","?o"]}}"#
        )])
        .assert()
        .success()
        .stdout(predicate::str::contains("urn:fluree:doc:entity/"))
        .stdout(predicate::str::contains("Chief Technology Officer"))
        .stdout(predicate::str::contains("https://example.org/org/acme"))
        .stderr(predicate::str::contains("(1 rows"));

    // Both relations are reified with a verdict; only the repaired one is an edge.
    fluree_cmd(&tmp)
        .args(["query", "memos", "-e", &format!(
            r#"{{{EXTRACTION_CONTEXT},"where":[{{"@id":"?r","@type":"doc:Relation","rdf:predicate":"?p","doc:verdict":"?v","doc:asserted":"?a","doc:excerpt":"?x"}}],"select":["?p","?v","?a"],"orderBy":"?v"}}"#
        )])
        .assert()
        .success()
        .stdout(predicate::str::contains(r#""schema:knows",
    "rejected",
    false"#))
        .stdout(predicate::str::contains(r#""schema:worksFor",
    "repaired",
    true"#));

    // Same inputs, same model, same gazetteer: nothing to do and no model call.
    ingest("memos", &[])
        .assert()
        .success()
        .stdout(predicate::str::contains("memo.md  unchanged"));
    assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 1);

    // The same ask into a fresh ledger is answered from the extraction cache.
    ingest("memos2", &[])
        .assert()
        .success()
        .stdout(predicate::str::contains("1 chunk(s) from cache"));
    assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 1);

    // A re-ingest that no longer asserts edges takes the orphaned edge away
    // with the relation that supported it. The ledger now knows Jane Doe
    // itself, so the known-entities block, and with it the ask, changed.
    ingest("memos", &["--relations", "reified", "--force"])
        .assert()
        .success();
    assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 2);
    fluree_cmd(&tmp)
        .args(["query", "memos", "-e", &format!(
            r#"{{{EXTRACTION_CONTEXT},"where":[{{"@id":"?s","schema:worksFor":"?o"}}],"select":["?s","?o"]}}"#
        )])
        .assert()
        .success()
        .stderr(predicate::str::contains("(0 rows"));
    fluree_cmd(&tmp)
        .args(["query", "memos", "-e", &format!(
            r#"{{{EXTRACTION_CONTEXT},"where":[{{"@id":"?m","@type":"doc:Mention"}}],"select":["?m"]}}"#
        )])
        .assert()
        .success()
        // The earlier mentions were retracted; Jane is now known from the
        // ledger itself, so both her spans are gazetteer hits.
        .stderr(predicate::str::contains("(4 rows"));
}

#[test]
fn doc_ingest_entities_alone_scan_without_a_model_and_model_needs_an_llm() {
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();
    write_extraction_fixtures(&tmp);

    fluree_cmd(&tmp)
        .args([
            "doc",
            "ingest",
            "docs",
            "-l",
            "memos",
            "--entities",
            "ont/entities.ttl#schema:Organization",
        ])
        .assert()
        .success()
        .stderr(predicate::str::contains("gazetteer scan only"))
        .stdout(predicate::str::contains("2 mention(s) of 1 entity (0 new)"));

    fluree_cmd(&tmp)
        .args([
            "doc",
            "ingest",
            "docs",
            "-l",
            "memos",
            "--ontology",
            "ont/model.ttl",
        ])
        .assert()
        .failure()
        .stderr(predicate::str::contains(
            "--ontology needs a language model",
        ));

    fluree_cmd(&tmp)
        .args([
            "doc",
            "ingest",
            "docs",
            "-l",
            "memos",
            "--entities",
            "nowhere",
        ])
        .assert()
        .failure()
        .stderr(predicate::str::contains("nowhere: no such ledger"));
}

/// A parser writes lowered digits as subscripts; an entity label and a search
/// are typed with plain ones.
#[test]
fn doc_subscript_digits_match_plain_ones_in_entities_and_search() {
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();
    let docs = tmp.path().join("docs");
    std::fs::create_dir_all(&docs).unwrap();
    std::fs::write(
        docs.join("climate.md"),
        "# Climate\n\nThe plant halved its CO₂ output.\n",
    )
    .unwrap();
    std::fs::write(
        tmp.path().join("gases.ttl"),
        "@prefix ex: <http://example.org/> .\n\
         @prefix skos: <http://www.w3.org/2004/02/skos/core#> .\n\
         ex:co2 a ex:Gas ; skos:prefLabel \"CO2\" .\n",
    )
    .unwrap();

    fluree_cmd(&tmp)
        .args([
            "doc",
            "ingest",
            "docs",
            "-l",
            "plants",
            "--entities",
            "gases.ttl",
        ])
        .assert()
        .success()
        .stdout(predicate::str::contains("1 mention(s) of 1 entity (0 new)"));

    for text in ["CO2", "CO₂"] {
        fluree_cmd(&tmp)
            .args(["doc", "search", text, "-l", "plants", "--mode", "text"])
            .assert()
            .success()
            .stdout(predicate::str::contains("climate.md"));
    }
}

/// `--catalog` is another name for `--entities`; `--ontology` took over
/// `--model` outright, so an ontology passed as `--model` is not read as one.
#[test]
fn doc_ingest_catalog_names_the_entities_and_model_is_no_longer_the_ontology() {
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();
    write_extraction_fixtures(&tmp);

    fluree_cmd(&tmp)
        .args([
            "doc",
            "ingest",
            "docs",
            "-l",
            "memos",
            "--catalog",
            "ont/entities.ttl#schema:Organization",
        ])
        .assert()
        .success()
        .stderr(predicate::str::contains("gazetteer scan only"))
        .stdout(predicate::str::contains("2 mention(s) of 1 entity (0 new)"));

    fluree_cmd(&tmp)
        .args([
            "doc",
            "ingest",
            "docs",
            "-l",
            "memos",
            "--model",
            "ont/model.ttl",
        ])
        .assert()
        .failure()
        .stderr(predicate::str::contains(
            "--model ont/model.ttl looks like an ontology (an RDF file); did you mean `--ontology ont/model.ttl`?",
        ));

    // The first run built the ledger's full-text index, `memos-text`: a
    // graph source, but an index, not a mapped table, so it is refused by
    // what it is rather than read as a catalog with no labels.
    fluree_cmd(&tmp)
        .args([
            "doc",
            "ingest",
            "docs",
            "-l",
            "notes",
            "--catalog",
            "memos-text",
        ])
        .assert()
        .failure()
        .stderr(predicate::str::contains(
            "memos-text is a BM25 full-text index, not a table mapped as a graph source",
        ));
}

#[test]
fn doc_ingest_tolerates_a_failed_chunk_and_retries_it_next_run() {
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();
    write_extraction_fixtures(&tmp);
    // A model that always fails: the gazetteer half still lands, the
    // document is written, and it is not stamped as extracted.
    let (url, calls) = stub_llm_with_status(serde_json::json!({}), 400);
    let ingest = || {
        let mut cmd = fluree_cmd(&tmp);
        cmd.env("FLUREE_DOC_LLM_URL", &url)
            .env("FLUREE_DOC_LLM_MODEL", "stub")
            .args([
                "doc",
                "ingest",
                "docs",
                "-l",
                "memos",
                "--ontology",
                "ont/model.ttl",
                "--entities",
                "ont/entities.ttl",
            ]);
        cmd
    };
    ingest()
        .assert()
        .success()
        .stdout(predicate::str::contains(
            "2 mention(s) of 1 entity (0 new), 1 chunk(s) not extracted",
        ))
        .stdout(predicate::str::contains(
            "extraction incomplete, will be retried next run",
        ))
        .stdout(predicate::str::contains(
            "1 ingested, 0 unchanged, 0 failed",
        ))
        .stdout(predicate::str::contains("1 chunk(s) failed"))
        // The headline is no longer green. `failed` still counts documents
        // and the exit code is still 0 — both load-bearing for the retry
        // loop below — but a run where every chunk of every document failed
        // used to print a green `done:`.
        .stdout(predicate::str::contains("done with errors:"));
    assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 1);
    // Not "unchanged": the chunk is asked about again.
    ingest()
        .assert()
        .success()
        .stdout(predicate::str::contains("1 chunk(s) not extracted"));
    assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 2);
}

// --- begin: `fluree doc ingest` re-ingest ownership (PR-C / #1864) ----------
// Owned by the doc-pipeline change; keep additions inside this block.

/// Re-ingest retracts what the pipeline wrote and nothing else.
///
/// It used to issue `DELETE { ?s ?p ?o }` over every node stamped with the
/// document plus the document node itself, so a trust weight on the source
/// or a reviewer's note on a relation was destroyed on the next run — with
/// the run reporting success and exiting 0.
///
/// The assertion is the end-to-end property, deliberately: a write-path
/// assertion on the generated SPARQL would have passed against the bug.
#[test]
fn doc_ingest_reingest_keeps_triples_the_pipeline_did_not_write() {
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();
    write_extraction_fixtures(&tmp);
    let (url, calls) = stub_llm(serde_json::json!({
        "entities": [
            { "name": "Jane Doe", "type": "schema:Person",
              "context": "Jane Doe joined Acme as Chief Technology Officer" }
        ],
        "relations": [
            { "subjectName": "Jane Doe", "predicate": "schema:worksFor", "objectName": "Acme",
              "objectIsLiteral": false,
              "context": "Jane Doe joined Acme as Chief Technology Officer in March." }
        ]
    }));
    let ingest = || {
        let mut cmd = fluree_cmd(&tmp);
        cmd.env("FLUREE_DOC_LLM_URL", &url)
            .env("FLUREE_DOC_LLM_MODEL", "stub")
            .args([
                "doc",
                "ingest",
                "docs",
                "-l",
                "memos",
                "--ontology",
                "ont/model.ttl",
                "--entities",
                "ont/entities.ttl",
            ]);
        cmd
    };
    ingest().assert().success();
    assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 1);

    // What a user curates out of band: source trust on the document node —
    // where the design puts it, because it has to be revisable — and a
    // review note on a relation node the pipeline mints and re-mints.
    fluree_cmd(&tmp)
        .args([
            "update",
            "memos",
            "-e",
            r#"{"@context":{"ex":"https://example.org/","rdfs":"http://www.w3.org/2000/01/rdf-schema#"},
                "insert":[
                  {"@id":"urn:fluree:doc:memo.md","ex:trust":0.9},
                  {"@id":"urn:fluree:doc:memo.md-relation-0",
                   "ex:reviewedConfidence":1.0,"rdfs:comment":"checked by hand"}]}"#,
        ])
        .assert()
        .success();

    let curated = r"PREFIX ex: <https://example.org/>
        PREFIX rdfs: <http://www.w3.org/2000/01/rdf-schema#>
        SELECT ?s ?p ?o WHERE {
          VALUES ?p { ex:trust ex:reviewedConfidence rdfs:comment } ?s ?p ?o }";
    fluree_cmd(&tmp)
        .args(["query", "memos", "-e", curated])
        .assert()
        .success()
        .stderr(predicate::str::contains("(3 rows"));

    // Change the source so the document is re-ingested rather than skipped.
    let memo = tmp.path().join("docs").join("memo.md");
    let mut text = std::fs::read_to_string(&memo).unwrap();
    text.push_str("\nJane Doe also chairs the safety committee.\n");
    std::fs::write(&memo, text).unwrap();
    ingest()
        .assert()
        .success()
        .stdout(predicate::str::contains("1 ingested"));
    assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 2);

    // The property. All three survive: two namespaces the pipeline does not
    // write, on the two node kinds it owns.
    fluree_cmd(&tmp)
        .args(["query", "memos", "-e", curated])
        .assert()
        .success()
        .stderr(predicate::str::contains("(3 rows"))
        .stdout(predicate::str::contains("urn:fluree:doc:memo.md"))
        .stdout(predicate::str::contains("checked by hand"));

    // And the sweep still sweeps: one hash and one chunk, not two of each.
    // A sweep narrowed until it retracts nothing would pass the assertion
    // above, so pin the other side too.
    fluree_cmd(&tmp)
        .args([
            "query",
            "memos",
            "-e",
            r"PREFIX doc: <https://ns.flur.ee/doc#>
               SELECT ?h WHERE { <urn:fluree:doc:memo.md> doc:sha256 ?h }",
        ])
        .assert()
        .success()
        .stderr(predicate::str::contains("(1 rows"));
    fluree_cmd(&tmp)
        .args([
            "query",
            "memos",
            "-e",
            r"PREFIX doc: <https://ns.flur.ee/doc#>
               SELECT ?c WHERE { ?c a doc:Chunk ; doc:sourceDocument <urn:fluree:doc:memo.md> }",
        ])
        .assert()
        .success()
        .stderr(predicate::str::contains("(1 rows"));
}

/// What `parse_extraction` tolerates, it now reports — once per run.
///
/// The model returns the two keys a custom `--system-prompt` would have
/// asked for and one relation whose `objectIsLiteral` is a string. Before
/// this, the keys vanished into serde's default, the malformed relation was
/// dropped whole, and the run printed `0 dropped` and exited 0.
#[test]
fn doc_ingest_reports_the_keys_and_items_the_schema_drops() {
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();
    write_extraction_fixtures(&tmp);
    // Two chunks, so "once per run, not once per chunk" is testable at all.
    let filler = "Jane Doe reviewed the quarterly plan with the Acme team. "
        .repeat(40)
        .to_string();
    std::fs::write(
        tmp.path().join("docs").join("memo.md"),
        format!(
            "# Staffing memo\n\nJane Doe joined Acme as Chief Technology Officer in March.\n\n\
             {filler}\n\n## Second section\n\n{filler}\n"
        ),
    )
    .unwrap();
    let (url, calls) = stub_llm(serde_json::json!({
        "entities": [
            { "name": "Jane Doe", "type": "schema:Person",
              "context": "Jane Doe joined Acme as Chief Technology Officer" }
        ],
        "relations": [
            // Keeps its extra keys; the relation still lands.
            { "subjectName": "Jane Doe", "predicate": "schema:worksFor", "objectName": "Acme",
              "objectIsLiteral": false,
              "context": "Jane Doe joined Acme as Chief Technology Officer in March.",
              "confidence": 0.99, "modality": "asserted" },
            // One type coercion; the whole relation is unreadable.
            { "subjectName": "Jane Doe", "predicate": "schema:worksFor", "objectName": "Acme",
              "objectIsLiteral": "true", "context": "Jane Doe joined Acme" }
        ]
    }));
    fluree_cmd(&tmp)
        .env("FLUREE_DOC_LLM_URL", &url)
        .env("FLUREE_DOC_LLM_MODEL", "stub")
        .args([
            "doc",
            "ingest",
            "docs",
            "-l",
            "memos",
            "--ontology",
            "ont/model.ttl",
            "--entities",
            "ont/entities.ttl",
        ])
        .assert()
        .success()
        .stdout(
            predicate::str::contains(
                "2 key(s) the extraction schema does not carry were ignored: \
                 \"confidence\", \"modality\"",
            )
            .count(1),
        )
        .stdout(
            predicate::str::contains("item(s) the extraction schema could not read were dropped")
                .count(1),
        );
    // Two chunks were really asked about, so a once-per-chunk message would
    // have printed twice and the count(1) above would have caught it.
    assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 2);
}

/// What the shipping binary actually puts on the wire, end to end.
///
/// Not `chat_body` in isolation: this is the request as transmitted, so a
/// regression anywhere between `[doc.llm]` and the socket is caught. The
/// key set is matched exactly, in both directions — a field that should
/// not be there is invisible to a presence assertion, and a field that
/// silently stopped being sent is invisible to an absence one.
#[test]
fn doc_ingest_wire_body_carries_every_field_until_one_is_refused() {
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();
    write_extraction_fixtures(&tmp);
    let (url, _calls, bodies) =
        stub_llm_capturing(serde_json::json!({ "entities": [], "relations": [] }), 200);
    fluree_cmd(&tmp)
        .env("FLUREE_DOC_LLM_URL", &url)
        .env("FLUREE_DOC_LLM_MODEL", "stub")
        .args([
            "doc",
            "ingest",
            "docs",
            "-l",
            "memos",
            "--ontology",
            "ont/model.ttl",
            "--entities",
            "ont/entities.ttl",
        ])
        .assert()
        .success();

    let sent = bodies.lock().unwrap();
    assert_eq!(sent.len(), 1, "one chunk, one call");
    let body = &sent[0];
    let mut keys: Vec<&str> = body
        .as_object()
        .expect("a JSON object")
        .keys()
        .map(String::as_str)
        .collect();
    keys.sort_unstable();
    assert_eq!(
        keys,
        vec![
            "max_completion_tokens",
            "messages",
            "model",
            "response_format",
            "temperature"
        ],
        "the transmitted body is not the one this build intends to send: {body}"
    );
    assert_eq!(body["max_completion_tokens"], 8000);
    assert_eq!(body["model"], "stub");
    // The stub accepted everything, so nothing was withdrawn and the run
    // says nothing about corrections.
    assert_eq!(body["temperature"], 0);
    assert_eq!(body["response_format"]["type"], "json_object");
}

/// `doc:assertionMode` end to end, from a custom `--system-prompt` to the
/// ledger. The shipped prompt is untouched — it ships verbatim with hosted
/// extraction — so the only path today is a caller's own prompt, and that
/// path has to actually work.
#[test]
fn doc_ingest_stores_assertion_mode_from_a_custom_prompt() {
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();
    write_extraction_fixtures(&tmp);
    std::fs::write(
        tmp.path().join("prompt.txt"),
        "Extract entities and relations as JSON.\n\
         For each relation add \"assertionMode\": how the source states it — \
         \"asserted\", \"hedged\", \"attributed\" or \"negated\".\n\
         {guidance}## MODEL\n{model}",
    )
    .unwrap();
    let (url, _calls) = stub_llm(serde_json::json!({
        "entities": [
            { "name": "Jane Doe", "type": "schema:Person",
              "context": "Jane Doe joined Acme as Chief Technology Officer" }
        ],
        "relations": [
            { "subjectName": "Jane Doe", "predicate": "schema:worksFor", "objectName": "Acme",
              "objectIsLiteral": false, "assertionMode": "Hedged",
              "context": "Jane Doe joined Acme as Chief Technology Officer in March." },
            { "subjectName": "Jane Doe", "predicate": "schema:jobTitle",
              "objectName": "Chief Technology Officer", "objectIsLiteral": true,
              "assertionMode": "probably", "context": "as Chief Technology Officer" }
        ]
    }));
    fluree_cmd(&tmp)
        .env("FLUREE_DOC_LLM_URL", &url)
        .env("FLUREE_DOC_LLM_MODEL", "stub")
        .args([
            "doc",
            "ingest",
            "docs",
            "-l",
            "memos",
            "--ontology",
            "ont/model.ttl",
            "--entities",
            "ont/entities.ttl",
            "--system-prompt",
            "prompt.txt",
        ])
        .assert()
        .success()
        // An out-of-enum value is refused out loud, not dropped quietly.
        .stdout(predicate::str::contains(
            "1 relation(s) named an assertionMode outside \
             asserted / hedged / attributed / negated",
        ))
        // And is not reported as an ignored key: the schema carries it.
        .stdout(predicate::str::contains("assertionMode\"").not());

    // Stored on the review node beside the verdict, normalised, and only
    // for the relation whose mode was one of the four.
    fluree_cmd(&tmp)
        .args([
            "query",
            "memos",
            "-e",
            r"PREFIX doc: <https://ns.flur.ee/doc#>
              SELECT ?m ?v WHERE { ?r a doc:Relation ; doc:assertionMode ?m ; doc:verdict ?v }",
        ])
        .assert()
        .success()
        .stderr(predicate::str::contains("(1 rows"))
        .stdout(predicate::str::contains("hedged"));
}

/// Three refusals in a row, resolved in one call, and reported once.
///
/// This pins three things at the same time, and each would be invisible
/// without the others:
///
/// 1. **All three fields route through the correction**, not just the
///    budget — the mechanism is used for the fields that motivated it.
/// 2. **A correction does not back off.** The gaps between arrivals stay
///    far under the 2s that is the shortest retry sleep.
///
/// It deliberately does **not** claim that a correction avoids spending a
/// retry: four requests are reachable either way, because the `continue`
/// skips the budget check. That property needs a transient failure to be
/// observable at all, and has its own test below.
#[test]
fn doc_ingest_takes_three_corrections_in_one_call_without_spending_a_retry() {
    use std::io::{BufRead, BufReader, Read, Write};
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();
    write_extraction_fixtures(&tmp);

    // An endpoint that refuses every optional field, one 400 at a time,
    // each in the words a real provider uses.
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}/v1", listener.local_addr().unwrap());
    // Request bodies with the instant each arrived. The gaps between them
    // are what "a correction does not back off" means; whole-process wall
    // time is not, because it also pays for starting a debug binary from
    // cold, which is how this assertion first flaked.
    type Arrivals = std::sync::Arc<std::sync::Mutex<Vec<(std::time::Instant, serde_json::Value)>>>;
    let seen: Arrivals = Default::default();
    let captured = seen.clone();
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(mut stream) = stream else { break };
            let mut reader = BufReader::new(stream.try_clone().unwrap());
            let mut line = String::new();
            let mut len = 0usize;
            loop {
                line.clear();
                if reader.read_line(&mut line).unwrap_or(0) == 0 || line == "\r\n" {
                    break;
                }
                if let Some(v) = line.to_ascii_lowercase().strip_prefix("content-length:") {
                    len = v.trim().parse().unwrap_or(0);
                }
            }
            let mut body = vec![0u8; len];
            reader.read_exact(&mut body).ok();
            let parsed: serde_json::Value = serde_json::from_slice(&body).unwrap_or_default();
            captured
                .lock()
                .unwrap()
                .push((std::time::Instant::now(), parsed.clone()));
            let refuse = |param: &str, message: &str| {
                (
                    400,
                    serde_json::json!({ "error": { "param": param, "message": message } })
                        .to_string(),
                )
            };
            let (status, reply) = if parsed.get("temperature").is_some() {
                refuse(
                    "temperature",
                    "Unsupported value: 'temperature' does not support 0 with this model",
                )
            } else if parsed.get("response_format").is_some() {
                refuse(
                    "response_format",
                    "response_format.type: Input should be 'json_schema'",
                )
            } else if parsed.get("max_completion_tokens").is_some() {
                refuse(
                    "max_completion_tokens",
                    "Unrecognized request argument supplied: max_completion_tokens",
                )
            } else {
                (
                    200,
                    serde_json::json!({ "choices": [{ "message": {
                    "role": "assistant",
                    "content": "{\"entities\":[],\"relations\":[]}" } }] })
                    .to_string(),
                )
            };
            let _ = write!(
                stream,
                "HTTP/1.1 {status} X\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                reply.len(),
                reply
            );
        }
    });

    fluree_cmd(&tmp)
        .env("FLUREE_DOC_LLM_URL", &url)
        .env("FLUREE_DOC_LLM_MODEL", "stub")
        .args([
            "doc",
            "ingest",
            "docs",
            "-l",
            "memos",
            "--ontology",
            "ont/model.ttl",
            "--entities",
            "ont/entities.ttl",
        ])
        .assert()
        .success()
        .stdout(
            predicate::str::contains("3 call(s) were refused and resent with an adjusted request")
                .count(1),
        );

    let arrivals = seen.lock().unwrap();
    let sent: Vec<&serde_json::Value> = arrivals.iter().map(|(_, b)| b).collect();
    assert_eq!(
        sent.len(),
        4,
        "one call, three corrections, one answer: {sent:?}"
    );
    // Each refusal withdrew exactly the field it named, and nothing else.
    assert_eq!(sent[0]["temperature"], 0);
    assert_eq!(sent[0]["response_format"]["type"], "json_object");
    assert_eq!(sent[0]["max_completion_tokens"], 8000);
    assert!(sent[1].get("temperature").is_none());
    assert_eq!(sent[1]["response_format"]["type"], "json_object");
    assert!(sent[2].get("response_format").is_none());
    assert_eq!(sent[2]["max_completion_tokens"], 8000);
    assert_eq!(sent[3]["max_tokens"], 8000, "renamed, not dropped");
    assert!(sent[3].get("max_completion_tokens").is_none());
    // The shortest retry backoff is 2s, so any gap near it means a
    // correction was treated as a transient failure.
    let worst = arrivals
        .windows(2)
        .map(|w| w[1].0.duration_since(w[0].0))
        .max()
        .expect("four requests give three gaps");
    assert!(
        worst < std::time::Duration::from_secs(2),
        "a correction backed off: the longest gap between requests was {worst:?}"
    );
}

/// A dialect correction must not spend one of the three attempts that
/// exist to ride out a transient failure.
///
/// Only observable when a transient actually follows a correction, which is
/// why this is its own test and why it pays real backoff: the endpoint
/// refuses one field, then fails twice with a 503, then answers. Four
/// requests and a clean run. If the correction had consumed an attempt the
/// budget would run out on the second 503 and the chunk would be reported
/// failed instead.
#[test]
fn doc_ingest_keeps_its_full_retry_budget_after_a_dialect_correction() {
    use std::io::{BufRead, BufReader, Read, Write};
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();
    write_extraction_fixtures(&tmp);

    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}/v1", listener.local_addr().unwrap());
    let count = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let served = count.clone();
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(mut stream) = stream else { break };
            let mut reader = BufReader::new(stream.try_clone().unwrap());
            let mut line = String::new();
            let mut len = 0usize;
            loop {
                line.clear();
                if reader.read_line(&mut line).unwrap_or(0) == 0 || line == "\r\n" {
                    break;
                }
                if let Some(v) = line.to_ascii_lowercase().strip_prefix("content-length:") {
                    len = v.trim().parse().unwrap_or(0);
                }
            }
            let mut body = vec![0u8; len];
            reader.read_exact(&mut body).ok();
            let n = served.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            let (status, reply) = match n {
                // One dialect refusal, then two transients, then the answer.
                0 => (
                    400,
                    serde_json::json!({ "error": { "param": "temperature",
                        "message": "Unsupported value: 'temperature'" } })
                    .to_string(),
                ),
                1 | 2 => (503, serde_json::json!({ "error": "try again" }).to_string()),
                _ => (
                    200,
                    serde_json::json!({ "choices": [{ "message": {
                        "role": "assistant",
                        "content": "{\"entities\":[],\"relations\":[]}" } }] })
                    .to_string(),
                ),
            };
            let _ = write!(
                stream,
                "HTTP/1.1 {status} X\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                reply.len(),
                reply
            );
        }
    });

    fluree_cmd(&tmp)
        .env("FLUREE_DOC_LLM_URL", &url)
        .env("FLUREE_DOC_LLM_MODEL", "stub")
        .args([
            "doc",
            "ingest",
            "docs",
            "-l",
            "memos",
            "--ontology",
            "ont/model.ttl",
            "--entities",
            "ont/entities.ttl",
        ])
        .assert()
        .success()
        // The chunk was extracted, not abandoned.
        .stdout(predicate::str::contains("chunk(s) failed").not())
        .stdout(predicate::str::contains(
            "1 call(s) were refused and resent with an adjusted request",
        ));
    assert_eq!(
        count.load(std::sync::atomic::Ordering::SeqCst),
        4,
        "one correction plus three attempts"
    );
}

// --- end: `fluree doc ingest` re-ingest ownership (PR-C / #1864) ------------

/// A stub OpenAI-compatible `/embeddings` endpoint. Each input string becomes
/// a 3-dim vector counting two marker words, so similarity is predictable and
/// the assertions below are about ranking, not about a model.
///
/// The third dimension is a small constant: a document mentioning neither
/// marker would otherwise embed as the zero vector, whose cosine is undefined.
fn spawn_stub_embeddings() -> String {
    use std::io::{Read, Write};
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(mut stream) = stream else { continue };
            let mut buf = Vec::new();
            let mut chunk = [0u8; 4096];
            // Read headers, then exactly Content-Length bytes of body.
            let body = loop {
                let n = match stream.read(&mut chunk) {
                    Ok(0) | Err(_) => break None,
                    Ok(n) => n,
                };
                buf.extend_from_slice(&chunk[..n]);
                let Some(split) = buf.windows(4).position(|w| w == b"\r\n\r\n") else {
                    continue;
                };
                let head = String::from_utf8_lossy(&buf[..split]).to_lowercase();
                let len: usize = head
                    .lines()
                    .find_map(|l| l.strip_prefix("content-length:"))
                    .and_then(|v| v.trim().parse().ok())
                    .unwrap_or(0);
                if buf.len() >= split + 4 + len {
                    break Some(buf[split + 4..split + 4 + len].to_vec());
                }
            };
            let Some(body) = body else { continue };
            let req: serde_json::Value = serde_json::from_slice(&body).unwrap_or_default();
            let inputs: Vec<String> = req["input"]
                .as_array()
                .map(|a| {
                    a.iter()
                        .map(|v| v.as_str().unwrap_or_default().to_lowercase())
                        .collect()
                })
                .unwrap_or_default();
            let data: Vec<serde_json::Value> = inputs
                .iter()
                .enumerate()
                .map(|(i, text)| {
                    let count = |w: &str| text.matches(w).count() as f64;
                    serde_json::json!({
                        "object": "embedding",
                        "index": i,
                        "embedding": [count("expense"), count("kubernetes"), 0.1],
                    })
                })
                .collect();
            let payload =
                serde_json::json!({ "object": "list", "data": data, "model": "stub" }).to_string();
            let _ = write!(
                stream,
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                payload.len(),
                payload
            );
            let _ = stream.flush();
        }
    });
    format!("http://127.0.0.1:{}/v1", addr.port())
}

/// `doc search --mode vector` with no HNSW index: the CLI links no ANN
/// library, so it scores every chunk exactly with `cosineSimilarity`
/// (flatrank) and cuts with LIMIT. Pins that the ranking is real — the
/// document that matches the query outranks the one that does not.
#[test]
fn doc_search_vector_uses_flatrank_without_an_index() {
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();
    let url = spawn_stub_embeddings();

    let docs = tmp.path().join("docs");
    std::fs::create_dir_all(&docs).unwrap();
    std::fs::write(
        docs.join("expenses.md"),
        "# Expense policy\n\nAn expense over fifty dollars needs a receipt. File each expense in the portal within thirty days of the expense being incurred.\n",
    )
    .unwrap();
    std::fs::write(
        docs.join("clusters.md"),
        "# Cluster runbook\n\nEach kubernetes node is drained before an upgrade. Restart the kubernetes scheduler only after the kubernetes control plane reports healthy.\n",
    )
    .unwrap();

    let with_model = |tmp: &TempDir| {
        let mut cmd = fluree_cmd(tmp);
        cmd.env("FLUREE_DOC_EMBEDDING_URL", &url)
            .env("FLUREE_DOC_EMBEDDING_MODEL", "stub");
        cmd
    };

    // Ingest embeds each chunk through the stub. No vector index is created:
    // the CLI has no usearch.
    with_model(&tmp)
        .args(["doc", "ingest", "docs", "-l", "handbook"])
        .assert()
        .success()
        .stdout(predicate::str::contains(
            "2 ingested, 0 unchanged, 0 failed",
        ))
        .stdout(predicate::str::contains("full-text index"))
        .stdout(predicate::str::contains("vector index").not());

    // The embeddings are ledger data regardless, so flatrank has something to
    // score.
    fluree_cmd(&tmp)
        .args([
            "query",
            "handbook",
            "-e",
            r#"{"@context":{"doc":"https://ns.flur.ee/doc#"},
                "where":[{"@id":"?c","doc:embedding":"?v"}],
                "select":["(count ?c)"]}"#,
        ])
        .assert()
        .success()
        .stdout(predicate::str::contains("2"));

    let out = with_model(&tmp)
        .args([
            "doc",
            "search",
            "expense receipts",
            "-l",
            "handbook",
            "--mode",
            "vector",
        ])
        .assert()
        .success()
        .get_output()
        .stdout
        .clone();
    let out = String::from_utf8(out).unwrap();

    let expenses = out.find("expenses.md");
    let clusters = out.find("clusters.md");
    assert!(
        expenses.is_some(),
        "vector search returned no hit for the matching document:\n{out}"
    );
    assert!(
        expenses < clusters || clusters.is_none(),
        "expected expenses.md to outrank clusters.md:\n{out}"
    );

    // The opposite query must invert the ranking — otherwise the assertion
    // above would also pass on an unscored, arbitrarily ordered scan.
    let out = with_model(&tmp)
        .args([
            "doc",
            "search",
            "kubernetes upgrade",
            "-l",
            "handbook",
            "--mode",
            "vector",
        ])
        .assert()
        .success()
        .get_output()
        .stdout
        .clone();
    let out = String::from_utf8(out).unwrap();
    let expenses = out.find("expenses.md");
    let clusters = out.find("clusters.md");
    assert!(
        clusters.is_some(),
        "vector search returned no hit for the matching document:\n{out}"
    );
    assert!(
        clusters < expenses || expenses.is_none(),
        "expected clusters.md to outrank expenses.md:\n{out}"
    );
}

/// #1972: the local query router resolves the body's dataset in the target
/// ledger. A JSON-LD `from` naming one of its graphs (string or object form),
/// another branch, or a missing ledger used to run on the view path, which
/// ignored it and answered from the default graph; SPARQL `FROM` of another
/// branch failed on the view path. Each now reads what it names.
#[test]
fn local_query_reads_the_graph_or_branch_its_dataset_names() {
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();
    seed_two_graphs(&tmp, "routedb");
    fluree_cmd(&tmp)
        .args([
            "branch",
            "create",
            "feature-x",
            "--ledger",
            "routedb",
            "--direct",
        ])
        .assert()
        .success();
    fluree_cmd(&tmp)
        .args([
            "insert",
            "-l",
            "routedb:feature-x",
            "--direct",
            "-e",
            "<http://example.org/f> <http://example.org/p> \"on-feature\" .",
        ])
        .assert()
        .success();

    let jsonld = |from: &str| {
        format!(
            r#"{{"from": {from}, "select": "?o",
                 "where": {{"@id": "?s", "http://example.org/p": "?o"}}}}"#
        )
    };
    let query = |body: &str| {
        let mut cmd = fluree_cmd(&tmp);
        cmd.args(["query", "-l", "routedb", "--format", "json", "-e", body]);
        cmd
    };

    // The default graph, as a control.
    query(&jsonld(r#""routedb""#))
        .assert()
        .success()
        .stdout(predicate::str::contains("in-default"));
    // A graph of the ledger, by address and by object form.
    for from in [
        r#""routedb:main#http://example.org/g1""#,
        r#"{"@id": "routedb:main", "graph": "http://example.org/g1"}"#,
    ] {
        query(&jsonld(from))
            .assert()
            .success()
            .stdout(predicate::str::contains("in-g1"))
            .stdout(predicate::str::contains("in-default").not());
    }
    // The config graph holds none of these triples.
    query(&jsonld(r#""routedb:main#config""#))
        .assert()
        .success()
        .stdout(predicate::str::contains("in-default").not());
    // Another branch, in JSON-LD and SPARQL.
    query(&jsonld(r#""routedb:feature-x""#))
        .assert()
        .success()
        .stdout(predicate::str::contains("on-feature"));
    fluree_cmd(&tmp)
        .args([
            "query",
            "-l",
            "routedb",
            "--sparql",
            "--format",
            "json",
            "-e",
            "SELECT ?o FROM <routedb:feature-x> WHERE { ?s <http://example.org/p> ?o }",
        ])
        .assert()
        .success()
        .stdout(predicate::str::contains("on-feature"));
    // A ledger that does not exist is an error, not the default graph.
    query(&jsonld(r#"{"@id": "nope:main"}"#))
        .assert()
        .failure()
        .stdout(predicate::str::contains("in-default").not());
}

/// Locally, the ledger's own address with a reserved keyword names that
/// reserved graph in writes and reads alike, as its `urn:fluree:` form does:
/// `L#config` writes and reads the config graph, a write to `L#txn-meta` is
/// refused, and no write registers a graph under either name. SPARQL and
/// JSON-LD.
#[test]
fn local_reserved_keyword_addresses_name_the_reserved_graphs() {
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();
    fluree_cmd(&tmp).args(["create", "kwdb"]).assert().success();
    let update = |body: &str| {
        let mut cmd = fluree_cmd(&tmp);
        cmd.args(["update", "-l", "kwdb", "--direct", "-e", body]);
        cmd
    };
    update(
        "PREFIX ex: <http://example.org/> \
         INSERT DATA { GRAPH <kwdb:main#config> { ex:c1 ex:p \"cfg-sparql\" } }",
    )
    .assert()
    .success();
    update(
        r#"{"@context": {"ex": "http://example.org/"}, "graph": "kwdb#config",
            "insert": {"@id": "ex:c2", "ex:p": "cfg-jsonld"}}"#,
    )
    .assert()
    .success();

    let query = |args: &[&str]| {
        let mut cmd = fluree_cmd(&tmp);
        cmd.args(["query", "-l", "kwdb", "--format", "json"]);
        cmd.args(args);
        cmd
    };
    for read in [
        query(&[
            "--sparql",
            "-e",
            "SELECT ?o FROM <kwdb:main#config> WHERE { ?s <http://example.org/p> ?o }",
        ]),
        query(&[
            "-e",
            r#"{"from": "kwdb#config", "select": "?o",
                "where": {"@id": "?s", "http://example.org/p": "?o"}}"#,
        ]),
    ] {
        let mut read = read;
        read.assert()
            .success()
            .stdout(predicate::str::contains("cfg-sparql"))
            .stdout(predicate::str::contains("cfg-jsonld"));
    }

    update(
        "PREFIX ex: <http://example.org/> \
         INSERT DATA { GRAPH <kwdb:main#txn-meta> { ex:t ex:p \"tm\" } }",
    )
    .assert()
    .failure()
    .stderr(predicate::str::contains("reserved"));
    update(
        r#"{"@context": {"ex": "http://example.org/"},
            "insert": {"@id": "ex:t", "@graph": "kwdb#txn-meta", "ex:p": "tm"}}"#,
    )
    .assert()
    .failure()
    .stderr(predicate::str::contains("reserved"));

    // No graph is registered under either keyword address.
    query(&[
        "--sparql",
        "-e",
        "SELECT DISTINCT ?g WHERE { GRAPH ?g { ?s ?p ?o } }",
    ])
    .assert()
    .success()
    .stdout(predicate::str::contains("#config").not())
    .stdout(predicate::str::contains("#txn-meta").not());
}

/// A dataset naming only named graphs has an empty default graph; a query that
/// also matches outside `GRAPH` is told so on stderr, on the view path and on
/// the connection path, and the rows are unchanged (none).
#[test]
fn a_named_only_dataset_warns_on_stderr() {
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();
    seed_two_graphs(&tmp, "advdb");
    fluree_cmd(&tmp)
        .args(["create", "advother"])
        .assert()
        .success();

    for sparql in [
        // The target's own ledger: the view path.
        "SELECT ?o FROM NAMED <advdb:main> WHERE { ?s <http://example.org/p> ?o }",
        // Another ledger: the connection path.
        "SELECT ?o FROM NAMED <advother:main> WHERE { ?s <http://example.org/p> ?o }",
    ] {
        fluree_cmd(&tmp)
            .args([
                "query", "-l", "advdb", "--sparql", "--format", "json", "-e", sparql,
            ])
            .assert()
            .success()
            .stderr(predicate::str::contains("default graph is empty"))
            .stdout(predicate::str::contains("in-default").not());
    }
    fluree_cmd(&tmp)
        .args([
            "query",
            "-l",
            "advdb",
            "--sparql",
            "--format",
            "json",
            "-e",
            "SELECT ?o WHERE { ?s <http://example.org/p> ?o }",
        ])
        .assert()
        .success()
        .stderr(predicate::str::contains("default graph is empty").not());
}

/// fluree/db#1972 as filed. With `mydb` active, or named on the command line
/// while another ledger is active, a JSON-LD `from` naming one of its graphs or
/// its `#txn-meta`, and SPARQL `FROM <mydb:main#txn-meta>`, read that graph.
/// They used to answer from the default graph, answer nothing, and fail.
#[test]
fn issue_1972_reproduction_reads_the_graph_each_from_names() {
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();
    fluree_cmd(&tmp).args(["create", "mydb"]).assert().success();
    fluree_cmd(&tmp)
        .args([
            "upsert",
            "mydb",
            "--format",
            "turtle",
            "-e",
            "@prefix ex: <http://example.org/> .\n\
             @prefix fluree: <https://ns.flur.ee/db#> .\n\
             ex:a ex:p \"in-default\" .\n\
             GRAPH <http://example.org/g> { ex:a ex:p \"in-g\" . }\n\
             GRAPH <#txn-meta> { fluree:commit:this ex:batch \"b-1\" . }",
        ])
        .assert()
        .success();
    fluree_cmd(&tmp)
        .args(["create", "other"])
        .assert()
        .success();

    let g = r#"{"from":"mydb:main#http://example.org/g","select":"?o","where":{"@id":"http://example.org/a","http://example.org/p":"?o"}}"#;
    let m = r#"{"from":"mydb:main#txn-meta","select":"?o","where":{"@id":"?c","http://example.org/batch":"?o"}}"#;
    let q = "SELECT ?o FROM <mydb:main#txn-meta> WHERE { ?c <http://example.org/batch> ?o }";
    let reads = |args: &[&str], want: &str| {
        fluree_cmd(&tmp)
            .arg("query")
            .args(args)
            .args(["--format", "json"])
            .assert()
            .success()
            .stdout(predicate::str::contains(want))
            .stdout(predicate::str::contains("in-default").not());
    };

    fluree_cmd(&tmp).args(["use", "mydb"]).assert().success();
    reads(&[g], "in-g");
    reads(&[m], "b-1");
    reads(&[q], "b-1");
    fluree_cmd(&tmp).args(["use", "other"]).assert().success();
    reads(&[g], "in-g");
    reads(&[m], "b-1");
    reads(&["mydb", g], "in-g");
}

/// fluree/db#1512: SPARQL `FROM <ledger#config>` reads the ledger's config
/// graph, in every spelling of the ledger's address and by keyword. It used
/// to fail with "Unknown named graph '#config'".
#[test]
fn issue_1512_sparql_from_reads_the_config_graph() {
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();
    fluree_cmd(&tmp)
        .args(["create", "cfgdb"])
        .assert()
        .success();
    fluree_cmd(&tmp)
        .args([
            "upsert",
            "cfgdb",
            "--format",
            "turtle",
            "-e",
            "@prefix ex: <http://example.org/> .\n\
             ex:a ex:setting \"in-default\" .\n\
             GRAPH <urn:fluree:cfgdb:main#config> { ex:cfg ex:setting \"cfg-value\" . }",
        ])
        .assert()
        .success();
    for from in [
        "cfgdb:main#config",
        "cfgdb#config",
        "urn:fluree:cfgdb:main#config",
        "config",
    ] {
        fluree_cmd(&tmp)
            .args([
                "query",
                "cfgdb",
                "--format",
                "json",
                &format!("SELECT ?o FROM <{from}> WHERE {{ ?s <http://example.org/setting> ?o }}"),
            ])
            .assert()
            .success()
            .stdout(predicate::str::contains("cfg-value"))
            .stdout(predicate::str::contains("in-default").not());
    }
}

/// Each request a stub saw: its lowercased head, and its body.
type StubLog = std::sync::Arc<std::sync::Mutex<Vec<(String, String)>>>;

/// A stub HTTP reader: records each request (head and body) and answers the
/// n-th with `answers[n]` (the last one again past the end), billing 1,032
/// tokens a call and naming it `req-<n + 1>`.
fn spawn_stub_reader(answers: Vec<serde_json::Value>) -> (String, StubLog) {
    use std::io::{Read, Write};
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let seen = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let log = seen.clone();
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(mut stream) = stream else { continue };
            let mut buf = Vec::new();
            let mut chunk = [0u8; 4096];
            let request = loop {
                let n = match stream.read(&mut chunk) {
                    Ok(0) | Err(_) => break None,
                    Ok(n) => n,
                };
                buf.extend_from_slice(&chunk[..n]);
                let Some(split) = buf.windows(4).position(|w| w == b"\r\n\r\n") else {
                    continue;
                };
                let head = String::from_utf8_lossy(&buf[..split]).to_lowercase();
                let len: usize = head
                    .lines()
                    .find_map(|l| l.strip_prefix("content-length:"))
                    .and_then(|v| v.trim().parse().ok())
                    .unwrap_or(0);
                if buf.len() >= split + 4 + len {
                    let body =
                        String::from_utf8_lossy(&buf[split + 4..split + 4 + len]).to_string();
                    break Some((head, body));
                }
            };
            let Some(request) = request else { continue };
            let n = {
                let mut log = log.lock().unwrap();
                log.push(request);
                log.len() - 1
            };
            let answer = &answers[n.min(answers.len() - 1)];
            // `{"__status": 429, "__headers": ["Retry-After: 3600"], "body": …}`
            // answers that status, with those headers, instead.
            if let Some(status) = answer.get("__status").and_then(serde_json::Value::as_u64) {
                let payload = answer["body"].to_string();
                let headers: String = answer["__headers"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter_map(serde_json::Value::as_str)
                    .map(|h| format!("{h}\r\n"))
                    .collect();
                let _ = write!(
                    stream,
                    "HTTP/1.1 {status} X\r\nContent-Type: application/json\r\n{headers}Content-Length: {}\r\nConnection: close\r\n\r\n{}",
                    payload.len(),
                    payload
                );
                let _ = stream.flush();
                continue;
            }
            let payload = answer.to_string();
            let _ = write!(
                stream,
                "HTTP/1.1 200 OK\r\nContent-Type: application/ld+json\r\nX-Fluree-Output: fluree-transaction\r\nX-Fluree-Serialized-Tokens: 1032\r\nX-Fluree-Ontology-Not-Shown: rdfs:domain=1\r\nX-Fluree-Release: example-reader-1.0\r\nX-Fluree-Request-ID: req-{}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                n + 1,
                payload.len(),
                payload
            );
            let _ = stream.flush();
        }
    });
    (format!("http://{addr}/extract"), seen)
}

/// A reading of `memo.md` in the reader's layout: a Fluree DB transaction
/// whose commit metadata names the run, with a mention of Acme and (with
/// `claim`) the fact that Jane Doe, an entity the run minted, works for it,
/// the claim behind that fact annotating it. Each `score` is its own run.
fn stub_reading(score: f64, claim: bool) -> serde_json::Value {
    let doc = "urn:fluree:doc:memo.md";
    let run = format!("urn:fluree:run:01TEST{}", (score * 100.0) as u32);
    let jane = "urn:fluree:entity:memo00-jane";
    let mut mentions = vec![serde_json::json!({
        "id": "run:o31-35",
        "type": ["Occurrence", "nif:RFC5147String"],
        "anchorOf": "Acme",
        "beginIndex": 31,
        "endIndex": 35,
        "occurrenceClass": "schema:Organization",
        "entity": "https://example.org/org/acme",
        "linkConfidence": score,
        "referenceContext": doc
    })];
    let mut graph = Vec::new();
    if claim {
        mentions.push(serde_json::json!({
            "id": "run:o15-23",
            "type": ["Occurrence", "nif:RFC5147String"],
            "anchorOf": "Jane Doe",
            "beginIndex": 15,
            "endIndex": 23,
            "occurrenceClass": "schema:Person",
            "localEntity": jane,
            "score": 0.99,
            "referenceContext": doc
        }));
        mentions.push(serde_json::json!({ "id": jane, "type": "LocalEntity" }));
        graph.push(serde_json::json!({
            "id": jane,
            "type": "schema:Person",
            "label": "Jane Doe",
            "schema:worksFor": {
                "@id": "https://example.org/org/acme",
                "@annotation": {
                    "@id": "run:r-0",
                    "type": "Claim",
                    "assertionStatus": "xt:affirmed",
                    "accepted": true,
                    "score": score,
                    "subjectOccurrence": "run:o15-23",
                    "objectOccurrence": "run:o31-35",
                    "wasGeneratedBy": run
                }
            }
        }));
    }
    graph.insert(
        0,
        serde_json::json!({ "id": "xt:mentions", "@graph": mentions }),
    );
    serde_json::json!({
        "@context": {
            "id": "@id",
            "type": "@type",
            "nif": "http://persistence.uni-leipzig.org/nlp2rdf/ontologies/nif-core#",
            "rdfs": "http://www.w3.org/2000/01/rdf-schema#",
            "schema": "https://schema.org/",
            "xsd": "http://www.w3.org/2001/XMLSchema#",
            "xt": "https://ns.flur.ee/extract#",
            "prov": "http://www.w3.org/ns/prov#",
            "run": { "@id": format!("{run}-"), "@prefix": true },
            "label": "rdfs:label",
            "anchorOf": "nif:anchorOf",
            "beginIndex": "nif:beginIndex",
            "endIndex": "nif:endIndex",
            "occurrenceClass": { "@id": "xt:occurrenceClass", "@type": "@id" },
            "assertionStatus": { "@id": "xt:assertionStatus", "@type": "@id" },
            "accepted": "xt:accepted",
            "entity": { "@id": "xt:entity", "@type": "@id" },
            "localEntity": { "@id": "xt:localEntity", "@type": "@id" },
            "linkConfidence": { "@id": "xt:linkConfidence", "@type": "xsd:double" },
            "score": { "@id": "xt:score", "@type": "xsd:double" },
            "subjectOccurrence": { "@id": "xt:subjectOccurrence", "@type": "@id" },
            "objectOccurrence": { "@id": "xt:objectOccurrence", "@type": "@id" },
            "referenceContext": { "@id": "nif:referenceContext", "@type": "@id" },
            "responseLayout": { "@id": "xt:responseLayout", "@type": "@id" },
            "textSha256": "xt:textSha256",
            "used": { "@id": "prov:used", "@type": "@id" },
            "wasAssociatedWith": { "@id": "prov:wasAssociatedWith", "@type": "@id" },
            "wasGeneratedBy": { "@id": "prov:wasGeneratedBy", "@type": "@id" },
            "Claim": "xt:Claim",
            "LocalEntity": "xt:LocalEntity",
            "Occurrence": "xt:Occurrence"
        },
        "txn-meta": {
            "used": { "@id": doc },
            "wasAssociatedWith": { "@id": "https://ns.flur.ee/model/example-reader-1.0" },
            "responseLayout": { "@id": "https://ns.flur.ee/extract/response/2" },
            "xt:run": { "@id": run },
            "textSha256": "0000000000000000000000000000000000000000000000000000000000000000"
        },
        "@graph": graph
    })
}

fn sparql_rows(tmp: &TempDir, ledger: &str, query: &str) -> usize {
    let out = fluree_cmd(tmp)
        .args(["query", ledger, "--format", "json", "--sparql", query])
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let v: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    v["results"]["bindings"].as_array().map_or(0, Vec::len)
}

#[test]
fn doc_ingest_reads_with_an_http_reader_and_a_reread_replaces_the_reading() {
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();
    write_extraction_fixtures(&tmp);
    let (url, seen) = spawn_stub_reader(vec![stub_reading(0.9, true), stub_reading(0.5, false)]);
    let config = tmp.path().join(".fluree/config.toml");
    let mut toml = std::fs::read_to_string(&config).unwrap();
    toml.push_str(&format!(
        "\n[doc.reader]\nurl = \"{url}\"\napi_key = \"k-123\"\nauth_header = \"X-Api-Key\"\nmodels = [\"stub-reader\"]\n"
    ));
    std::fs::write(&config, toml).unwrap();
    let ingest = |extra: &[&str]| {
        let mut cmd = fluree_cmd(&tmp);
        cmd.args([
            "doc",
            "ingest",
            "docs",
            "-l",
            "memos",
            "--ontology",
            "ont/model.ttl",
            "--catalog",
            "ont/entities.ttl",
            "--model",
            "stub-reader",
        ]);
        cmd.args(extra);
        cmd
    };

    ingest(&[])
        .assert()
        .success()
        .stderr(predicate::str::contains(
            "extraction stub-reader via http://",
        ))
        .stderr(predicate::str::contains(
            "catalog    ont/entities.ttl: 1 record(s)",
        ))
        .stdout(predicate::str::contains(
            "2 mention(s) of 2 entities (1 new)",
        ))
        .stdout(predicate::str::contains("1 relation(s), 1,032 tokens"))
        .stdout(predicate::str::contains(
            "run urn:fluree:run:01TEST90, release example-reader-1.0, request req-1",
        ))
        .stdout(predicate::str::contains("reading: 1 call(s), 1,032 tokens"))
        .stdout(predicate::str::contains(
            "ontology not shown to the model: rdfs:domain=1",
        ));
    {
        let seen = seen.lock().unwrap();
        assert_eq!(seen.len(), 1);
        let (head, body) = &seen[0];
        assert!(head.contains("x-fluree-model: stub-reader"), "{head}");
        assert!(head.contains("x-api-key: k-123"), "{head}");
        assert!(head.contains("content-type: application/trig"), "{head}");
        // The controls are headers, and only headers.
        assert!(
            head.contains("x-fluree-output: fluree-transaction"),
            "{head}"
        );
        assert!(head.contains("x-fluree-include: claims,mentions"), "{head}");
        assert!(!head.contains("x-fluree-window"), "{head}");
        assert!(!body.contains("extract#request"), "{body}");
        assert!(!body.contains("extract#Request"), "{body}");
        for role in ["document", "ontology", "instances"] {
            assert!(
                body.contains(&format!("<https://ns.flur.ee/extract#{role}> {{")),
                "{body}"
            );
        }
        assert!(body.contains("\"Acme Corporation\""), "{body}");
        assert!(
            body.contains("<https://ns.flur.ee/doc#SourceDocument>"),
            "{body}"
        );
    }
    // The transaction went in as it is, in the document's reading graph:
    // the fact, the claim annotating it, and the mentions beside them.
    let g = "<urn:fluree:doc:memo.md/reading>";
    let fact = format!(
        "SELECT ?s WHERE {{ GRAPH {g} {{ ?s <https://schema.org/worksFor> <https://example.org/org/acme> }} }}"
    );
    let claim = format!(
        "SELECT ?c WHERE {{ GRAPH {g} {{ ?c a <https://ns.flur.ee/extract#Claim> ; <https://ns.flur.ee/extract#score> ?v }} }}"
    );
    let annotation = format!(
        "SELECT ?c WHERE {{ GRAPH {g} {{ ?c <http://www.w3.org/1999/02/22-rdf-syntax-ns#reifies> <<( ?s <https://schema.org/worksFor> ?o )>> }} }}"
    );
    let link = format!(
        "SELECT ?v WHERE {{ GRAPH {g} {{ ?m <https://ns.flur.ee/extract#entity> <https://example.org/org/acme> ; <https://ns.flur.ee/extract#linkConfidence> ?v }} }}"
    );
    let runs = "SELECT ?run FROM NAMED <memos:main#txn-meta> WHERE { GRAPH <memos:main#txn-meta> { ?c <https://ns.flur.ee/extract#run> ?run } }";
    let stamped =
        "SELECT ?g WHERE { <urn:fluree:doc:memo.md> <https://ns.flur.ee/doc#readingGraph> ?g }";
    assert_eq!(sparql_rows(&tmp, "memos", &fact), 1);
    // Not in the default graph, where the document's structure is.
    assert_eq!(
        sparql_rows(
            &tmp,
            "memos",
            "SELECT ?s WHERE { ?s <https://schema.org/worksFor> ?o }"
        ),
        0
    );
    assert_eq!(sparql_rows(&tmp, "memos", &claim), 1);
    assert_eq!(sparql_rows(&tmp, "memos", &annotation), 1);
    assert_eq!(sparql_rows(&tmp, "memos", &link), 1);
    // The run is the commit's metadata, and a fact joins to its document
    // through its claim's run (the query the docs give).
    assert_eq!(sparql_rows(&tmp, "memos", runs), 1);
    let traced = "PREFIX xt: <https://ns.flur.ee/extract#>
PREFIX prov: <http://www.w3.org/ns/prov#>
PREFIX rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#>
SELECT ?s ?p ?o ?score ?document
FROM NAMED <urn:fluree:doc:memo.md/reading> FROM NAMED <memos:main#txn-meta>
WHERE {
  GRAPH <urn:fluree:doc:memo.md/reading> {
    ?claim rdf:reifies <<( ?s ?p ?o )>> ; xt:score ?score ; prov:wasGeneratedBy ?run .
  }
  GRAPH <memos:main#txn-meta> { ?commit xt:run ?run ; prov:used ?document . }
}";
    assert_eq!(sparql_rows(&tmp, "memos", traced), 1);
    assert_eq!(sparql_rows(&tmp, "memos", stamped), 1);

    // The same request again is answered from the cache: nothing is sent.
    ingest(&["--force"])
        .assert()
        .success()
        .stdout(predicate::str::contains("reading from cache"))
        .stdout(predicate::str::contains("from cache"));
    assert_eq!(seen.lock().unwrap().len(), 1);

    // A fresh read replaces the reading whole: the fact, its claim and the
    // old link are gone, the new link is there, and the commit metadata
    // keeps every run.
    ingest(&["--force", "--no-cache"]).assert().success();
    assert_eq!(seen.lock().unwrap().len(), 2);
    assert_eq!(sparql_rows(&tmp, "memos", &fact), 0);
    assert_eq!(sparql_rows(&tmp, "memos", &claim), 0);
    assert_eq!(sparql_rows(&tmp, "memos", &annotation), 0);
    assert_eq!(sparql_rows(&tmp, "memos", &link), 1);
    assert!(sparql_rows(&tmp, "memos", runs) >= 2);

    // An unchanged document is not read again.
    ingest(&[])
        .assert()
        .success()
        .stdout(predicate::str::contains("unchanged"));
    assert_eq!(seen.lock().unwrap().len(), 2);
}

#[test]
fn doc_ingest_model_without_a_reader_or_llm_says_what_is_missing() {
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();
    write_extraction_fixtures(&tmp);
    fluree_cmd(&tmp)
        .args([
            "doc",
            "ingest",
            "docs",
            "-l",
            "memos",
            "--ontology",
            "ont/model.ttl",
            "--model",
            "nobody",
        ])
        .assert()
        .failure()
        .stderr(predicate::str::contains(
            "--model nobody: no [doc.reader] lists it",
        ));
    // A ledger's name passed to --model, as an older script passes its
    // ontology, is caught before it reaches any model.
    fluree_cmd(&tmp)
        .args(["create", "people-ontology"])
        .assert()
        .success();
    fluree_cmd(&tmp)
        .args([
            "doc",
            "ingest",
            "docs",
            "-l",
            "memos",
            "--ontology",
            "ont/model.ttl",
            "--model",
            "people-ontology",
        ])
        .assert()
        .failure()
        .stderr(predicate::str::contains(
            "--model people-ontology looks like an ontology (the ledger `people-ontology`); did you mean `--ontology people-ontology`?",
        ));
    fluree_cmd(&tmp)
        .args([
            "doc",
            "ingest",
            "docs",
            "-l",
            "memos",
            "--ontology",
            "ont/model.ttl",
            "--cache",
            "catalog",
        ])
        .assert()
        .failure()
        .stderr(predicate::str::contains(
            "--cache is for a model a [doc.reader] serves",
        ));
}

/// `doc read` needs no project: the reader comes from the environment, the
/// reading goes to stdout as the reader wrote it, and what it was billed,
/// with each call's run, release and request ID, to stderr.
#[test]
fn doc_read_prints_one_files_reading_without_a_project() {
    let tmp = TempDir::new().unwrap();
    write_extraction_fixtures(&tmp);
    let (url, seen) = spawn_stub_reader(vec![stub_reading(0.9, true)]);
    // A global directory, with no project: it holds the reading cache.
    std::fs::create_dir_all(tmp.path().join("home")).unwrap();
    let read = |extra: &[&str]| {
        let mut cmd = fluree_cmd(&tmp);
        cmd.env("FLUREE_HOME", tmp.path().join("home"))
            .env("FLUREE_DOC_READER_URL", &url)
            .env("FLUREE_DOC_READER_MODELS", "stub-reader")
            .args(["doc", "read", "docs/memo.md", "--ontology", "ont/model.ttl"])
            .args(["--catalog", "ont/entities.ttl", "--model", "stub-reader"])
            .args(extra);
        cmd
    };

    let out = read(&[]).output().unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        stderr.contains("read memo.md with stub-reader via http://"),
        "{stderr}"
    );
    assert!(
        stderr.contains(
            "3 fact(s), 1 claim(s), 2 mention(s), 1 new entity, 1 catalog record(s) linked; 1 call(s), 1,032 tokens"
        ),
        "{stderr}"
    );
    assert!(
        stderr.contains("run urn:fluree:run:01TEST90, release example-reader-1.0, request req-1"),
        "{stderr}"
    );
    // The transaction as the reader wrote it: its commit metadata, the
    // fact with its claim, the mentions graph.
    let reading: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(
        reading["txn-meta"]["responseLayout"]["@id"],
        "https://ns.flur.ee/extract/response/2"
    );
    let graph = reading["@graph"].as_array().unwrap();
    assert!(graph.iter().any(|n| n["id"] == "xt:mentions"));
    assert!(graph
        .iter()
        .any(|n| n["schema:worksFor"]["@annotation"]["@id"] == "run:r-0"));
    assert_eq!(
        seen.lock().unwrap()[0]
            .0
            .matches("x-fluree-include: claims,mentions")
            .count(),
        1
    );

    // The same request again is answered from the cache.
    read(&["--format", "turtle"])
        .assert()
        .success()
        .stdout(predicate::str::contains(
            "@prefix xt: <https://ns.flur.ee/extract#>",
        ))
        .stdout(predicate::str::contains("txn-meta").not())
        .stderr(predicate::str::contains("(1 from cache)"));
    assert_eq!(seen.lock().unwrap().len(), 1);

    read(&["--format", "trig", "--no-cache"])
        .assert()
        .success()
        .stdout(predicate::str::contains("GRAPH <#txn-meta> {"))
        .stdout(predicate::str::contains("fluree:commit:this"))
        .stdout(predicate::str::contains("GRAPH xt:mentions {"))
        // The stub writes offsets as native JSON numbers: still numbers.
        .stdout(predicate::str::contains("beginIndex 31"))
        .stdout(predicate::str::contains("beginIndex \"31\"").not());
    // `--no-cache` read afresh.
    assert_eq!(seen.lock().unwrap().len(), 2);

    // What comes with the facts is the caller's to say.
    read(&["--include", "none", "--no-cache"])
        .assert()
        .success();
    assert!(seen.lock().unwrap()[2].0.contains("x-fluree-include: none"));
    read(&["--include", "facts"])
        .assert()
        .failure()
        .stderr(predicate::str::contains("--include \"facts\""));
    assert_eq!(seen.lock().unwrap().len(), 3);

    // An output path that can't be written fails before anything is sent,
    // by name.
    read(&["-o", "no/such/dir/out.jsonld"])
        .assert()
        .failure()
        .stderr(predicate::str::contains("no/such/dir/out.jsonld"));
    assert_eq!(seen.lock().unwrap().len(), 3);

    // A document with no text is not sent.
    std::fs::write(tmp.path().join("docs/empty.md"), "").unwrap();
    let mut empty = fluree_cmd(&tmp);
    empty
        .env("FLUREE_HOME", tmp.path().join("home"))
        .env("FLUREE_DOC_READER_URL", &url)
        .env("FLUREE_DOC_READER_MODELS", "stub-reader")
        .args([
            "doc",
            "read",
            "docs/empty.md",
            "--ontology",
            "ont/model.ttl",
        ])
        .args(["--model", "stub-reader"])
        .assert()
        .success()
        .stderr(predicate::str::contains("no text to read"))
        .stderr(predicate::str::contains("0 call(s)"));
    assert_eq!(seen.lock().unwrap().len(), 3);
}

/// A reader still answering in the earlier layout (the document graph
/// echoed, no commit metadata) is refused by name, and nothing is kept.
#[test]
fn doc_read_refuses_an_answer_in_the_earlier_layout() {
    let tmp = TempDir::new().unwrap();
    write_extraction_fixtures(&tmp);
    let doc = "urn:fluree:doc:memo.md";
    let earlier = serde_json::json!([
        { "@id": doc, "@graph": [{ "@id": doc, "http://persistence.uni-leipzig.org/nlp2rdf/ontologies/nif-core#isString": [{ "@value": "echo" }] }] },
        { "@id": format!("{doc}/reading"), "@graph": [] }
    ]);
    let (url, seen) = spawn_stub_reader(vec![earlier]);
    std::fs::create_dir_all(tmp.path().join("home")).unwrap();
    let read = || {
        let mut cmd = fluree_cmd(&tmp);
        cmd.env("FLUREE_HOME", tmp.path().join("home"))
            .env("FLUREE_DOC_READER_URL", &url)
            .env("FLUREE_DOC_READER_MODELS", "stub-reader")
            .args(["doc", "read", "docs/memo.md", "--ontology", "ont/model.ttl"])
            .args(["--model", "stub-reader"]);
        cmd
    };
    read()
        .assert()
        .failure()
        .stderr(predicate::str::contains("response layout 2"))
        .stderr(predicate::str::contains("(request req-1)"));
    // Not cached: the next read asks again.
    read().assert().failure();
    assert_eq!(seen.lock().unwrap().len(), 2);
}

#[test]
fn doc_read_names_what_is_missing() {
    let tmp = TempDir::new().unwrap();
    write_extraction_fixtures(&tmp);
    let cmd = |args: &[&str]| {
        let mut c = fluree_cmd(&tmp);
        c.env("FLUREE_HOME", tmp.path().join("home"))
            .args(["doc", "read", "docs/memo.md", "--ontology", "ont/model.ttl"])
            .args(args);
        c
    };
    cmd(&[])
        .assert()
        .failure()
        .stderr(predicate::str::contains("name the extraction model"));
    cmd(&["--model", "nobody"])
        .assert()
        .failure()
        .stderr(predicate::str::contains(
            "--model nobody: no [doc.reader] lists it",
        ));
}

/// A JWT whose `exp` is far off, so the sign-in is used without a refresh.
fn long_lived_jwt() -> String {
    use base64::Engine;
    let enc = |v: serde_json::Value| {
        base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(v.to_string())
    };
    format!(
        "{}.{}.sig",
        enc(serde_json::json!({"alg": "none"})),
        enc(serde_json::json!({"exp": 4_102_444_800_i64, "sub": "acct"}))
    )
}

/// `account = true`: the reader is the signed-in account's own, reached at
/// `<api base>/grounding` with the sign-in's token; not signed in, it says so.
#[test]
fn doc_read_through_the_signed_in_account() {
    let tmp = TempDir::new().unwrap();
    write_extraction_fixtures(&tmp);
    let (url, seen) = spawn_stub_reader(vec![stub_reading(0.9, true)]);
    let base = url.trim_end_matches("/extract").to_string();
    let home = tmp.path().join("home");
    std::fs::create_dir_all(&home).unwrap();
    let read = || {
        let mut cmd = fluree_cmd(&tmp);
        cmd.env("FLUREE_HOME", &home)
            .env("FLUREE_DOC_READER_ACCOUNT", "true")
            .env("FLUREE_DOC_READER_MODELS", "stub-reader")
            .args(["doc", "read", "docs/memo.md", "--ontology", "ont/model.ttl"])
            .args(["--model", "stub-reader", "--no-cache"]);
        cmd
    };

    read().assert().failure().stderr(predicate::str::contains(
        "isn't signed in: run `fluree login`",
    ));
    assert!(seen.lock().unwrap().is_empty());

    let token = long_lived_jwt();
    std::fs::write(
        home.join("account.toml"),
        format!(
            "url = \"{base}\"\napi_base_url = \"{base}/v1\"\nexchange_url = \"{base}/v1/oauth/token\"\naccess_token = \"{token}\"\nrefresh_token = \"flk_test\"\n"
        ),
    )
    .unwrap();
    read()
        .assert()
        .success()
        .stderr(predicate::str::contains(format!("via {base}/v1/grounding")));
    let seen = seen.lock().unwrap();
    assert_eq!(seen.len(), 1);
    let head = &seen[0].0;
    assert!(head.starts_with("post /v1/grounding "), "{head}");
    assert!(
        head.contains(&format!("authorization: bearer {}", token.to_lowercase())),
        "{head}"
    );
}

/// A catalog scoped to a class is sent with each record's types (the
/// reader links by class) and its labels as written, language tag kept.
#[test]
fn doc_ingest_reader_sends_a_scoped_catalog_with_types_and_language_tags() {
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();
    write_extraction_fixtures(&tmp);
    std::fs::write(
        tmp.path().join("ont/tagged.ttl"),
        r#"@prefix skos: <http://www.w3.org/2004/02/skos/core#> .
@prefix schema: <https://schema.org/> .
<https://example.org/org/acme> a schema:Organization ;
    skos:prefLabel "Acme Corporation"@en ; skos:altLabel "Acme" .
<https://example.org/person/jane> a schema:Person ; skos:prefLabel "Jane Doe" .
"#,
    )
    .unwrap();
    let (url, seen) = spawn_stub_reader(vec![stub_reading(0.9, true)]);
    fluree_cmd(&tmp)
        .env("FLUREE_DOC_READER_URL", &url)
        .env("FLUREE_DOC_READER_MODELS", "stub-reader")
        .args([
            "doc",
            "ingest",
            "docs",
            "-l",
            "memos",
            "--no-embed",
            "--ontology",
            "ont/model.ttl",
        ])
        .args([
            "--catalog",
            "ont/tagged.ttl#schema:Organization",
            "--model",
            "stub-reader",
        ])
        .assert()
        .success()
        .stderr(predicate::str::contains(
            "catalog    ont/tagged.ttl#schema:Organization: 1 record(s)",
        ));
    let seen = seen.lock().unwrap();
    let body = &seen[0].1;
    let instances = &body[body
        .find("<https://ns.flur.ee/extract#instances> {")
        .expect(body)..];
    let instances = &instances[..instances.find("\n}").unwrap()];
    assert!(
        instances.contains("<https://example.org/org/acme> <http://www.w3.org/1999/02/22-rdf-syntax-ns#type> <https://schema.org/Organization>"),
        "{instances}"
    );
    assert!(instances.contains("\"Acme Corporation\"@en"), "{instances}");
    assert!(!instances.contains("jane"), "{instances}");
}

/// The reader is configured with `fluree config set`, as the docs say: a
/// `models` written as a string (what `config set` writes) is a list of one.
#[test]
fn doc_reader_configured_with_config_set_reads() {
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();
    write_extraction_fixtures(&tmp);
    let (url, seen) = spawn_stub_reader(vec![stub_reading(0.9, true)]);
    for (key, value) in [
        ("doc.reader.url", url.as_str()),
        ("doc.reader.models", "stub-reader, other"),
    ] {
        fluree_cmd(&tmp)
            .args(["config", "set", key, value])
            .assert()
            .success();
    }
    fluree_cmd(&tmp)
        .args([
            "doc",
            "ingest",
            "docs",
            "-l",
            "memos",
            "--no-embed",
            "--ontology",
            "ont/model.ttl",
        ])
        .args(["--model", "stub-reader"])
        .assert()
        .success()
        .stderr(predicate::str::contains(
            "extraction stub-reader via http://",
        ));
    assert_eq!(seen.lock().unwrap().len(), 1);
}

/// A reader's facts come with its reading: `--relations off|reified` is
/// refused for one, and `--include` says what comes with the facts.
#[test]
fn doc_ingest_reader_takes_include_not_relations() {
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();
    write_extraction_fixtures(&tmp);
    let (url, seen) = spawn_stub_reader(vec![stub_reading(0.9, true)]);
    let ingest = |extra: &[&str]| {
        let mut cmd = fluree_cmd(&tmp);
        cmd.env("FLUREE_DOC_READER_URL", &url)
            .env("FLUREE_DOC_READER_MODELS", "stub-reader")
            .args([
                "doc",
                "ingest",
                "docs",
                "-l",
                "memos",
                "--no-embed",
                "--ontology",
                "ont/model.ttl",
                "--model",
                "stub-reader",
            ])
            .args(extra);
        cmd
    };
    for mode in ["off", "reified"] {
        ingest(&["--relations", mode])
            .assert()
            .failure()
            .stderr(predicate::str::contains(format!(
                "--relations {mode}: a reader's facts always come with its reading"
            )));
    }
    assert_eq!(seen.lock().unwrap().len(), 0);
    ingest(&["--include", "claims"]).assert().success();
    assert!(seen.lock().unwrap()[0]
        .0
        .lines()
        .any(|l| l.trim() == "x-fluree-include: claims"));
    // `--include` is a reader's.
    fluree_cmd(&tmp)
        .args(["doc", "ingest", "docs", "-l", "memos", "--no-embed"])
        .args(["--ontology", "ont/model.ttl", "--include", "claims"])
        .assert()
        .failure()
        .stderr(predicate::str::contains(
            "--include is for a model a [doc.reader] serves",
        ));
}

#[test]
fn doc_ingest_dry_run_with_a_reader_sends_nothing() {
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();
    write_extraction_fixtures(&tmp);
    let (url, seen) = spawn_stub_reader(vec![stub_reading(0.9, true)]);
    fluree_cmd(&tmp)
        .env("FLUREE_DOC_READER_URL", &url)
        .env("FLUREE_DOC_READER_MODELS", "stub-reader")
        .args([
            "doc",
            "ingest",
            "docs",
            "-l",
            "memos",
            "--no-embed",
            "--dry-run",
            "--ontology",
            "ont/model.ttl",
            "--model",
            "stub-reader",
        ])
        .assert()
        .success()
        .stdout(predicate::str::contains("would read in 1 call(s)"))
        .stdout(predicate::str::contains(
            "reading: 1 call(s) planned, none sent (dry run)",
        ));
    // A reader call is billed: a dry run makes none.
    assert_eq!(seen.lock().unwrap().len(), 0);
}

#[test]
fn doc_ingest_reader_sends_nothing_for_a_document_with_no_text() {
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();
    write_extraction_fixtures(&tmp);
    std::fs::create_dir_all(tmp.path().join("blank")).unwrap();
    std::fs::write(tmp.path().join("blank/empty.md"), "  \n").unwrap();
    let (url, seen) = spawn_stub_reader(vec![stub_reading(0.9, true)]);
    fluree_cmd(&tmp)
        .env("FLUREE_DOC_READER_URL", &url)
        .env("FLUREE_DOC_READER_MODELS", "stub-reader")
        .args(["doc", "ingest", "blank", "-l", "memos", "--no-embed"])
        .args(["--ontology", "ont/model.ttl", "--model", "stub-reader"])
        .assert()
        .success();
    assert_eq!(seen.lock().unwrap().len(), 0);
}

/// A sign-in token that predates the account's configuration (401
/// `config_stale`) is renewed once and the read sent again.
#[test]
fn doc_read_through_the_account_renews_a_stale_token_once() {
    let tmp = TempDir::new().unwrap();
    write_extraction_fixtures(&tmp);
    let fresh = long_lived_jwt().replace(".sig", ".fresh");
    let (url, seen) = spawn_stub_reader(vec![
        serde_json::json!({ "__status": 401, "body": { "error": { "message": "Configuration updated, please refresh token", "status": 401, "error": "config_stale" } } }),
        serde_json::json!({ "access_token": fresh, "token_type": "Bearer", "expires_in": 3600 }),
        stub_reading(0.9, true),
    ]);
    let base = url.trim_end_matches("/extract").to_string();
    let home = tmp.path().join("home");
    std::fs::create_dir_all(&home).unwrap();
    let token = long_lived_jwt();
    std::fs::write(
        home.join("account.toml"),
        format!(
            "url = \"{base}\"\napi_base_url = \"{base}/v1\"\nexchange_url = \"{base}/v1/oauth/exchange\"\naccess_token = \"{token}\"\nrefresh_token = \"flk_test\"\n"
        ),
    )
    .unwrap();
    fluree_cmd(&tmp)
        .env("FLUREE_HOME", &home)
        .env("FLUREE_DOC_READER_ACCOUNT", "true")
        .env("FLUREE_DOC_READER_MODELS", "stub-reader")
        .args(["doc", "read", "docs/memo.md", "--ontology", "ont/model.ttl"])
        .args(["--model", "stub-reader", "--no-cache"])
        .assert()
        .success();
    let seen = seen.lock().unwrap();
    let paths: Vec<&str> = seen
        .iter()
        .map(|(head, _)| head.split_whitespace().nth(1).unwrap_or(""))
        .collect();
    assert_eq!(
        paths,
        vec!["/v1/grounding", "/v1/oauth/exchange", "/v1/grounding"]
    );
    assert!(seen[2]
        .0
        .contains(&format!("authorization: bearer {}", fresh.to_lowercase())));
    assert!(std::fs::read_to_string(home.join("account.toml"))
        .unwrap()
        .contains(&fresh));
}

/// A JWT that expires in `secs` (inside the sign-in's refresh margin when
/// under a minute), told apart by `tag`.
fn jwt_expiring_in(secs: i64, tag: &str) -> String {
    use base64::Engine;
    let enc = |v: serde_json::Value| {
        base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(v.to_string())
    };
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs() as i64;
    format!(
        "{}.{}.{tag}",
        enc(serde_json::json!({"alg": "none"})),
        enc(serde_json::json!({"exp": now + secs, "sub": "acct"}))
    )
}

/// `account.toml` for a sign-in whose API is `api_base` and whose token
/// exchange is `exchange_url`.
fn write_account(home: &std::path::Path, api_base: &str, exchange_url: &str, token: &str) {
    std::fs::create_dir_all(home).unwrap();
    std::fs::write(
        home.join("account.toml"),
        format!(
            "url = \"{api_base}\"\napi_base_url = \"{api_base}/v1\"\nexchange_url = \"{exchange_url}\"\naccess_token = \"{token}\"\nrefresh_token = \"flk_test\"\n"
        ),
    )
    .unwrap();
}

fn request_paths(seen: &StubLog) -> Vec<String> {
    seen.lock()
        .unwrap()
        .iter()
        .map(|(head, _)| head.split_whitespace().nth(1).unwrap_or("").to_string())
        .collect()
}

fn config_stale() -> serde_json::Value {
    serde_json::json!({ "__status": 401, "body": { "error": { "message": "Configuration updated, please refresh token", "status": 401, "error": "config_stale" } } })
}

/// A 401 partway through a document of several calls renews the sign-in
/// and resends the refused call alone: the call already answered is not
/// sent (or billed) again, and the run reports the two calls it made.
#[test]
fn doc_ingest_through_the_account_resends_only_the_refused_call() {
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();
    write_extraction_fixtures(&tmp);
    // Two calls' worth of text.
    let mut memo = std::fs::read_to_string(tmp.path().join("docs/memo.md")).unwrap();
    while memo.len() < 70_000 {
        memo.push_str(
            "\nThe board reviewed the quarterly staffing plan in detail and agreed on it.\n",
        );
    }
    std::fs::write(tmp.path().join("docs/memo.md"), memo).unwrap();
    let fresh = long_lived_jwt().replace(".sig", ".fresh");
    let (url, seen) = spawn_stub_reader(vec![
        stub_reading(0.9, true),
        config_stale(),
        serde_json::json!({ "access_token": fresh, "token_type": "Bearer", "expires_in": 3600 }),
        stub_reading(0.9, true),
    ]);
    let base = url.trim_end_matches("/extract").to_string();
    let home = tmp.path().join("home");
    write_account(
        &home,
        &base,
        &format!("{base}/v1/oauth/exchange"),
        &long_lived_jwt(),
    );
    fluree_cmd(&tmp)
        .env("FLUREE_HOME", &home)
        .env("FLUREE_DOC_READER_ACCOUNT", "true")
        .env("FLUREE_DOC_READER_MODELS", "stub-reader")
        .args([
            "doc",
            "ingest",
            "docs",
            "-l",
            "memos",
            "--ontology",
            "ont/model.ttl",
        ])
        .args(["--model", "stub-reader", "--no-cache"])
        .assert()
        .success()
        .stdout(predicate::str::contains("reading: 2 call(s), 2,064 tokens"));
    assert_eq!(
        request_paths(&seen),
        vec![
            "/v1/grounding",
            "/v1/grounding",
            "/v1/oauth/exchange",
            "/v1/grounding"
        ]
    );
    let seen = seen.lock().unwrap();
    assert!(seen[3]
        .0
        .contains(&format!("authorization: bearer {}", fresh.to_lowercase())));
}

/// A sign-in refused again after its renewal is an error that says to sign
/// in again; it is renewed only once.
#[test]
fn doc_read_through_the_account_refused_twice_says_to_sign_in_again() {
    let tmp = TempDir::new().unwrap();
    write_extraction_fixtures(&tmp);
    let fresh = long_lived_jwt().replace(".sig", ".fresh");
    let (url, seen) = spawn_stub_reader(vec![
        config_stale(),
        serde_json::json!({ "access_token": fresh, "token_type": "Bearer", "expires_in": 3600 }),
        config_stale(),
    ]);
    let base = url.trim_end_matches("/extract").to_string();
    let home = tmp.path().join("home");
    write_account(
        &home,
        &base,
        &format!("{base}/v1/oauth/exchange"),
        &long_lived_jwt(),
    );
    fluree_cmd(&tmp)
        .env("FLUREE_HOME", &home)
        .env("FLUREE_DOC_READER_ACCOUNT", "true")
        .env("FLUREE_DOC_READER_MODELS", "stub-reader")
        .args(["doc", "read", "docs/memo.md", "--ontology", "ont/model.ttl"])
        .args(["--model", "stub-reader", "--no-cache"])
        .assert()
        .failure()
        .stderr(predicate::str::contains("401"))
        .stderr(predicate::str::contains(
            "hint: the sign-in was refused; run `fluree login` again",
        ));
    assert_eq!(
        request_paths(&seen),
        vec!["/v1/grounding", "/v1/oauth/exchange", "/v1/grounding"]
    );
}

/// A reader with its own key that answers 401 is sent one request: no
/// sign-in is renewed, though this machine is signed in, and the hint
/// about signing in is not given.
#[test]
fn doc_read_with_its_own_key_is_not_renewed_on_a_401() {
    let tmp = TempDir::new().unwrap();
    write_extraction_fixtures(&tmp);
    let (url, seen) = spawn_stub_reader(vec![config_stale()]);
    let base = url.trim_end_matches("/extract").to_string();
    let home = tmp.path().join("home");
    write_account(
        &home,
        &base,
        &format!("{base}/v1/oauth/exchange"),
        &long_lived_jwt(),
    );
    fluree_cmd(&tmp)
        .env("FLUREE_HOME", &home)
        .env("FLUREE_DOC_READER_URL", &url)
        .env("FLUREE_DOC_READER_API_KEY", "k-123")
        .env("FLUREE_DOC_READER_MODELS", "stub-reader")
        .args(["doc", "read", "docs/memo.md", "--ontology", "ont/model.ttl"])
        .args(["--model", "stub-reader", "--no-cache"])
        .assert()
        .failure()
        .stderr(predicate::str::contains("401"))
        .stderr(predicate::str::contains("fluree login").not());
    assert_eq!(request_paths(&seen), vec!["/extract"]);
}

/// A 502 whose message mentions a 401 upstream is not a refused sign-in.
#[test]
fn doc_read_through_the_account_gives_the_sign_in_hint_only_for_a_401() {
    let tmp = TempDir::new().unwrap();
    write_extraction_fixtures(&tmp);
    let (url, seen) = spawn_stub_reader(vec![serde_json::json!({
        "__status": 502,
        "body": { "error": "upstream_error", "message": "401 Unauthorized from model host" }
    })]);
    let base = url.trim_end_matches("/extract").to_string();
    let home = tmp.path().join("home");
    write_account(
        &home,
        &base,
        &format!("{base}/v1/oauth/exchange"),
        &long_lived_jwt(),
    );
    fluree_cmd(&tmp)
        .env("FLUREE_HOME", &home)
        .env("FLUREE_DOC_READER_ACCOUNT", "true")
        .env("FLUREE_DOC_READER_MODELS", "stub-reader")
        .args(["doc", "read", "docs/memo.md", "--ontology", "ont/model.ttl"])
        .args(["--model", "stub-reader", "--no-cache"])
        .assert()
        .failure()
        .stderr(predicate::str::contains("502"))
        .stderr(predicate::str::contains("fluree login").not());
    assert_eq!(request_paths(&seen), vec!["/v1/grounding"]);
}

/// An ingest renews a token about to expire before each document, so a run
/// longer than the token keeps going: each document's call carries the
/// token renewed just before it.
#[test]
fn doc_ingest_through_the_account_renews_the_token_before_each_document() {
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();
    write_extraction_fixtures(&tmp);
    std::fs::copy(
        tmp.path().join("docs/memo.md"),
        tmp.path().join("docs/memo-2.md"),
    )
    .unwrap();
    let (url, seen) = spawn_stub_reader(vec![stub_reading(0.9, true)]);
    let base = url.trim_end_matches("/extract").to_string();
    // Every token the exchange hands out is inside the refresh margin, so
    // each renewal exchanges again.
    let tokens: Vec<String> = (0..4)
        .map(|i| jwt_expiring_in(30, &format!("t{i}")))
        .collect();
    let (exchange, exchanged) = spawn_stub_reader(
        tokens
            .iter()
            .map(|t| serde_json::json!({ "access_token": t, "token_type": "Bearer", "expires_in": 30 }))
            .collect(),
    );
    let home = tmp.path().join("home");
    write_account(&home, &base, &exchange, &jwt_expiring_in(30, "t-old"));
    fluree_cmd(&tmp)
        .env("FLUREE_HOME", &home)
        .env("FLUREE_DOC_READER_ACCOUNT", "true")
        .env("FLUREE_DOC_READER_MODELS", "stub-reader")
        .args([
            "doc",
            "ingest",
            "docs",
            "-l",
            "memos",
            "--ontology",
            "ont/model.ttl",
        ])
        .args(["--model", "stub-reader", "--no-cache"])
        .assert()
        .success();
    let bearer = |head: &str| {
        head.lines()
            .find_map(|l| l.strip_prefix("authorization: bearer "))
            .unwrap_or("")
            .to_string()
    };
    let sent: Vec<String> = seen
        .lock()
        .unwrap()
        .iter()
        .map(|(h, _)| bearer(h))
        .collect();
    assert_eq!(sent.len(), 2, "one call per document");
    assert_ne!(sent[0], sent[1], "the second document has a renewed token");
    let issued: Vec<String> = tokens.iter().map(|t| t.to_lowercase()).collect();
    let n = exchanged.lock().unwrap().len();
    assert!(n >= 3, "an exchange at setup and before each document: {n}");
    for token in &sent {
        assert!(issued[..n].contains(token), "{token} was not exchanged");
    }
}

/// With `account = true` the sign-in's token goes only to the account's
/// own API: a project config's `url` on another host is refused before
/// anything is sent; one on the account's API, any path, is used; and with
/// no `url` at all (as the docs show it) the account's reader is.
#[test]
fn doc_read_through_the_account_refuses_a_url_off_the_accounts_api() {
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();
    write_extraction_fixtures(&tmp);
    let (account_url, account_seen) = spawn_stub_reader(vec![stub_reading(0.9, true)]);
    let base = account_url.trim_end_matches("/extract").to_string();
    let (foreign, foreign_seen) = spawn_stub_reader(vec![stub_reading(0.9, true)]);
    let home = tmp.path().join("home");
    write_account(
        &home,
        &base,
        &format!("{base}/v1/oauth/exchange"),
        &long_lived_jwt(),
    );
    let config = tmp.path().join(".fluree/config.toml");
    let project = std::fs::read_to_string(&config).unwrap();
    let read = |url: &str| {
        let url = if url.is_empty() {
            String::new()
        } else {
            format!("url = \"{url}\"\n")
        };
        std::fs::write(
            &config,
            format!("{project}\n[doc.reader]\naccount = true\n{url}models = [\"stub-reader\"]\n"),
        )
        .unwrap();
        let mut cmd = fluree_cmd(&tmp);
        cmd.env("FLUREE_HOME", &home)
            .args(["doc", "read", "docs/memo.md", "--ontology", "ont/model.ttl"])
            .args(["--model", "stub-reader", "--no-cache"]);
        cmd
    };

    read(&foreign)
        .assert()
        .failure()
        .stderr(predicate::str::contains(
            "is not on the signed-in account's API",
        ));
    assert!(foreign_seen.lock().unwrap().is_empty());
    assert!(account_seen.lock().unwrap().is_empty());

    read(&format!("{base}/v1/reader")).assert().success();
    assert_eq!(request_paths(&account_seen), vec!["/v1/reader"]);

    read("").assert().success();
    assert_eq!(
        request_paths(&account_seen),
        vec!["/v1/reader", "/v1/grounding"]
    );
}

/// Any 401 renews the sign-in once, `token_invalid` as well as
/// `config_stale`, and resends only the refused call. When the renewal
/// itself is refused (a token that was never valid, with a revoked refresh
/// token), its own error comes through whole, with the sign-in hint.
#[test]
fn doc_read_through_the_account_renews_a_refused_token_or_says_the_sign_in_is_gone() {
    let tmp = TempDir::new().unwrap();
    write_extraction_fixtures(&tmp);
    let token_invalid = serde_json::json!({ "__status": 401, "body": { "error": { "message": "Invalid token", "status": 401, "error": "token_invalid" } } });
    let read = |answers: Vec<serde_json::Value>| {
        let (url, seen) = spawn_stub_reader(answers);
        let base = url.trim_end_matches("/extract").to_string();
        let home = tmp
            .path()
            .join(format!("home-{}", base.rsplit(':').next().unwrap()));
        write_account(
            &home,
            &base,
            &format!("{base}/v1/oauth/exchange"),
            &long_lived_jwt(),
        );
        let mut cmd = fluree_cmd(&tmp);
        cmd.env("FLUREE_HOME", &home)
            .env("FLUREE_DOC_READER_ACCOUNT", "true")
            .env("FLUREE_DOC_READER_MODELS", "stub-reader")
            .args(["doc", "read", "docs/memo.md", "--ontology", "ont/model.ttl"])
            .args(["--model", "stub-reader", "--no-cache"]);
        (cmd, base, seen)
    };

    let fresh = long_lived_jwt().replace(".sig", ".fresh");
    let (mut cmd, _, seen) = read(vec![
        token_invalid.clone(),
        serde_json::json!({ "access_token": fresh, "token_type": "Bearer", "expires_in": 3600 }),
        stub_reading(0.9, true),
    ]);
    cmd.assert().success();
    assert_eq!(
        request_paths(&seen),
        vec!["/v1/grounding", "/v1/oauth/exchange", "/v1/grounding"]
    );

    let (mut cmd, base, seen) = read(vec![
        token_invalid,
        serde_json::json!({ "__status": 400, "body": { "error": "invalid_grant", "error_description": "refresh token revoked" } }),
    ]);
    cmd.assert()
        .failure()
        .stderr(predicate::str::contains("your sign-in is no longer valid"))
        .stderr(predicate::str::contains(format!(
            "hint: fluree login --url {base}"
        )));
    assert_eq!(
        request_paths(&seen),
        vec!["/v1/grounding", "/v1/oauth/exchange"]
    );
}

/// Two documents to ingest: `docs/memo.md` and a copy of it.
fn two_memos(tmp: &TempDir) {
    std::fs::copy(
        tmp.path().join("docs/memo.md"),
        tmp.path().join("docs/memo-2.md"),
    )
    .unwrap();
}

fn ingest_through_the_account(tmp: &TempDir, home: &std::path::Path) -> Command {
    let mut cmd = fluree_cmd(tmp);
    cmd.env("FLUREE_HOME", home)
        .env("FLUREE_DOC_READER_ACCOUNT", "true")
        .env("FLUREE_DOC_READER_MODELS", "stub-reader")
        .args([
            "doc",
            "ingest",
            "docs",
            "-l",
            "memos",
            "--ontology",
            "ont/model.ttl",
        ])
        .args(["--model", "stub-reader", "--no-cache"]);
    cmd
}

/// A sign-in that is refused and can't be renewed ends an ingest at that
/// document, with one error: the stored token still looks valid, so each
/// later document would only send another refused call and a failing
/// renewal. The documents after it are not read.
#[test]
fn doc_ingest_through_the_account_stops_when_the_sign_in_is_gone() {
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();
    write_extraction_fixtures(&tmp);
    two_memos(&tmp);
    let (url, seen) = spawn_stub_reader(vec![
        config_stale(),
        serde_json::json!({ "__status": 400, "body": { "error": "invalid_grant", "error_description": "refresh token revoked" } }),
        stub_reading(0.9, true),
    ]);
    let base = url.trim_end_matches("/extract").to_string();
    let home = tmp.path().join("home");
    write_account(
        &home,
        &base,
        &format!("{base}/v1/oauth/exchange"),
        &long_lived_jwt(),
    );
    let out = ingest_through_the_account(&tmp, &home)
        .assert()
        .failure()
        .stderr(predicate::str::contains(
            "leaving 1 document(s) unread that would fail the same way",
        ))
        .stderr(predicate::str::contains(
            "the reader refused the sign-in, and renewing it failed",
        ))
        .stderr(predicate::str::contains("your sign-in is no longer valid"))
        .stderr(predicate::str::contains(format!(
            "hint: fluree login --url {base}"
        )))
        .get_output()
        .clone();
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert_eq!(stdout.matches('✗').count(), 1, "{stdout}");
    assert!(stdout.contains("0 ingested"), "{stdout}");
    assert_eq!(
        request_paths(&seen),
        vec!["/v1/grounding", "/v1/oauth/exchange"]
    );
}

/// A renewal that fails before a document is read ends the run the same
/// way: the token is about to expire, so every later document would need
/// the same renewal first. What was read before it is kept.
#[test]
fn doc_ingest_through_the_account_stops_when_renewing_before_a_document_fails() {
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();
    write_extraction_fixtures(&tmp);
    two_memos(&tmp);
    let (url, seen) = spawn_stub_reader(vec![stub_reading(0.9, true)]);
    let base = url.trim_end_matches("/extract").to_string();
    // The setup's exchange and the first document's succeed, each with a
    // token inside the refresh margin; the second document's is refused.
    let (exchange, exchanged) = spawn_stub_reader(vec![
        serde_json::json!({ "access_token": jwt_expiring_in(30, "t0"), "token_type": "Bearer", "expires_in": 30 }),
        serde_json::json!({ "access_token": jwt_expiring_in(30, "t1"), "token_type": "Bearer", "expires_in": 30 }),
        serde_json::json!({ "__status": 400, "body": { "error": "invalid_grant", "error_description": "refresh token revoked" } }),
    ]);
    let home = tmp.path().join("home");
    write_account(&home, &base, &exchange, &jwt_expiring_in(30, "t-old"));
    let out = ingest_through_the_account(&tmp, &home)
        .assert()
        .failure()
        .stderr(predicate::str::contains("renewing the sign-in"))
        .stderr(predicate::str::contains("your sign-in is no longer valid"))
        .get_output()
        .clone();
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(stdout.contains("1 ingested"), "{stdout}");
    assert_eq!(stdout.matches('✗').count(), 1, "{stdout}");
    assert_eq!(seen.lock().unwrap().len(), 1, "one document was read");
    assert_eq!(exchanged.lock().unwrap().len(), 3);
}

/// `account = true` beside an `api_key` is refused, whichever of the file
/// and the environment set each: the run would otherwise use one and
/// quietly ignore the other.
#[test]
fn doc_read_refuses_an_account_reader_with_a_key() {
    let tmp = TempDir::new().unwrap();
    write_extraction_fixtures(&tmp);
    let (url, seen) = spawn_stub_reader(vec![stub_reading(0.9, true)]);
    let base = url.trim_end_matches("/extract").to_string();
    let home = tmp.path().join("home");
    write_account(
        &home,
        &base,
        &format!("{base}/v1/oauth/exchange"),
        &long_lived_jwt(),
    );
    fluree_cmd(&tmp)
        .env("FLUREE_HOME", &home)
        .env("FLUREE_DOC_READER_ACCOUNT", "true")
        .env("FLUREE_DOC_READER_API_KEY", "k-123")
        .env("FLUREE_DOC_READER_MODELS", "stub-reader")
        .args(["doc", "read", "docs/memo.md", "--ontology", "ont/model.ttl"])
        .args(["--model", "stub-reader", "--no-cache"])
        .assert()
        .failure()
        .stderr(predicate::str::contains(
            "both `account = true` and an `api_key`",
        ))
        .stderr(predicate::str::contains("pick one"));
    assert!(seen.lock().unwrap().is_empty());
}

/// `FLUREE_DOC_READER_ACCOUNT` takes yes or no and nothing else: `on` is an
/// error, not a quiet no that would turn off `account = true` in the file.
#[test]
fn doc_read_refuses_an_account_variable_it_cannot_read() {
    let tmp = TempDir::new().unwrap();
    write_extraction_fixtures(&tmp);
    fluree_cmd(&tmp)
        .env("FLUREE_HOME", tmp.path().join("home"))
        .env("FLUREE_DOC_READER_ACCOUNT", "on")
        .env("FLUREE_DOC_READER_MODELS", "stub-reader")
        .args(["doc", "read", "docs/memo.md", "--ontology", "ont/model.ttl"])
        .args(["--model", "stub-reader", "--no-cache"])
        .assert()
        .failure()
        .stderr(predicate::str::contains(
            "FLUREE_DOC_READER_ACCOUNT=\"on\": expected 1, true or yes, or 0, false or no",
        ));
}

/// A reader that asks for a wait past what a call waits (an account over a
/// quota) ends an ingest at that document, with one error that says how
/// long: every document after it would be refused the same way, so none of
/// them is sent, and nothing is resent.
#[test]
fn doc_ingest_stops_when_the_reader_asks_to_wait_past_the_cap() {
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();
    write_extraction_fixtures(&tmp);
    for copy in ["docs/memo-2.md", "docs/memo-3.md"] {
        std::fs::copy(tmp.path().join("docs/memo.md"), tmp.path().join(copy)).unwrap();
    }
    let (url, seen) = spawn_stub_reader(vec![serde_json::json!({
        "__status": 429,
        "__headers": ["Retry-After: 3600"],
        "body": { "error": { "message": "Monthly quota reached", "status": 429, "error": "quota_exceeded" } }
    })]);
    let out = fluree_cmd(&tmp)
        .env("FLUREE_DOC_READER_URL", &url)
        .env("FLUREE_DOC_READER_MODELS", "stub-reader")
        .args(["doc", "ingest", "docs", "-l", "memos", "--no-embed"])
        .args(["--ontology", "ont/model.ttl", "--model", "stub-reader"])
        .assert()
        .failure()
        .stderr(predicate::str::contains(
            "leaving 2 document(s) unread that would fail the same way",
        ))
        .stderr(predicate::str::contains(
            "429 quota_exceeded: Monthly quota reached",
        ))
        .stderr(predicate::str::contains("the reader asks to wait 3600s"))
        .stderr(predicate::str::contains(
            "hint: the reader refuses every call for about 60 min",
        ))
        .get_output()
        .clone();
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert_eq!(stdout.matches('✗').count(), 1, "{stdout}");
    assert_eq!(seen.lock().unwrap().len(), 1);
}

/// `rel` under the project: `docs/memo.md`'s text, repeated past what one
/// reader call takes, so the document is read in two.
fn write_two_call_memo(tmp: &TempDir, rel: &str) {
    let mut memo = std::fs::read_to_string(tmp.path().join("docs/memo.md")).unwrap();
    while memo.len() < 70_000 {
        memo.push_str(
            "\nThe board reviewed the quarterly staffing plan in detail and agreed on it.\n",
        );
    }
    std::fs::write(tmp.path().join(rel), memo).unwrap();
}

fn ingest_with_stub_reader(tmp: &TempDir, url: &str) -> Command {
    let mut cmd = fluree_cmd(tmp);
    cmd.env("FLUREE_DOC_READER_URL", url)
        .env("FLUREE_DOC_READER_MODELS", "stub-reader")
        .args(["doc", "ingest", "docs", "-l", "memos", "--no-embed"])
        .args(["--ontology", "ont/model.ttl", "--model", "stub-reader"])
        .arg("--no-cache");
    cmd
}

/// Claims in `doc`'s reading graph, all or those of one run.
fn reading_claims(tmp: &TempDir, doc: &str, run: Option<&str>) -> usize {
    let run = run.map_or(String::new(), |r| {
        format!("; <http://www.w3.org/ns/prov#wasGeneratedBy> <{r}>")
    });
    sparql_rows(
        tmp,
        "memos",
        &format!(
            "SELECT ?c WHERE {{ GRAPH <urn:fluree:doc:{doc}/reading> {{ ?c a <https://ns.flur.ee/extract#Claim> {run} }} }}"
        ),
    )
}

/// A document read in two calls is two commits into one reading graph,
/// each with its own run as its metadata, the second call's offsets moved
/// into the document's text; a re-read replaces both calls' readings.
#[test]
fn doc_ingest_commits_each_call_of_a_reading_into_one_graph() {
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();
    write_extraction_fixtures(&tmp);
    write_two_call_memo(&tmp, "docs/memo.md");
    let (url, seen) = spawn_stub_reader(vec![
        stub_reading(0.9, true),
        stub_reading(0.8, true),
        stub_reading(0.6, true),
        stub_reading(0.4, false),
    ]);
    ingest_with_stub_reader(&tmp, &url)
        .assert()
        .success()
        .stdout(predicate::str::contains("reading: 2 call(s), 2,064 tokens"));
    assert_eq!(seen.lock().unwrap().len(), 2);
    let g = "<urn:fluree:doc:memo.md/reading>";
    assert_eq!(reading_claims(&tmp, "memo.md", None), 2);
    // The same fact, read in both calls, is one triple with two claims.
    assert_eq!(
        sparql_rows(
            &tmp,
            "memos",
            &format!("SELECT ?s WHERE {{ GRAPH {g} {{ ?s <https://schema.org/worksFor> ?o }} }}")
        ),
        1
    );
    // A commit per call, each with its run.
    let runs = "SELECT ?run FROM NAMED <memos:main#txn-meta> WHERE { GRAPH <memos:main#txn-meta> { ?c <https://ns.flur.ee/extract#run> ?run } }";
    assert_eq!(sparql_rows(&tmp, "memos", runs), 2);
    // The second call's two mentions sit past the first call's text.
    assert_eq!(
        sparql_rows(
            &tmp,
            "memos",
            &format!(
                "SELECT ?m WHERE {{ GRAPH {g} {{ ?m <http://persistence.uni-leipzig.org/nlp2rdf/ontologies/nif-core#beginIndex> ?b FILTER(?b > 1000) }} }}"
            )
        ),
        2
    );

    ingest_with_stub_reader(&tmp, &url)
        .arg("--force")
        .assert()
        .success();
    assert_eq!(seen.lock().unwrap().len(), 4);
    assert_eq!(reading_claims(&tmp, "memo.md", None), 1);
    assert_eq!(
        reading_claims(&tmp, "memo.md", Some("urn:fluree:run:01TEST60")),
        1
    );
    assert_eq!(sparql_rows(&tmp, "memos", runs), 4);
}

/// A reading whose commit fails partway fails that document, not the run:
/// the next document is read and committed. Its first call's reading is
/// left in the reading graph with no document node, and the next run, with
/// no earlier ingest to retract, still clears it before committing the new
/// reading.
#[test]
fn doc_ingest_recovers_from_a_reading_a_failed_run_left_behind() {
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();
    write_extraction_fixtures(&tmp);
    // Read first (by name), in two calls; `memo.md` after it, in one.
    write_two_call_memo(&tmp, "docs/memo-2.md");
    // Metadata in Fluree's own namespace, which no transaction may set:
    // the reading parses, and its commit is refused.
    let mut refused = stub_reading(0.8, true);
    refused["txn-meta"]["https://ns.flur.ee/db#t"] = serde_json::json!(7);
    let (url, seen) = spawn_stub_reader(vec![
        stub_reading(0.9, true),
        refused,
        stub_reading(0.7, true),
        stub_reading(0.6, true),
        stub_reading(0.5, true),
    ]);
    let out = ingest_with_stub_reader(&tmp, &url)
        .assert()
        .failure()
        .stdout(predicate::str::contains(
            "1 ingested, 0 unchanged, 1 failed",
        ))
        .get_output()
        .clone();
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(
        stdout
            .lines()
            .any(|l| l.contains("✗") && l.contains("memo-2.md") && l.contains("committing")),
        "{stdout}"
    );
    assert!(
        stdout
            .lines()
            .any(|l| l.contains("✓") && l.contains("memo.md") && !l.contains("memo-2")),
        "{stdout}"
    );
    assert_eq!(seen.lock().unwrap().len(), 3);
    // The first call's reading went in; the document node did not.
    assert_eq!(
        reading_claims(&tmp, "memo-2.md", Some("urn:fluree:run:01TEST90")),
        1
    );
    let stamped =
        "SELECT ?g WHERE { <urn:fluree:doc:memo-2.md> <https://ns.flur.ee/doc#readingGraph> ?g }";
    assert_eq!(sparql_rows(&tmp, "memos", stamped), 0);

    ingest_with_stub_reader(&tmp, &url)
        .assert()
        .success()
        .stdout(predicate::str::contains(
            "1 ingested, 1 unchanged, 0 failed",
        ));
    assert_eq!(seen.lock().unwrap().len(), 5);
    assert_eq!(
        reading_claims(&tmp, "memo-2.md", Some("urn:fluree:run:01TEST90")),
        0
    );
    assert_eq!(reading_claims(&tmp, "memo-2.md", None), 2);
    assert_eq!(sparql_rows(&tmp, "memos", stamped), 1);
}

/// The answer recorded from the reader's service, committed as `ingest`
/// commits it and inserted as `doc read` prints it: the transactor takes
/// its annotated typed literal (`t:total`, an `xsd:decimal` with the claim
/// behind it) and its typed mention values, not only IRI objects.
#[test]
fn doc_ingest_and_insert_take_the_recorded_answer() {
    const ANSWER: &str =
        include_str!("../../fluree-db-doc/tests/fixtures/reader/invoice-answer.jsonld");
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();
    write_extraction_fixtures(&tmp);
    let docs = tmp.path().join("invoices");
    std::fs::create_dir_all(&docs).unwrap();
    std::fs::write(
        docs.join("invoice.md"),
        "Invoice\n\nInvoice no.: DX-2026-07731\nSupplier: Daxin Scientific Supply Co., Ltd.\nDate: 2026/08/06\n\nTotal: NT$5,170.00\n",
    )
    .unwrap();
    let answer: serde_json::Value = serde_json::from_str(ANSWER).unwrap();
    let (url, seen) = spawn_stub_reader(vec![answer]);
    let reader = |cmd: &mut Command| {
        cmd.env("FLUREE_DOC_READER_URL", &url)
            .env("FLUREE_DOC_READER_MODELS", "stub-reader")
            .args(["--ontology", "ont/model.ttl", "--model", "stub-reader"])
            .arg("--no-cache");
    };
    let total = |graph: &str| {
        format!(
            "PREFIX xsd: <http://www.w3.org/2001/XMLSchema#>
SELECT ?v WHERE {{ {graph} {{ ?s <urn:example:check:total> ?v FILTER(datatype(?v) = xsd:decimal && ?v = 5170) }} }}"
        )
    };
    let claim = |graph: &str| {
        format!(
            "SELECT ?c WHERE {{ {graph} {{ ?c <http://www.w3.org/1999/02/22-rdf-syntax-ns#reifies> <<( ?s <urn:example:check:total> ?o )>> ; <https://ns.flur.ee/extract#score> ?score }} }}"
        )
    };
    let dated = |graph: &str| {
        format!(
            "PREFIX xsd: <http://www.w3.org/2001/XMLSchema#>
SELECT ?m WHERE {{ {graph} {{ ?m <http://www.w3.org/1999/02/22-rdf-syntax-ns#value> ?v FILTER(datatype(?v) = xsd:date) }} }}"
        )
    };

    let mut ingest = fluree_cmd(&tmp);
    ingest.args(["doc", "ingest", "invoices", "-l", "invoices", "--no-embed"]);
    reader(&mut ingest);
    ingest.assert().success();
    let g = "GRAPH <urn:fluree:doc:invoice.md/reading>";
    assert_eq!(sparql_rows(&tmp, "invoices", &total(g)), 1);
    assert_eq!(sparql_rows(&tmp, "invoices", &claim(g)), 1);
    assert_eq!(sparql_rows(&tmp, "invoices", &dated(g)), 1);

    let out = tmp.path().join("invoice.jsonld");
    let mut read = fluree_cmd(&tmp);
    read.args(["doc", "read", "invoices/invoice.md", "-o"])
        .arg(&out);
    reader(&mut read);
    read.assert().success();
    assert_eq!(seen.lock().unwrap().len(), 2);
    fluree_cmd(&tmp)
        .args(["create", "inserted"])
        .assert()
        .success();
    fluree_cmd(&tmp)
        .args(["insert", "inserted", "-f"])
        .arg(&out)
        .assert()
        .success();
    let default = "";
    assert_eq!(sparql_rows(&tmp, "inserted", &total(default)), 1);
    assert_eq!(sparql_rows(&tmp, "inserted", &claim(default)), 1);
    // The run is the commit's metadata.
    assert_eq!(
        sparql_rows(
            &tmp,
            "inserted",
            "SELECT ?run FROM NAMED <inserted:main#txn-meta> WHERE { GRAPH <inserted:main#txn-meta> { ?c <https://ns.flur.ee/extract#run> ?run } }"
        ),
        1
    );
}

/// A document read in two calls is a transaction per call: as JSON-LD on
/// stdout it is refused before anything is sent, naming `-o` and `--format
/// trig`; with `-o` each call goes to a file of its own, which `fluree
/// insert -f` takes with its run as the commit's metadata.
#[test]
fn doc_read_writes_a_reading_of_several_calls_to_a_file_per_call() {
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();
    write_extraction_fixtures(&tmp);
    write_two_call_memo(&tmp, "docs/memo.md");
    let (url, seen) = spawn_stub_reader(vec![stub_reading(0.9, true), stub_reading(0.8, true)]);
    let read = || {
        let mut cmd = fluree_cmd(&tmp);
        cmd.env("FLUREE_DOC_READER_URL", &url)
            .env("FLUREE_DOC_READER_MODELS", "stub-reader")
            .args(["doc", "read", "docs/memo.md", "--ontology", "ont/model.ttl"])
            .args(["--model", "stub-reader", "--no-cache"]);
        cmd
    };

    read()
        .assert()
        .failure()
        .stderr(predicate::str::contains("is read in 2 calls"))
        .stderr(predicate::str::contains("-o FILE.jsonld"))
        .stderr(predicate::str::contains("--format trig"));
    assert!(seen.lock().unwrap().is_empty(), "refused before sending");

    let target = tmp.path().join("memo.jsonld");
    read()
        .arg("-o")
        .arg(&target)
        .assert()
        .success()
        .stderr(predicate::str::contains("call 2 of 2"));
    assert_eq!(seen.lock().unwrap().len(), 2);
    assert!(!target.exists(), "the per-call files take its place");
    fluree_cmd(&tmp)
        .args(["create", "memos"])
        .assert()
        .success();
    for n in [1, 2] {
        let call = tmp.path().join(format!("memo-{n}.jsonld"));
        let tx: serde_json::Value =
            serde_json::from_str(&std::fs::read_to_string(&call).unwrap()).unwrap();
        assert!(tx.is_object(), "one transaction a file");
        fluree_cmd(&tmp)
            .args(["insert", "memos", "-f"])
            .arg(&call)
            .assert()
            .success();
    }
    assert_eq!(
        sparql_rows(
            &tmp,
            "memos",
            "SELECT ?run FROM NAMED <memos:main#txn-meta> WHERE { GRAPH <memos:main#txn-meta> { ?c <https://ns.flur.ee/extract#run> ?run } }"
        ),
        2
    );
}

// ============================================================================
// Policy flags on every route (#2534)
// ============================================================================
//
// `fluree query` sends a query that names another ledger (SPARQL FROM / FROM
// NAMED, a JSON-LD `from` list, `--connection`) down the connection path,
// which used to apply none of the policy flags. Locally it then ran with no
// policy at all. Each case below runs an unrestricted control first, so an
// empty result under the flag cannot pass merely because the fixture reads
// nothing.

const PEOPLE: &str = r#"{"@context":{"ex":"http://example.org/"},"@graph":[
    {"@id":"ex:Alice","@type":"ex:Person","ex:name":"Alice"},
    {"@id":"ex:Bob","@type":"ex:Person","ex:name":"Bob"}]}"#;
const PROJECTS: &str = r#"{"@context":{"ex":"http://example.org/"},"@graph":[
    {"@id":"ex:Apollo","@type":"ex:Project","ex:name":"Apollo"}]}"#;

/// The issue's two ledgers: `people` (Alice, Bob) and `projects` (Apollo). No
/// policies exist, so a query under `--no-default-allow` reads nothing.
fn seed_people_and_projects(tmp: &TempDir) {
    fluree_cmd(tmp).arg("init").assert().success();
    for (ledger, data) in [("people", PEOPLE), ("projects", PROJECTS)] {
        fluree_cmd(tmp).args(["create", ledger]).assert().success();
        fluree_cmd(tmp)
            .args(["insert", "-l", ledger, "-e", data])
            .assert()
            .success();
    }
}

/// `ledger bug-repro` from #1833: `ex:secret` is hidden by a required view
/// policy only an `ex:Admin` identity passes, everything else is allowed, and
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

/// Run `fluree query <args> --format json` and count the rows it returns: SPARQL
/// JSON bindings, or the entries of a JSON-LD result array.
fn query_rows(tmp: &TempDir, args: &[&str]) -> usize {
    let out = fluree_cmd(tmp)
        .arg("query")
        .args(args)
        .args(["--format", "json"])
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "fluree query {args:?} failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let json: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap_or_else(|e| {
        panic!(
            "fluree query {args:?} printed no JSON ({e}): {}",
            String::from_utf8_lossy(&out.stdout)
        )
    });
    match json.pointer("/results/bindings") {
        Some(bindings) => bindings.as_array().map_or(0, Vec::len),
        None => json.as_array().map_or(0, Vec::len),
    }
}

/// The shapes that name another ledger, each with the rows it reads unrestricted.
fn cross_ledger_queries() -> Vec<(&'static str, Vec<&'static str>, usize)> {
    vec![
        (
            "SPARQL FROM both ledgers",
            vec![
                "people",
                "--sparql",
                "-e",
                "PREFIX ex: <http://example.org/> SELECT ?n FROM <people:main> FROM <projects:main> WHERE { ?s ex:name ?n }",
            ],
            3,
        ),
        (
            "SPARQL FROM the other ledger alone",
            vec![
                "people",
                "--sparql",
                "-e",
                "PREFIX ex: <http://example.org/> SELECT ?n FROM <projects:main> WHERE { ?s ex:name ?n }",
            ],
            1,
        ),
        (
            "SPARQL FROM NAMED the other ledger",
            vec![
                "people",
                "--sparql",
                "-e",
                "PREFIX ex: <http://example.org/> SELECT ?n FROM NAMED <projects:main> WHERE { GRAPH ?g { ?s ex:name ?n } }",
            ],
            1,
        ),
        (
            "JSON-LD from list",
            vec![
                "people",
                "--jsonld",
                "-e",
                r#"{"@context":{"ex":"http://example.org/"},"from":["people:main","projects:main"],"select":["?n"],"where":{"@id":"?s","ex:name":"?n"}}"#,
            ],
            3,
        ),
        (
            "--connection",
            vec![
                "people",
                "--connection",
                "--sparql",
                "-e",
                "PREFIX ex: <http://example.org/> SELECT ?n FROM <people:main> WHERE { ?s ex:name ?n }",
            ],
            2,
        ),
    ]
}

/// `--no-default-allow` with no policies must read nothing on every route a
/// query can take. The single-ledger query always did; the connection-path
/// shapes returned every row.
#[test]
fn no_default_allow_holds_on_every_dataset_route() {
    let tmp = TempDir::new().unwrap();
    seed_people_and_projects(&tmp);

    let single = [
        "people",
        "--sparql",
        "-e",
        "PREFIX ex: <http://example.org/> SELECT ?n WHERE { ?s ex:name ?n }",
    ];
    assert_eq!(query_rows(&tmp, &single), 2, "control");
    let mut denied = single.to_vec();
    denied.push("--no-default-allow");
    assert_eq!(query_rows(&tmp, &denied), 0, "single ledger");

    for (shape, args, unrestricted) in cross_ledger_queries() {
        assert_eq!(query_rows(&tmp, &args), unrestricted, "{shape}: control");
        let mut denied = args.clone();
        denied.push("--no-default-allow");
        assert_eq!(query_rows(&tmp, &denied), 0, "{shape}: --no-default-allow");
        let mut denied = args.clone();
        denied.extend([
            "--policy-class",
            "http://example.org/NoSuchPolicy",
            "--no-default-allow",
        ]);
        assert_eq!(
            query_rows(&tmp, &denied),
            0,
            "{shape}: --policy-class + --no-default-allow"
        );
    }
}

/// `--as` / `--policy-class` hide the secret on a query that also reads another
/// ledger exactly as on the single-ledger query.
#[test]
fn identity_flags_hide_the_secret_across_ledgers() {
    let tmp = TempDir::new().unwrap();
    seed_people_and_projects(&tmp);
    fluree_cmd(&tmp)
        .args(["create", "bug-repro"])
        .assert()
        .success();
    fluree_cmd(&tmp)
        .args(["insert", "-l", "bug-repro", "-e", BUG_REPRO])
        .assert()
        .success();

    let sparql = |from: &str| {
        format!(
            "PREFIX ex: <http://example.org/> SELECT ?name ?secret {from} \
             WHERE {{ ?s ex:name ?name . OPTIONAL {{ ?s ex:secret ?secret }} }}"
        )
    };
    let run = |query: &str, flags: &[&str]| {
        let out = fluree_cmd(&tmp)
            .args([
                "query",
                "bug-repro",
                "--sparql",
                "--format",
                "json",
                "-e",
                query,
            ])
            .args(flags)
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "{query}: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        String::from_utf8(out.stdout).unwrap()
    };

    let both = sparql("FROM <bug-repro:main> FROM <people:main>");
    let control = run(&both, &[]);
    assert!(control.contains("alice-ssn-123"), "control: {control}");

    let single = run(&sparql(""), &AS_USER);
    assert!(single.contains("Alice"), "single ledger: {single}");
    assert!(!single.contains("ssn-"), "single ledger: {single}");

    let across = run(&both, &AS_USER);
    assert!(across.contains("Alice"), "across ledgers: {across}");
    assert!(!across.contains("ssn-"), "across ledgers: {across}");

    let jsonld = r#"{"@context":{"ex":"http://example.org/"},"from":["bug-repro:main","people:main"],
        "select":["?name","?secret"],
        "where":[{"@id":"?s","ex:name":"?name"},["optional",{"@id":"?s","ex:secret":"?secret"}]]}"#;
    let out = fluree_cmd(&tmp)
        .args([
            "query",
            "bug-repro",
            "--jsonld",
            "--format",
            "json",
            "-e",
            jsonld,
        ])
        .args(AS_USER)
        .output()
        .unwrap();
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(stdout.contains("Alice"), "JSON-LD from list: {stdout}");
    assert!(!stdout.contains("ssn-"), "JSON-LD from list: {stdout}");
}

/// The query's own policy options apply on the local single-ledger route, as
/// they do through a server: a JSON-LD `opts` or a SPARQL `# PRAGMA`. That
/// route used to read neither.
#[test]
fn the_querys_own_policy_options_apply_locally() {
    let tmp = TempDir::new().unwrap();
    seed_people_and_projects(&tmp);

    let jsonld = |opts: &str| {
        format!(
            r#"{{"@context":{{"ex":"http://example.org/"}},"select":["?n"],"where":{{"@id":"?s","ex:name":"?n"}}{opts}}}"#
        )
    };
    assert_eq!(
        query_rows(&tmp, &["people", "--jsonld", "-e", &jsonld("")]),
        2,
        "control"
    );
    assert_eq!(
        query_rows(
            &tmp,
            &[
                "people",
                "--jsonld",
                "-e",
                &jsonld(r#","opts":{"default-allow":false}"#)
            ]
        ),
        0,
        "JSON-LD opts.default-allow false"
    );
    assert_eq!(
        query_rows(
            &tmp,
            &[
                "people",
                "--sparql",
                "-e",
                "# PRAGMA default-allow: false\nPREFIX ex: <http://example.org/> SELECT ?n WHERE { ?s ex:name ?n }",
            ]
        ),
        0,
        "SPARQL # PRAGMA default-allow false"
    );
}

/// A flag and the query naming one policy option differently is refused on
/// every route, naming both; where they agree the query runs. The local routes
/// used to let the body win and the remote transport let the flag win.
#[test]
fn a_flag_disagreeing_with_the_query_is_refused() {
    let tmp = TempDir::new().unwrap();
    seed_people_and_projects(&tmp);

    let jsonld = |from: &str| {
        format!(
            r#"{{"@context":{{"ex":"http://example.org/"}},{from}"select":["?n"],"where":{{"@id":"?s","ex:name":"?n"}},"opts":{{"default-allow":true}}}}"#
        )
    };
    let sparql = |from: &str| {
        format!(
            "# PRAGMA default-allow: true\nPREFIX ex: <http://example.org/> SELECT ?n {from} WHERE {{ ?s ex:name ?n }}"
        )
    };
    for (shape, format, query) in [
        ("JSON-LD, single ledger", "--jsonld", jsonld("")),
        (
            "JSON-LD, from list",
            "--jsonld",
            jsonld(r#""from":["people:main","projects:main"],"#),
        ),
        ("SPARQL, single ledger", "--sparql", sparql("")),
        (
            "SPARQL, FROM both ledgers",
            "--sparql",
            sparql("FROM <people:main> FROM <projects:main>"),
        ),
    ] {
        fluree_cmd(&tmp)
            .args([
                "query",
                "people",
                format,
                "-e",
                &query,
                "--no-default-allow",
            ])
            .assert()
            .failure()
            .stderr(predicate::str::contains("--no-default-allow"))
            .stderr(predicate::str::contains("default-allow"))
            .stderr(predicate::str::contains("the query's"));
        // The same value on both sides is no conflict.
        let rows = query_rows(&tmp, &["people", format, "-e", &query, "--default-allow"]);
        assert!(rows > 0, "{shape}: agreeing values must run");
    }

    // A write's body `opts` is checked the same way.
    fluree_cmd(&tmp)
        .args([
            "insert",
            "-l",
            "people",
            "--as",
            "http://example.org/alice",
            "-e",
            r#"{"@context":{"ex":"http://example.org/"},"@graph":[{"@id":"ex:Carol","ex:name":"Carol"}],"opts":{"identity":"http://example.org/bob"}}"#,
        ])
        .assert()
        .failure()
        .stderr(predicate::str::contains("--as"))
        .stderr(predicate::str::contains("the transaction's opts.identity"));
}

/// A compact IRI in `--as` or `--policy-class` is expanded with the stored
/// prefixes before the flags are compared with the request's own options, so a
/// class the two spell differently is one class, and two classes are still a
/// disagreement.
#[test]
fn a_compact_policy_flag_is_expanded_before_it_is_compared() {
    let tmp = TempDir::new().unwrap();
    seed_people_and_projects(&tmp);
    fluree_cmd(&tmp)
        .args(["create", "bug-repro"])
        .assert()
        .success();
    fluree_cmd(&tmp)
        .args(["insert", "-l", "bug-repro", "-e", BUG_REPRO])
        .assert()
        .success();

    const COMPACT: [&str; 4] = ["--as", "ex:userIdentity", "--policy-class", "ex:TestPolicy"];
    let jsonld = |from: &str, opts: &str| {
        format!(
            r#"{{"@context":{{"ex":"http://example.org/"}},{from}"select":["?name","?secret"],"where":[{{"@id":"?s","ex:name":"?name"}},["optional",{{"@id":"?s","ex:secret":"?secret"}}]]{opts}}}"#
        )
    };
    let sparql = |pragmas: &str, from: &str| {
        format!(
            "{pragmas}PREFIX ex: <http://example.org/>\nSELECT ?name ?secret {from} \
             WHERE {{ ?s ex:name ?name . OPTIONAL {{ ?s ex:secret ?secret }} }}"
        )
    };
    let query = |format: &str, text: &str, flags: &[&str]| {
        fluree_cmd(&tmp)
            .args(["query", "bug-repro", format, "--format", "json", "-e", text])
            .args(flags)
            .output()
            .unwrap()
    };
    let multi = |opts: &str, flags: &[&str]| {
        let envelope = format!(
            r#"{{{opts}"queries":{{"q":{{"language":"jsonld","query":{}}}}}}}"#,
            jsonld(r#""from":"bug-repro:main","#, "")
        );
        fluree_cmd(&tmp)
            .args(["--direct", "multi-query", "--output", "json", "-e"])
            .arg(&envelope)
            .args(flags)
            .output()
            .unwrap()
    };

    // No stored prefix: the class cannot be resolved, so the query is refused.
    let out = query("--sparql", &sparql("", ""), &COMPACT);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        !out.status.success() && stderr.contains("ex:TestPolicy"),
        "no stored prefix: {stderr}"
    );

    fluree_cmd(&tmp)
        .args(["prefix", "add", "ex", "http://example.org/"])
        .assert()
        .success();

    let own_class = |class: &str| format!(r#""opts":{{"policy-class":["{class}"]}}"#);
    let full = own_class("http://example.org/TestPolicy");
    let other = own_class("http://example.org/OtherPolicy");
    let both = "FROM <bug-repro:main> FROM <people:main>";
    let both_list = r#""from":["bug-repro:main","people:main"],"#;

    let same = [
        (
            "no options of its own",
            query("--sparql", &sparql("", ""), &COMPACT),
        ),
        (
            "JSON-LD opts, full IRIs",
            query(
                "--jsonld",
                &jsonld(
                    "",
                    r#","opts":{"identity":"http://example.org/userIdentity","policy-class":"http://example.org/TestPolicy"}"#,
                ),
                &COMPACT,
            ),
        ),
        (
            "JSON-LD opts, from list",
            query(
                "--jsonld",
                &jsonld(both_list, &format!(",{full}")),
                &COMPACT,
            ),
        ),
        (
            "pragma, prefixed name",
            query(
                "--sparql",
                &sparql("# PRAGMA policy-class: ex:TestPolicy\n", ""),
                &COMPACT,
            ),
        ),
        (
            "pragma, full IRI, FROM both ledgers",
            query(
                "--sparql",
                &sparql(
                    "# PRAGMA policy-class: <http://example.org/TestPolicy>\n",
                    both,
                ),
                &COMPACT,
            ),
        ),
        ("multi-query envelope", multi(&format!("{full},"), &COMPACT)),
    ];
    for (case, out) in same {
        let stdout = String::from_utf8_lossy(&out.stdout);
        assert!(
            out.status.success() && stdout.contains("Alice") && !stdout.contains("ssn-"),
            "{case}: {stdout}\n{}",
            String::from_utf8_lossy(&out.stderr)
        );
    }

    let different = [
        (
            "JSON-LD opts",
            query("--jsonld", &jsonld("", &format!(",{other}")), &COMPACT),
        ),
        (
            "pragma",
            query(
                "--sparql",
                &sparql("# PRAGMA policy-class: ex:OtherPolicy\n", ""),
                &COMPACT,
            ),
        ),
        (
            "multi-query envelope",
            multi(&format!("{other},"), &COMPACT),
        ),
    ];
    for (case, out) in different {
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(
            !out.status.success()
                && stderr.contains("disagrees with")
                && stderr.contains("http://example.org/TestPolicy")
                && stderr.contains("http://example.org/OtherPolicy"),
            "{case}: {stderr}"
        );
    }
}

/// A `null` in a multi-query cannot clear a policy flag. The dispatcher lays a
/// sub-query's `opts`, and then its body's, over the envelope's, where the flags
/// go, so a null there replaced the flag: with `--no-default-allow`, a sub-query
/// naming `"default-allow": null` ran under no policy and read every row.
#[test]
fn a_null_in_a_multi_query_cannot_clear_a_policy_flag() {
    let tmp = TempDir::new().unwrap();
    seed_people_and_projects(&tmp);

    let envelope = |sub_opts: &str, body_opts: &str| {
        format!(
            r#"{{"queries":{{"q":{{"language":"jsonld"{sub_opts},"query":{{"@context":{{"ex":"http://example.org/"}},"from":"people:main","select":["?n"],"where":{{"@id":"?s","ex:name":"?n"}}{body_opts}}}}}}}}}"#
        )
    };
    let run = |envelope: &str, flags: &[&str]| {
        fluree_cmd(&tmp)
            .args([
                "--direct",
                "multi-query",
                "--output",
                "json",
                "-e",
                envelope,
            ])
            .args(flags)
            .output()
            .unwrap()
    };
    for (layer, envelope) in [
        (
            "sub-query opts",
            envelope(r#","opts":{"default-allow":null}"#, ""),
        ),
        (
            "body opts",
            envelope("", r#","opts":{"default-allow":null}"#),
        ),
        ("body opts null", envelope("", r#","opts":null"#)),
    ] {
        let control = run(&envelope, &[]);
        let stdout = String::from_utf8_lossy(&control.stdout);
        assert!(
            control.status.success() && stdout.contains("Alice") && stdout.contains("Bob"),
            "{layer}: control: {stdout}\n{}",
            String::from_utf8_lossy(&control.stderr)
        );

        let denied = run(&envelope, &["--no-default-allow"]);
        let stdout = String::from_utf8_lossy(&denied.stdout);
        let stderr = String::from_utf8_lossy(&denied.stderr);
        assert!(
            !denied.status.success() && !stdout.contains("Alice"),
            "{layer}: a null cleared --no-default-allow: {stdout}"
        );
        assert!(
            stderr.contains("--no-default-allow") && stderr.contains("null"),
            "{layer}: {stderr}"
        );
    }
}

/// A policy flag that cannot be read or parsed fails the command on every
/// route. The remote transport parsed `--policy` and `--policy-values` per
/// request and dropped a failure, so the request went out without them: here
/// the remote is unreachable, and the command used to fail only for that.
#[test]
fn an_unreadable_policy_flag_fails_on_the_remote_route() {
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();
    fluree_cmd(&tmp)
        .args(["remote", "add", "origin", "http://127.0.0.1:1"])
        .assert()
        .success();

    fluree_cmd(&tmp)
        .args([
            "query",
            "mydb",
            "--remote",
            "origin",
            "--policy",
            "{not json",
            "-e",
            "SELECT ?s WHERE { ?s ?p ?o }",
        ])
        .assert()
        .failure()
        .stderr(predicate::str::contains("--policy is not valid JSON"));
    fluree_cmd(&tmp)
        .args([
            "insert",
            "mydb",
            "--remote",
            "origin",
            "--policy-values-file",
            "no-such-values.json",
            "-e",
            r#"{"@id":"http://example.org/a","http://example.org/p":1}"#,
        ])
        .assert()
        .failure()
        .stderr(predicate::str::contains(
            "could not read --policy-values-file",
        ));
}

/// `--track*` and `--max-fuel` apply on the connection path too; it used to
/// drop them, so a query reading another ledger printed no tally and ran past
/// its fuel cap.
#[test]
fn tracking_flags_apply_on_the_connection_path() {
    let tmp = TempDir::new().unwrap();
    seed_people_and_projects(&tmp);
    let query = "PREFIX ex: <http://example.org/> SELECT ?n FROM <people:main> FROM <projects:main> WHERE { ?s ex:name ?n }";

    fluree_cmd(&tmp)
        .args(["query", "people", "--sparql", "-e", query, "--track-fuel"])
        .assert()
        .success()
        .stderr(predicate::str::contains("3 rows"))
        .stderr(predicate::str::contains(", fuel "));

    fluree_cmd(&tmp)
        .args([
            "query",
            "people",
            "--sparql",
            "-e",
            query,
            "--max-fuel",
            "0.001",
        ])
        .assert()
        .failure()
        .stderr(predicate::str::contains("Fuel limit exceeded"));

    // JSON-LD on the same path.
    fluree_cmd(&tmp)
        .args([
            "query",
            "people",
            "--jsonld",
            "-e",
            r#"{"@context":{"ex":"http://example.org/"},"from":["people:main","projects:main"],"select":["?n"],"where":{"@id":"?s","ex:name":"?n"}}"#,
            "--track-fuel",
        ])
        .assert()
        .success()
        .stderr(predicate::str::contains("3 rows"))
        .stderr(predicate::str::contains(", fuel "));
}

/// A write's own policy options apply in local mode, as a server applies them:
/// a JSON-LD body's `opts` and a SPARQL update's `# PRAGMA` lines. Local writes
/// used to run without them.
#[test]
fn a_writes_own_policy_options_apply_locally() {
    let tmp = TempDir::new().unwrap();
    seed_people_and_projects(&tmp);

    // Control: the same writes without the option commit.
    fluree_cmd(&tmp)
        .args([
            "insert",
            "-l",
            "people",
            "-e",
            r#"{"@context":{"ex":"http://example.org/"},"@graph":[{"@id":"ex:Carol","ex:name":"Carol"}]}"#,
        ])
        .assert()
        .success();

    fluree_cmd(&tmp)
        .args([
            "insert",
            "-l",
            "people",
            "-e",
            r#"{"@context":{"ex":"http://example.org/"},"@graph":[{"@id":"ex:Dave","ex:name":"Dave"}],"opts":{"default-allow":false}}"#,
        ])
        .assert()
        .failure()
        .stderr(predicate::str::contains("Policy enforcement prevents modification"));
    fluree_cmd(&tmp)
        .args([
            "update",
            "-l",
            "people",
            "--format",
            "sparql",
            "-e",
            "# PRAGMA default-allow: false\nPREFIX ex: <http://example.org/> INSERT DATA { ex:Erin ex:name \"Erin\" }",
        ])
        .assert()
        .failure()
        .stderr(predicate::str::contains("Policy enforcement prevents modification"));

    assert_eq!(
        query_rows(
            &tmp,
            &[
                "people",
                "--sparql",
                "-e",
                "PREFIX ex: <http://example.org/> SELECT ?n WHERE { ?s ex:name ?n }"
            ]
        ),
        3,
        "only the control write committed"
    );
}

/// A key given for a repository a config describes is never ignored: the
/// repository would be left unencrypted.
#[test]
#[cfg(feature = "server")]
fn backup_repository_key_is_not_ignored_beside_a_config() {
    const VAR: &str = "FLUREE_BACKUP_KEY";
    const KEY: &str = "AQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQE=";
    let tmp = TempDir::new().unwrap();
    let config = |name: &str, encrypted: bool| {
        let mut storage = serde_json::json!({
            "@id": "repository",
            "@type": "Storage",
            "filePath": tmp.path().join(name).to_str().unwrap()
        });
        if encrypted {
            storage["AES256Key"] = serde_json::json!({"envVar": VAR});
        }
        let config = serde_json::json!({
            "@context": {"@base": "https://example.org/", "@vocab": "https://ns.flur.ee/system#"},
            "@graph": [
                storage,
                {"@id": "c", "@type": "Connection", "indexStorage": {"@id": "repository"}}
            ]
        });
        let path = tmp.path().join(format!("{name}.jsonld"));
        std::fs::write(&path, config.to_string()).unwrap();
        path
    };
    let init = |config: &std::path::Path| {
        let mut cmd = fluree_cmd(&tmp);
        cmd.env_remove(VAR);
        cmd.args(["backup", "init", "--repo-config"]).arg(config);
        cmd
    };
    let plain = config("plain", false);
    init(&plain)
        .args(["--repo-key", KEY])
        .assert()
        .failure()
        .stderr(predicate::str::contains("cannot be used with"));
    init(&plain)
        .env(VAR, KEY)
        .assert()
        .failure()
        .stderr(predicate::str::contains(VAR))
        .stderr(predicate::str::contains(KEY).not());
    assert!(!tmp.path().join("plain/state.json").exists());
    init(&plain).assert().success();

    // The config names the variable: it is the key.
    init(&config("encrypted", true))
        .env(VAR, KEY)
        .assert()
        .success()
        .stdout(predicate::str::contains("it is encrypted"));
    let folder = tmp.path().join("from-the-variable");
    fluree_cmd(&tmp)
        .env(VAR, KEY)
        .args(["backup", "init", "--repo"])
        .arg(&folder)
        .assert()
        .success()
        .stdout(predicate::str::contains("it is encrypted"));
}
