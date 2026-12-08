//! RDF/XML on the CLI's write lanes, graph text out of `query --format`, and
//! the input fixes that came with them: an RDF/XML file is RDF/XML whether
//! it is named `.owl` / `.rdf` or sniffed, and lands what its Turtle twin
//! lands on every lane.

use assert_cmd::cargo_bin_cmd;
use assert_cmd::Command;
use fluree_db_api::rdf::{self, RdfFormat};
use predicates::prelude::*;
use std::io::Write;
use std::process::Stdio;
use std::time::Duration;
use tempfile::TempDir;

fn fluree(tmp: &TempDir) -> Command {
    let mut cmd = cargo_bin_cmd!("fluree");
    cmd.current_dir(tmp.path());
    cmd.env("HOME", tmp.path());
    cmd.env("NO_COLOR", "1");
    for (var, _) in std::env::vars_os() {
        let name = var.to_string_lossy();
        if name.starts_with("FLUREE_") || name.starts_with("XDG_") {
            cmd.env_remove(&var);
        }
    }
    cmd
}

/// An ontology with a collection (`owl:unionOf`), a language-tagged label,
/// a typed literal, and an entity from the internal DTD subset.
const OWL: &str = include_str!("fixtures/pets.owl");

/// [`OWL`] as Turtle.
const TTL: &str = include_str!("fixtures/pets.ttl");

const EVERYTHING: &str = "CONSTRUCT { ?s ?p ?o } WHERE { ?s ?p ?o }";

fn write(tmp: &TempDir, name: &str, text: &str) -> String {
    std::fs::write(tmp.path().join(name), text).unwrap();
    name.to_string()
}

fn stdout(cmd: &mut Command) -> String {
    let out = cmd.output().unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8(out.stdout).unwrap()
}

/// A ledger's statements as sorted N-Triples lines.
fn statements(tmp: &TempDir, ledger: &str) -> Vec<String> {
    let nt = stdout(fluree(tmp).args(["query", ledger, "--format", "nt", EVERYTHING]));
    let mut lines: Vec<String> = nt
        .lines()
        .filter(|l| !l.trim().is_empty())
        .map(str::to_string)
        .collect();
    lines.sort();
    lines
}

/// The `owl:unionOf` members of `ex:Pet`, in list order.
fn union_members(tmp: &TempDir, ledger: &str) -> serde_json::Value {
    let out = stdout(fluree(tmp).args([
        "query",
        ledger,
        "--format",
        "json",
        r#"{"@context": {"ex": "http://example.org/", "owl": "http://www.w3.org/2002/07/owl#"},
            "select": {"ex:Pet": ["owl:unionOf"]}}"#,
    ]));
    let json: serde_json::Value = serde_json::from_str(&out).unwrap();
    json[0]["owl:unionOf"]["@list"].clone()
}

/// Every lane takes an RDF/XML file and lands what the Turtle lands:
/// insert and upsert of an `.owl` file, sync of a `.rdf` file, insert of
/// RDF/XML piped on stdin (sniffed), bulk import of an `.owl` file, and
/// `create --from` a file whose name says nothing (sniffed). The
/// collection becomes list items in order, as Turtle's `( … )` does.
#[test]
fn rdf_xml_lands_what_its_turtle_twin_lands_on_every_local_lane() {
    let tmp = TempDir::new().unwrap();
    fluree(&tmp).arg("init").assert().success();
    let owl = write(&tmp, "pets.owl", OWL);
    let rdf = write(&tmp, "pets.rdf", OWL);
    let xml = write(&tmp, "pets.xml", OWL);
    let ttl = write(&tmp, "pets.ttl", TTL);

    for ledger in ["ttl", "ins", "ups", "syn", "pipe"] {
        fluree(&tmp).args(["create", ledger]).assert().success();
    }
    fluree(&tmp)
        .args(["insert", "ttl", "-f", &ttl])
        .assert()
        .success();
    fluree(&tmp)
        .args(["insert", "ins", "-f", &owl])
        .assert()
        .success()
        .stdout(predicate::str::contains("Committed t=1"));
    fluree(&tmp)
        .args(["upsert", "ups", "-f", &owl])
        .assert()
        .success();
    fluree(&tmp)
        .args(["sync", "syn", "-f", &rdf])
        .assert()
        .success()
        .stdout(predicate::str::contains("Synced the default graph"));
    fluree(&tmp)
        .args(["insert", "pipe"])
        .write_stdin(OWL)
        .assert()
        .success();
    fluree(&tmp)
        .args(["create", "bulk", "--from", &owl])
        .assert()
        .success();
    fluree(&tmp)
        .args(["create", "sniffed", "--from", &xml])
        .assert()
        .success();

    let expected = statements(&tmp, "ttl");
    assert!(
        expected.len() >= 10,
        "the Turtle twin landed too little: {expected:#?}"
    );
    for ledger in ["ins", "ups", "syn", "pipe", "bulk", "sniffed"] {
        assert_eq!(statements(&tmp, ledger), expected, "ledger {ledger}");
    }

    let order = serde_json::json!(["ex:Cat", "ex:Dog", "ex:Bird"]);
    let members = |ledger| -> serde_json::Value {
        union_members(&tmp, ledger)
            .as_array()
            .unwrap_or_else(|| panic!("{ledger}: owl:unionOf is not a list"))
            .iter()
            .map(|m| m.get("@id").cloned().unwrap_or_else(|| m.clone()))
            .collect()
    };
    for ledger in ["ttl", "ins", "ups", "syn", "pipe", "bulk", "sniffed"] {
        assert_eq!(members(ledger), order, "ledger {ledger}");
    }

    // A second sync of the same document finds nothing to change.
    fluree(&tmp)
        .args(["sync", "syn", "-f", &rdf])
        .assert()
        .success()
        .stdout(predicate::str::contains("already matches the payload"));
}

/// Malformed RDF/XML is reported with where it went wrong, and is not read
/// as Turtle (which is what an `.owl` file used to be sent as).
#[test]
fn malformed_rdf_xml_names_its_line() {
    let tmp = TempDir::new().unwrap();
    fluree(&tmp).arg("init").assert().success();
    fluree(&tmp).args(["create", "bad"]).assert().success();
    let owl = write(
        &tmp,
        "bad.owl",
        "<?xml version=\"1.0\"?>\n<rdf:RDF xmlns:rdf=\"http://www.w3.org/1999/02/22-rdf-syntax-ns#\">\n\
         <rdf:Description rdf:about=\"urn:a\"></rdf:RDF>\n",
    );
    fluree(&tmp)
        .args(["insert", "bad", "-f", &owl])
        .assert()
        .failure()
        .stderr(predicate::str::contains("line 3"))
        .stderr(predicate::str::contains("Turtle").not());
}

/// `query --format turtle | nt | rdfxml` writes a CONSTRUCT as that
/// syntax, and each reads back as the same graph. A SELECT or ASK asked
/// for graph text is a usage error that names its form.
#[test]
fn query_writes_a_construct_as_graph_text() {
    let tmp = TempDir::new().unwrap();
    fluree(&tmp).arg("init").assert().success();
    fluree(&tmp).args(["create", "g"]).assert().success();
    fluree(&tmp).args(["insert", "-e", TTL]).assert().success();

    let construct = "PREFIX ex: <http://example.org/>\n\
                     CONSTRUCT { ?s ex:name ?n ; ex:age ?a } WHERE { ?s ex:name ?n ; ex:age ?a }";
    let mut sizes = Vec::new();
    for (flag, format) in [
        ("turtle", RdfFormat::Turtle),
        ("ttl", RdfFormat::Turtle),
        ("nt", RdfFormat::NTriples),
        ("ntriples", RdfFormat::NTriples),
        ("rdfxml", RdfFormat::RdfXml),
        ("rdf-xml", RdfFormat::RdfXml),
        ("trig", RdfFormat::TriG),
        ("nq", RdfFormat::NQuads),
    ] {
        let text = stdout(fluree(&tmp).args(["query", "--format", flag, construct]));
        let graph = rdf::parse(&text, format, None)
            .unwrap_or_else(|e| panic!("--format {flag} wrote unreadable {format}: {e}\n{text}"));
        let nt = rdf::serialize(&graph, RdfFormat::NQuads, &Default::default()).unwrap();
        assert!(
            nt.contains("<http://example.org/tom> <http://example.org/name> \"Tom\" ."),
            "--format {flag}: {nt}"
        );
        sizes.push(graph.default.len());
    }
    assert!(sizes.iter().all(|n| *n == 2), "{sizes:?}");

    for (query, form) in [
        ("SELECT ?s WHERE { ?s ?p ?o }", "a SELECT query"),
        ("ASK { ?s ?p ?o }", "an ASK query"),
        (
            r#"{"select": ["?s"], "where": {"@id": "?s"}}"#,
            "a JSON-LD select query",
        ),
    ] {
        fluree(&tmp)
            .args(["query", "--format", "turtle", query])
            .assert()
            .failure()
            .stderr(predicate::str::contains(format!(
                "is for CONSTRUCT and DESCRIBE queries, and this is {form}"
            )));
    }
    fluree(&tmp)
        .args(["query", "--format", "turtle", "--bench", construct])
        .assert()
        .failure()
        .stderr(predicate::str::contains("--bench is not compatible"));
    fluree(&tmp)
        .args(["query", "--format", "n3", construct])
        .assert()
        .failure()
        .stderr(predicate::str::contains("unknown output format 'n3'"));

    // A template that writes a named graph needs a format with graphs.
    let graphs = "PREFIX ex: <http://example.org/>\n\
                  CONSTRUCT { GRAPH ex:g { ?s ex:name ?n } } WHERE { ?s ex:name ?n }";
    let trig = stdout(fluree(&tmp).args(["query", "--format", "trig", graphs]));
    let dataset = rdf::parse(&trig, RdfFormat::TriG, None).unwrap();
    assert_eq!(dataset.named.len(), 1, "{trig}");
    fluree(&tmp)
        .args(["query", "--format", "turtle", graphs])
        .assert()
        .failure()
        .stderr(predicate::str::contains("named graphs"));
}

/// A single argument with whitespace in it is data, not a ledger name:
/// Turtle that opens with a prefixed name used to be looked up as a ledger
/// (#1573).
#[test]
fn a_spaced_argument_is_data_not_a_ledger_name() {
    let tmp = TempDir::new().unwrap();
    fluree(&tmp).arg("init").assert().success();
    fluree(&tmp).args(["create", "d"]).assert().success();
    // Read as data, the undeclared prefix is the Turtle parser's to report;
    // read as a ledger name it was "Invalid ledger id".
    fluree(&tmp)
        .args(["insert", "ex:alice a ex:Person ."])
        .assert()
        .failure()
        .stderr(predicate::str::contains("Undefined prefix: ex"))
        .stderr(predicate::str::contains("ledger").not());
    // Data the sniff has no rule for, but which holds whitespace.
    fluree(&tmp)
        .args(["insert", "_:b <http://example.org/p> 1 ."])
        .assert()
        .success()
        .stdout(predicate::str::contains("Committed t=1"));
}

/// Stdin held open with nothing on it gets a notice on stderr instead of a
/// silent wait; stdin that answers at once does not (#1573).
#[test]
fn a_silent_stdin_is_announced() {
    let tmp = TempDir::new().unwrap();
    fluree(&tmp).arg("init").assert().success();
    fluree(&tmp).args(["create", "s"]).assert().success();

    let mut cmd = std::process::Command::new(env!("CARGO_BIN_EXE_fluree"));
    cmd.arg("insert")
        .current_dir(tmp.path())
        .env("HOME", tmp.path())
        .env("NO_COLOR", "1")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let mut child = cmd.spawn().unwrap();
    let mut stdin = child.stdin.take().unwrap();
    std::thread::sleep(Duration::from_millis(3500));
    stdin
        .write_all(b"<http://example.org/a> <http://example.org/p> 1 .")
        .unwrap();
    drop(stdin);
    let out = child.wait_with_output().unwrap();
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(out.status.success(), "{stderr}");
    assert!(stderr.contains("waiting for input on stdin"), "{stderr}");

    fluree(&tmp)
        .arg("insert")
        .write_stdin("<http://example.org/b> <http://example.org/p> 2 .")
        .assert()
        .success()
        .stderr(predicate::str::contains("waiting for input").not());
}

/// `fluree ontology check` reads an RDF/XML ontology by its extension and
/// by `--input-format rdfxml`.
#[test]
fn ontology_check_reads_rdf_xml() {
    let tmp = TempDir::new().unwrap();
    let owl = write(&tmp, "pets.owl", OWL);
    let plain = write(&tmp, "pets", OWL);
    let ttl = write(&tmp, "pets.ttl", TTL);
    // The report (its exit status says whether a request would fail, which
    // this fixture's catalog record would).
    let report = |args: &[&str]| -> serde_json::Value {
        let mut all = vec!["ontology", "check", "--json"];
        all.extend_from_slice(args);
        let out = fluree(&tmp).args(&all).output().unwrap();
        serde_json::from_slice(&out.stdout)
            .unwrap_or_else(|e| panic!("{e}: {}", String::from_utf8_lossy(&out.stderr)))
    };
    let expected = report(&[&ttl]);
    assert_eq!(report(&[&owl]), expected);
    assert_eq!(report(&["--input-format", "rdfxml", &plain]), expected);
    // With no extension and no flag, the text says what it is.
    assert_eq!(report(&[&plain]), expected);
    // The Turtle spellings this command has always read still read.
    for name in ["pets.turtle", "pets.n3"] {
        let file = write(&tmp, name, TTL);
        assert_eq!(report(&[&file]), expected, "{name}");
    }
}
