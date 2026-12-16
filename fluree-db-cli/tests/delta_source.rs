//! `fluree delta map`, then `fluree query --at` on the mapped source, through
//! the binary. Fixtures are the ones committed in `fluree-db-delta`;
//! `in_commit_time` holds v0 = {100}, v1 = {100, 30000}, v2 = {30000}.

#![cfg(feature = "delta")]

use assert_cmd::cargo_bin_cmd;
use assert_cmd::Command;
use predicates::prelude::*;
use tempfile::TempDir;

const MAPPING: &str = r#"
@prefix rr: <http://www.w3.org/ns/r2rml#> .
@prefix ex: <http://example.org/> .
@prefix xsd: <http://www.w3.org/2001/XMLSchema#> .
<http://example.org/mapping#Item> a rr:TriplesMap ;
  rr:logicalTable [ rr:tableName "in_commit_time" ] ;
  rr:subjectMap [ rr:template "http://example.org/item/{id}" ] ;
  rr:predicateObjectMap [
    rr:predicate ex:amount ;
    rr:objectMap [ rr:column "amount" ; rr:datatype xsd:integer ]
  ] .
"#;

const AMOUNTS: &str = "SELECT ?a WHERE { ?s <http://example.org/amount> ?a }";

fn fixtures() -> String {
    std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../fluree-db-delta/tests/fixtures")
        .canonicalize()
        .expect("fixtures dir")
        .display()
        .to_string()
}

fn fluree_cmd(work_dir: &TempDir) -> Command {
    let mut cmd = cargo_bin_cmd!("fluree");
    cmd.current_dir(work_dir.path());
    cmd.env("HOME", work_dir.path());
    cmd.env("NO_COLOR", "1");
    cmd.env("FLUREE_ICEBERG_LOCAL_ROOTS", fixtures());
    cmd
}

fn mapped_source() -> TempDir {
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();
    std::fs::write(tmp.path().join("items.ttl"), MAPPING).unwrap();
    fluree_cmd(&tmp)
        .args([
            "delta",
            "map",
            "items",
            "--root",
            &fixtures(),
            "--r2rml",
            "items.ttl",
        ])
        .assert()
        .success()
        .stdout(predicate::str::contains("graph source 'items:main'"))
        .stdout(predicate::str::contains("in_commit_time (version 2)"));
    tmp
}

/// `map` prints an advisory per map no key proves subject-unique, naming it
/// and the `f:key` that would prove it, on standard error; with the key
/// declared, none. Registration succeeds either way.
#[test]
fn map_names_each_map_with_no_key() {
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();
    let keyed = MAPPING.replace(
        r#"rr:tableName "in_commit_time" ]"#,
        r#"rr:tableName "in_commit_time" ; <https://ns.flur.ee/db#key> ( "id" ) ]"#,
    );
    assert_ne!(keyed, MAPPING);
    std::fs::write(tmp.path().join("items.ttl"), MAPPING).unwrap();
    std::fs::write(tmp.path().join("keyed.ttl"), keyed).unwrap();
    let map = |name: &str, file: &str| {
        let mut cmd = fluree_cmd(&tmp);
        cmd.args(["delta", "map", name, "--root", &fixtures(), "--r2rml", file]);
        cmd
    };
    map("items", "items.ttl")
        .assert()
        .success()
        .stderr(predicate::str::contains(
            "advisory: in_commit_time: TriplesMap <http://example.org/mapping#Item>: no key",
        ))
        .stderr(predicate::str::contains(
            r#"declare `f:key ( "id" )` on its logical table."#,
        ));
    map("keyed", "keyed.ttl")
        .assert()
        .success()
        .stderr(predicate::str::contains("advisory").not());
}

#[test]
fn delta_source_is_listed_with_its_type() {
    let tmp = mapped_source();
    fluree_cmd(&tmp)
        .args(["delta", "list"])
        .assert()
        .success()
        .stdout(predicate::str::contains("items").and(predicate::str::contains("Delta")));
}

#[test]
fn at_pins_a_graph_source_query_to_a_table_version() {
    let tmp = mapped_source();
    let query = |at: Option<&str>| {
        let mut cmd = fluree_cmd(&tmp);
        cmd.args(["query", "items", "--format", "json"]);
        if let Some(at) = at {
            cmd.args(["--at", at]);
        }
        cmd.args(["--sparql", AMOUNTS]);
        cmd.assert()
    };

    query(None)
        .success()
        .stdout(predicate::str::contains("30000").and(predicate::str::contains("\"100\"").not()));
    query(Some("snapshot:0"))
        .success()
        .stdout(predicate::str::contains("\"100\"").and(predicate::str::contains("30000").not()));
    query(Some("snapshot:1"))
        .success()
        .stdout(predicate::str::contains("\"100\"").and(predicate::str::contains("30000")));
    query(Some("time:2026-09-19T14:46:42.991Z"))
        .success()
        .stdout(predicate::str::contains("\"100\"").and(predicate::str::contains("30000")));

    query(Some("snapshot:9"))
        .failure()
        .stderr(predicate::str::contains("snapshot 9 not found"));
    query(Some("time:2020-01-01T00:00:00Z"))
        .failure()
        .stderr(predicate::str::contains("oldest retained snapshot"));
    query(Some("t:1"))
        .failure()
        .stderr(predicate::str::contains("no transaction numbers"));
}

/// A table mapped as a graph source is a catalog like any ledger: `doc
/// ingest --catalog` reads its labels through the mapping, and a mention
/// keeps the IRI the mapping mints.
#[test]
fn doc_ingest_reads_a_catalog_from_a_mapped_table() {
    const STORES: &str = r#"
@prefix rr: <http://www.w3.org/ns/r2rml#> .
@prefix skos: <http://www.w3.org/2004/02/skos/core#> .
<http://example.org/mapping#Store> a rr:TriplesMap ;
  rr:logicalTable [ rr:tableName "dim_store" ] ;
  rr:subjectMap [ rr:template "http://example.org/store/{store_id}" ;
                  rr:class <https://schema.org/Organization> ] ;
  rr:predicateObjectMap [
    rr:predicate skos:prefLabel ;
    rr:objectMap [ rr:column "name" ]
  ] .
"#;
    let tmp = TempDir::new().unwrap();
    fluree_cmd(&tmp).arg("init").assert().success();
    std::fs::write(tmp.path().join("stores.ttl"), STORES).unwrap();
    fluree_cmd(&tmp)
        .args([
            "delta",
            "map",
            "stores",
            "--root",
            &fixtures(),
            "--r2rml",
            "stores.ttl",
        ])
        .assert()
        .success();
    std::fs::create_dir_all(tmp.path().join("docs")).unwrap();
    std::fs::write(
        tmp.path().join("docs/memo.md"),
        "# Weekly note\n\nThe East shop beat the West shop on returns this week.\n",
    )
    .unwrap();

    fluree_cmd(&tmp)
        .args([
            "doc",
            "ingest",
            "docs",
            "-l",
            "memos",
            "--no-embed",
            "--catalog",
            "stores#schema:Organization",
        ])
        .assert()
        .success()
        .stderr(predicate::str::contains(
            "entities   stores#schema:Organization: 3 label(s)",
        ))
        .stdout(predicate::str::contains(
            "2 mention(s) of 2 entities (0 new)",
        ));
    fluree_cmd(&tmp)
        .args([
            "query",
            "memos",
            "--format",
            "json",
            "--sparql",
            "SELECT ?e WHERE { ?m a <https://ns.flur.ee/doc#Mention> ; \
             <http://persistence.uni-leipzig.org/nlp2rdf/ontologies/nif-core#entity> ?e }",
        ])
        .assert()
        .success()
        .stdout(predicate::str::contains("http://example.org/store/1"))
        .stdout(predicate::str::contains("http://example.org/store/2"));
}

/// #2534: the policy and tracking flags apply to a query of a graph source as
/// to a ledger. That route used to take none of them, so `--no-default-allow`
/// read every row and `--track-fuel` printed no tally. With no policy to grant
/// anything, a deny default reads nothing; JSON-LD carries it in `opts`, and
/// SPARQL, which has none, hands it to the query builder.
#[test]
fn policy_and_tracking_flags_apply_to_a_graph_source_query() {
    let tmp = mapped_source();
    let rows = |format: &str, query: &str, flags: &[&str]| -> usize {
        let out = fluree_cmd(&tmp)
            .args(["query", "items", "--format", "json", format, query])
            .args(flags)
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "{query} {flags:?}: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        let json: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
        match json.pointer("/results/bindings") {
            Some(bindings) => bindings.as_array().map_or(0, Vec::len),
            None => json.as_array().map_or(0, Vec::len),
        }
    };
    let jsonld = r#"{"select":["?a"],"where":{"@id":"?s","http://example.org/amount":"?a"}}"#;

    assert!(rows("--sparql", AMOUNTS, &[]) > 0, "SPARQL control");
    assert_eq!(
        rows("--sparql", AMOUNTS, &["--no-default-allow"]),
        0,
        "SPARQL"
    );
    assert!(rows("--jsonld", jsonld, &[]) > 0, "JSON-LD control");
    assert_eq!(
        rows("--jsonld", jsonld, &["--no-default-allow"]),
        0,
        "JSON-LD"
    );

    fluree_cmd(&tmp)
        .args(["query", "items", "--sparql", AMOUNTS, "--track-fuel"])
        .assert()
        .success()
        .stderr(predicate::str::contains(", fuel "));
}
