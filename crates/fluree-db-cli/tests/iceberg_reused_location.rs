//! fluree/db#2638 through the binary: a path-based Iceberg table deleted and
//! written again at its location, read by two CLI processes that share
//! `$TMPDIR` (where the catalog and Parquet caches live).
//!
//! The tables are `fluree-db-api`'s committed pyiceberg fixtures, staged in the
//! Hadoop layout: the current metadata renamed `metadata/v1.metadata.json`
//! beside a `version-hint.text` of `1`, as a table first created there has. The
//! table written again gets the same names.

#![cfg(feature = "iceberg")]

use std::path::{Path, PathBuf};

use assert_cmd::cargo_bin_cmd;
use assert_cmd::Command;
use predicates::prelude::*;
use tempfile::TempDir;

/// Maps `name`.
const NAMES: &str = r#"
@prefix rr: <http://www.w3.org/ns/r2rml#> .
@prefix f: <https://ns.flur.ee/db#> .
<http://example.org/map/People> a rr:TriplesMap ;
  rr:logicalTable [ rr:tableName "db.people" ; f:key ( "id" ) ] ;
  rr:subjectMap [ rr:template "http://example.org/person/{id}" ] ;
  rr:predicateObjectMap [ rr:predicate <http://example.org/name> ; rr:objectMap [ rr:column "name" ] ] .
"#;

/// Maps `name` and `city`.
const NAMES_AND_CITIES: &str = r#"
@prefix rr: <http://www.w3.org/ns/r2rml#> .
@prefix f: <https://ns.flur.ee/db#> .
<http://example.org/map/People> a rr:TriplesMap ;
  rr:logicalTable [ rr:tableName "db.people" ; f:key ( "id" ) ] ;
  rr:subjectMap [ rr:template "http://example.org/person/{id}" ] ;
  rr:predicateObjectMap [ rr:predicate <http://example.org/name> ; rr:objectMap [ rr:column "name" ] ] ;
  rr:predicateObjectMap [ rr:predicate <http://example.org/city> ; rr:objectMap [ rr:column "city" ] ] .
"#;

const ALL: &str = "SELECT ?s ?p ?o WHERE { ?s ?p ?o } ORDER BY ?s ?p ?o";

fn fixture(table: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../fluree-db-api/tests/fixtures/iceberg/silver")
        .join(table)
        .canonicalize()
        .expect("fixture dir")
}

fn copy_dir_all(src: &Path, dst: &Path) {
    std::fs::create_dir_all(dst).expect("create dir");
    for entry in std::fs::read_dir(src).expect("read dir") {
        let entry = entry.expect("entry");
        let to = dst.join(entry.file_name());
        if entry.file_type().expect("file type").is_dir() {
            copy_dir_all(&entry.path(), &to);
        } else {
            std::fs::copy(entry.path(), &to).expect("copy file");
        }
    }
}

/// Write `fixture` at `dir` in the Hadoop layout's naming, replacing whatever
/// table was there.
fn write_path_based_table(fixture: &Path, dir: &Path) {
    let _ = std::fs::remove_dir_all(dir);
    copy_dir_all(fixture, dir);
    let metadata = dir.join("metadata");
    let mut versions: Vec<PathBuf> = std::fs::read_dir(&metadata)
        .expect("metadata dir")
        .map(|e| e.expect("entry").path())
        .filter(|p| p.to_string_lossy().ends_with(".metadata.json"))
        .collect();
    versions.sort();
    let current = versions.pop().expect("a metadata file");
    std::fs::rename(&current, metadata.join("v1.metadata.json")).expect("rename to v1");
    for older in versions {
        std::fs::remove_file(older).expect("remove older metadata");
    }
    std::fs::write(metadata.join("version-hint.text"), "1").expect("version hint");
}

struct Lab {
    root: TempDir,
}

impl Lab {
    fn new() -> Self {
        let root = TempDir::new().expect("tempdir");
        std::fs::create_dir_all(root.path().join("tmp-shared")).unwrap();
        Self { root }
    }

    fn warehouse(&self) -> PathBuf {
        self.root.path().join("wh")
    }

    /// `fluree` in project `project`, with the `$TMPDIR` every project shares.
    fn fluree(&self, project: &str) -> Command {
        let dir = self.root.path().join(project);
        std::fs::create_dir_all(&dir).unwrap();
        let mut cmd = cargo_bin_cmd!("fluree");
        cmd.current_dir(&dir);
        cmd.env("HOME", &dir);
        cmd.env("NO_COLOR", "1");
        cmd.env("TMPDIR", self.root.path().join("tmp-shared"));
        cmd.env("FLUREE_ICEBERG_LOCAL_ROOTS", self.warehouse());
        cmd
    }

    /// Map `source` over the warehouse with `mapping`, in a new project.
    fn map(&self, project: &str, source: &str, mapping: &str) -> assert_cmd::assert::Assert {
        self.fluree(project).arg("init").assert().success();
        let file = self.root.path().join(project).join("map.ttl");
        std::fs::write(&file, mapping).unwrap();
        self.fluree(project)
            .args(["iceberg", "map", source, "--mode", "direct"])
            .args([
                "--table-location",
                &format!("file://{}/", self.warehouse().display()),
            ])
            .args(["--r2rml", file.to_str().unwrap()])
            .assert()
    }

    /// Materialize `source` into `<source>-twin` with `--verify full`, and
    /// return every triple of the twin.
    fn twin(&self, project: &str, source: &str) -> String {
        let twin = format!("{source}-twin");
        self.fluree(project)
            .args(["materialize", &format!("{source}:main")])
            .args(["--into", &twin, "--output", "ledger", "--verify", "full"])
            .assert()
            .success()
            .stdout(predicate::str::contains("built and verified"));
        let out = self
            .fluree(project)
            .args(["query", &twin, "--format", "json", "--sparql", ALL])
            .assert()
            .success();
        String::from_utf8(out.get_output().stdout.clone()).unwrap()
    }
}

#[test]
fn a_table_written_again_at_its_location_is_read_as_it_is_now() {
    let lab = Lab::new();
    let table = lab.warehouse().join("db/people");

    write_path_based_table(&fixture("people"), &table);
    lab.map("a", "gs-a", NAMES).success();
    let first = lab.twin("a", "gs-a");
    for name in ["alice", "bob", "carol", "dave", "erin"] {
        assert!(first.contains(&format!("\"{name}\"")), "{name}: {first}");
    }

    // Deleted and written again: `(id, name, city)`, other rows, the same
    // `v1.metadata.json`, and the same `$TMPDIR`.
    write_path_based_table(&fixture("versions"), &table);
    lab.map("b", "gs-b", NAMES_AND_CITIES).success();
    let second = lab.twin("b", "gs-b");
    for value in ["hank", "gina", "ivan", "c1", "c2", "c3", "c5"] {
        assert!(
            second.contains(&format!("\"{value}\"")),
            "{value} is missing: the twin was built from the cached table, not this one: \
             {second}"
        );
    }
    for gone in ["bob", "carol", "dave"] {
        assert!(
            !second.contains(&format!("\"{gone}\"")),
            "{gone} came from the deleted table: {second}"
        );
    }
}

/// `iceberg map` refuses a mapping that reads a column its table does not
/// have, naming it, and registers nothing.
#[test]
fn map_refuses_a_column_the_table_does_not_have() {
    let lab = Lab::new();
    write_path_based_table(&fixture("people"), &lab.warehouse().join("db/people"));
    lab.map("a", "gs-a", NAMES_AND_CITIES)
        .failure()
        .stderr(predicate::str::contains("'city'"))
        .stderr(predicate::str::contains("db.people"));
    lab.fluree("a")
        .args(["query", "gs-a", "--format", "json", "--sparql", ALL])
        .assert()
        .failure();
}
