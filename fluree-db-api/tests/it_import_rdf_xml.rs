//! Bulk import of RDF/XML (`.rdf` / `.owl`): each file is read whole, as one
//! import chunk, and lands the facts the equivalent Turtle import lands,
//! collections included (`rdf:parseType="Collection"` becomes list items, as
//! Turtle's `( … )` does).

#![cfg(feature = "native")]

use fluree_db_api::{FlureeBuilder, LedgerState};
use fluree_db_core::comparator::IndexType;
use fluree_db_core::{range_with_overlay, Flake, FlakeValue, RangeMatch, RangeOptions, RangeTest};
use std::io::Write as _;
use std::path::Path;

const TURTLE: &str = r#"@prefix ex: <http://example.org/> .
@prefix owl: <http://www.w3.org/2002/07/owl#> .
@prefix rdfs: <http://www.w3.org/2000/01/rdf-schema#> .
@prefix xsd: <http://www.w3.org/2001/XMLSchema#> .

ex:Pet a owl:Class ; rdfs:label "Pet"@en ; owl:equivalentClass _:u .
_:u a owl:Class ; owl:unionOf ( ex:Cat ex:Dog ex:Bird ) .
ex:Cat a owl:Class .
ex:Dog a owl:Class .
ex:Bird a owl:Class .
ex:age a owl:DatatypeProperty ; rdfs:range xsd:integer .
ex:rex ex:age 3 .
"#;

const RDF_XML: &str = r#"<?xml version="1.0" encoding="utf-8"?>
<!DOCTYPE rdf:RDF [
  <!ENTITY xsd "http://www.w3.org/2001/XMLSchema#">
]>
<rdf:RDF xmlns:rdf="http://www.w3.org/1999/02/22-rdf-syntax-ns#"
         xmlns:rdfs="http://www.w3.org/2000/01/rdf-schema#"
         xmlns:owl="http://www.w3.org/2002/07/owl#"
         xmlns:ex="http://example.org/">
  <owl:Class rdf:about="http://example.org/Pet">
    <rdfs:label xml:lang="en">Pet</rdfs:label>
    <owl:equivalentClass>
      <owl:Class rdf:nodeID="u">
        <owl:unionOf rdf:parseType="Collection">
          <owl:Class rdf:about="http://example.org/Cat"/>
          <owl:Class rdf:about="http://example.org/Dog"/>
          <owl:Class rdf:about="http://example.org/Bird"/>
        </owl:unionOf>
      </owl:Class>
    </owl:equivalentClass>
  </owl:Class>
  <owl:DatatypeProperty rdf:about="http://example.org/age">
    <rdfs:range rdf:resource="&xsd;integer"/>
  </owl:DatatypeProperty>
  <rdf:Description rdf:about="http://example.org/rex">
    <ex:age rdf:datatype="&xsd;integer">3</ex:age>
  </rdf:Description>
</rdf:RDF>
"#;

/// Bulk-import `path` (a file or a directory) into a new file-backed ledger.
async fn import(path: &Path, alias: &str) -> Result<LedgerState, fluree_db_api::ImportError> {
    let db_dir = tempfile::tempdir().expect("db tmpdir");
    let fluree = FlureeBuilder::file(db_dir.path().to_string_lossy().to_string())
        .build()
        .expect("build file-backed Fluree");
    fluree
        .create(alias)
        .import(path)
        .threads(2)
        .memory_budget_mb(256)
        .cleanup(false)
        .execute()
        .await?;
    let ledger = fluree.ledger(alias).await.expect("load ledger");
    // Keep the store alive for the ledger's lifetime.
    std::mem::forget(db_dir);
    Ok(ledger)
}

/// A node as the document wrote it: its IRI, or `_:label` for a blank node,
/// whatever skolem scope the import minted it under.
fn node(ledger: &LedgerState, sid: &fluree_db_core::Sid) -> String {
    let iri = ledger
        .snapshot
        .decode_sid(sid)
        .unwrap_or_else(|| format!("?{}", sid.name));
    match iri.find("fdb-") {
        Some(_) => format!("_:{}", iri.rsplit('-').next().unwrap_or_default()),
        None => iri,
    }
}

fn render(ledger: &LedgerState, f: &Flake) -> String {
    let o = match &f.o {
        FlakeValue::Ref(sid) => node(ledger, sid),
        other => format!("{other:?}"),
    };
    let dt = ledger.snapshot.decode_sid(&f.dt).unwrap_or_default();
    let lang =
        f.m.as_ref()
            .and_then(|m| m.lang.as_deref())
            .map(|l| format!("@{l}"))
            .unwrap_or_default();
    let i =
        f.m.as_ref()
            .and_then(|m| m.i)
            .map(|i| format!("#{i}"))
            .unwrap_or_default();
    format!(
        "{} {} {o} ^^{dt}{lang}{i}",
        node(ledger, &f.s),
        node(ledger, &f.p)
    )
}

/// Every current fact of the default graph, one line each, sorted. Read at
/// the flake level, so datatypes, language tags and list positions show.
async fn facts(ledger: &LedgerState) -> Vec<String> {
    let flakes = range_with_overlay(
        &ledger.snapshot,
        0,
        ledger.novelty.as_ref(),
        IndexType::Spot,
        RangeTest::Eq,
        RangeMatch::new(),
        RangeOptions::new().with_to_t(ledger.t()),
    )
    .await
    .expect("range");
    let mut out: Vec<String> = flakes
        .iter()
        .filter(|f| f.op)
        .map(|f| render(ledger, f))
        .collect();
    out.sort();
    out
}

fn write(dir: &Path, name: &str, content: &str) -> std::path::PathBuf {
    let path = dir.join(name);
    std::fs::write(&path, content).expect("write fixture");
    path
}

/// An `.owl` file imports to the facts its Turtle twin imports to, and its
/// `owl:unionOf` collection keeps its order as list items.
#[tokio::test]
async fn an_owl_file_imports_what_its_turtle_twin_imports() {
    let data = tempfile::tempdir().expect("data tmpdir");
    let ttl = write(data.path(), "pets.ttl", TURTLE);
    let owl = write(data.path(), "pets.owl", RDF_XML);

    let from_turtle = facts(&import(&ttl, "it/import-rdfxml-ttl:main").await.unwrap()).await;
    let from_owl = facts(&import(&owl, "it/import-rdfxml-owl:main").await.unwrap()).await;

    let union = "http://www.w3.org/2002/07/owl#unionOf";
    // `facts` sorts its lines, so the members read in IRI order here; each
    // carries its list position.
    let items: Vec<&String> = from_owl.iter().filter(|f| f.contains(union)).collect();
    assert_eq!(
        items,
        [
            &format!("_:u {union} http://example.org/Bird ^^@id#2"),
            &format!("_:u {union} http://example.org/Cat ^^@id#0"),
            &format!("_:u {union} http://example.org/Dog ^^@id#1"),
        ],
        "{from_owl:#?}"
    );
    assert_eq!(from_owl, from_turtle);
}

/// A compressed `.rdf.gz` reads as its plain form does, and a directory may
/// hold RDF/XML beside Turtle: each file is its own document.
#[tokio::test]
async fn compressed_rdf_xml_and_a_mixed_directory_import() {
    let plain = tempfile::tempdir().expect("plain tmpdir");
    write(plain.path(), "pets.ttl", TURTLE);
    let expected = facts(
        &import(plain.path(), "it/import-rdfxml-plain:main")
            .await
            .unwrap(),
    )
    .await;

    let gz_dir = tempfile::tempdir().expect("gz tmpdir");
    let gz_path = gz_dir.path().join("pets.rdf.gz");
    let mut enc = flate2::write::GzEncoder::new(
        std::fs::File::create(&gz_path).expect("create gz"),
        flate2::Compression::default(),
    );
    enc.write_all(RDF_XML.as_bytes()).expect("gzip");
    enc.finish().expect("finish gzip");
    let from_gz = facts(&import(&gz_path, "it/import-rdfxml-gz:main").await.unwrap()).await;
    assert_eq!(from_gz, expected);

    // Turtle and RDF/XML side by side. The extra Turtle fact rides in its
    // own file; the RDF/XML file still lands whole.
    let mixed = tempfile::tempdir().expect("mixed tmpdir");
    write(mixed.path(), "a.owl", RDF_XML);
    write(
        mixed.path(),
        "b.ttl",
        "<http://example.org/rex> <http://example.org/name> \"Rex\" .\n",
    );
    let from_mixed = facts(
        &import(mixed.path(), "it/import-rdfxml-mixed:main")
            .await
            .unwrap(),
    )
    .await;
    let mut with_name = expected.clone();
    with_name.push(
        "http://example.org/rex http://example.org/name String(\"Rex\") \
         ^^http://www.w3.org/2001/XMLSchema#string"
            .to_string(),
    );
    with_name.sort();
    assert_eq!(from_mixed, with_name);
}

/// A malformed RDF/XML file is refused with the line and column of the fault.
#[tokio::test]
async fn malformed_rdf_xml_names_the_line_and_column() {
    let data = tempfile::tempdir().expect("data tmpdir");
    let bad = write(
        data.path(),
        "bad.rdf",
        "<rdf:RDF xmlns:rdf=\"http://www.w3.org/1999/02/22-rdf-syntax-ns#\">\n  \
         <rdf:Description rdf:about=\"http://example.org/s\">\n  </rdf:RDF>\n",
    );
    let err = import(&bad, "it/import-rdfxml-bad:main")
        .await
        .expect_err("malformed RDF/XML must be refused")
        .to_string();
    assert!(err.contains("line 3"), "{err}");
}
