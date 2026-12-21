//! SHACL over terms whose namespace the transaction being validated brings
//! in: the transaction allocates the namespace's code while staging, and the
//! ledger's committed namespace table does not hold it until the commit lands.
//!
//! Every constraint that reads a term's text (`sh:pattern`, `sh:minLength`,
//! `sh:maxLength`, and the same facets under `sh:not` / `sh:and` / `sh:or` /
//! `sh:xone`, on a node shape's focus, at the end of a property path, or in
//! an `sh:sparql` body through `STR()`) must read it through the namespaces
//! of the transaction being validated. Each case runs twice: with the value's
//! namespace first seen in the write under test, and, as the control, with
//! that namespace committed by an earlier transaction. The two must agree.
//!
//! Every case is written in JSON-LD and with SPARQL UPDATE, shapes included,
//! and the core cases go through every write path (insert, upsert, update,
//! `INSERT DATA`, `INSERT … WHERE`, a Turtle insert, and a commit pushed from
//! another branch).

use crate::{ApiError, FlureeBuilder};
use fluree_db_transact::TransactError;
use serde_json::{json, Value as JsonValue};

const EX: &str = "http://example.org/ns/";
const RDF_TYPE: &str = "a";

const SPARQL_PREFIXES: &str = "PREFIX sh: <http://www.w3.org/ns/shacl#>\n\
     PREFIX xsd: <http://www.w3.org/2001/XMLSchema#>\n\
     PREFIX ex: <http://example.org/ns/>\n";

fn context() -> JsonValue {
    json!({
        "sh": "http://www.w3.org/ns/shacl#",
        "xsd": "http://www.w3.org/2001/XMLSchema#",
        "ex": EX
    })
}

/// How the value under test reaches the ledger.
#[derive(Clone, Copy, Debug)]
enum Write {
    /// `Fluree::insert` on an owned ledger state.
    JsonLdInsert,
    /// The graph transact builder's JSON-LD upsert.
    JsonLdUpsert,
    /// The graph transact builder's JSON-LD update (`where` + `insert`).
    JsonLdUpdate,
    /// SPARQL UPDATE `INSERT DATA`.
    SparqlInsertData,
    /// SPARQL UPDATE `INSERT { … } WHERE { … }`.
    SparqlInsertWhere,
    /// A Turtle insert, which stages its parsed flakes directly.
    Turtle,
    /// A commit written on a branch, then pushed to the ledger, which
    /// replays it with no staging registry of its own.
    Push,
}

impl Write {
    const ALL: [Write; 5] = [
        Write::JsonLdInsert,
        Write::JsonLdUpsert,
        Write::JsonLdUpdate,
        Write::SparqlInsertData,
        Write::SparqlInsertWhere,
    ];
    /// One write per surface, for the cases that exercise a constraint
    /// rather than a write path.
    const TWINS: [Write; 2] = [Write::JsonLdUpsert, Write::SparqlInsertData];

    fn via_sparql(self) -> bool {
        matches!(self, Write::SparqlInsertData | Write::SparqlInsertWhere)
    }

    fn slug(self) -> &'static str {
        match self {
            Write::JsonLdInsert => "jl-insert",
            Write::JsonLdUpsert => "jl-upsert",
            Write::JsonLdUpdate => "jl-update",
            Write::SparqlInsertData => "sp-insert-data",
            Write::SparqlInsertWhere => "sp-insert-where",
            Write::Turtle => "turtle",
            Write::Push => "push",
        }
    }
}

#[derive(Clone, Copy, Debug)]
enum Expect {
    Accept,
    /// Rejected with a SHACL violation whose text contains this.
    Reject(&'static str),
}

/// One shape set and the triples written against it.
struct Case {
    name: &'static str,
    /// The shapes as JSON-LD nodes (compacted against [`context`]).
    shapes_jsonld: JsonValue,
    /// The same shapes as the body of a SPARQL `INSERT DATA`.
    shapes_sparql: &'static str,
    /// `(subject, predicate, object)` as full IRIs; predicate [`RDF_TYPE`]
    /// is `rdf:type`. An object without `://` (see [`is_literal`]) is a plain
    /// `xsd:string` literal; every other object is an IRI.
    triples: &'static [(&'static str, &'static str, &'static str)],
    expect: Expect,
}

/// Whether a triple's object is a plain string literal rather than an IRI.
fn is_literal(object: &str) -> bool {
    !object.contains("://")
}

/// The namespaces outside `ex:` that `case` writes terms in (subjects,
/// predicates and IRI objects), as the ledger splits them (through the last
/// `/`).
fn foreign_namespaces(case: &Case) -> Vec<String> {
    let mut out: Vec<String> = Vec::new();
    for (s, p, o) in case.triples {
        for iri in [s, p, o] {
            if *iri == RDF_TYPE || is_literal(iri) || iri.starts_with(EX) {
                continue;
            }
            let prefix = &iri[..=iri.rfind('/').expect("an IRI with a path")];
            if !out.iter().any(|p| p == prefix) {
                out.push(prefix.to_string());
            }
        }
    }
    out
}

fn triples_jsonld(triples: &[(&str, &str, &str)]) -> JsonValue {
    JsonValue::Array(
        triples
            .iter()
            .map(|(s, p, o)| {
                if *p == RDF_TYPE {
                    json!({"@id": s, "@type": o})
                } else if is_literal(o) {
                    json!({"@id": s, *p: o})
                } else {
                    json!({"@id": s, *p: {"@id": o}})
                }
            })
            .collect(),
    )
}

fn triples_sparql(triples: &[(&str, &str, &str)]) -> String {
    triples
        .iter()
        .map(|(s, p, o)| {
            let p = if *p == RDF_TYPE {
                "a".to_string()
            } else {
                format!("<{p}>")
            };
            if is_literal(o) {
                format!("<{s}> {p} \"{o}\" .")
            } else {
                format!("<{s}> {p} <{o}> .")
            }
        })
        .collect::<Vec<_>>()
        .join("\n")
}

async fn sparql_update(fluree: &crate::Fluree, ledger_id: &str, body: &str) -> crate::Result<()> {
    fluree
        .graph(ledger_id)
        .transact()
        .sparql_update(&format!("{SPARQL_PREFIXES}{body}"))
        .commit()
        .await
        .map(|_| ())
}

/// A SHACL-enabled ledger holding `case`'s shapes and the bookmark
/// `ex:bm1`, written through `write`'s surface; with `known`, also a
/// committed term in each namespace `case` writes into, so that namespace is
/// no longer new when the write under test runs.
async fn setup(fluree: &crate::Fluree, ledger_id: &str, case: &Case, write: Write, known: bool) {
    let ledger = fluree
        .create_ledger(ledger_id)
        .await
        .expect("create ledger");
    let config = json!({
        "@context": {"f": "https://ns.flur.ee/db#"},
        "@id": "urn:config:main",
        "@type": "f:LedgerConfig",
        "@graph": "config",
        "f:shaclDefaults": {"@id": "urn:config:shacl", "f:shaclEnabled": true}
    });
    drop(fluree.insert(ledger, &config).await.expect("enable SHACL"));
    if write.via_sparql() {
        sparql_update(
            fluree,
            ledger_id,
            &format!(
                "INSERT DATA {{\n{}\nex:bm1 a ex:Bookmark .\n}}",
                case.shapes_sparql
            ),
        )
        .await
        .expect("shapes via SPARQL UPDATE");
    } else {
        let mut nodes = case.shapes_jsonld.as_array().expect("shape nodes").clone();
        nodes.push(json!({"@id": "ex:bm1", "@type": "ex:Bookmark"}));
        fluree
            .graph(ledger_id)
            .transact()
            .insert(&json!({"@context": context(), "@graph": nodes}))
            .commit()
            .await
            .expect("shapes via JSON-LD");
    }
    if known {
        for ns in foreign_namespaces(case) {
            let seed = format!("{ns}seed");
            if write.via_sparql() {
                sparql_update(
                    fluree,
                    ledger_id,
                    &format!("INSERT DATA {{ <{seed}> ex:note \"seen before\" . }}"),
                )
                .await
                .expect("namespace seed via SPARQL UPDATE");
            } else {
                fluree
                    .graph(ledger_id)
                    .transact()
                    .insert(&json!({
                        "@context": context(),
                        "@id": seed,
                        "ex:note": "seen before"
                    }))
                    .commit()
                    .await
                    .expect("namespace seed via JSON-LD");
            }
        }
    }
}

/// Write `case`'s triples through `write`.
async fn write_case(
    fluree: &crate::Fluree,
    ledger_id: &str,
    case: &Case,
    write: Write,
) -> crate::Result<()> {
    let data = triples_jsonld(case.triples);
    let graph = fluree.graph(ledger_id);
    match write {
        Write::JsonLdInsert => {
            let ledger = fluree.ledger(ledger_id).await?;
            fluree
                .insert(ledger, &json!({"@context": context(), "@graph": data}))
                .await
                .map(|_| ())
        }
        Write::JsonLdUpsert => graph
            .transact()
            .upsert(&json!({"@context": context(), "@graph": data}))
            .commit()
            .await
            .map(|_| ()),
        Write::JsonLdUpdate => graph
            .transact()
            .update(&json!({
                "@context": context(),
                "where": {"@id": "ex:bm1", "@type": "ex:Bookmark"},
                "insert": data
            }))
            .commit()
            .await
            .map(|_| ()),
        Write::SparqlInsertData => {
            sparql_update(
                fluree,
                ledger_id,
                &format!("INSERT DATA {{\n{}\n}}", triples_sparql(case.triples)),
            )
            .await
        }
        Write::SparqlInsertWhere => {
            sparql_update(
                fluree,
                ledger_id,
                &format!(
                    "INSERT {{\n{}\n}} WHERE {{ ex:bm1 a ex:Bookmark }}",
                    triples_sparql(case.triples)
                ),
            )
            .await
        }
        Write::Turtle => graph
            .transact()
            .insert_turtle(&triples_sparql(case.triples))
            .commit()
            .await
            .map(|_| ()),
        Write::Push => push(fluree, ledger_id, &data).await,
    }
}

/// Write `data` on a new branch of `ledger_id`, then push that commit to
/// `ledger_id`, which validates it again as it replays it.
async fn push(fluree: &crate::Fluree, ledger_id: &str, data: &JsonValue) -> crate::Result<()> {
    let name = ledger_id.strip_suffix(":main").expect("a main branch");
    let base = fluree
        .ledger(ledger_id)
        .await?
        .head_commit_id
        .expect("a head commit");
    fluree.create_branch(name, "src", None, None).await?;
    let src = format!("{name}:src");
    fluree
        .graph(&src)
        .transact()
        .insert(&json!({"@context": context(), "@graph": data}))
        .commit()
        .await
        .expect("the branch accepts the commit");
    let mut page = fluree
        .export_commit_range(
            &fluree.ledger_cached(&src).await?,
            &crate::ExportCommitsRequest {
                lineage: true,
                base_id: Some(base),
                ..Default::default()
            },
        )
        .await?;
    page.commits.reverse();
    fluree
        .push_commits(
            ledger_id,
            crate::PushCommitsRequest {
                commits: page.commits,
                blobs: page.blobs,
                ..Default::default()
            },
            &crate::GovernanceOptions::default(),
            &fluree.default_index_config(),
        )
        .await
        .map(|_| ())
}

/// Whether `outcome` is what `expect` asks for; `Err` describes the miss.
fn check(outcome: crate::Result<()>, expect: Expect) -> Result<(), String> {
    match (outcome, expect) {
        (Ok(()), Expect::Accept) => Ok(()),
        (Ok(()), Expect::Reject(want)) => {
            Err(format!("accepted, expected a rejection naming {want:?}"))
        }
        (Err(e), Expect::Accept) => Err(format!("rejected, expected acceptance: {e}")),
        (Err(e), Expect::Reject(want)) => {
            let text = match &e {
                ApiError::Transact(TransactError::ShaclViolation(message)) => message.to_string(),
                other => {
                    return Err(format!(
                        "expected a SHACL violation naming {want:?}, got {other}"
                    ))
                }
            };
            if text.contains(want) {
                Ok(())
            } else {
                Err(format!("violation does not name {want:?}: {text}"))
            }
        }
    }
}

/// Run every case through every write in `writes`, with the value's namespace
/// new to the ledger and (control) already committed, and name every
/// combination that missed.
async fn misses(fluree: &crate::Fluree, cases: &[Case], writes: &[Write]) -> Vec<String> {
    let mut misses = Vec::new();
    for case in cases {
        for &write in writes {
            for known in [false, true] {
                let ns = if known { "known-ns" } else { "new-ns" };
                let ledger_id = format!("shacl-staged-ns/{}-{}-{ns}:main", case.name, write.slug());
                setup(fluree, &ledger_id, case, write, known).await;
                let outcome = write_case(fluree, &ledger_id, case, write).await;
                if let Err(miss) = check(outcome, case.expect) {
                    misses.push(format!("{} / {:?} / {ns}: {miss}", case.name, write));
                }
            }
        }
    }
    misses
}

/// Fail naming every combination in `misses`.
fn assert_no_misses(misses: &[String]) {
    assert!(
        misses.is_empty(),
        "{} combination(s) missed:\n{}",
        misses.len(),
        misses.join("\n")
    );
}

/// [`misses`] for `cases` through `writes`, which must be none.
async fn run(cases: &[Case], writes: &[Write]) {
    let fluree = FlureeBuilder::memory().build_memory();
    assert_no_misses(&misses(&fluree, cases, writes).await);
}

const ALLOWED: &str = "http://new.example/allowed/page";
const FORBIDDEN: &str = "http://new.example/forbidden/page";
const ELSEWHERE: &str = "http://elsewhere.example/x/page";
const BM1: &str = "http://example.org/ns/bm1";
const LINK: &str = "http://example.org/ns/link";

fn link_shape(constraint: JsonValue) -> JsonValue {
    let mut property = json!({"sh:path": {"@id": "ex:link"}});
    for (k, v) in constraint.as_object().expect("constraint object") {
        property[k] = v.clone();
    }
    json!([{
        "@id": "ex:LinkShape",
        "@type": "sh:NodeShape",
        "sh:targetClass": {"@id": "ex:Bookmark"},
        "sh:property": [property]
    }])
}

const PATTERN_SPARQL: &str = r#"ex:LinkShape a sh:NodeShape ; sh:targetClass ex:Bookmark ;
  sh:property [ sh:path ex:link ; sh:pattern "^http://new\\.example/allowed/" ] ."#;

const NOT_PATTERN_SPARQL: &str = r#"ex:LinkShape a sh:NodeShape ; sh:targetClass ex:Bookmark ;
  sh:property [ sh:path ex:link ; sh:not [ sh:pattern "^http://new\\.example/forbidden/" ] ] ."#;

fn pattern_jsonld() -> JsonValue {
    link_shape(json!({"sh:pattern": "^http://new\\.example/allowed/"}))
}

fn not_pattern_jsonld() -> JsonValue {
    link_shape(json!({"sh:not": {"sh:pattern": "^http://new\\.example/forbidden/"}}))
}

/// `sh:pattern`, and `sh:not` around it, on an IRI value.
fn pattern_cases() -> [Case; 4] {
    [
        Case {
            name: "pattern-accepts",
            shapes_jsonld: pattern_jsonld(),
            shapes_sparql: PATTERN_SPARQL,
            triples: &[(BM1, LINK, ALLOWED)],
            expect: Expect::Accept,
        },
        Case {
            name: "pattern-rejects",
            shapes_jsonld: pattern_jsonld(),
            shapes_sparql: PATTERN_SPARQL,
            triples: &[(BM1, LINK, ELSEWHERE)],
            expect: Expect::Reject("does not match pattern"),
        },
        Case {
            name: "not-pattern-rejects",
            shapes_jsonld: not_pattern_jsonld(),
            shapes_sparql: NOT_PATTERN_SPARQL,
            triples: &[(BM1, LINK, FORBIDDEN)],
            expect: Expect::Reject("sh:not"),
        },
        Case {
            name: "not-pattern-accepts",
            shapes_jsonld: not_pattern_jsonld(),
            shapes_sparql: NOT_PATTERN_SPARQL,
            triples: &[(BM1, LINK, ALLOWED)],
            expect: Expect::Accept,
        },
    ]
}

/// [`pattern_cases`], the cases the report names, through every write path.
#[tokio::test]
async fn pattern_reads_an_iri_in_a_namespace_the_write_introduces() {
    run(&pattern_cases(), &Write::ALL).await;
}

/// A Turtle insert stages its parsed flakes directly, and a pushed commit is
/// replayed with no staging registry: each reads a value's IRI through the
/// namespaces it brings in, as the other writes do. A push carries only
/// values the shapes accept, since a commit they reject is refused on the
/// branch it is written on.
#[tokio::test]
async fn pattern_on_a_turtle_insert_and_a_pushed_commit() {
    let fluree = FlureeBuilder::memory().build_memory();
    let cases = pattern_cases();
    let mut missed = misses(&fluree, &cases, &[Write::Turtle]).await;
    let accepted: Vec<Case> = cases
        .into_iter()
        .filter(|case| matches!(case.expect, Expect::Accept))
        .collect();
    missed.extend(misses(&fluree, &accepted, &[Write::Push]).await);
    assert_no_misses(&missed);
}

/// The other places a term's text is read: the length facets, a named
/// negated shape, the logical constraints, a node shape's focus, the end of
/// a property path, `sh:nodeKind`, and an `sh:sparql` body's `STR()`.
#[tokio::test]
async fn every_text_reading_constraint_reads_an_iri_in_a_new_namespace() {
    let cases = [
        Case {
            name: "max-length-rejects",
            shapes_jsonld: link_shape(json!({"sh:maxLength": 20})),
            shapes_sparql: r"ex:LinkShape a sh:NodeShape ; sh:targetClass ex:Bookmark ;
              sh:property [ sh:path ex:link ; sh:maxLength 20 ] .",
            triples: &[(BM1, LINK, ALLOWED)],
            expect: Expect::Reject("exceeds maximum"),
        },
        Case {
            name: "min-length-accepts",
            shapes_jsonld: link_shape(json!({"sh:minLength": 20})),
            shapes_sparql: r"ex:LinkShape a sh:NodeShape ; sh:targetClass ex:Bookmark ;
              sh:property [ sh:path ex:link ; sh:minLength 20 ] .",
            triples: &[(BM1, LINK, ALLOWED)],
            expect: Expect::Accept,
        },
        Case {
            name: "not-max-length-rejects",
            shapes_jsonld: link_shape(json!({"sh:not": {"sh:maxLength": 40}})),
            shapes_sparql: r"ex:LinkShape a sh:NodeShape ; sh:targetClass ex:Bookmark ;
              sh:property [ sh:path ex:link ; sh:not [ sh:maxLength 40 ] ] .",
            triples: &[(BM1, LINK, ALLOWED)],
            expect: Expect::Reject("sh:not"),
        },
        Case {
            name: "not-named-shape-rejects",
            shapes_jsonld: json!([
                {
                    "@id": "ex:ForbiddenLink",
                    "@type": "sh:NodeShape",
                    "sh:pattern": "^http://new\\.example/forbidden/"
                },
                {
                    "@id": "ex:LinkShape",
                    "@type": "sh:NodeShape",
                    "sh:targetClass": {"@id": "ex:Bookmark"},
                    "sh:property": [{
                        "sh:path": {"@id": "ex:link"},
                        "sh:not": {"@id": "ex:ForbiddenLink"}
                    }]
                }
            ]),
            shapes_sparql: r#"ex:ForbiddenLink a sh:NodeShape ;
                sh:pattern "^http://new\\.example/forbidden/" .
              ex:LinkShape a sh:NodeShape ; sh:targetClass ex:Bookmark ;
                sh:property [ sh:path ex:link ; sh:not ex:ForbiddenLink ] ."#,
            triples: &[(BM1, LINK, FORBIDDEN)],
            expect: Expect::Reject("sh:not"),
        },
        Case {
            name: "or-accepts",
            shapes_jsonld: link_shape(json!({"sh:or": {"@list": [
                {"sh:pattern": "^http://elsewhere\\.example/"},
                {"sh:pattern": "^http://new\\.example/allowed/"}
            ]}})),
            shapes_sparql: r#"ex:LinkShape a sh:NodeShape ; sh:targetClass ex:Bookmark ;
              sh:property [ sh:path ex:link ; sh:or (
                [ sh:pattern "^http://elsewhere\\.example/" ]
                [ sh:pattern "^http://new\\.example/allowed/" ]
              ) ] ."#,
            triples: &[(BM1, LINK, ALLOWED)],
            expect: Expect::Accept,
        },
        Case {
            name: "xone-accepts",
            shapes_jsonld: link_shape(json!({"sh:xone": {"@list": [
                {"sh:pattern": "^http://new\\.example/forbidden/"},
                {"sh:pattern": "^http://new\\.example/allowed/"}
            ]}})),
            shapes_sparql: r#"ex:LinkShape a sh:NodeShape ; sh:targetClass ex:Bookmark ;
              sh:property [ sh:path ex:link ; sh:xone (
                [ sh:pattern "^http://new\\.example/forbidden/" ]
                [ sh:pattern "^http://new\\.example/allowed/" ]
              ) ] ."#,
            triples: &[(BM1, LINK, ALLOWED)],
            expect: Expect::Accept,
        },
        Case {
            name: "and-not-rejects",
            shapes_jsonld: link_shape(json!({"sh:and": {"@list": [
                {"sh:pattern": "^http://new\\.example/"},
                {"sh:not": {"sh:pattern": "^http://new\\.example/forbidden/"}}
            ]}})),
            shapes_sparql: r#"ex:LinkShape a sh:NodeShape ; sh:targetClass ex:Bookmark ;
              sh:property [ sh:path ex:link ; sh:and (
                [ sh:pattern "^http://new\\.example/" ]
                [ sh:not [ sh:pattern "^http://new\\.example/forbidden/" ] ]
              ) ] ."#,
            triples: &[(BM1, LINK, FORBIDDEN)],
            expect: Expect::Reject("sh:and"),
        },
        Case {
            name: "node-focus-pattern-accepts",
            shapes_jsonld: json!([{
                "@id": "ex:PageShape",
                "@type": "sh:NodeShape",
                "sh:targetClass": {"@id": "ex:Page"},
                "sh:pattern": "^http://new\\.example/allowed/"
            }]),
            shapes_sparql: r#"ex:PageShape a sh:NodeShape ; sh:targetClass ex:Page ;
              sh:pattern "^http://new\\.example/allowed/" ."#,
            triples: &[(ALLOWED, RDF_TYPE, "http://example.org/ns/Page")],
            expect: Expect::Accept,
        },
        Case {
            name: "node-focus-not-rejects",
            shapes_jsonld: json!([{
                "@id": "ex:PageShape",
                "@type": "sh:NodeShape",
                "sh:targetClass": {"@id": "ex:Page"},
                "sh:not": {"sh:pattern": "^http://new\\.example/forbidden/"}
            }]),
            shapes_sparql: r#"ex:PageShape a sh:NodeShape ; sh:targetClass ex:Page ;
              sh:not [ sh:pattern "^http://new\\.example/forbidden/" ] ."#,
            triples: &[(FORBIDDEN, RDF_TYPE, "http://example.org/ns/Page")],
            expect: Expect::Reject("sh:not"),
        },
        Case {
            name: "sequence-path-not-rejects",
            shapes_jsonld: json!([{
                "@id": "ex:LinkShape",
                "@type": "sh:NodeShape",
                "sh:targetClass": {"@id": "ex:Bookmark"},
                "sh:property": [{
                    "sh:path": {"@list": [{"@id": "ex:link"}, {"@id": "ex:target"}]},
                    "sh:not": {"sh:pattern": "^http://new\\.example/forbidden/"}
                }]
            }]),
            shapes_sparql: r#"ex:LinkShape a sh:NodeShape ; sh:targetClass ex:Bookmark ;
              sh:property [ sh:path ( ex:link ex:target ) ;
                sh:not [ sh:pattern "^http://new\\.example/forbidden/" ] ] ."#,
            triples: &[
                (BM1, LINK, ALLOWED),
                (ALLOWED, "http://example.org/ns/target", FORBIDDEN),
            ],
            expect: Expect::Reject("sh:not"),
        },
        Case {
            name: "node-kind-iri-accepts",
            shapes_jsonld: link_shape(json!({"sh:nodeKind": {"@id": "sh:IRI"}})),
            shapes_sparql: r"ex:LinkShape a sh:NodeShape ; sh:targetClass ex:Bookmark ;
              sh:property [ sh:path ex:link ; sh:nodeKind sh:IRI ] .",
            triples: &[(BM1, LINK, ALLOWED)],
            expect: Expect::Accept,
        },
        Case {
            name: "not-node-kind-iri-rejects",
            shapes_jsonld: link_shape(json!({"sh:not": {"sh:nodeKind": {"@id": "sh:IRI"}}})),
            shapes_sparql: r"ex:LinkShape a sh:NodeShape ; sh:targetClass ex:Bookmark ;
              sh:property [ sh:path ex:link ; sh:not [ sh:nodeKind sh:IRI ] ] .",
            triples: &[(BM1, LINK, ALLOWED)],
            expect: Expect::Reject("sh:not"),
        },
        Case {
            name: "sparql-str-rejects",
            shapes_jsonld: json!([{
                "@id": "ex:LinkShape",
                "@type": "sh:NodeShape",
                "sh:targetClass": {"@id": "ex:Bookmark"},
                "sh:sparql": {
                    "@id": "ex:LinkShape-sparql",
                    "sh:message": "forbidden link",
                    "sh:select": "SELECT $this ?value WHERE { $this <http://example.org/ns/link> ?value FILTER(STRSTARTS(STR(?value), 'http://new.example/forbidden/')) }"
                }
            }]),
            shapes_sparql: r#"ex:LinkShape a sh:NodeShape ; sh:targetClass ex:Bookmark ;
                sh:sparql ex:LinkShape-sparql .
              ex:LinkShape-sparql sh:message "forbidden link" ;
                sh:select "SELECT $this ?value WHERE { $this <http://example.org/ns/link> ?value FILTER(STRSTARTS(STR(?value), 'http://new.example/forbidden/')) }" ."#,
            triples: &[(BM1, LINK, FORBIDDEN)],
            expect: Expect::Reject("forbidden link"),
        },
        Case {
            name: "sparql-str-accepts",
            shapes_jsonld: json!([{
                "@id": "ex:LinkShape",
                "@type": "sh:NodeShape",
                "sh:targetClass": {"@id": "ex:Bookmark"},
                "sh:sparql": {
                    "@id": "ex:LinkShape-sparql",
                    "sh:message": "link outside the allowed namespace",
                    "sh:select": "SELECT $this ?value WHERE { $this <http://example.org/ns/link> ?value FILTER(!STRSTARTS(STR(?value), 'http://new.example/allowed/')) }"
                }
            }]),
            shapes_sparql: r#"ex:LinkShape a sh:NodeShape ; sh:targetClass ex:Bookmark ;
                sh:sparql ex:LinkShape-sparql .
              ex:LinkShape-sparql sh:message "link outside the allowed namespace" ;
                sh:select "SELECT $this ?value WHERE { $this <http://example.org/ns/link> ?value FILTER(!STRSTARTS(STR(?value), 'http://new.example/allowed/')) }" ."#,
            triples: &[(BM1, LINK, ALLOWED)],
            expect: Expect::Accept,
        },
    ];
    run(&cases, &Write::TWINS).await;
}

const NEW_SUBJECT: &str = "http://new.example/things/bm2";
const NEW_PREDICATE: &str = "http://new.example/vocab/extra";
const TITLE: &str = "http://example.org/ns/title";
const STATUS: &str = "http://example.org/ns/status";

fn title_shape(constraint: JsonValue) -> JsonValue {
    let mut property = json!({"sh:path": {"@id": "ex:title"}});
    for (k, v) in constraint.as_object().expect("constraint object") {
        property[k] = v.clone();
    }
    json!([{
        "@id": "ex:TitleShape",
        "@type": "sh:NodeShape",
        "sh:targetClass": {"@id": "ex:Bookmark"},
        "sh:property": [property]
    }])
}

const TITLE_PATTERN_SPARQL: &str = r#"ex:TitleShape a sh:NodeShape ; sh:targetClass ex:Bookmark ;
  sh:property [ sh:path ex:title ; sh:pattern "^allowed" ] ."#;

const TITLE_NOT_PATTERN_SPARQL: &str = r#"ex:TitleShape a sh:NodeShape ; sh:targetClass ex:Bookmark ;
  sh:property [ sh:path ex:title ; sh:not [ sh:pattern "^forbidden" ] ] ."#;

fn status_sparql_shape() -> JsonValue {
    json!([{
        "@id": "ex:PageShape",
        "@type": "sh:NodeShape",
        "sh:targetClass": {"@id": "ex:Page"},
        "sh:sparql": {
            "@id": "ex:PageShape-sparql",
            "sh:message": "blocked page",
            "sh:select": "SELECT $this WHERE { $this <http://example.org/ns/status> 'blocked' }"
        }
    }])
}

const STATUS_SPARQL: &str = r#"ex:PageShape a sh:NodeShape ; sh:targetClass ex:Page ;
    sh:sparql ex:PageShape-sparql .
  ex:PageShape-sparql sh:message "blocked page" ;
    sh:select "SELECT $this WHERE { $this <http://example.org/ns/status> 'blocked' }" ."#;

/// Controls for what a new namespace does not change: constraints that
/// compare literals or match term identity read the same whether the focus
/// node (and another predicate the write uses) is in a namespace the write
/// introduces or in one the ledger already holds.
///
/// - A string literal on a known property of a subject in a new namespace,
///   written alongside a predicate in a second new namespace, under
///   `sh:pattern` and `sh:not [ sh:pattern … ]`.
/// - An `sh:sparql` body whose triple pattern on `$this` must find the
///   staged triple of a focus node in a new namespace.
#[tokio::test]
async fn literal_and_identity_checks_on_a_subject_in_a_new_namespace() {
    let cases = [
        Case {
            name: "subject-literal-pattern-accepts",
            shapes_jsonld: title_shape(json!({"sh:pattern": "^allowed"})),
            shapes_sparql: TITLE_PATTERN_SPARQL,
            triples: &[
                (NEW_SUBJECT, RDF_TYPE, "http://example.org/ns/Bookmark"),
                (NEW_SUBJECT, TITLE, "allowed title"),
                (NEW_SUBJECT, NEW_PREDICATE, "extra value"),
            ],
            expect: Expect::Accept,
        },
        Case {
            name: "subject-literal-pattern-rejects",
            shapes_jsonld: title_shape(json!({"sh:pattern": "^allowed"})),
            shapes_sparql: TITLE_PATTERN_SPARQL,
            triples: &[
                (NEW_SUBJECT, RDF_TYPE, "http://example.org/ns/Bookmark"),
                (NEW_SUBJECT, TITLE, "forbidden title"),
                (NEW_SUBJECT, NEW_PREDICATE, "extra value"),
            ],
            expect: Expect::Reject("does not match pattern"),
        },
        Case {
            name: "subject-literal-not-pattern-rejects",
            shapes_jsonld: title_shape(json!({"sh:not": {"sh:pattern": "^forbidden"}})),
            shapes_sparql: TITLE_NOT_PATTERN_SPARQL,
            triples: &[
                (NEW_SUBJECT, RDF_TYPE, "http://example.org/ns/Bookmark"),
                (NEW_SUBJECT, TITLE, "forbidden title"),
                (NEW_SUBJECT, NEW_PREDICATE, "extra value"),
            ],
            expect: Expect::Reject("sh:not"),
        },
        Case {
            name: "subject-literal-not-pattern-accepts",
            shapes_jsonld: title_shape(json!({"sh:not": {"sh:pattern": "^forbidden"}})),
            shapes_sparql: TITLE_NOT_PATTERN_SPARQL,
            triples: &[
                (NEW_SUBJECT, RDF_TYPE, "http://example.org/ns/Bookmark"),
                (NEW_SUBJECT, TITLE, "allowed title"),
                (NEW_SUBJECT, NEW_PREDICATE, "extra value"),
            ],
            expect: Expect::Accept,
        },
        Case {
            name: "sparql-this-match-rejects",
            shapes_jsonld: status_sparql_shape(),
            shapes_sparql: STATUS_SPARQL,
            triples: &[
                (NEW_SUBJECT, RDF_TYPE, "http://example.org/ns/Page"),
                (NEW_SUBJECT, STATUS, "blocked"),
            ],
            expect: Expect::Reject("blocked page"),
        },
        Case {
            name: "sparql-this-match-accepts",
            shapes_jsonld: status_sparql_shape(),
            shapes_sparql: STATUS_SPARQL,
            triples: &[
                (NEW_SUBJECT, RDF_TYPE, "http://example.org/ns/Page"),
                (NEW_SUBJECT, STATUS, "open"),
            ],
            expect: Expect::Accept,
        },
    ];
    run(&cases, &Write::ALL).await;
}
