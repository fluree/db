//! A term carried from one ledger into another is read by its IRI, never by
//! the encoding of the ledger it came from.
//!
//! The two ledgers give the namespaces colliding codes: what `beta` codes as
//! `http://beta.example/b1` decodes in `alpha` as `http://alpha.example/b1`,
//! which `alpha` also holds, with other values. A reader that takes a carried
//! term's home encoding for its own then answers with the decoy rather than
//! with nothing.

use crate::support::{build_and_publish_index, MemoryFluree};
use fluree_db_api::{Bm25CreateConfig, FlureeBuilder, FormatterConfig};
use fluree_db_query::analyze::QueryProfile;
use serde_json::{json, Value as JsonValue};

const A: &str = "http://alpha.example/";
const B: &str = "http://beta.example/";
const ALPHA: &str = "xl-enc-alpha:main";
const BETA: &str = "xl-enc-beta:main";

async fn insert_turtle(fluree: &MemoryFluree, id: &str, ttl: &str) {
    fluree
        .graph(id)
        .transact()
        .insert_turtle(ttl)
        .commit()
        .await
        .unwrap_or_else(|e| panic!("insert into {id}: {e}"));
}

/// `alpha` codes `alpha.example` first and `beta.example` third; `beta` codes
/// `beta.example` first. Both describe `b1` and `b2`, and `alpha` the decoys.
async fn seed() -> MemoryFluree {
    let fluree = FlureeBuilder::memory().build_memory();
    for id in [ALPHA, BETA] {
        fluree.create_ledger(id).await.expect("create");
    }
    insert_turtle(
        &fluree,
        ALPHA,
        &format!(
            "@prefix a: <{A}> . @prefix f: <http://filler.example/> . @prefix b: <{B}> .
             a:b1 a:tag \"decoy1\" ; a:kind 91 ; a:note \"dn1\" ; a:rank 81 ; a:near a:b2 .
             a:b2 a:tag \"decoy2\" ; a:kind 92 ; a:note \"dn2\" ; a:rank 82 .
             f:x f:y 0 .
             b:b1 b:tag \"a1\" ; b:kind 1 ; b:note \"an1\" .
             b:b2 b:tag \"a2\" ; b:kind 2 ; b:note \"an2\" ."
        ),
    )
    .await;
    insert_turtle(
        &fluree,
        BETA,
        &format!(
            "@prefix b: <{B}> .
             b:b1 b:tag \"t1\" ; b:rank 11 ; b:note \"n1\" ; b:near b:b2 ; b:title \"rust guide\" .
             b:b2 b:tag \"t2\" ; b:rank 12 ; b:note \"n2\" ; b:near b:b1 ; b:title \"rust notes\" ."
        ),
    )
    .await;
    let code = |id: &'static str, iri: String| {
        let fluree = &fluree;
        async move {
            let view = fluree.db(id).await.expect("view");
            view.snapshot
                .encode_iri(&iri)
                .expect("a code")
                .namespace_code
        }
    };
    assert_eq!(
        code(BETA, format!("{B}b1")).await,
        code(ALPHA, format!("{A}b1")).await,
        "the codes collide: beta's `{B}` is alpha's `{A}`"
    );
    fluree
}

/// The rows of `sparql`, each a list of values in projection order, sorted;
/// its error, when it fails.
async fn rows(fluree: &MemoryFluree, sparql: &str) -> Result<Vec<Vec<String>>, String> {
    let result = fluree
        .query_from()
        .sparql(sparql)
        .format(FormatterConfig::sparql_json())
        .execute_formatted()
        .await
        .map_err(|e| e.to_string())?;
    // Each projected variable, or the one an `(expression AS ?v)` names.
    let select = sparql
        .split_once("SELECT")
        .and_then(|(_, rest)| rest.split_once("FROM"))
        .expect("a projection")
        .0;
    let mut vars: Vec<String> = Vec::new();
    let mut depth = 0;
    let mut last = String::new();
    for word in select.split_whitespace() {
        depth += word.matches('(').count() as i32 - word.matches(')').count() as i32;
        if let Some((_, name)) = word.rsplit_once('?') {
            last = name.trim_end_matches(')').to_string();
        }
        if depth == 0 {
            vars.push(last.clone());
        }
    }
    let text = |v: &JsonValue| {
        let value = v["value"].as_str().unwrap_or_default();
        value.replace(B, "b:").replace(A, "a:")
    };
    let mut rows: Vec<Vec<String>> = result["results"]["bindings"]
        .as_array()
        .expect("bindings")
        .iter()
        .map(|b| vars.iter().map(|v| text(&b[v.as_str()])).collect())
        .collect();
    rows.sort();
    Ok(rows)
}

fn table(cells: &[&[&str]]) -> Vec<Vec<String>> {
    cells
        .iter()
        .map(|row| row.iter().map(ToString::to_string).collect())
        .collect()
}

/// Run `checks` over the ledgers unindexed and then indexed.
async fn each_state(checks: &[(&str, String, Vec<Vec<String>>)]) {
    let fluree = seed().await;
    for indexed in [false, true] {
        if indexed {
            build_and_publish_index(&fluree, ALPHA).await;
            build_and_publish_index(&fluree, BETA).await;
        }
        let wrong: Vec<String> = {
            let mut wrong = Vec::new();
            for (what, sparql, expected) in checks {
                let got = rows(&fluree, sparql).await;
                if got.as_ref() != Ok(expected) {
                    wrong.push(format!("{what}: {got:?}, expected {expected:?}\n{sparql}"));
                }
            }
            wrong
        };
        assert!(wrong.is_empty(), "indexed {indexed}:\n{}", wrong.join("\n"));
    }
}

fn dataset(body: &str, select: &str) -> String {
    format!(
        "PREFIX a: <{A}> PREFIX b: <{B}>
         SELECT {select} FROM <{ALPHA}> FROM NAMED <{BETA}> WHERE {{ {body} }}"
    )
}

/// A star reads a carried subject by its IRI: driven from the block, driving
/// it, and as a union of both ledgers' facts.
#[tokio::test]
async fn a_star_over_carried_subjects_reads_them_by_iri() {
    let checks = vec![
        (
            "a star in the block",
            dataset(
                &format!("GRAPH <{BETA}> {{ ?s b:tag ?t ; b:rank ?r ; b:note ?n }}"),
                "?s ?t ?r ?n",
            ),
            table(&[&["b:b1", "t1", "11", "n1"], &["b:b2", "t2", "12", "n2"]]),
        ),
        (
            "a default star on the block's subjects",
            dataset(
                &format!("GRAPH <{BETA}> {{ ?s b:rank ?r }} ?s b:tag ?t ; b:kind ?k ; b:note ?n ."),
                "?s ?r ?t ?k ?n",
            ),
            table(&[
                &["b:b1", "11", "a1", "1", "an1"],
                &["b:b2", "12", "a2", "2", "an2"],
            ]),
        ),
        (
            "a block star on the default graph's subjects",
            dataset(
                &format!(
                    "?s b:kind 2 ; b:tag ?t . GRAPH <{BETA}> {{ ?s b:tag ?u ; b:rank ?r ; b:note ?n }}"
                ),
                "?s ?t ?u ?r ?n",
            ),
            table(&[&["b:b2", "a2", "t2", "12", "n2"]]),
        ),
        (
            "a star over the union of both ledgers",
            format!(
                "PREFIX b: <{B}> SELECT ?s ?t ?r ?k FROM <{ALPHA}> FROM <{BETA}>
                 WHERE {{ ?s b:tag ?t ; b:rank ?r ; b:kind ?k }}"
            ),
            table(&[
                &["b:b1", "a1", "11", "1"],
                &["b:b1", "t1", "11", "1"],
                &["b:b2", "a2", "12", "2"],
                &["b:b2", "t2", "12", "2"],
            ]),
        ),
        (
            "a carried object driving",
            dataset(
                &format!("GRAPH <{BETA}> {{ ?s b:near ?o }} ?o b:tag ?t ; b:kind ?k ; b:note ?n ."),
                "?s ?o ?t ?k",
            ),
            table(&[&["b:b1", "b:b2", "a2", "2"], &["b:b2", "b:b1", "a1", "1"]]),
        ),
    ];
    each_state(&checks).await;
}

/// A property join keys a subject both ledgers describe by its IRI. Asserted
/// to run: over ledgers this small another plan would answer the same.
#[tokio::test]
async fn a_property_join_over_both_ledgers_keys_subjects_by_iri() {
    let fluree = seed().await;
    let sparql = format!(
        "PREFIX b: <{B}> SELECT ?s ?t ?r FROM <{ALPHA}> FROM <{BETA}>
         WHERE {{ ?s b:kind 2 ; b:tag ?t ; b:rank ?r }}"
    );
    for indexed in [false, true] {
        if indexed {
            build_and_publish_index(&fluree, ALPHA).await;
            build_and_publish_index(&fluree, BETA).await;
        }
        let profile = QueryProfile::new();
        let got = profile.scope(rows(&fluree, &sparql)).await;
        assert_eq!(
            got,
            Ok(table(&[&["b:b2", "a2", "12"], &["b:b2", "t2", "12"]])),
            "indexed {indexed}"
        );
        let report = profile.report();
        assert!(
            report.to_string().contains("PropertyJoinOperator"),
            "indexed {indexed}: {report:#}"
        );
    }
}

/// The JSON-LD twin of the star over the block's subjects.
#[tokio::test]
async fn a_jsonld_star_over_carried_subjects_reads_them_by_iri() {
    let fluree = seed().await;
    for indexed in [false, true] {
        if indexed {
            build_and_publish_index(&fluree, ALPHA).await;
            build_and_publish_index(&fluree, BETA).await;
        }
        let got = fluree
            .query_from()
            .jsonld(&json!({
                "@context": {"b": B},
                "from": ALPHA,
                "fromNamed": [BETA],
                "select": ["?s", "?r", "?t", "?k"],
                "where": [
                    ["graph", BETA, {"@id": "?s", "b:rank": "?r"}],
                    {"@id": "?s", "b:tag": "?t", "b:kind": "?k"}
                ],
                "orderBy": ["?s"]
            }))
            .execute_formatted()
            .await
            .expect("JSON-LD star");
        assert_eq!(
            got,
            json!([["b:b1", 11, "a1", 1], ["b:b2", 12, "a2", 2]]),
            "indexed {indexed}"
        );
    }
}

/// A search hit carries its IRI from the ledger the index covers, and joins
/// the queried ledger's facts by it, through the batched lanes too.
#[tokio::test]
async fn a_search_hit_from_another_ledger_joins_by_iri() {
    let fluree = seed().await;
    let index = fluree
        .create_full_text_index(Bm25CreateConfig::new(
            "xl-enc-search",
            BETA,
            json!({
                "@context": {"b": B},
                "where": [{"@id": "?x", "b:title": "?title"}],
                "select": {"?x": ["@id", "b:title"]}
            }),
        ))
        .await
        .expect("a search index over beta");
    for indexed in [false, true] {
        if indexed {
            build_and_publish_index(&fluree, ALPHA).await;
            build_and_publish_index(&fluree, BETA).await;
        }
        for from in [
            json!({"from": ALPHA}),
            json!({"from": ALPHA, "fromNamed": [BETA]}),
        ] {
            let mut query = json!({
                "@context": {"b": B, "f": "https://ns.flur.ee/db#"},
                "where": [
                    {
                        "f:graphSource": &index.graph_source_id,
                        "f:searchText": "rust",
                        "f:searchLimit": 10,
                        "f:searchResult": {"f:resultId": "?doc"}
                    },
                    {"@id": "?doc", "b:tag": "?t", "b:kind": "?k"}
                ],
                "select": ["?doc", "?t", "?k"],
                "orderBy": ["?doc"]
            });
            for (key, value) in from.as_object().expect("dataset keys") {
                query[key] = value.clone();
            }
            let got = fluree
                .query_from()
                .jsonld(&query)
                .execute_formatted()
                .await
                .expect("a search joined with the queried ledger");
            assert_eq!(
                got,
                json!([["b:b1", "a1", 1], ["b:b2", "a2", 2]]),
                "indexed {indexed}: {from}"
            );
        }
    }
}
