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
             b:b2 b:tag \"a2\" ; b:kind 2 ; b:note \"an2\" .
             b:b1 a:code \"c1\"^^a:Code . b:b2 a:code \"c2\"^^a:Code ."
        ),
    )
    .await;
    insert_turtle(
        &fluree,
        BETA,
        &format!(
            "@prefix b: <{B}> .
             b:b1 b:tag \"t1\" ; b:rank 11 ; b:note \"n1\" ; b:near b:b2 ; b:title \"rust guide\" .
             b:b2 b:tag \"t2\" ; b:rank 12 ; b:note \"n2\" ; b:near b:b1 ; b:title \"rust notes\" .
             b:b2 b:far b:lone ."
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
    for word in select.split_whitespace().filter(|w| *w != "DISTINCT") {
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

/// Index both ledgers, and drop the handles cached before it: a query right
/// after would read through one of those, without the index.
async fn index_both(fluree: &MemoryFluree) {
    for id in [ALPHA, BETA] {
        build_and_publish_index(fluree, id).await;
        fluree.disconnect_ledger(id).await;
    }
}

/// Run `checks` over the ledgers unindexed and then indexed.
async fn each_state(checks: &[(&str, String, Vec<Vec<String>>)]) {
    each_state_of(&seed().await, checks).await;
}

async fn each_state_of(fluree: &MemoryFluree, checks: &[(&str, String, Vec<Vec<String>>)]) {
    for indexed in [false, true] {
        if indexed {
            index_both(fluree).await;
        }
        let wrong: Vec<String> = {
            let mut wrong = Vec::new();
            for (what, sparql, expected) in checks {
                let got = rows(fluree, sparql).await;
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
            index_both(&fluree).await;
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
            index_both(&fluree).await;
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
            index_both(&fluree).await;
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

/// A term a block over the other ledger binds meets the default graph's terms
/// wherever the two are compared: grouped, deduplicated, filtered, joined by
/// a VALUES, an OPTIONAL or a MINUS, copied by a BIND, and read as a string.
/// Once the default graph is read through its own index its rows bind its own
/// ids, and the block's rows reach it from a ledger that codes the namespace
/// differently: each surface must meet the two by IRI, never by the other
/// ledger's code (which names `alpha`'s decoys here).
#[tokio::test]
async fn terms_a_block_binds_meet_the_default_graph_by_iri() {
    let checks = vec![
        (
            "rows of both scopes grouped",
            dataset(
                &format!("{{ ?s b:tag ?t }} UNION {{ GRAPH <{BETA}> {{ ?s b:tag ?t }} }}"),
                "?s (COUNT(?t) AS ?n)",
            ) + " GROUP BY ?s",
            table(&[&["b:b1", "2"], &["b:b2", "2"]]),
        ),
        (
            "rows of both scopes deduplicated",
            dataset(
                &format!("{{ ?s b:tag ?t }} UNION {{ GRAPH <{BETA}> {{ ?s b:rank ?r }} }}"),
                "?s",
            ) + " GROUP BY ?s",
            table(&[&["b:b1"], &["b:b2"]]),
        ),
        (
            "a filter comparing terms of both scopes",
            dataset(
                &format!("?x b:kind ?k . GRAPH <{BETA}> {{ ?y b:rank ?r }} FILTER(?x = ?y)"),
                "?x ?k ?r",
            ),
            table(&[&["b:b1", "1", "11"], &["b:b2", "2", "12"]]),
        ),
        (
            "a VALUES over a block's subjects",
            dataset(
                &format!("GRAPH <{BETA}> {{ ?s b:rank ?r }} VALUES ?s {{ b:b2 a:b2 }}"),
                "?s ?r",
            ),
            table(&[&["b:b2", "12"]]),
        ),
        (
            "an OPTIONAL block",
            dataset(
                &format!("?s b:kind ?k OPTIONAL {{ GRAPH <{BETA}> {{ ?s b:near ?o }} }}"),
                "?s ?k ?o",
            ),
            table(&[&["b:b1", "1", "b:b2"], &["b:b2", "2", "b:b1"]]),
        ),
        (
            "a default pattern on an OPTIONAL block's object",
            dataset(
                &format!(
                    "?s b:kind ?k OPTIONAL {{ GRAPH <{BETA}> {{ ?s b:near ?o }} }} ?o b:note ?n"
                ),
                "?s ?o ?n",
            ),
            table(&[&["b:b1", "b:b2", "an2"], &["b:b2", "b:b1", "an1"]]),
        ),
        (
            "a MINUS of a block",
            dataset(
                &format!("?s b:kind ?k MINUS {{ GRAPH <{BETA}> {{ ?s b:near b:b1 }} }}"),
                "?s ?k",
            ),
            table(&[&["b:b1", "1"]]),
        ),
        (
            "a subquery of a block",
            dataset(
                &format!(
                    "?s b:kind ?k {{ SELECT ?s WHERE {{ GRAPH <{BETA}> {{ ?s b:near b:b1 }} }} LIMIT 10 }}"
                ),
                "?s ?k",
            ),
            table(&[&["b:b2", "2"]]),
        ),
        (
            "a BIND copying a block's term out",
            dataset(
                &format!("GRAPH <{BETA}> {{ ?s b:near ?o BIND(?o AS ?p) }} ?p b:tag ?t"),
                "?s ?p ?t",
            ),
            table(&[&["b:b1", "b:b2", "a2"], &["b:b2", "b:b1", "a1"]]),
        ),
        (
            "a block's subject as a string",
            dataset(
                &format!("GRAPH <{BETA}> {{ ?s b:rank ?r }} BIND(STR(?s) AS ?str)"),
                "?str ?r",
            ),
            table(&[&["b:b1", "11"], &["b:b2", "12"]]),
        ),
        (
            "an EXISTS over a block, from the default graph",
            dataset(
                &format!(
                    "?s b:note ?n FILTER EXISTS {{ GRAPH <{BETA}> {{ ?s b:near ?o . ?o b:rank 12 }} }}"
                ),
                "?s ?n",
            ),
            table(&[&["b:b1", "an1"]]),
        ),
        (
            "a block's object grouped with the default graph's",
            dataset(
                &format!("{{ ?s a:near ?o }} UNION {{ GRAPH <{BETA}> {{ ?s b:near ?o }} }}"),
                "?o (COUNT(?s) AS ?n)",
            ) + " GROUP BY ?o",
            table(&[&["a:b2", "1"], &["b:b1", "1"], &["b:b2", "1"]]),
        ),
    ];
    each_state(&checks).await;
}

/// An IRI only the other ledger holds meets the default graph's constant for
/// it: a block over that ledger binds it, a VALUES in the default graph names
/// it, and grouping or joining the two finds one term. Over the indexed
/// ledgers the default graph holds the primary's terms and the block's IRI is
/// brought into them as it leaves (`into_primary_terms`), which the constant
/// is coded in; the base answered two groups.
///
/// Indexed only: over an unindexed primary the default graph still holds
/// namespace-neutral terms, where the VALUES constant stays the primary's
/// code beside the block's IRI and the two group apart, as before this
/// change.
#[tokio::test]
async fn an_iri_only_another_ledger_holds_meets_its_default_graph_constant() {
    let checks = vec![
        (
            "an IRI only the other ledger holds, grouped with its constant",
            dataset(
                &format!(
                    "{{ VALUES ?x {{ b:lone }} }} UNION {{ GRAPH <{BETA}> {{ ?s b:far ?x }} }}"
                ),
                "?x (COUNT(*) AS ?n)",
            ) + " GROUP BY ?x",
            table(&[&["b:lone", "2"]]),
        ),
        (
            "an IRI only the other ledger holds, joined with its constant",
            dataset(
                &format!("GRAPH <{BETA}> {{ ?s b:far ?x }} VALUES ?x {{ b:lone }}"),
                "?s ?x",
            ),
            table(&[&["b:b2", "b:lone"]]),
        ),
    ];
    let fluree = seed().await;
    build_and_publish_index(&fluree, ALPHA).await;
    build_and_publish_index(&fluree, BETA).await;
    for (what, sparql, expected) in &checks {
        let got = rows(&fluree, sparql).await;
        assert_eq!(got.as_ref(), Ok(expected), "{what}\n{sparql}");
    }
}

/// A block over the other ledger that runs once over a batch of parent rows
/// carries their columns through its inner plan: a parent literal whose
/// datatype `alpha` codes where `beta` codes another namespace leaves the
/// block with the datatype it came in with, and the block's own rows with
/// theirs.
#[tokio::test]
async fn a_batched_block_keeps_its_parent_rows_terms() {
    let checks = vec![
        (
            "a parent literal's custom datatype, through a block",
            dataset(
                &format!(
                    // The block reads `?x`, which keeps it after the pattern
                    // binding it (it answers nothing placed first), so `?x`
                    // passes through it; the sub-select keeps the BIND after.
                    "{{ SELECT ?s ?x ?r WHERE {{
                         ?s a:code ?x . GRAPH <{BETA}> {{ ?s b:rank ?r FILTER(BOUND(?x)) }}
                     }} }}
                     BIND(DATATYPE(?x) AS ?dt)"
                ),
                "?s ?x ?dt ?r",
            ),
            table(&[
                &["b:b1", "c1", "a:Code", "11"],
                &["b:b2", "c2", "a:Code", "12"],
            ]),
        ),
        (
            "a parent literal compared inside the block",
            dataset(
                &format!(
                    "?s a:code ?x . GRAPH <{BETA}> {{ ?s b:rank ?r FILTER(DATATYPE(?x) = a:Code) }}"
                ),
                "?s ?r",
            ),
            table(&[&["b:b1", "11"], &["b:b2", "12"]]),
        ),
    ];
    each_state(&checks).await;
}

/// A block run once over its parent batch hands each parent row on as it
/// came in, as the per-row block does: its seed is stamped for the block's
/// scope, and in a namespace-neutral outer scope (an unindexed primary, or a
/// default graph merging ledgers) the stamped `IriMatch` and the raw `Sid` it
/// came from are two terms to a grouping. The same IRI from the block's
/// branch and from a branch with no block is one group, on both surfaces.
#[tokio::test]
async fn a_batched_block_hands_on_its_parent_rows_as_they_came_in() {
    let grouped = |from: &str| {
        format!(
            "PREFIX a: <{A}> PREFIX b: <{B}>
             SELECT ?x (COUNT(*) AS ?n) {from} FROM NAMED <{BETA}>
             WHERE {{ {{ VALUES ?x {{ a:b1 }} GRAPH <{BETA}> {{ ?s b:rank ?r }} }}
                      UNION {{ VALUES ?x {{ a:b1 }} }} }}
             GROUP BY ?x"
        )
    };
    let one_group = table(&[&["a:b1", "3"]]);
    each_state(&[
        (
            "a parent IRI through a block, beside the default graph",
            grouped(&format!("FROM <{ALPHA}>")),
            one_group.clone(),
        ),
        (
            "a parent IRI through a block, beside a default graph merging ledgers",
            grouped(&format!("FROM <{ALPHA}> FROM <{BETA}>")),
            one_group,
        ),
    ])
    .await;

    let fluree = seed().await;
    for indexed in [false, true] {
        if indexed {
            index_both(&fluree).await;
        }
        for from in [json!(ALPHA), json!([ALPHA, BETA])] {
            let x = json!(["values", ["?x", [{"@id": "a:b1"}]]]);
            let got = fluree
                .query_from()
                .jsonld(&json!({
                    "@context": {"a": A, "b": B},
                    "from": from,
                    "fromNamed": [BETA],
                    "selectDistinct": ["?x"],
                    "where": [["union",
                        [x, ["graph", BETA, {"@id": "?s", "b:rank": "?r"}]],
                        [x]
                    ]]
                }))
                .execute_formatted()
                .await
                .expect("JSON-LD union");
            let rows = got.as_array().map(Vec::len);
            assert!(
                rows == Some(1) && got.to_string().contains("a:b1"),
                "indexed {indexed}, from {from}: one distinct a:b1, got {got}"
            );
        }
    }
}

/// An IRI the primary ledger holds nowhere has no id there, yet it is one term
/// in every form a dataset binds it in: a graph's name, a VALUES cell, a
/// minted IRI, and what a block over the other ledger hands on. `alpha` codes
/// the namespace of `b:lone` and has none for `new.example` or a graph's name.
#[tokio::test]
async fn an_iri_only_the_other_ledger_holds_is_one_term_in_every_form() {
    let fluree = seed().await;
    insert_turtle(
        &fluree,
        BETA,
        &format!(
            "@prefix b: <{B}> . <{BETA}> b:hidden true .
             b:lone b:blocked true . <http://new.example/n1> b:blocked true ."
        ),
    )
    .await;
    let blocked = format!("GRAPH <{BETA}> {{ ?x b:blocked true }}");
    let minted = "BIND(IRI(CONCAT(\"http://new.example/\", \"n1\")) AS ?x)";
    let named = "GRAPH ?g { ?s b:rank 11 }";
    let hidden = format!("GRAPH <{BETA}> {{ ?g b:hidden true }}");
    let checks = vec![
        (
            "a graph's name, by MINUS",
            dataset(&format!("{named} MINUS {{ {hidden} }}"), "?g"),
            table(&[]),
        ),
        (
            "a graph's name, by DISTINCT",
            dataset(
                &format!("{{ {named} }} UNION {{ {hidden} }}"),
                "DISTINCT ?g",
            ),
            table(&[&[BETA]]),
        ),
        (
            "VALUES cells, by MINUS",
            dataset(
                &format!(
                    "VALUES ?x {{ b:lone <http://new.example/n1> a:b1 }} MINUS {{ {blocked} }}"
                ),
                "?x",
            ),
            table(&[&["a:b1"]]),
        ),
        (
            "VALUES cells, by EXISTS",
            dataset(
                &format!("VALUES ?x {{ b:lone a:b1 }} FILTER EXISTS {{ {blocked} }}"),
                "?x",
            ),
            table(&[&["b:lone"]]),
        ),
        (
            "VALUES cells, grouped",
            dataset(
                &format!("{{ VALUES ?x {{ b:lone }} }} UNION {{ {blocked} }}"),
                "?x (COUNT(*) AS ?n)",
            ) + " GROUP BY ?x",
            table(&[&["b:lone", "2"], &["http://new.example/n1", "1"]]),
        ),
        (
            "a minted IRI, by DISTINCT",
            dataset(
                &format!("{{ {minted} }} UNION {{ {blocked} }}"),
                "DISTINCT ?x",
            ),
            table(&[&["b:lone"], &["http://new.example/n1"]]),
        ),
        (
            "a minted IRI, by MINUS",
            dataset(&format!("{minted} MINUS {{ {blocked} }}"), "?x"),
            table(&[]),
        ),
    ];
    each_state_of(&fluree, &checks).await;

    // The JSON-LD surface, over the ledgers as they are now, indexed.
    let got = fluree
        .query_from()
        .jsonld(&json!({
            "@context": {"a": A, "b": B},
            "from": ALPHA,
            "fromNamed": [BETA],
            "select": ["?x"],
            "where": [
                ["values", ["?x", [{"@id": "b:lone"}, {"@id": "a:b1"}]]],
                ["minus", ["graph", BETA, {"@id": "?x", "b:blocked": true}]]
            ]
        }))
        .execute_formatted()
        .await
        .expect("JSON-LD MINUS");
    assert_eq!(got, json!([["a:b1"]]));
}
