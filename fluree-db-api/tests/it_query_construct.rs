//! CONSTRUCT integration tests
//!

use crate::support;
use fluree_db_api::{FlureeBuilder, LedgerState};
use serde_json::{json, Map, Value as JsonValue};

fn context_people() -> JsonValue {
    json!({
        // Allow un-prefixed terms like "label"/"name"/"config"/"date"
        "@vocab": "http://example.org/",
        "person": "http://example.org/Person#",
        "ex": "http://example.org/",
        "foaf": "http://xmlns.com/foaf/0.1/",
        "schema": "http://schema.org/"
    })
}

fn people_data() -> JsonValue {
    json!([
        {"@id":"ex:jdoe","@type":"ex:Person","person:handle":"jdoe","person:fullName":"Jane Doe","person:favNums":[3,7,42,99]},
        {"@id":"ex:bbob","@type":"ex:Person","person:handle":"bbob","person:fullName":"Billy Bob","person:friend":{"@id":"ex:jbob"},"person:favNums":[23]},
        {"@id":"ex:jbob","@type":"ex:Person","person:handle":"jbob","person:friend":{"@id":"ex:fbueller"},"person:fullName":"Jenny Bob","person:favNums":[8,6,7,5,3,0,9]},
        {"@id":"ex:fbueller","@type":"ex:Person","person:handle":"dankeshön","person:fullName":"Ferris Bueller"},
        {"@id":"ex:alice","foaf:givenname":"Alice","foaf:family_name":"Hacker"},
        {"@id":"ex:bob","foaf:firstname":"Bob","foaf:surname":"Hacker"},
        {"@id":"ex:fran",
         "name":{"@value":"Francois","@language":"fr"},
         // Rust transact currently supports @json values only when @value is a string.
         // Expected CONSTRUCT output also stringifies the JSON.
         "config":{"@type":"@json","@value":"{\"paths\":[\"dev\",\"src\"]}"},
         "date":{"@value":"2020-10-20","@type":"http://www.w3.org/2001/XMLSchema#date"}}
    ])
}

async fn seed_people() -> (fluree_db_api::Fluree, LedgerState) {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "it/construct:people";

    let ledger0 = fluree
        .create_ledger(ledger_id)
        .await
        .expect("create ledger");

    let tx = json!({
        "@context": context_people(),
        "@graph": people_data()
    });

    let committed = fluree.insert(ledger0, &tx).await.expect("insert people");
    (fluree, committed.ledger)
}

fn normalize_construct(mut v: JsonValue) -> JsonValue {
    // Sort @graph entries by @id and sort any array values for stable comparison.
    let obj = v
        .as_object_mut()
        .expect("construct result must be an object");
    if let Some(JsonValue::Array(graph)) = obj.get_mut("@graph") {
        for node in graph.iter_mut() {
            if let JsonValue::Object(m) = node {
                for (_k, vv) in m.iter_mut() {
                    if let JsonValue::Array(arr) = vv {
                        arr.sort_by_key(std::string::ToString::to_string);
                    }
                }
            }
        }
        graph.sort_by(|a, b| {
            let aid = a.get("@id").and_then(|x| x.as_str()).unwrap_or("");
            let bid = b.get("@id").and_then(|x| x.as_str()).unwrap_or("");
            aid.cmp(bid)
        });
    }
    v
}

#[tokio::test]
async fn construct_basic() {
    let (fluree, ledger) = seed_people().await;
    let ctx = context_people();

    let query = json!({
        "@context": ctx,
        "where": [{"@id":"?s","person:fullName":"?fullName"}],
        "construct": [{"@id":"?s","label":"?fullName"}]
    });

    let result = support::query_jsonld(&fluree, &ledger, &query)
        .await
        .expect("query");
    let actual = normalize_construct(result.to_construct(&ledger.snapshot).expect("to_construct"));

    let expected = normalize_construct(json!({
        "@context": ctx,
        "@graph": [
            {"@id":"ex:bbob","label":["Billy Bob"]},
            {"@id":"ex:fbueller","label":["Ferris Bueller"]},
            {"@id":"ex:jbob","label":["Jenny Bob"]},
            {"@id":"ex:jdoe","label":["Jane Doe"]}
        ]
    }));

    assert_eq!(actual, expected);
}

#[tokio::test]
async fn construct_no_prefix_context_full_iris() {
    // We prefer explicit contexts.
    // This variant uses an empty @context and full IRIs in WHERE/CONSTRUCT.
    let (fluree, ledger) = seed_people().await;

    let query = json!({
        "@context": {},
        "where": [{"@id":"?s","http://example.org/Person#fullName":"?fullName"}],
        "construct": [{"@id":"?s","http://example.org/label":"?fullName"}]
    });

    let result = support::query_jsonld(&fluree, &ledger, &query)
        .await
        .expect("query");
    let actual = normalize_construct(result.to_construct(&ledger.snapshot).expect("to_construct"));

    let expected = normalize_construct(json!({
        "@context": {},
        "@graph": [
            {"@id":"http://example.org/bbob","http://example.org/label":["Billy Bob"]},
            {"@id":"http://example.org/fbueller","http://example.org/label":["Ferris Bueller"]},
            {"@id":"http://example.org/jbob","http://example.org/label":["Jenny Bob"]},
            {"@id":"http://example.org/jdoe","http://example.org/label":["Jane Doe"]}
        ]
    }));

    assert_eq!(actual, expected);
}

#[tokio::test]
async fn construct_multiple_clauses() {
    let (fluree, ledger) = seed_people().await;

    // Include "id" aliasing for @id
    let mut ctx_map: Map<String, JsonValue> = context_people()
        .as_object()
        .expect("context object")
        .clone();
    ctx_map.insert("id".to_string(), JsonValue::String("@id".to_string()));
    let ctx = JsonValue::Object(ctx_map);

    let query = json!({
        "@context": ctx,
        "where": [
            {"@id":"?s","person:fullName":"?fullName"},
            {"@id":"?s","person:favNums":"?num"}
        ],
        "construct": [
            {"@id":"?s","name":"?fullName"},
            {"@id":"?s","num":"?num"}
        ]
    });

    let result = support::query_jsonld(&fluree, &ledger, &query)
        .await
        .expect("query");
    let actual = normalize_construct(result.to_construct(&ledger.snapshot).expect("to_construct"));

    let expected = normalize_construct(json!({
        "@context": ctx,
        "@graph": [
            {"@id":"ex:bbob","name":["Billy Bob"],"num":[23]},
            {"@id":"ex:jbob","name":["Jenny Bob"],"num":[0,3,5,6,7,8,9]},
            {"@id":"ex:jdoe","name":["Jane Doe"],"num":[3,7,42,99]}
        ]
    }));

    assert_eq!(actual, expected);
}

#[tokio::test]
async fn construct_multiple_clauses_different_subjects() {
    let (fluree, ledger) = seed_people().await;
    let ctx = context_people();

    let query = json!({
        "@context": ctx,
        "where": [
            {"@id":"?s","person:fullName":"?fullName"},
            {"@id":"?s","person:friend":"?friend"},
            {"@id":"?friend","person:fullName":"?friendName"},
            {"@id":"?friend","person:favNums":"?friendNum"}
        ],
        "construct": [
            {"@id":"?s","myname":"?fullName"},
            {"@id":"?s","friendname":"?friendName"},
            {"@id":"?friend","name":"?friendName"},
            {"@id":"?friend","num":"?friendNum"}
        ]
    });

    let result = support::query_jsonld(&fluree, &ledger, &query)
        .await
        .expect("query");
    let actual = normalize_construct(result.to_construct(&ledger.snapshot).expect("to_construct"));

    let expected = normalize_construct(json!({
        "@context": ctx,
        "@graph": [
            {"@id":"ex:bbob","myname":["Billy Bob"],"friendname":["Jenny Bob"]},
            {"@id":"ex:jbob","name":["Jenny Bob"],"num":[0,3,5,6,7,8,9]}
        ]
    }));

    assert_eq!(actual, expected);
}

#[tokio::test]
async fn construct_at_type_values_are_unwrapped() {
    let (fluree, ledger) = seed_people().await;
    let ctx = context_people();

    let query = json!({
        "@context": ctx,
        "where": [{"@id":"?s","@type":"?o"}],
        "construct": [{"@id":"?s","@type":"?o"}]
    });

    let result = support::query_jsonld(&fluree, &ledger, &query)
        .await
        .expect("query");
    let actual = normalize_construct(result.to_construct(&ledger.snapshot).expect("to_construct"));

    // Only the 4 ex:Person nodes have @type
    let expected = normalize_construct(json!({
        "@context": ctx,
        "@graph": [
            {"@id":"ex:bbob","@type":"Person"},
            {"@id":"ex:fbueller","@type":"Person"},
            {"@id":"ex:jbob","@type":"Person"},
            {"@id":"ex:jdoe","@type":"Person"}
        ]
    }));

    assert_eq!(actual, expected);
}

#[tokio::test]
async fn construct_class_patterns_in_template() {
    let (fluree, ledger) = seed_people().await;
    let ctx = context_people();

    let query = json!({
        "@context": ctx,
        "where": [{"@id":"?s","@type":"ex:Person"}],
        "construct": [{"@id":"?s","@type":"ex:Human"}]
    });

    let result = support::query_jsonld(&fluree, &ledger, &query)
        .await
        .expect("query");
    let actual = normalize_construct(result.to_construct(&ledger.snapshot).expect("to_construct"));

    let expected = normalize_construct(json!({
        "@context": ctx,
        "@graph": [
            {"@id":"ex:bbob","@type":"Human"},
            {"@id":"ex:fbueller","@type":"Human"},
            {"@id":"ex:jbob","@type":"Human"},
            {"@id":"ex:jdoe","@type":"Human"}
        ]
    }));

    assert_eq!(actual, expected);
}

#[tokio::test]
async fn construct_id_only_patterns_produce_no_triples() {
    let (fluree, ledger) = seed_people().await;
    let ctx = context_people();

    let query = json!({
        "@context": ctx,
        "where": [{"@id":"?s","@type":"ex:Person"}],
        "construct": [{"@id":"?s"}]
    });

    let result = support::query_jsonld(&fluree, &ledger, &query)
        .await
        .expect("query");
    let actual = normalize_construct(result.to_construct(&ledger.snapshot).expect("to_construct"));

    let expected = normalize_construct(json!({
        "@context": ctx,
        "@graph": []
    }));

    assert_eq!(actual, expected);
}

#[tokio::test]
async fn construct_unbound_vars_are_not_included() {
    let (fluree, ledger) = seed_people().await;
    let ctx = context_people();

    let query = json!({
        "@context": ctx,
        "where": [
            {"@id":"?s","?p":"?o"},
            ["optional", {"@id":"?s","@type":"?type"}],
            ["optional", {"@id":"?s","foaf:givenname":"?name"}]
        ],
        "construct": [{"@id":"?s","name":"?name","@type":"?type"}]
    });

    let result = support::query_jsonld(&fluree, &ledger, &query)
        .await
        .expect("query");
    let actual = normalize_construct(result.to_construct(&ledger.snapshot).expect("to_construct"));

    let expected = normalize_construct(json!({
        "@context": ctx,
        "@graph": [
            {"@id":"ex:alice","name":["Alice"]},
            {"@id":"ex:bbob","@type":"Person"},
            {"@id":"ex:fbueller","@type":"Person"},
            {"@id":"ex:jbob","@type":"Person"},
            {"@id":"ex:jdoe","@type":"Person"}
        ]
    }));

    assert_eq!(actual, expected);
}

#[tokio::test]
async fn construct_value_metadata_displays() {
    // Scenario: "value metadata displays" (language tags + xsd:date + @json)
    let (fluree, ledger) = seed_people().await;
    let ctx = context_people();

    let query = json!({
        "@context": ctx,
        "where": [
            {"@id":"?s","config":"?config"},
            {"@id":"?s","name":"?name"},
            {"@id":"?s","date":"?date"}
        ],
        "construct": [
            {"@id":"?s","json":"?config"},
            {"@id":"?s","name":"?name"},
            {"@id":"?s","date":"?date"}
        ]
    });

    let result = support::query_jsonld(&fluree, &ledger, &query)
        .await
        .expect("query");
    let actual = normalize_construct(result.to_construct(&ledger.snapshot).expect("to_construct"));

    // Note: Rust formats dates as typed strings.
    let expected = normalize_construct(json!({
        "@context": ctx,
        "@graph": [{
            "@id": "ex:fran",
            // Note: Rust emits RDF 1.1 JSON datatype IRI (rdf:JSON) in output formatting.
            "json": [{"@value":"{\"paths\":[\"dev\",\"src\"]}","@type":"http://www.w3.org/1999/02/22-rdf-syntax-ns#JSON"}],
            "name": [{"@value":"Francois","@language":"fr"}],
            "date": [{"@value":"2020-10-20","@type":"http://www.w3.org/2001/XMLSchema#date"}]
        }]
    }));

    assert_eq!(actual, expected);
}

/// Regression for issue #1274: a SPARQL CONSTRUCT executed through the default
/// formatted path (no explicit `.format()`) must NOT error with "CONSTRUCT
/// queries only support JSON-LD output format". The SPARQL default is
/// SPARQL-results JSON, but a graph has no binding-table form, so the formatter
/// coerces the result to JSON-LD instead of rejecting it.
#[tokio::test]
async fn sparql_construct_default_format_yields_jsonld_graph() {
    let (fluree, ledger) = seed_people().await;
    let db = support::graphdb_from_ledger(&ledger);

    let sparql = "PREFIX person: <http://example.org/Person#> \
                  CONSTRUCT { ?s person:fullName ?n } WHERE { ?s person:fullName ?n }";

    // Default path — exactly what the server's no-Accept / application/json /
    // application/ld+json branches drive.
    let out = db
        .query(&fluree)
        .sparql(sparql)
        .execute_formatted()
        .await
        .expect("CONSTRUCT default format must not 400");

    // JSON-LD graph shape: an object carrying an @graph array of nodes.
    let graph = out
        .get("@graph")
        .and_then(JsonValue::as_array)
        .expect("CONSTRUCT output is a JSON-LD @graph object");
    assert!(!graph.is_empty(), "expected constructed triples");
    assert!(
        graph.iter().all(|node| node.get("@id").is_some()),
        "each constructed node carries an @id"
    );
}

/// PR-W2 regression: a SPARQL CONSTRUCT whose template contains a blank node
/// must instantiate a FRESH blank node per solution row — shared by every
/// template triple within the row, distinct across rows. Before the fix,
/// template blank nodes lowered to never-bound variables that the output path
/// dropped, so the graph came back empty (W3C data-r2 construct-3/4,
/// data-sparql11 constructlist).
///
/// This mirrors construct-3: an anonymous `[ ... ]` reification node linking
/// rdf:subject / rdf:predicate / rdf:object for every matched triple.
#[tokio::test]
async fn sparql_construct_anonymous_bnode_template_is_fresh_per_solution() {
    assert_reification_construct(
        "PREFIX person: <http://example.org/Person#> \
         PREFIX rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#> \
         CONSTRUCT { [ rdf:subject ?s ; rdf:predicate person:handle ; rdf:object ?h ] } \
         WHERE { ?s person:handle ?h }",
    )
    .await;
}

/// PR-W2 regression, construct-4 shape: a *labeled* template blank node (`_:a`)
/// is likewise scoped to each solution — every row mints its own `_:a`, so the
/// output has one reification node per match, not a single shared node.
#[tokio::test]
async fn sparql_construct_labeled_bnode_template_is_fresh_per_solution() {
    assert_reification_construct(
        "PREFIX person: <http://example.org/Person#> \
         PREFIX rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#> \
         CONSTRUCT { _:a rdf:subject ?s ; rdf:predicate person:handle ; rdf:object ?h } \
         WHERE { ?s person:handle ?h }",
    )
    .await;
}

/// Shared body for the two reification-CONSTRUCT regressions above. Four people
/// carry `person:handle`, so a correct engine emits four independent reification
/// blank nodes, each linking exactly subject+predicate+object for its solution.
async fn assert_reification_construct(sparql: &str) {
    let (fluree, ledger) = seed_people().await;
    let db = support::graphdb_from_ledger(&ledger);

    let out = db
        .query(&fluree)
        .sparql(sparql)
        .execute_formatted()
        .await
        .expect("CONSTRUCT with a blank-node template must execute");

    let graph = out
        .get("@graph")
        .and_then(JsonValue::as_array)
        .expect("CONSTRUCT output is a JSON-LD @graph object");

    // Fresh blank node per solution: four people have person:handle, so four
    // separate reification nodes — never a single merged node nor an empty graph.
    assert_eq!(
        graph.len(),
        4,
        "expected one fresh blank node per solution, got: {out:#}"
    );

    let mut ids = std::collections::HashSet::new();
    for node in graph {
        let obj = node.as_object().expect("each @graph entry is an object");

        // Each reification node is a blank node — an explicit `_:` @id or an
        // anonymous node — never an IRI subject.
        if let Some(id) = obj.get("@id").and_then(JsonValue::as_str) {
            assert!(
                id.starts_with("_:"),
                "reification node must be a blank node, got @id {id}"
            );
            assert!(
                ids.insert(id.to_string()),
                "template blank labels must be distinct across solutions: {id}"
            );
        }

        // The single per-solution blank node links all three reification
        // predicates (subject/predicate/object) within its row.
        let props = obj.keys().filter(|k| !k.starts_with('@')).count();
        assert_eq!(
            props, 3,
            "each reification bnode carries subject+predicate+object: {node:#}"
        );
    }

    // Data still flows through: every handle appears as an rdf:object value.
    let dump = out.to_string();
    for handle in ["jdoe", "bbob", "jbob", "dankeshön"] {
        assert!(
            dump.contains(handle),
            "handle {handle} missing from CONSTRUCT output: {out:#}"
        );
    }
}

/// Recursively collect every blank-node label (`_:…` string) appearing anywhere
/// in a JSON-LD value — as an `@id`, as an `@id` object reference, or as a bare
/// value — so a test can reason about which blank nodes the output actually
/// contains regardless of nesting/compaction.
fn collect_blank_ids(v: &JsonValue, out: &mut std::collections::HashSet<String>) {
    match v {
        JsonValue::String(s) if s.starts_with("_:") => {
            out.insert(s.clone());
        }
        JsonValue::Array(a) => a.iter().for_each(|x| collect_blank_ids(x, out)),
        JsonValue::Object(m) => m.values().for_each(|x| collect_blank_ids(x, out)),
        _ => {}
    }
}

/// O7 regression: a bare `[]` template blank must never collide with an explicit
/// `_:bN` template blank. Before the fix, `[]` lowered to `_:b{len}` (the
/// current variable count at that point), so a user-written `_:bN` with
/// `N == len` folded into the SAME template variable → one minted blank instead
/// of two, silently merging two intended-distinct nodes (a merge the
/// isomorphism-based W3C CONSTRUCT suite cannot catch). The template below is
/// shaped so the anon's `len` is 2 (the two WHERE vars `?s`,`?h`) at the first
/// template triple, aligning the old scheme's `_:b2` with the explicit `_:b2`.
///
/// FAILS on the pre-fix lowering (4 merged nodes), PASSES after (8 distinct).
#[tokio::test]
async fn sparql_construct_anon_and_labeled_blank_never_merge() {
    let (fluree, ledger) = seed_people().await;
    let db = support::graphdb_from_ledger(&ledger);

    // `[]` is lowered first (len == 2 WHERE vars → old scheme mints `_:b2`),
    // then the explicit `_:b2`; the buggy lowering makes them one variable.
    let sparql = "PREFIX person: <http://example.org/Person#> \
         CONSTRUCT { [] person:tagQ ?s . _:b2 person:tagP ?s } \
         WHERE { ?s person:handle ?h }";

    let out = db
        .query(&fluree)
        .sparql(sparql)
        .execute_formatted()
        .await
        .expect("CONSTRUCT must execute");
    let graph = out
        .get("@graph")
        .and_then(JsonValue::as_array)
        .expect("CONSTRUCT output is a JSON-LD @graph object");

    // seed_people has 4 handles → 4 solution rows. The `[]` node and the `_:b2`
    // node are DISTINCT template blanks, so each row yields TWO blank subjects
    // (one carrying person:tagQ, one carrying person:tagP) = 8 nodes. The buggy
    // lowering merges them to ONE node per row (both predicates on one blank) =
    // 4 nodes.
    assert_eq!(
        graph.len(),
        8,
        "anon `[]` and explicit `_:b2` must stay distinct template blanks \
         (8 nodes = 2/row × 4 rows); a count of 4 means they merged: {out:#}"
    );

    // Signature of the merge: a single node carrying BOTH tag predicates. No
    // output node may carry both.
    for node in graph {
        let obj = node.as_object().expect("each @graph entry is an object");
        let has_p = obj.keys().any(|k| k.contains("tagP"));
        let has_q = obj.keys().any(|k| k.contains("tagQ"));
        assert!(
            !(has_p && has_q),
            "a single blank carries both tagP and tagQ ⇒ the two template \
             blanks merged: {node:#}"
        );
    }
}

/// P4 soundness lock: a minted template blank (`cst…`) can never collide with a
/// STORED data blank (`fdb-…`). A CONSTRUCT that wraps a data blank node inside
/// a fresh template blank must yield TWO distinct blanks (wrapper ≠ wrapped),
/// never a single self-referential node. (Holds already because `cst`/`fdb-`
/// are prefix-disjoint — this locks that invariant into the always-run api
/// workspace so a future minter change can't regress it invisibly.)
#[tokio::test]
async fn sparql_construct_minted_blank_disjoint_from_data_blank() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "it/construct:datablanks";
    let ledger0 = fluree
        .create_ledger(ledger_id)
        .await
        .expect("create ledger");
    // `ex:alice ex:knows _:blank` where `_:blank` is a stored (fdb-) blank node.
    let tx = json!({
        "@context": {"ex": "http://example.org/"},
        "@graph": [{"@id": "ex:alice", "ex:knows": {"ex:nick": "Ally"}}]
    });
    let committed = fluree
        .insert(ledger0, &tx)
        .await
        .expect("insert data blank");
    let ledger = committed.ledger;
    let db = support::graphdb_from_ledger(&ledger);

    // Wrap the data blank `?b` inside a freshly-minted template blank.
    let sparql = "PREFIX ex: <http://example.org/> \
         CONSTRUCT { [ ex:wraps ?b ] } WHERE { ?s ex:knows ?b }";
    let out = db
        .query(&fluree)
        .sparql(sparql)
        .execute_formatted()
        .await
        .expect("CONSTRUCT must execute");

    let mut blanks = std::collections::HashSet::new();
    collect_blank_ids(&out, &mut blanks);
    assert_eq!(
        blanks.len(),
        2,
        "expected two distinct blanks (minted wrapper + stored data blank), a \
         count of 1 means the minted blank merged with the data blank: {out:#}"
    );

    // And the wrapper must actually point at the OTHER blank, not itself.
    let graph = out
        .get("@graph")
        .and_then(JsonValue::as_array)
        .expect("@graph array");
    for node in graph {
        let obj = node.as_object().expect("object node");
        let (Some(id), Some(wraps)) = (
            obj.get("@id").and_then(JsonValue::as_str),
            obj.keys().find(|k| k.contains("wraps")),
        ) else {
            continue;
        };
        let mut targets = std::collections::HashSet::new();
        collect_blank_ids(&obj[wraps], &mut targets);
        assert!(
            !targets.contains(id),
            "the minted wrapper blank ex:wraps ITSELF ⇒ merged with the data \
             blank: {node:#}"
        );
    }
}

/// P4 lock: an RDF collection `( … )` in a CONSTRUCT template desugars to
/// rdf:first / rdf:rest / rdf:nil cells (fresh `-coll…` blanks, whose leading
/// `-` no written label can have, so they are unforgeable), producing a
/// well-formed list in the output, which JSON-LD writes as `@list`: one per
/// solution.
#[tokio::test]
async fn sparql_construct_collection_desugars_to_list() {
    let (fluree, ledger) = seed_people().await;
    let db = support::graphdb_from_ledger(&ledger);

    let sparql = "PREFIX person: <http://example.org/Person#> \
         PREFIX ex: <http://example.org/> \
         CONSTRUCT { ex:root ex:items ( ?h ) } \
         WHERE { ?s person:handle ?h }";
    let out = db
        .query(&fluree)
        .sparql(sparql)
        .execute_formatted()
        .await
        .expect("CONSTRUCT with a collection object must execute");

    let lists: Vec<&JsonValue> = out["@graph"][0]["ex:items"]
        .as_array()
        .unwrap_or_else(|| panic!("one list per solution: {out:#}"))
        .iter()
        .map(|item| &item["@list"])
        .collect();
    assert_eq!(lists.len(), 4, "{out:#}");
    assert!(
        lists
            .iter()
            .all(|l| l.as_array().is_some_and(|l| l.len() == 1)),
        "each list holds its solution's handle: {out:#}"
    );
}

/// P4 lock: nested property lists `[ :p [ :q ?x ] ]` mint DISTINCT blank nodes
/// for the outer and inner node (both via the parser's unforgeable `-bnpl…`
/// scheme), so the output has the inner node linked from the outer, never a
/// single conflated node.
#[tokio::test]
async fn sparql_construct_nested_property_lists_stay_distinct() {
    let (fluree, ledger) = seed_people().await;
    let db = support::graphdb_from_ledger(&ledger);

    let sparql = "PREFIX person: <http://example.org/Person#> \
         PREFIX ex: <http://example.org/> \
         CONSTRUCT { [ ex:outer [ ex:inner ?h ] ] } \
         WHERE { ?s person:handle ?h }";
    let out = db
        .query(&fluree)
        .sparql(sparql)
        .execute_formatted()
        .await
        .expect("CONSTRUCT with nested property lists must execute");
    let graph = out
        .get("@graph")
        .and_then(JsonValue::as_array)
        .expect("@graph array");

    // 4 rows × 2 nested blanks (outer + inner) = 8 distinct nodes.
    assert_eq!(
        graph.len(),
        8,
        "nested `[ :outer [ :inner ?h ] ]` must mint 2 distinct blanks per row \
         (8 total); fewer means the nested blanks conflated: {out:#}"
    );
    // The outer node carries ex:outer, the inner carries ex:inner; no single
    // node carries both.
    for node in graph {
        let obj = node.as_object().expect("object node");
        let has_outer = obj.keys().any(|k| k.contains("outer"));
        let has_inner = obj.keys().any(|k| k.contains("inner"));
        assert!(
            !(has_outer && has_inner),
            "outer and inner property-list blanks merged: {node:#}"
        );
    }
}

/// An inline-aggregate ORDER BY (`ORDER BY COUNT(?h)`) groups a CONSTRUCT level
/// (SPARQL 1.1 §18.2.4.1): one implicit group, whose solution binds no template
/// variable (neither is a GROUP BY key), so every template triple is skipped
/// and the graph is empty. It used to be refused, when CONSTRUCT had no
/// grouping stage.
#[tokio::test]
async fn sparql_construct_aggregate_order_by_groups() {
    let (fluree, ledger) = seed_people().await;
    let db = support::graphdb_from_ledger(&ledger);

    let sparql = "PREFIX person: <http://example.org/Person#> \
         CONSTRUCT { ?s person:handle ?h } \
         WHERE { ?s person:handle ?h } ORDER BY (COUNT(?h))";
    let result = db
        .query(&fluree)
        .sparql(sparql)
        .execute_formatted()
        .await
        .expect("CONSTRUCT with an aggregate ORDER BY");
    assert_eq!(result["@graph"], serde_json::json!([]), "{result:#}");
}

/// §16.2: the template is instantiated once per SOLUTION (the sequence, not
/// the distinct set), and each row mints fresh template blanks. Two rows with
/// IDENTICAL variable bindings (two subjects sharing the same handle value,
/// template using only `?h`) must therefore yield TWO distinct blank nodes —
/// per-row minting, not per-distinct-binding. (Jena/oxigraph agree.)
#[tokio::test]
async fn sparql_construct_duplicate_rows_mint_distinct_blanks() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger0 = fluree
        .create_ledger("it/construct:duprows")
        .await
        .expect("create ledger");
    let tx = json!({
        "@context": {"ex": "http://example.org/"},
        "@graph": [
            {"@id": "ex:a", "ex:v": "same"},
            {"@id": "ex:b", "ex:v": "same"}
        ]
    });
    let committed = fluree.insert(ledger0, &tx).await.expect("insert");
    let ledger = committed.ledger;
    let db = support::graphdb_from_ledger(&ledger);

    // Template projects only ?h — both WHERE rows carry the identical binding.
    let sparql = "PREFIX ex: <http://example.org/> \
         CONSTRUCT { [ ex:tag ?h ] } WHERE { ?s ex:v ?h }";
    let out = db
        .query(&fluree)
        .sparql(sparql)
        .execute_formatted()
        .await
        .expect("CONSTRUCT must execute");
    let graph = out
        .get("@graph")
        .and_then(JsonValue::as_array)
        .expect("@graph array");
    assert_eq!(
        graph.len(),
        2,
        "two solution rows (even with identical bindings) mint two distinct \
         template blanks — per-row, not per-distinct-binding: {out:#}"
    );
}

// =============================================================================
// RDF set semantics for CONSTRUCT / DESCRIBE results
// =============================================================================
//
// A CONSTRUCT result is an RDF graph, so triple identity is the full
// `(s, p, o)` tuple and the result is a SET union of the instantiated
// templates (SPARQL 1.1 §16.2). Both graph serializations are pinned here so
// they cannot drift apart on that rule.

/// Seed the two-predicate fixture. `same_value` selects the shape where one
/// literal is shared by both predicates, or the distinct-value control.
async fn seed_shared_object(
    ledger_id: &str,
    same_value: bool,
) -> (fluree_db_api::Fluree, LedgerState) {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger0 = support::genesis_ledger(&fluree, ledger_id).await;
    let (v1, v2) = if same_value {
        ("same", "same")
    } else {
        ("alpha", "beta")
    };
    let tx = json!({
        "@graph": [{
            "@id": "http://ex/s",
            "http://ex/p1": v1,
            "http://ex/p2": v2
        }]
    });
    let committed = fluree.insert(ledger0, &tx).await.expect("insert fixture");
    (fluree, committed.ledger)
}

/// Count object values across every `@graph` node, excluding `@id`/`@context`.
fn count_graph_values(v: &JsonValue) -> usize {
    let count_node = |o: &Map<String, JsonValue>| -> usize {
        o.iter()
            .filter(|(k, _)| k.as_str() != "@id" && k.as_str() != "@context")
            .map(|(_, val)| match val {
                JsonValue::Array(a) => a.len(),
                _ => 1,
            })
            .sum()
    };
    match v.get("@graph").and_then(JsonValue::as_array) {
        Some(graph) => graph
            .iter()
            .filter_map(JsonValue::as_object)
            .map(count_node)
            .sum(),
        None => v.as_object().map_or(0, count_node),
    }
}

const CONSTRUCT_ALL: &str = "CONSTRUCT { ?s ?p ?o } WHERE { ?s ?p ?o }";

/// A constant template instantiated once per solution row yields the SAME
/// triple N times; the result graph holds it once. Asserted in BOTH graph
/// serializations — the JSON-LD formatter's value dedupe used to be the only
/// thing collapsing it, which left RDF/XML emitting the duplicate.
#[tokio::test]
async fn sparql_construct_repeated_triple_collapses_in_both_serializations() {
    // Two solution rows x one constant template triple.
    let (fluree, ledger) = seed_shared_object("it/construct:repeat", false).await;
    let db = support::graphdb_from_ledger(&ledger);
    let sparql = "CONSTRUCT { <http://ex/s> <http://ex/pc> \"dup\" } WHERE { ?s ?p ?o }";

    let jsonld = db
        .query(&fluree)
        .sparql(sparql)
        .execute_formatted()
        .await
        .expect("CONSTRUCT must execute");
    assert_eq!(
        count_graph_values(&jsonld),
        1,
        "JSON-LD collapses the repeated triple: {jsonld:#}"
    );

    let rdfxml = db
        .query(&fluree)
        .sparql(sparql)
        .format(fluree_db_api::FormatterConfig::rdf_xml())
        .execute_formatted_string()
        .await
        .expect("RDF/XML must execute");
    assert_eq!(
        rdfxml.matches("<ns0:pc>").count(),
        1,
        "RDF/XML applies the same set semantics: {rdfxml}"
    );
}

/// One subject, one literal, two predicates: two distinct RDF triples. The
/// JSON-LD formatter's object dedupe once tracked seen values per SUBJECT and
/// dropped the second. The SELECT row path is the oracle.
#[tokio::test]
async fn sparql_construct_shared_object_across_predicates_novelty() {
    let (fluree, ledger) = seed_shared_object("it/construct:shared-obj", true).await;
    let db = support::graphdb_from_ledger(&ledger);

    let rows = support::query_sparql(&fluree, &ledger, "SELECT ?s ?p ?o WHERE { ?s ?p ?o }")
        .await
        .expect("select");
    let row_count: usize = rows.batches.iter().map(fluree_db_api::Batch::len).sum();
    assert_eq!(row_count, 2, "SELECT oracle sees both triples");

    let out = db
        .query(&fluree)
        .sparql(CONSTRUCT_ALL)
        .execute_formatted()
        .await
        .expect("CONSTRUCT must execute");
    assert_eq!(
        count_graph_values(&out),
        2,
        "same literal under p1 and p2 are distinct triples: {out:#}"
    );
}

/// Same assertion on the indexed read path: the binary index feeds a different
/// scan operator, and the reported reproduction reindexed before querying.
#[tokio::test]
async fn sparql_construct_shared_object_across_predicates_indexed() {
    let ledger_id = "it/construct:shared-obj-idx";
    let (fluree, _ledger) = seed_shared_object(ledger_id, true).await;
    support::rebuild_and_publish_index(&fluree, ledger_id).await;
    let db = fluree.db(ledger_id).await.expect("indexed view");

    let out = db
        .query(&fluree)
        .sparql(CONSTRUCT_ALL)
        .execute_formatted()
        .await
        .expect("CONSTRUCT must execute");
    assert_eq!(
        count_graph_values(&out),
        2,
        "indexed lane must agree with novelty: {out:#}"
    );
}

/// Control: distinct objects were never affected. Guards against a "fix" that
/// simply disables deduplication.
#[tokio::test]
async fn sparql_construct_distinct_objects_across_predicates() {
    let (fluree, ledger) = seed_shared_object("it/construct:distinct-obj", false).await;
    let db = support::graphdb_from_ledger(&ledger);

    let out = db
        .query(&fluree)
        .sparql(CONSTRUCT_ALL)
        .execute_formatted()
        .await
        .expect("CONSTRUCT must execute");
    assert_eq!(count_graph_values(&out), 2, "control: {out:#}");
}

/// DESCRIBE lowers to the same `QueryOutput::Construct`, so it shares the
/// result-graph contract.
#[tokio::test]
async fn sparql_describe_shared_object_across_predicates() {
    let (fluree, ledger) = seed_shared_object("it/construct:describe-obj", true).await;
    let db = support::graphdb_from_ledger(&ledger);

    let out = db
        .query(&fluree)
        .sparql("DESCRIBE <http://ex/s>")
        .execute_formatted()
        .await
        .expect("DESCRIBE must execute");
    assert_eq!(
        count_graph_values(&out),
        2,
        "DESCRIBE must emit both triples: {out:#}"
    );
}

/// Three-surface parity: the FQL `construct` form shares the same formatter and
/// must agree with the SPARQL surface.
#[tokio::test]
async fn fql_construct_shared_object_across_predicates() {
    let (fluree, ledger) = seed_shared_object("it/construct:fql-obj", true).await;

    let query = json!({
        "where": [{"@id": "?s", "?p": "?o"}],
        "construct": [{"@id": "?s", "?p": "?o"}]
    });
    let result = support::query_jsonld(&fluree, &ledger, &query)
        .await
        .expect("FQL construct must execute");
    let out = result
        .to_jsonld_async(support::graphdb_from_ledger(&ledger).as_graph_db_ref())
        .await
        .expect("format");
    assert_eq!(
        count_graph_values(&out),
        2,
        "FQL construct must agree with SPARQL: {out:#}"
    );
}

/// RDF/XML must carry both predicates for the shared-object shape. Pins the
/// serializer that was already correct, so the dedupe-scope change cannot
/// over-correct it into the JSON-LD failure mode.
#[tokio::test]
async fn sparql_construct_shared_object_rdfxml_keeps_both_predicates() {
    let (fluree, ledger) = seed_shared_object("it/construct:shared-obj-xml", true).await;
    let db = support::graphdb_from_ledger(&ledger);

    let rdfxml = db
        .query(&fluree)
        .sparql(CONSTRUCT_ALL)
        .format(fluree_db_api::FormatterConfig::rdf_xml())
        .execute_formatted_string()
        .await
        .expect("RDF/XML must execute");
    assert!(
        rdfxml.contains("p1") && rdfxml.contains("p2"),
        "RDF/XML must carry both predicates: {rdfxml}"
    );
}

/// A fully-constant template prunes the WHERE schema to zero columns
/// (`compute_variable_deps` seeds an empty needed set from a template that
/// references no variable), and a column-less `Batch` carries its row count
/// out-of-band — so every operator that rebuilds a batch column-by-column is a
/// place the count can silently vanish. `DistinctOperator` was the first
/// (fixed here); `LimitOperator`'s truncation branch and `OffsetOperator`'s
/// partial-skip branch were the second and third, both rebuilding via
/// `Batch::new(schema, vec![])` and losing the length. Reachable from main:
/// this exact query returned an **empty graph** whenever the WHERE matched
/// more rows than the limit, because the truncated zero-column batch read as
/// zero rows and ASK/CONSTRUCT formatting reads emptiness.
#[tokio::test]
async fn constant_template_construct_with_limit_keeps_its_triple() {
    let (fluree, ledger) = seed_people().await;

    // WHERE matches many rows; LIMIT slices the solution sequence. The
    // template is constant, so any surviving solution instantiates the same
    // single triple — the graph must never be empty.
    for q in [
        "CONSTRUCT { <http://ex/s> <http://ex/p> \"dup\" } WHERE { ?s ?p ?o } LIMIT 1",
        "CONSTRUCT { <http://ex/s> <http://ex/p> \"dup\" } WHERE { ?s ?p ?o } LIMIT 5",
        "CONSTRUCT { <http://ex/s> <http://ex/p> \"dup\" } WHERE { ?s ?p ?o } OFFSET 2",
        "CONSTRUCT { <http://ex/s> <http://ex/p> \"dup\" } WHERE { ?s ?p ?o } LIMIT 3 OFFSET 2",
    ] {
        let result = support::query_sparql(&fluree, &ledger, q)
            .await
            .expect("construct query");
        let graph = result
            .to_construct(&ledger.snapshot)
            .expect("construct format");
        let n = graph["@graph"].as_array().map_or(0, Vec::len);
        assert_eq!(
            n, 1,
            "{q}: a constant template over a non-empty sliced WHERE must \
             yield exactly one triple, got {n} nodes: {graph}"
        );
    }
}

// ============================================================================
// The WHERE-dedup license's output-path gate (#1700 follow-up, #1706)
// ============================================================================

/// Every output format must either canonicalize a CONSTRUCT graph or refuse
/// CONSTRUCT outright — asserted behaviorally, per format, against a result
/// that provably still carries duplicate solutions.
///
/// This is the gate that keeps `result_is_multiplicity_blind` (in
/// `fluree-db-query`'s `execute::operator_tree`) honest. That license lets the
/// WHERE planner collapse duplicate solutions for a blank-free, unsliced
/// CONSTRUCT on the argument that *no* output path can observe them: every
/// serializer either calls `Graph::canonicalize()` or rejects CONSTRUCT. The
/// plan is built before the output format is chosen, so the license is sound
/// only while that holds for EVERY format — one non-canonicalizing serializer
/// anywhere and the license silently changes query results for it.
///
/// The enumeration is structural, not a comment: `classify` matches every
/// `OutputFormat` variant with no wildcard arm, so adding a variant stops this
/// file compiling until the new path is classified — and the classification is
/// then executed, not taken on faith. If a future format legitimately needs to
/// render CONSTRUCT without canonicalizing, the license itself has to change;
/// this test failing is the reminder.
mod construct_license_output_gate {
    use crate::support;
    use fluree_db_api::format::{format_results_string, FormatterConfig, OutputFormat};

    #[derive(Clone, Copy, Debug, PartialEq)]
    enum ConstructPath {
        /// Serializes the graph; duplicate solutions must collapse.
        Canonicalizes,
        /// Refuses CONSTRUCT results outright.
        Rejects,
    }

    /// One list, used twice: the `match` (no wildcard) is the compile-time
    /// exhaustiveness gate, and the same identifiers feed the runtime
    /// iteration, so a variant cannot be classified without also being tested.
    macro_rules! classified_formats {
        ($($variant:ident => $path:ident),* $(,)?) => {
            fn classify(format: OutputFormat) -> ConstructPath {
                match format {
                    $(OutputFormat::$variant => ConstructPath::$path,)*
                }
            }
            fn all_formats() -> Vec<OutputFormat> {
                vec![$(OutputFormat::$variant),*]
            }
        };
    }

    classified_formats! {
        JsonLd     => Canonicalizes, // format_results → construct::format → Graph::canonicalize
        SparqlJson => Canonicalizes, // coerced to the same construct::format path (#1274)
        SparqlXml  => Rejects,       // sparql_xml::format: SELECT/ASK only
        RdfXml     => Canonicalizes, // graph_text::format → Graph::canonicalize
        Turtle     => Canonicalizes, // graph_text::format → Graph::canonicalize
        NTriples   => Canonicalizes, // graph_text::format → Graph::canonicalize
        TriG       => Canonicalizes, // graph_text::format → Dataset::canonicalize
        NQuads     => Canonicalizes, // graph_text::format → Dataset::canonicalize
        TypedJson  => Canonicalizes, // coerced to construct::format
        Tsv        => Rejects,       // delimited::reject_non_tabular
        Csv        => Rejects,       // delimited::reject_non_tabular
        AgentJson  => Canonicalizes, // coerced to construct::format
        CypherJson => Canonicalizes, // coerced to construct::format
    }

    #[tokio::test]
    async fn every_output_format_collapses_or_rejects_construct() {
        let (fluree, ledger) = super::seed_people().await;

        // `favNums` is multi-valued (jdoe 4, bbob 1, jbob 7 = 12 solutions over
        // 3 subjects), and the LIMIT keeps the query outside the license, so
        // the WHERE stage may not collapse anything: the duplicates must still
        // be present when each serializer runs. The constant-object template
        // then instantiates to one identical triple per solution.
        let sparql = "CONSTRUCT { ?s <http://example.org/flagged> \"dup-collapse-marker\" } \
                      WHERE { ?s <http://example.org/Person#favNums> ?n } LIMIT 100";
        let result = support::query_sparql(&fluree, &ledger, sparql)
            .await
            .expect("construct query");

        // Ran-marker: the gate is vacuous unless duplicate solutions actually
        // reach the formatters. 12 rows over 3 distinct subjects, by fixture
        // arithmetic — if WHERE-level dedup ever starts firing here (e.g. the
        // license grows to cover sliced CONSTRUCT), this stops the test before
        // the per-format loop can pass on an already-collapsed stream.
        let rows: usize = result.batches.iter().map(fluree_db_api::Batch::len).sum();
        assert_eq!(
            rows, 12,
            "precondition: the formatter input must still carry all 12 \
             duplicate-bearing solutions (3 subjects x their favNums counts)"
        );

        for format in all_formats() {
            let config = FormatterConfig {
                format,
                ..FormatterConfig::default()
            };
            let out = format_results_string(&result, &result.context, &ledger.snapshot, &config);
            match classify(format) {
                ConstructPath::Canonicalizes => {
                    let s = out.unwrap_or_else(|e| {
                        panic!("{format:?} is classified Canonicalizes but errored: {e}")
                    });
                    let occurrences = s.matches("dup-collapse-marker").count();
                    assert_eq!(
                        occurrences, 3,
                        "{format:?} must collapse the 12 duplicate solutions to \
                         one triple per subject (3); its output carried the \
                         constructed object {occurrences} times:\n{s}"
                    );
                }
                ConstructPath::Rejects => {
                    assert!(
                        out.is_err(),
                        "{format:?} is classified Rejects but serialized a \
                         CONSTRUCT result — if it now supports CONSTRUCT it \
                         must canonicalize, and this gate must reclassify it: \
                         {out:?}"
                    );
                }
            }
        }
    }
}

// ============================================================================
// Turtle / N-Triples / RDF/XML output
// ============================================================================

mod graph_text_output {
    use super::{context_people, seed_people};
    use crate::support;
    use fluree_db_api::format::{format_results_string, FormatterConfig};
    use fluree_db_api::{LedgerState, QueryResult};
    use serde_json::json;

    fn render(result: &QueryResult, ledger: &LedgerState, config: FormatterConfig) -> String {
        format_results_string(result, &result.context, &ledger.snapshot, &config)
            .expect("graph text output")
    }

    fn sorted_lines(nt: &str) -> Vec<&str> {
        let mut lines: Vec<&str> = nt.lines().collect();
        lines.sort_unstable();
        lines
    }

    /// SPARQL and JSON-LD share the CONSTRUCT IR: the same template over the
    /// same WHERE serializes to the same triples, and Turtle takes its
    /// prefixes from either surface's declarations.
    #[tokio::test]
    async fn sparql_and_jsonld_construct_serialize_alike() {
        let (fluree, ledger) = seed_people().await;
        let sparql = support::query_sparql(
            &fluree,
            &ledger,
            "PREFIX ex: <http://example.org/>
             PREFIX person: <http://example.org/Person#>
             CONSTRUCT { ?s ex:label ?name ; ex:fav ?n }
             WHERE { ?s person:fullName ?name ; person:favNums ?n }",
        )
        .await
        .expect("SPARQL construct");
        let jsonld = support::query_jsonld(
            &fluree,
            &ledger,
            &json!({
                "@context": context_people(),
                "where": [{"@id": "?s", "person:fullName": "?name", "person:favNums": "?n"}],
                "construct": [{"@id": "?s", "ex:label": "?name", "ex:fav": "?n"}]
            }),
        )
        .await
        .expect("JSON-LD construct");

        let nt_sparql = render(&sparql, &ledger, FormatterConfig::ntriples());
        let nt_jsonld = render(&jsonld, &ledger, FormatterConfig::ntriples());
        assert_eq!(sorted_lines(&nt_sparql), sorted_lines(&nt_jsonld));
        assert!(
            nt_sparql
                .contains("<http://example.org/jdoe> <http://example.org/label> \"Jane Doe\" .\n"),
            "{nt_sparql}"
        );
        // 4 + 1 + 7 favNums, one label per subject.
        assert_eq!(nt_sparql.lines().count(), 12 + 3, "{nt_sparql}");

        for result in [&sparql, &jsonld] {
            let ttl = render(result, &ledger, FormatterConfig::turtle());
            assert!(ttl.contains("@prefix ex: <http://example.org/> ."), "{ttl}");
            assert!(ttl.contains("ex:jdoe ex:fav 3, 7, 42, 99 ;"), "{ttl}");
        }
    }

    /// A template literal keeps its language tag or datatype.
    #[tokio::test]
    async fn template_literals_keep_tag_and_datatype() {
        let (fluree, ledger) = seed_people().await;
        let result = support::query_sparql(
            &fluree,
            &ledger,
            "PREFIX ex: <http://example.org/>
             PREFIX xsd: <http://www.w3.org/2001/XMLSchema#>
             CONSTRUCT { ?s ex:greeting \"salut\"@fr ; ex:rank \"5\"^^xsd:long ; ex:plain \"x\" }
             WHERE { ?s ex:name ?name }",
        )
        .await
        .expect("construct");
        let nt = render(&result, &ledger, FormatterConfig::ntriples());
        let s = "<http://example.org/fran>";
        for line in [
            format!("{s} <http://example.org/greeting> \"salut\"@fr ."),
            format!(
                "{s} <http://example.org/rank> \"5\"^^<http://www.w3.org/2001/XMLSchema#long> ."
            ),
            format!("{s} <http://example.org/plain> \"x\" ."),
        ] {
            assert!(nt.lines().any(|l| l == line), "missing {line}\nin:\n{nt}");
        }
    }

    /// A stored blank node is a blank node in every text format, under the
    /// label writes resolve back to it.
    #[tokio::test]
    async fn stored_blank_nodes_stay_blank() {
        let (fluree, ledger) = seed_people().await;
        let ledger = fluree
            .insert_turtle(
                ledger,
                "@prefix ex: <http://example.org/> .\nex:svc ex:param [ ex:name \"q\" ] .\n",
            )
            .await
            .expect("insert")
            .ledger;
        let result = support::query_sparql(
            &fluree,
            &ledger,
            "PREFIX ex: <http://example.org/>
             CONSTRUCT { ex:svc ex:param ?p . ?p ex:name ?n }
             WHERE { ex:svc ex:param ?p . ?p ex:name ?n }",
        )
        .await
        .expect("construct");

        let nt = render(&result, &ledger, FormatterConfig::ntriples());
        assert!(!nt.contains("<_:"), "{nt}");
        let label = nt
            .split_whitespace()
            .find(|t| t.starts_with("_:"))
            .unwrap_or_else(|| panic!("no blank node in:\n{nt}"));
        assert!(
            nt.contains(&format!(
                "<http://example.org/svc> <http://example.org/param> {label} ."
            )),
            "{nt}"
        );
        assert!(
            nt.contains(&format!("{label} <http://example.org/name> \"q\" .")),
            "{nt}"
        );

        let ttl = render(&result, &ledger, FormatterConfig::turtle());
        assert!(ttl.contains(&format!("ex:param {label}")), "{ttl}");

        let xml = render(&result, &ledger, FormatterConfig::rdf_xml());
        let id = label.trim_start_matches("_:");
        assert!(xml.contains(&format!(r#"rdf:nodeID="{id}""#)), "{xml}");
        assert!(!xml.contains(r#"rdf:about="_:"#), "{xml}");
    }
}

// ============================================================================
// Edge annotations and GRAPH blocks in CONSTRUCT templates
// ============================================================================

mod annotations_and_graphs {
    use super::{context_people, seed_people};
    use crate::support;
    use fluree_db_api::format::{format_results, format_results_string, FormatterConfig};
    use fluree_db_api::{LedgerState, QueryResult};
    use serde_json::{json, Value as JsonValue};

    const PREFIXES: &str = "PREFIX ex: <http://example.org/>
        PREFIX person: <http://example.org/Person#>
        PREFIX rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#>";
    const EX: &str = "http://example.org/";
    const REIFIES: &str = "<http://www.w3.org/1999/02/22-rdf-syntax-ns#reifies>";

    fn render(result: &QueryResult, ledger: &LedgerState, config: FormatterConfig) -> String {
        format_results_string(result, &result.context, &ledger.snapshot, &config)
            .expect("graph text output")
    }

    fn jsonld(result: &QueryResult, ledger: &LedgerState) -> JsonValue {
        format_results(
            result,
            &result.context,
            &ledger.snapshot,
            &FormatterConfig::jsonld(),
        )
        .expect("JSON-LD output")
    }

    fn sorted_lines(text: &str) -> Vec<&str> {
        let mut lines: Vec<&str> = text.lines().collect();
        lines.sort_unstable();
        lines
    }

    /// People plus two annotated `ex:worksFor` edges: one with a named
    /// reifier and a body, one without.
    async fn annotated() -> (fluree_db_api::Fluree, LedgerState) {
        let (fluree, ledger) = seed_people().await;
        let ledger = fluree
            .insert_turtle(
                ledger,
                "@prefix ex: <http://example.org/> .\n\
                 ex:jdoe ex:worksFor ex:acme ~ ex:claim1 {| ex:confidence 0.9 |} .\n\
                 ex:bbob ex:worksFor ex:acme .\n",
            )
            .await
            .expect("annotate")
            .ledger;
        (fluree, ledger)
    }

    async fn sparql(
        fluree: &fluree_db_api::Fluree,
        ledger: &LedgerState,
        body: &str,
    ) -> QueryResult {
        support::query_sparql(fluree, ledger, &format!("{PREFIXES}\n{body}"))
            .await
            .unwrap_or_else(|e| panic!("query failed: {e}\n{body}"))
    }

    /// `?s ?p ?o ~ ?r` carries each edge's reifier into every format, and an
    /// unbound reifier attaches nothing.
    #[tokio::test]
    async fn template_annotation_reaches_every_format() {
        let (fluree, ledger) = annotated().await;
        let result = sparql(
            &fluree,
            &ledger,
            "CONSTRUCT { ?s ex:worksFor ?o ~ ?r }
             WHERE { ?s ex:worksFor ?o OPTIONAL { ?r rdf:reifies <<( ?s ex:worksFor ?o )>> } }",
        )
        .await;

        let nt = render(&result, &ledger, FormatterConfig::ntriples());
        let (jdoe, acme, works) = (
            format!("<{EX}jdoe>"),
            format!("<{EX}acme>"),
            format!("<{EX}worksFor>"),
        );
        assert_eq!(
            sorted_lines(&nt),
            sorted_lines(&format!(
                "<{EX}bbob> {works} {acme} .\n\
                 {jdoe} {works} {acme} .\n\
                 <{EX}claim1> {REIFIES} <<( {jdoe} {works} {acme} )>> .\n"
            )),
            "{nt}"
        );

        let ttl = render(&result, &ledger, FormatterConfig::turtle());
        assert!(
            ttl.contains("ex:jdoe ex:worksFor ex:acme ~ ex:claim1 ."),
            "{ttl}"
        );
        assert!(ttl.contains("ex:bbob ex:worksFor ex:acme ."), "{ttl}");

        let xml = render(&result, &ledger, FormatterConfig::rdf_xml());
        assert!(
            xml.contains(&format!(r#"rdf:annotation="{EX}claim1""#)),
            "{xml}"
        );

        let doc = jsonld(&result, &ledger);
        let node = doc["@graph"]
            .as_array()
            .unwrap()
            .iter()
            .find(|n| n["@id"] == "ex:jdoe")
            .unwrap_or_else(|| panic!("no ex:jdoe node: {doc}"));
        assert_eq!(
            node["ex:worksFor"][0],
            json!({"@id": "ex:acme", "@annotation": {"@id": "ex:claim1"}}),
            "{doc}"
        );
    }

    /// An annotation block in the template writes the reifier's description;
    /// without a reifier id each row mints its own blank node.
    #[tokio::test]
    async fn template_annotation_blocks_write_bodies() {
        let (fluree, ledger) = annotated().await;
        let named = sparql(
            &fluree,
            &ledger,
            "CONSTRUCT { ?s ex:worksFor ?o ~ ?r {| ex:checked true |} }
             WHERE { ?s ex:worksFor ?o ~ ?r }",
        )
        .await;
        let nt = render(&named, &ledger, FormatterConfig::ntriples());
        for line in [
            format!(
                "<{EX}claim1> <{EX}checked> \"true\"^^<http://www.w3.org/2001/XMLSchema#boolean> ."
            ),
            format!("<{EX}claim1> {REIFIES} <<( <{EX}jdoe> <{EX}worksFor> <{EX}acme> )>> ."),
        ] {
            assert!(nt.lines().any(|l| l == line), "missing {line}\nin:\n{nt}");
        }

        let anonymous = sparql(
            &fluree,
            &ledger,
            "CONSTRUCT { ?s ex:worksFor ?o {| ex:note \"seen\" |} } WHERE { ?s ex:worksFor ?o }",
        )
        .await;
        let nt = render(&anonymous, &ledger, FormatterConfig::ntriples());
        let reifiers: Vec<&str> = nt
            .lines()
            .filter(|l| l.contains(REIFIES))
            .map(|l| l.split_whitespace().next().unwrap())
            .collect();
        assert_eq!(reifiers.len(), 2, "one per edge:\n{nt}");
        assert_ne!(reifiers[0], reifiers[1], "fresh per row:\n{nt}");
        for r in reifiers {
            assert!(r.starts_with("_:"), "{nt}");
            assert!(
                nt.lines()
                    .any(|l| l == format!("{r} <{EX}note> \"seen\" .")),
                "{nt}"
            );
        }
    }

    /// `?r rdf:reifies <<( s p o )>>` in a template is the same attachment as
    /// the `~ ?r` spelling, without the triple the annotation tail asserts.
    #[tokio::test]
    async fn reifies_spelling_matches_annotation_tail() {
        let (fluree, ledger) = annotated().await;
        let where_clause = "WHERE { ?r rdf:reifies <<( ?s ex:worksFor ?o )>> }";
        let tail = sparql(
            &fluree,
            &ledger,
            &format!("CONSTRUCT {{ ?s ex:worksFor ?o ~ ?r }} {where_clause}"),
        )
        .await;
        let reifies = sparql(
            &fluree,
            &ledger,
            &format!("CONSTRUCT {{ ?r rdf:reifies <<( ?s ex:worksFor ?o )>> }} {where_clause}"),
        )
        .await;
        let tail = render(&tail, &ledger, FormatterConfig::ntriples());
        let reifies = render(&reifies, &ledger, FormatterConfig::ntriples());
        let (links, triples): (Vec<&str>, Vec<&str>) = sorted_lines(&tail)
            .into_iter()
            .partition(|line| line.contains("22-rdf-syntax-ns#reifies>"));
        assert!(!triples.is_empty(), "the tail asserts its triples");
        assert_eq!(links, sorted_lines(&reifies));
    }

    /// SPARQL and JSON-LD share the template IR: an annotated edge in either
    /// surface's template serializes alike.
    #[tokio::test]
    async fn sparql_and_jsonld_annotation_templates_serialize_alike() {
        let (fluree, ledger) = annotated().await;
        let sparql_result = sparql(
            &fluree,
            &ledger,
            "CONSTRUCT { ?s ex:worksFor ?o ~ ?r } WHERE { ?s ex:worksFor ?o ~ ?r }",
        )
        .await;
        let jsonld_result = support::query_jsonld(
            &fluree,
            &ledger,
            &json!({
                "@context": context_people(),
                "where": [{"@id": "?s", "ex:worksFor": {"@id": "?o", "@annotation": {"@id": "?r"}}}],
                "construct": [{"@id": "?s", "ex:worksFor": {"@id": "?o", "@annotation": {"@id": "?r"}}}]
            }),
        )
        .await
        .expect("JSON-LD construct");
        let nt = render(&sparql_result, &ledger, FormatterConfig::ntriples());
        assert_eq!(
            sorted_lines(&nt),
            sorted_lines(&render(
                &jsonld_result,
                &ledger,
                FormatterConfig::ntriples()
            ))
        );
        assert!(nt.contains(REIFIES), "{nt}");
    }

    /// A `GRAPH` block writes into a named graph, so the result is a dataset:
    /// TriG, N-Quads and JSON-LD carry it, and the triples-only formats refuse.
    #[tokio::test]
    async fn graph_blocks_produce_a_dataset() {
        let (fluree, ledger) = seed_people().await;
        let result = sparql(
            &fluree,
            &ledger,
            "CONSTRUCT { GRAPH ex:people { ?s ex:name ?n } ?s a ex:Named }
             WHERE { ?s person:fullName ?n FILTER(?n = \"Jane Doe\") }",
        )
        .await;

        let nq = render(&result, &ledger, FormatterConfig::nquads());
        assert_eq!(
            sorted_lines(&nq),
            sorted_lines(&format!(
                "<{EX}jdoe> <{EX}name> \"Jane Doe\" <{EX}people> .\n\
                 <{EX}jdoe> <http://www.w3.org/1999/02/22-rdf-syntax-ns#type> <{EX}Named> .\n"
            )),
            "{nq}"
        );

        let trig = render(&result, &ledger, FormatterConfig::trig());
        assert!(trig.contains("ex:jdoe a ex:Named ."), "{trig}");
        assert!(
            trig.contains("GRAPH ex:people {\n    ex:jdoe ex:name \"Jane Doe\" .\n}"),
            "{trig}"
        );

        let doc = jsonld(&result, &ledger);
        let graph_node = doc["@graph"]
            .as_array()
            .unwrap()
            .iter()
            .find(|n| n["@id"] == "ex:people")
            .unwrap_or_else(|| panic!("no named graph node: {doc}"));
        assert_eq!(graph_node["@graph"][0]["@id"], "ex:jdoe", "{doc}");

        for config in [
            FormatterConfig::turtle(),
            FormatterConfig::ntriples(),
            FormatterConfig::rdf_xml(),
        ] {
            let err = format_results_string(&result, &result.context, &ledger.snapshot, &config)
                .expect_err("a triples format cannot carry named graphs");
            assert!(err.to_string().contains("named graphs"), "{err}");
        }
    }

    /// `GRAPH ?g` in a template writes into the graph the WHERE clause bound.
    #[tokio::test]
    async fn graph_variable_copies_named_graphs() {
        let (fluree, ledger) = seed_people().await;
        let ledger = fluree
            .stage_owned(ledger)
            .upsert_turtle(
                "@prefix ex: <http://example.org/> .\n\
                 GRAPH ex:g1 { ex:a ex:p \"one\" . }\n\
                 GRAPH ex:g2 { ex:b ex:p \"two\" . }\n",
            )
            .execute()
            .await
            .expect("seed named graphs")
            .ledger;
        let result = sparql(
            &fluree,
            &ledger,
            "CONSTRUCT { GRAPH ?g { ?s ex:p ?o } } WHERE { GRAPH ?g { ?s ex:p ?o } }",
        )
        .await;
        let nq = render(&result, &ledger, FormatterConfig::nquads());
        assert_eq!(
            sorted_lines(&nq),
            sorted_lines(&format!(
                "<{EX}a> <{EX}p> \"one\" <{EX}g1> .\n<{EX}b> <{EX}p> \"two\" <{EX}g2> .\n"
            )),
            "{nq}"
        );
    }

    /// A dataset written as TriG reads back into a fresh ledger unchanged: its
    /// named graphs, the annotations in each, and the annotation bodies.
    #[tokio::test]
    async fn trig_dataset_round_trips_through_upsert() {
        const SEED: &str = "@prefix ex: <http://example.org/> .\n\
            ex:a ex:p ex:b ~ ex:r0 {| ex:source ex:hr |} .\n\
            GRAPH ex:g1 { ex:c ex:p ex:d ~ ex:r1 {| ex:source ex:crm |} . ex:c ex:name \"C\" . }\n\
            GRAPH ex:g2 { ex:e ex:p ex:f ~ ex:r2 . }\n";
        const COPY: &str = "CONSTRUCT { ?s ?p ?o ~ ?r . GRAPH ?g { ?gs ?gp ?go ~ ?gr } }
            WHERE {
              { { ?s ?p ?o } UNION { ?r rdf:reifies <<( ?s ?p ?o )>> } }
              UNION
              { GRAPH ?g { { ?gs ?gp ?go } UNION { ?gr rdf:reifies <<( ?gs ?gp ?go )>> } } }
            }";
        async fn upsert(fluree: &fluree_db_api::Fluree, id: &str, trig: &str) -> LedgerState {
            let ledger = support::genesis_ledger_for_fluree(fluree, id).await;
            fluree
                .stage_owned(ledger)
                .upsert_turtle(trig)
                .execute()
                .await
                .unwrap_or_else(|e| panic!("upsert failed: {e}\n{trig}"))
                .ledger
        }

        let fluree = fluree_db_api::FlureeBuilder::memory().build_memory();
        let source = upsert(&fluree, "it/construct-trig-source:main", SEED).await;
        let result = sparql(&fluree, &source, COPY).await;
        let trig = render(&result, &source, FormatterConfig::trig());
        let nq = render(&result, &source, FormatterConfig::nquads());
        for line in [
            format!("<{EX}r0> {REIFIES} <<( <{EX}a> <{EX}p> <{EX}b> )>> ."),
            format!("<{EX}r0> <{EX}source> <{EX}hr> ."),
            format!("<{EX}r1> {REIFIES} <<( <{EX}c> <{EX}p> <{EX}d> )>> <{EX}g1> ."),
            format!("<{EX}r1> <{EX}source> <{EX}crm> <{EX}g1> ."),
            format!("<{EX}r2> {REIFIES} <<( <{EX}e> <{EX}p> <{EX}f> )>> <{EX}g2> ."),
        ] {
            assert!(nq.lines().any(|l| l == line), "missing {line}\n{nq}");
        }

        let copy = upsert(&fluree, "it/construct-trig-copy:main", &trig).await;
        let copied = render(
            &sparql(&fluree, &copy, COPY).await,
            &copy,
            FormatterConfig::nquads(),
        );
        assert_eq!(sorted_lines(&copied), sorted_lines(&nq), "{trig}");
    }

    /// The JSON-LD twin of a `GRAPH` block: `["graph", <iri>, node-map, ...]`,
    /// the `where` clause's form.
    #[tokio::test]
    async fn sparql_and_jsonld_graph_templates_serialize_alike() {
        let (fluree, ledger) = seed_people().await;
        let sparql_result = sparql(
            &fluree,
            &ledger,
            "CONSTRUCT { GRAPH ex:people { ?s ex:name ?n } ?s a ex:Named }
             WHERE { ?s person:fullName ?n }",
        )
        .await;
        let jsonld_result = support::query_jsonld(
            &fluree,
            &ledger,
            &json!({
                "@context": context_people(),
                "where": [{"@id": "?s", "person:fullName": "?n"}],
                "construct": [
                    ["graph", "ex:people", {"@id": "?s", "ex:name": "?n"}],
                    {"@id": "?s", "@type": "ex:Named"}
                ]
            }),
        )
        .await
        .expect("JSON-LD construct");
        let nq = render(&sparql_result, &ledger, FormatterConfig::nquads());
        assert_eq!(
            sorted_lines(&nq),
            sorted_lines(&render(&jsonld_result, &ledger, FormatterConfig::nquads()))
        );
        assert!(nq.contains(&format!("<{EX}people> .")), "{nq}");
    }

    /// An `@annotation` block without an `@id` mints a fresh reifier per row,
    /// exactly as SPARQL's anonymous `{| ... |}` does.
    #[tokio::test]
    async fn anonymous_annotation_blocks_match_across_surfaces() {
        let (fluree, ledger) = annotated().await;
        let sparql_result = sparql(
            &fluree,
            &ledger,
            "CONSTRUCT { ?s ex:worksFor ?o {| ex:note \"seen\" |} } WHERE { ?s ex:worksFor ?o }",
        )
        .await;
        let jsonld_result = support::query_jsonld(
            &fluree,
            &ledger,
            &json!({
                "@context": context_people(),
                "where": [{"@id": "?s", "ex:worksFor": "?o"}],
                "construct": [{
                    "@id": "?s",
                    "ex:worksFor": {"@id": "?o", "@annotation": {"ex:note": "seen"}}
                }]
            }),
        )
        .await
        .expect("JSON-LD construct");
        let nt = render(&jsonld_result, &ledger, FormatterConfig::ntriples());
        assert_eq!(
            sorted_lines(&render(
                &sparql_result,
                &ledger,
                FormatterConfig::ntriples()
            )),
            sorted_lines(&nt)
        );
        assert_eq!(nt.matches(REIFIES).count(), 2, "{nt}");
    }

    /// A template node's own `@graph` names the graph its triples go to, as
    /// `["graph", <name>, …]` does and as SPARQL's `GRAPH <g> { … }` in a
    /// template does. The node used to be dropped from the template, so the
    /// result was empty.
    #[tokio::test]
    async fn jsonld_node_level_graph_in_a_template_names_the_output_graph() {
        let (fluree, ledger) = seed_people().await;
        let ledger = fluree
            .stage_owned(ledger)
            .upsert_turtle(
                "@prefix ex: <http://example.org/> .\n\
                 ex:a ex:p \"one\" .\n\
                 ex:b ex:p \"two\" .\n",
            )
            .execute()
            .await
            .expect("seed")
            .ledger;
        let sparql_result = sparql(
            &fluree,
            &ledger,
            "CONSTRUCT { GRAPH ex:g2 { ?s ex:label ?o } } WHERE { ?s ex:p ?o }",
        )
        .await;
        let sparql_nq = render(&sparql_result, &ledger, FormatterConfig::nquads());
        let expected = sorted_lines(&sparql_nq);
        assert_eq!(expected.len(), 2, "{expected:?}");
        for template in [
            json!([{"@id": "?s", "@graph": "ex:g2", "ex:label": "?o"}]),
            json!([["graph", "ex:g2", {"@id": "?s", "ex:label": "?o"}]]),
        ] {
            let jsonld_result = support::query_jsonld(
                &fluree,
                &ledger,
                &json!({
                    "@context": context_people(),
                    "where": [{"@id": "?s", "ex:p": "?o"}],
                    "construct": template
                }),
            )
            .await
            .expect("JSON-LD construct");
            let nq = render(&jsonld_result, &ledger, FormatterConfig::nquads());
            assert_eq!(sorted_lines(&nq), expected, "{template}");
        }
    }

    /// `"construct": true` uses the `where` clause as the template, a node's
    /// own `@graph` included: the node's triples come out in that graph, as
    /// the explicit template writes them.
    #[tokio::test]
    async fn jsonld_construct_shorthand_keeps_a_where_nodes_graph() {
        let (fluree, ledger) = seed_people().await;
        let ledger = fluree
            .stage_owned(ledger)
            .upsert_turtle(
                "@prefix ex: <http://example.org/> .\n\
                 ex:a ex:p \"one\" .\n\
                 GRAPH ex:g { ex:b ex:q \"two\" . }\n",
            )
            .execute()
            .await
            .expect("seed")
            .ledger;
        let sparql_result = sparql(
            &fluree,
            &ledger,
            "CONSTRUCT { ?s ex:p ?o . GRAPH ex:g { ?t ex:q ?v } } \
             WHERE { ?s ex:p ?o . GRAPH ex:g { ?t ex:q ?v } }",
        )
        .await;
        let sparql_nq = render(&sparql_result, &ledger, FormatterConfig::nquads());
        let expected = sorted_lines(&sparql_nq);
        assert_eq!(expected.len(), 2, "{expected:?}");
        let jsonld_result = support::query_jsonld(
            &fluree,
            &ledger,
            &json!({
                "@context": context_people(),
                "where": [
                    {"@id": "?s", "ex:p": "?o"},
                    {"@id": "?t", "@graph": "ex:g", "ex:q": "?v"}
                ],
                "construct": true
            }),
        )
        .await
        .expect("JSON-LD construct");
        let nq = render(&jsonld_result, &ledger, FormatterConfig::nquads());
        assert_eq!(sorted_lines(&nq), expected);
    }

    /// The JSON-LD twin of `GRAPH ?g` in a template.
    #[tokio::test]
    async fn jsonld_graph_variable_copies_named_graphs() {
        let (fluree, ledger) = seed_people().await;
        let ledger = fluree
            .stage_owned(ledger)
            .upsert_turtle(
                "@prefix ex: <http://example.org/> .\n\
                 GRAPH ex:g1 { ex:a ex:p \"one\" . }\n\
                 GRAPH ex:g2 { ex:b ex:p \"two\" . }\n",
            )
            .execute()
            .await
            .expect("seed named graphs")
            .ledger;
        let sparql_result = sparql(
            &fluree,
            &ledger,
            "CONSTRUCT { GRAPH ?g { ?s ex:p ?o } } WHERE { GRAPH ?g { ?s ex:p ?o } }",
        )
        .await;
        let jsonld_result = support::query_jsonld(
            &fluree,
            &ledger,
            &json!({
                "@context": context_people(),
                "where": [["graph", "?g", {"@id": "?s", "ex:p": "?o"}]],
                "construct": [["graph", "?g", {"@id": "?s", "ex:p": "?o"}]]
            }),
        )
        .await
        .expect("JSON-LD construct");
        let nq = render(&jsonld_result, &ledger, FormatterConfig::nquads());
        assert_eq!(
            sorted_lines(&render(&sparql_result, &ledger, FormatterConfig::nquads())),
            sorted_lines(&nq)
        );
        assert!(nq.contains(&format!("<{EX}g2> .")), "{nq}");
    }
}

/// The `@id`s of a CONSTRUCT / DESCRIBE result graph, sorted, each with its
/// number of values.
fn graph_subjects(v: &JsonValue) -> Vec<(String, usize)> {
    let mut subjects: Vec<(String, usize)> = v
        .get("@graph")
        .and_then(JsonValue::as_array)
        .expect("a JSON-LD @graph")
        .iter()
        .map(|node| {
            let id = node.get("@id").and_then(JsonValue::as_str).expect("@id");
            (
                id.to_string(),
                count_graph_values(&json!({"@graph": [node]})),
            )
        })
        .collect();
    subjects.sort();
    subjects
}

/// A trailing VALUES clause after CONSTRUCT (both forms) and DESCRIBE joins
/// the WHERE's solutions (the grammar allows one after every query form); it
/// was a parse error. The JSON-LD `construct` takes `values`, which it ignored.
/// Of the people, jdoe, bbob, jbob and fbueller have a full name; bbob and
/// jbob have a friend.
#[tokio::test]
async fn construct_and_describe_read_a_trailing_values() {
    let (fluree, ledger) = seed_people().await;
    let db = support::graphdb_from_ledger(&ledger);
    const P: &str = "PREFIX person: <http://example.org/Person#> PREFIX ex: <http://example.org/> ";
    let jdoe = "http://example.org/jdoe".to_string();
    let bbob = "http://example.org/bbob".to_string();
    let jbob = "http://example.org/jbob".to_string();
    for (body, expected) in [
        (
            "CONSTRUCT { ?s ex:label ?n } WHERE { ?s person:fullName ?n } \
             VALUES ?s { ex:jdoe ex:bbob }",
            vec![(bbob.clone(), 1), (jdoe.clone(), 1)],
        ),
        (
            "CONSTRUCT WHERE { ?s person:fullName ?n } VALUES ?n { \"Jenny Bob\" }",
            vec![(jbob.clone(), 1)],
        ),
        (
            "CONSTRUCT { ?s ex:label ?n } WHERE { ?s person:fullName ?n } \
             ORDER BY ?n LIMIT 1 VALUES ?s { ex:jdoe ex:jbob }",
            vec![(jdoe.clone(), 1)],
        ),
        (
            "CONSTRUCT { ?s ex:many true } WHERE { ?s person:favNums ?x } GROUP BY ?s \
             HAVING (COUNT(?x) > 1) VALUES ?s { ex:jdoe ex:bbob }",
            vec![(jdoe.clone(), 1)],
        ),
        // DESCRIBE: each described node's outgoing triples (jdoe: type,
        // handle, full name, four favorite numbers; bbob: type, handle, full
        // name, friend, one favorite number).
        ("DESCRIBE ?s VALUES ?s { ex:jdoe }", vec![(jdoe.clone(), 7)]),
        (
            "DESCRIBE ?s WHERE { ?s person:friend ?f } VALUES ?f { ex:jbob }",
            vec![(bbob.clone(), 5)],
        ),
    ] {
        let query = format!("{P}{body}");
        let out = db
            .query(&fluree)
            .sparql(&query)
            .execute_formatted()
            .await
            .unwrap_or_else(|e| panic!("{e}\n{query}"));
        let subjects: Vec<(String, usize)> = graph_subjects(&out)
            .into_iter()
            .map(|(id, n)| (id.replace("ex:", "http://example.org/"), n))
            .collect();
        assert_eq!(subjects, expected, "{query}\n{out:#}");
    }

    // The JSON-LD twin.
    let query = json!({
        "@context": context_people(),
        "where": [{"@id": "?s", "person:fullName": "?n"}],
        "construct": [{"@id": "?s", "label": "?n"}],
        "values": ["?s", [{"@id": "ex:jdoe"}, {"@id": "ex:bbob"}]]
    });
    let result = support::query_jsonld(&fluree, &ledger, &query)
        .await
        .unwrap_or_else(|e| panic!("{e}\n{query}"));
    let actual = normalize_construct(result.to_construct(&ledger.snapshot).expect("to_construct"));
    let expected = normalize_construct(json!({
        "@context": context_people(),
        "@graph": [
            {"@id": "ex:bbob", "label": ["Billy Bob"]},
            {"@id": "ex:jdoe", "label": ["Jane Doe"]}
        ]
    }));
    assert_eq!(actual, expected);
}

/// A DESCRIBE target that a solution leaves unbound describes nothing; it was
/// read as a free subject, so the result was every node in the graph. bbob's
/// friend is jbob (type, handle, friend, full name, seven favorite numbers) and
/// jbob's is fbueller (type, handle, full name); the others have none.
#[tokio::test]
async fn describe_skips_an_unbound_target() {
    let (fluree, ledger) = seed_people().await;
    let db = support::graphdb_from_ledger(&ledger);
    const P: &str = "PREFIX person: <http://example.org/Person#> PREFIX ex: <http://example.org/> ";
    let jdoe = "http://example.org/jdoe".to_string();
    let jbob = "http://example.org/jbob".to_string();
    let fbueller = "http://example.org/fbueller".to_string();
    for (body, expected) in [
        ("DESCRIBE ?s VALUES ?s { UNDEF }", vec![]),
        (
            "DESCRIBE ?s ?t VALUES (?s ?t) { (ex:jdoe UNDEF) }",
            vec![(jdoe.clone(), 7)],
        ),
        (
            "DESCRIBE ?f WHERE { ?s person:handle ?h OPTIONAL { ?s person:friend ?f } }",
            vec![(fbueller.clone(), 3), (jbob.clone(), 11)],
        ),
    ] {
        let query = format!("{P}{body}");
        let out = db
            .query(&fluree)
            .sparql(&query)
            .execute_formatted()
            .await
            .unwrap_or_else(|e| panic!("{e}\n{query}"));
        let subjects: Vec<(String, usize)> = graph_subjects(&out)
            .into_iter()
            .map(|(id, n)| (id.replace("ex:", "http://example.org/"), n))
            .collect();
        assert_eq!(subjects, expected, "{query}\n{out:#}");
    }
}

/// DESCRIBE refuses GROUP BY and HAVING whatever its targets; with only IRI
/// targets they were ignored.
#[tokio::test]
async fn describe_refuses_grouping_for_every_target() {
    let (fluree, ledger) = seed_people().await;
    let db = support::graphdb_from_ledger(&ledger);
    const P: &str = "PREFIX person: <http://example.org/Person#> PREFIX ex: <http://example.org/> ";
    for body in [
        "DESCRIBE ex:jdoe WHERE { ?s person:handle ?h } GROUP BY ?s",
        "DESCRIBE ex:jdoe WHERE { ?s person:handle ?h } HAVING (COUNT(?h) > 0)",
        "DESCRIBE ?s WHERE { ?s person:handle ?h } GROUP BY ?s",
    ] {
        let query = format!("{P}{body}");
        let err = db
            .query(&fluree)
            .sparql(&query)
            .execute_formatted()
            .await
            .expect_err(&query);
        assert!(
            err.to_string().contains("DESCRIBE with GROUP BY/HAVING"),
            "{query}: {err}"
        );
    }
}

/// A template node without an `@id` is a fresh blank node per solution, as a
/// SPARQL `[ … ]` template node is. Its variable used to be numbered from 0
/// again, so it took the value of the WHERE node numbered alike (acme here)
/// and wrote `ex:alice ex:knows ex:acme` and `ex:acme ex:name "Bob"`.
#[tokio::test]
async fn construct_template_node_without_id_is_a_fresh_blank_node() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "it/construct:template-blank";
    let ledger0 = support::genesis_ledger(&fluree, ledger_id).await;
    let ctx = json!({"ex": "http://example.org/"});
    let tx = json!({
        "@context": ctx,
        "@graph": [
            {"@id": "ex:alice", "ex:knows": {"@id": "ex:bob"}, "ex:worksFor": {"@id": "ex:acme"}},
            {"@id": "ex:bob", "ex:name": "Bob"},
            {"@id": "ex:acme", "ex:name": "Acme"}
        ]
    });
    let ledger = fluree.insert(ledger0, &tx).await.expect("insert").ledger;

    let query = json!({
        "@context": ctx,
        "where": [
            {"@id": "?p", "ex:worksFor": {"ex:name": "?co"}},
            {"@id": "?p", "ex:knows": {"ex:name": "?friend"}}
        ],
        "construct": [{"@id": "?p", "ex:knows": {"ex:name": "?friend"}}]
    });
    let result = support::query_jsonld(&fluree, &ledger, &query)
        .await
        .expect("query");
    let out = normalize_construct(result.to_construct(&ledger.snapshot).expect("to_construct"));
    let graph = out["@graph"].as_array().expect("@graph");
    let ids: Vec<&str> = graph.iter().filter_map(|n| n["@id"].as_str()).collect();
    assert_eq!(ids.len(), 2, "alice and one blank node: {out:#}");
    let friend = ids[0];
    assert!(friend.starts_with("_:"), "a fresh blank node: {out:#}");
    assert_eq!(graph[0]["ex:name"], json!(["Bob"]), "{out:#}");
    assert_eq!(
        graph[1],
        json!({"@id": "ex:alice", "ex:knows": [{"@id": friend}]}),
        "{out:#}"
    );
}
