//! JSON-LD parity tests for PR-W1 (algebra scope & subquery correlation).
//!
//! The W3C submodule only guards the SPARQL surface, so these are the JSON-LD
//! (FQL) analogues of the three W3C tests PR-W1 greens. Families A and B live
//! in the shared IR/executor (`fluree-db-query`'s `subquery.rs`/`optional.rs`),
//! so the JSON-LD front-end must exhibit the same scope/correlation semantics.
//! See `docs/audit/burn-down/algebra-serialization.md`.
//!
//!   A — a FILTER in a nested scope must not see an enclosing-scope variable
//!       (W3C `filter-nested-2`, `dawg-optional-filter-005-not-simplified`).
//!   B — a sub-SELECT that binds a correlation variable only via OPTIONAL must
//!       reconcile it against the parent at the join, not pin it to the parent
//!       value (W3C `var-scope-join-1`, aka join-scope-1).
//!   C — a FILTER applies to its whole group wherever it is written (§18.2.2.6),
//!       so it sees a variable an OPTIONAL left unbound after a later triple
//!       fills it in. Checked on both surfaces.

use crate::support::{genesis_ledger, graphdb_from_ledger};
use fluree_db_api::FlureeBuilder;
use serde_json::{json, Value as JsonValue};

fn ctx() -> JsonValue {
    json!({ "ex": "http://example.org/ns/" })
}

/// Family A — JSON-LD analogue of W3C `filter-nested-2`
/// (`{ :x :p ?v . { FILTER(?v = 1) } }` expects 0).
///
/// A FILTER inside a nested sub-SELECT references `?title`, which the sub-SELECT
/// does not select and therefore does not bind. Evaluated in its own scope
/// `?title` is unbound, so `(= ?title "T2")` is a type error → EBV false → the
/// sub-SELECT is empty → the join yields 0 rows. If the nested scope leaked the
/// enclosing `?title` (the defect PR-W1 fixes on the SPARQL surface), the FILTER
/// would match `ex:b2` and a row would survive.
#[tokio::test]
async fn nested_subquery_filter_does_not_see_enclosing_var() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger0 = genesis_ledger(&fluree, "w1/parity:a1").await;
    let txn = json!({
        "@context": ctx(),
        "@graph": [
            {"@id": "ex:b1", "ex:title": "T1"},
            {"@id": "ex:b2", "ex:title": "T2"}
        ]
    });
    let db = graphdb_from_ledger(&fluree.insert(ledger0, &txn).await.expect("seed").ledger);

    let q = json!({
        "@context": ctx(),
        "select": ["?book", "?title"],
        "where": [
            {"@id": "?book", "ex:title": "?title"},
            ["query", {
                "@context": ctx(),
                "select": ["?book"],
                "where": [
                    {"@id": "?book", "ex:title": "?t2"},
                    ["filter", "(= ?title \"T2\")"]
                ]
            }]
        ]
    });

    let rows = fluree
        .query(&db, &q)
        .await
        .expect("query")
        .to_jsonld_async(db.as_graph_db_ref())
        .await
        .expect("format");

    assert_eq!(
        rows,
        json!([]),
        "the nested sub-SELECT's FILTER must see ?title as unbound (own scope), \
         so the whole query is empty; got {rows}"
    );
}

/// Family A — JSON-LD analogue of W3C `dawg-optional-filter-005-not-simplified`
/// (`{ ?book :title ?t . OPTIONAL { { ?book :price ?p . FILTER(?t = "TITLE 2") } } }`
/// expects every book title-only, no price).
///
/// The OPTIONAL wraps a nested sub-SELECT whose FILTER references the enclosing
/// `?title`. Because the sub-SELECT is an independent scope, `?title` is unbound
/// inside it → the FILTER errors → the OPTIONAL body is empty → no book is
/// assigned a price. (Were `?title` visible inside the nested scope, `ex:b2`
/// would wrongly acquire its price — the "not simplified" bug.)
#[tokio::test]
async fn optional_nested_filter_referencing_outer_var_does_not_bind() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger0 = genesis_ledger(&fluree, "w1/parity:a2").await;
    let txn = json!({
        "@context": ctx(),
        "@graph": [
            {"@id": "ex:b1", "ex:title": "T1", "ex:price": 10},
            {"@id": "ex:b2", "ex:title": "T2", "ex:price": 20}
        ]
    });
    let db = graphdb_from_ledger(&fluree.insert(ledger0, &txn).await.expect("seed").ledger);

    let q = json!({
        "@context": ctx(),
        "select": ["?book", "?title", "?price"],
        "where": [
            {"@id": "?book", "ex:title": "?title"},
            ["optional",
                ["query", {
                    "@context": ctx(),
                    "select": ["?book", "?price"],
                    "where": [
                        {"@id": "?book", "ex:price": "?price"},
                        ["filter", "(= ?title \"T2\")"]
                    ]
                }]
            ]
        ],
        "orderBy": "?title"
    });

    let rows = fluree
        .query(&db, &q)
        .await
        .expect("query")
        .to_jsonld_async(db.as_graph_db_ref())
        .await
        .expect("format");

    // Both books present, title-only; the nested-scope FILTER never binds price.
    assert_eq!(
        rows,
        json!([["ex:b1", "T1", null], ["ex:b2", "T2", null]]),
        "the FILTER inside the nested OPTIONAL scope must not see ?title, so no \
         price is bound; got {rows}"
    );
}

/// Family B — JSON-LD analogue of W3C `var-scope-join-1` (join-scope-1)
/// (`{ ?X :name "paul" { ?Y :name "george" . OPTIONAL { ?X :email ?Z } } }`
/// expects 0).
///
/// The sub-SELECT binds `?x` only via an inner OPTIONAL (to the subjects that
/// have an `ex:email` — `ex:john`, `ex:ringo`), while the parent binds
/// `?x = ex:paul`, who has no email. SPARQL §18.2 evaluates the sub-SELECT
/// independently then joins on `?x`, so `ex:paul` ∉ {john, ringo} → 0 rows.
///
/// This exercises the Family B fix end-to-end on the JSON-LD surface: `?x` is a
/// correlation var the sub-SELECT does not self-produce, so it must NOT be
/// seeded (pinned to `ex:paul`) — it is produced independently and reconciled at
/// the merge, dropping the incompatible rows.
#[tokio::test]
async fn subselect_optional_bound_correlation_var_reconciles_to_empty() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger0 = genesis_ledger(&fluree, "w1/parity:b").await;
    let txn = json!({
        "@context": ctx(),
        "@graph": [
            {"@id": "ex:paul", "ex:name": "paul"},
            {"@id": "ex:george", "ex:name": "george"},
            {"@id": "ex:john", "ex:email": "john@example.org"},
            {"@id": "ex:ringo", "ex:email": "ringo@example.org"}
        ]
    });
    let db = graphdb_from_ledger(&fluree.insert(ledger0, &txn).await.expect("seed").ledger);

    let q = json!({
        "@context": ctx(),
        "select": ["?x", "?y", "?z"],
        "where": [
            {"@id": "?x", "ex:name": "paul"},
            ["query", {
                "@context": ctx(),
                "select": ["?x", "?y", "?z"],
                "where": [
                    {"@id": "?y", "ex:name": "george"},
                    ["optional", {"@id": "?x", "ex:email": "?z"}]
                ]
            }]
        ]
    });

    let rows = fluree
        .query(&db, &q)
        .await
        .expect("query")
        .to_jsonld_async(db.as_graph_db_ref())
        .await
        .expect("format");

    assert_eq!(
        rows,
        json!([]),
        "?x is bound only via the sub-SELECT's OPTIONAL (email subjects); it must \
         reconcile against the parent ?x = ex:paul and drop every row; got {rows}"
    );
}

/// Family B, TWO levels deep: the reconcile must compose through nested
/// sub-SELECTs. The innermost sub-SELECT binds the correlation var `?x` only
/// via OPTIONAL (email subjects — john/ringo); the middle sub-SELECT passes it
/// through; the parent binds `?x = ex:paul`. §18.4 compatible-mapping joins at
/// EACH level must drop the incompatible rows → 0 rows total. A regression
/// that seeds (pins) the var at either nesting level would leak `ex:paul`
/// through and return a row.
#[tokio::test]
async fn nested_subselects_reconcile_optional_bound_correlation_var() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger0 = genesis_ledger(&fluree, "w1/parity:b-nested").await;
    let txn = json!({
        "@context": ctx(),
        "@graph": [
            {"@id": "ex:paul", "ex:name": "paul"},
            {"@id": "ex:george", "ex:name": "george"},
            {"@id": "ex:john", "ex:email": "john@example.org"},
            {"@id": "ex:ringo", "ex:email": "ringo@example.org"}
        ]
    });
    let db = graphdb_from_ledger(&fluree.insert(ledger0, &txn).await.expect("seed").ledger);

    let q = json!({
        "@context": ctx(),
        "select": ["?x", "?y", "?z"],
        "where": [
            {"@id": "?x", "ex:name": "paul"},
            ["query", {
                "@context": ctx(),
                "select": ["?x", "?y", "?z"],
                "where": [
                    {"@id": "?y", "ex:name": "george"},
                    ["query", {
                        "@context": ctx(),
                        "select": ["?x", "?z"],
                        "where": [
                            {"@id": "?mid", "ex:name": "george"},
                            ["optional", {"@id": "?x", "ex:email": "?z"}]
                        ]
                    }]
                ]
            }]
        ]
    });

    let rows = fluree
        .query(&db, &q)
        .await
        .expect("query")
        .to_jsonld_async(db.as_graph_db_ref())
        .await
        .expect("format");

    assert_eq!(
        rows,
        json!([]),
        "the OPTIONAL-bound ?x must reconcile against the parent through BOTH \
         nesting levels (john/ringo vs ex:paul → incompatible); got {rows}"
    );
}

/// Family B + aggregation: a correlation var used as the GROUP BY key of a
/// correlated sub-SELECT. The sub-SELECT groups emails per subject `?x`
/// independently; joining with the parent's `?x = ex:john` must keep exactly
/// john's group (count 2), not pin the grouping to the parent binding or leak
/// other groups.
#[tokio::test]
async fn subselect_group_by_correlation_var_joins_per_group() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger0 = genesis_ledger(&fluree, "w1/parity:b-groupby").await;
    let txn = json!({
        "@context": ctx(),
        "@graph": [
            {"@id": "ex:john", "ex:name": "john",
             "ex:email": ["john@a.org", "john@b.org"]},
            {"@id": "ex:ringo", "ex:name": "ringo", "ex:email": "ringo@a.org"}
        ]
    });
    let db = graphdb_from_ledger(&fluree.insert(ledger0, &txn).await.expect("seed").ledger);

    let q = json!({
        "@context": ctx(),
        "select": ["?x", "?n"],
        "where": [
            {"@id": "?x", "ex:name": "john"},
            ["query", {
                "@context": ctx(),
                "select": ["?x", "(as (count ?e) ?n)"],
                "where": [{"@id": "?x", "ex:email": "?e"}],
                "groupBy": ["?x"]
            }]
        ]
    });

    let rows = fluree
        .query(&db, &q)
        .await
        .expect("query")
        .to_jsonld_async(db.as_graph_db_ref())
        .await
        .expect("format");

    assert_eq!(
        rows,
        json!([["ex:john", 2]]),
        "the grouped sub-SELECT must join on ?x per §18.2 (john's group only, \
         count of BOTH emails); got {rows}"
    );
}

/// Family C. `?org` is bound by the OPTIONAL for carol, and for alice only by
/// the later `?f ex:worksFor ?org`; dave has neither. Before or after that
/// triple, the filter must see its value: alice/acme is the group's only row.
#[tokio::test]
async fn filter_sees_a_value_a_later_triple_fills_after_an_optional() {
    use crate::support::{query_jsonld, query_sparql};
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger0 = genesis_ledger(&fluree, "filter-scope:optional-fill").await;
    let txn = json!({
        "@context": ctx(),
        "@graph": [
            {"@id": "ex:alice", "ex:knows": {"@id": "ex:bob"}},
            {"@id": "ex:bob", "ex:worksFor": {"@id": "ex:acme"}},
            {"@id": "ex:carol", "ex:knows": {"@id": "ex:bob"}, "ex:worksFor": {"@id": "ex:globex"}},
            {"@id": "ex:dave", "ex:knows": {"@id": "ex:erin"}}
        ]
    });
    let ledger = fluree.insert(ledger0, &txn).await.expect("seed").ledger;

    for (sparql_filter, jsonld_filter, expected) in [
        (
            "FILTER(BOUND(?org))",
            json!(["filter", "(bound ?org)"]),
            json!([["ex:alice", "ex:acme"]]),
        ),
        (
            "FILTER(!BOUND(?org))",
            json!(["filter", "(not (bound ?org))"]),
            json!([]),
        ),
    ] {
        for filter_last in [true, false] {
            let (mid, end) = if filter_last {
                ("", sparql_filter)
            } else {
                (sparql_filter, "")
            };
            let q = format!(
                "PREFIX ex: <http://example.org/ns/> SELECT ?p ?org WHERE {{ \
                 ?p ex:knows ?f OPTIONAL {{ ?p ex:worksFor ?org }} {mid} \
                 ?f ex:worksFor ?org {end} }}"
            );
            let rows = query_sparql(&fluree, &ledger, &q)
                .await
                .expect("sparql")
                .to_jsonld(&ledger.snapshot)
                .expect("format");
            assert_eq!(rows, expected, "{q}");

            let mut wh = vec![
                json!({"@id": "?p", "ex:knows": "?f"}),
                json!(["optional", {"@id": "?p", "ex:worksFor": "?org"}]),
                json!({"@id": "?f", "ex:worksFor": "?org"}),
            ];
            wh.insert(if filter_last { 3 } else { 2 }, jsonld_filter.clone());
            let q = json!({"@context": ctx(), "select": ["?p", "?org"], "where": wh});
            let rows = query_jsonld(&fluree, &ledger, &q)
                .await
                .expect("jsonld")
                .to_jsonld(&ledger.snapshot)
                .expect("format");
            assert_eq!(rows, expected, "{q}");
        }
    }
}

/// A GRAPH or local SERVICE block that binds a shared variable only under
/// OPTIONAL is joined with the value bound outside it, not evaluated with that
/// value already set (fluree/db#2521).
#[tokio::test]
async fn graph_optional_joins_a_variable_bound_outside_the_block() {
    use crate::support::{query_jsonld, query_sparql};
    let alias = "filter-scope/graph-optional:main";
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger0 = genesis_ledger(&fluree, alias).await;
    let txn = json!({
        "@context": ctx(),
        "@graph": [
            {"@id": "ex:p1", "ex:name": "Ada", "ex:country": "UK"},
            {"@id": "ex:p2", "ex:name": "Cy", "ex:country": "US"},
            {"@id": "ex:p3", "ex:name": "Bo"},
            {"@id": "ex:q", "ex:wants": "UK"}
        ]
    });
    let ledger = fluree.insert(ledger0, &txn).await.expect("seed").ledger;

    let values = "VALUES ?k { \"UK\" }";
    let block = format!("GRAPH <{alias}> {{ ?p ex:name ?n OPTIONAL {{ ?p ex:country ?k }} }}");
    let body = "{ ?p ex:name ?n OPTIONAL { ?p ex:country ?k } }";
    let service = format!("SERVICE <fluree:ledger:{alias}> {body}");
    let some_k = "VALUES (?p ?k) { (ex:p3 \"x\") (ex:p1 UNDEF) (ex:p3 UNDEF) }";
    let no_k = "?q ex:wants ?w OPTIONAL { ?q ex:none ?k }";
    let always = "{ ?p ex:name ?n . ?p ex:country ?k }";
    let joined = json!([["Ada", "UK"], ["Bo", "UK"]]);
    for (select, body, expected) in [
        ("?n ?k", format!("{values} {block}"), joined.clone()),
        (
            "?n ?k",
            format!("ex:q ex:wants ?k . {block}"),
            joined.clone(),
        ),
        (
            "?n ?k",
            format!("{values} {block} FILTER(?k = \"UK\" && ?n != \"x\")"),
            joined.clone(),
        ),
        (
            "?n ?c",
            format!(
                "{values} GRAPH <{alias}> {{ ?p ex:name ?n OPTIONAL {{ ?p ex:country ?k }} \
                 BIND(COALESCE(?k, \"unset\") AS ?c) }}"
            ),
            json!([["Ada", "UK"], ["Bo", "unset"]]),
        ),
        (
            "?n ?k",
            format!("GRAPH <{alias}> {{ {values} ?p ex:name ?n OPTIONAL {{ ?p ex:country ?k }} }}"),
            json!([["Ada", "UK"], ["Bo", "UK"], ["Cy", "UK"]]),
        ),
        (
            "?n ?k",
            format!("{values} GRAPH <{alias}> {{ ?p ex:name ?n . ?p ex:country ?k }}"),
            json!([["Ada", "UK"]]),
        ),
        // A FILTER beside the block reads the joined row.
        (
            "?n ?k",
            format!("{some_k} {block} FILTER(!BOUND(?k))"),
            json!([["Bo", null]]),
        ),
        (
            "?n ?k",
            format!("{some_k} OPTIONAL {{ {block} FILTER(!BOUND(?k)) }}"),
            json!([[null, null], [null, "x"], ["Bo", null]]),
        ),
        // A variable that names a nested GRAPH still reaches it.
        (
            "?n ?c",
            format!(
                "VALUES ?h {{ <{alias}> }} GRAPH <{alias}> {{ ?p ex:name ?n \
                 GRAPH ?h {{ ?p ex:country ?c }} }}"
            ),
            json!([["Ada", "UK"], ["Cy", "US"]]),
        ),
        (
            "?n ?c",
            format!(
                "VALUES ?h {{ <{alias}> }} GRAPH <{alias}> {{ ?p ex:name ?n \
                 OPTIONAL {{ GRAPH ?h {{ ?p ex:country ?c }} }} }}"
            ),
            json!([["Ada", "UK"], ["Bo", null], ["Cy", "US"]]),
        ),
        // So does a variable that names a SERVICE endpoint, here by the short
        // ledger alias, or a GRAPH inside a SERVICE body.
        (
            "?n ?c",
            format!(
                "VALUES ?ep {{ \"fluree:ledger:filter-scope/graph-optional\" }} \
                 GRAPH <{alias}> {{ ?p ex:name ?n SERVICE ?ep {{ ?p ex:country ?c }} }}"
            ),
            json!([["Ada", "UK"], ["Cy", "US"]]),
        ),
        (
            "?n ?c",
            format!(
                "VALUES ?h {{ <{alias}> }} GRAPH <{alias}> {{ ?p ex:name ?n \
                 SERVICE <fluree:ledger:{alias}> {{ GRAPH ?h {{ ?p ex:country ?c }} }} }}"
            ),
            json!([["Ada", "UK"], ["Cy", "US"]]),
        ),
        // A local SERVICE joins as a GRAPH does.
        ("?n ?k", format!("{values} {service}"), joined.clone()),
        (
            "?n ?k",
            format!("ex:q ex:wants ?k . {service}"),
            joined.clone(),
        ),
        (
            "?n ?k",
            format!("{values} SERVICE SILENT <fluree:ledger:{alias}> {body}"),
            joined.clone(),
        ),
        (
            "?n ?k",
            format!("VALUES (?ep ?k) {{ (\"fluree:ledger:{alias}\" \"UK\") }} SERVICE ?ep {body}"),
            joined.clone(),
        ),
        (
            "?n ?k",
            format!("{values} SERVICE ?ep {body}"),
            joined.clone(),
        ),
        (
            "?n ?k",
            format!("{values} {service} FILTER(?k = \"UK\")"),
            joined.clone(),
        ),
        (
            "?n ?k",
            format!("{some_k} {service} FILTER(!BOUND(?k))"),
            json!([["Bo", null]]),
        ),
        (
            "?n ?k",
            format!(
                "{values} SERVICE <fluree:ledger:{alias}> {{ ?p ex:name ?n . ?p ex:country ?k }}"
            ),
            json!([["Ada", "UK"]]),
        ),
        // What the block binds fills a variable the outer row leaves unbound.
        (
            "?n ?k",
            format!("{no_k} GRAPH <{alias}> {always}"),
            json!([["Ada", "UK"], ["Cy", "US"]]),
        ),
        (
            "?n ?k",
            format!("{no_k} SERVICE <fluree:ledger:{alias}> {always}"),
            json!([["Ada", "UK"], ["Cy", "US"]]),
        ),
        (
            "?n ?k",
            format!("{some_k} GRAPH <{alias}> {always}"),
            json!([["Ada", "UK"]]),
        ),
        (
            "?n ?k",
            format!("{some_k} SERVICE <fluree:ledger:{alias}> {always}"),
            json!([["Ada", "UK"]]),
        ),
    ] {
        let q = format!(
            "PREFIX ex: <http://example.org/ns/> SELECT {select} WHERE {{ {body} }} ORDER BY {select}"
        );
        let rows = query_sparql(&fluree, &ledger, &q)
            .await
            .expect("sparql")
            .to_jsonld(&ledger.snapshot)
            .expect("format");
        assert_eq!(rows, expected, "{q}");
    }

    // The merge drops Cy, so the block must not be cut short by the LIMIT.
    let q = format!(
        "PREFIX ex: <http://example.org/ns/> SELECT ?n WHERE {{ {values} {block} }} LIMIT 2"
    );
    let rows = query_sparql(&fluree, &ledger, &q)
        .await
        .expect("sparql")
        .to_jsonld(&ledger.snapshot)
        .expect("format");
    assert_eq!(rows.as_array().map(Vec::len), Some(2), "{q}");

    let q = json!({
        "@context": ctx(),
        "select": ["?n", "?k"],
        "where": [["graph", alias,
            {"@id": "?p", "ex:name": "?n"},
            ["optional", {"@id": "?p", "ex:country": "?k"}]]],
        "values": ["?k", ["UK"]],
        "orderBy": "?n"
    });
    let rows = query_jsonld(&fluree, &ledger, &q)
        .await
        .expect("jsonld")
        .to_jsonld(&ledger.snapshot)
        .expect("format");
    assert_eq!(rows, joined, "{q}");
}

/// Reconciling a GRAPH block against an indexed ledger with IRI values:
/// `EncodedSid` and decoded IRIs must compare equal in `join_value` and in
/// the unseeded once-per-batch hash-join, and the multi-ledger whole-batch
/// path must reconcile `VALUES` with `UNDEF`.
#[tokio::test]
async fn graph_reconcile_indexed_ledger_iri_and_whole_batch() {
    use crate::support::query_sparql;
    use fluree_db_api::ReindexOptions;

    let fluree = FlureeBuilder::memory().build_memory();
    let alias = "graph/reconcile-indexed";
    let ledger0 = genesis_ledger(&fluree, alias).await;
    let txn = json!({
        "@context": ctx(),
        "@graph": [
            {"@id": "ex:p1", "@type": "ex:Person", "ex:name": "Ada", "ex:country": {"@id": "ex:uk"}, "ex:knows": {"@id": "ex:p2"}},
            {"@id": "ex:p2", "@type": "ex:Person", "ex:name": "Bo", "ex:knows": {"@id": "ex:p3"}},
            {"@id": "ex:p3", "@type": "ex:Person", "ex:name": "Cy", "ex:country": {"@id": "ex:us"}}
        ]
    });
    let _ledger = fluree.insert(ledger0, &txn).await.expect("insert").ledger;
    fluree
        .reindex(alias, ReindexOptions::default())
        .await
        .expect("reindex");
    let ledger = fluree.ledger(alias).await.expect("load");
    assert!(
        ledger.snapshot.range_provider.is_some(),
        "expected binary range provider after reindex"
    );

    // 1. VALUES ?k { ex:uk } GRAPH <g> { ?p ex:name ?n OPTIONAL { ?p ex:country ?k } }
    let q1 = format!(
        "PREFIX ex: <http://example.org/ns/> \
         SELECT ?n ?k WHERE {{ \
           VALUES ?k {{ ex:uk }} \
           GRAPH <{alias}> {{ ?p ex:name ?n OPTIONAL {{ ?p ex:country ?k }} }} \
         }} ORDER BY ?n"
    );
    let rows = query_sparql(&fluree, &ledger, &q1)
        .await
        .expect("sparql q1")
        .to_jsonld(&ledger.snapshot)
        .expect("format q1");
    assert_eq!(rows, json!([["Ada", "ex:uk"], ["Bo", "ex:uk"]]), "{q1}");

    // 2. ?s a ex:Person . GRAPH <g> { OPTIONAL { ?s ex:knows+ ?k } }
    // Exercises both EncodedSid/IRI reconciliation and the unseeded once-per-batch hash-join.
    let q2 = format!(
        "PREFIX ex: <http://example.org/ns/> \
         SELECT ?s ?k WHERE {{ \
           ?s a ex:Person . \
           GRAPH <{alias}> {{ OPTIONAL {{ ?s ex:knows+ ?k }} }} \
         }} ORDER BY ?s ?k"
    );
    let rows = query_sparql(&fluree, &ledger, &q2)
        .await
        .expect("sparql q2")
        .to_jsonld(&ledger.snapshot)
        .expect("format q2");
    assert_eq!(
        rows,
        json!([["ex:p1", "ex:p2"], ["ex:p1", "ex:p3"], ["ex:p2", "ex:p3"]]),
        "{q2}"
    );

    // 3. Multi-ledger whole-batch path (`open_batch_in_graph`) with VALUES UNDEF.
    let alias2 = "graph/reconcile-indexed-other";
    let other0 = genesis_ledger(&fluree, alias2).await;
    let other_txn = json!({
        "@context": ctx(),
        "@graph": [
            {"@id": "ex:p1", "ex:label": "L1"},
            {"@id": "ex:p2", "ex:label": "L2"}
        ]
    });
    let _other = fluree
        .insert(other0, &other_txn)
        .await
        .expect("insert other")
        .ledger;

    let q3 = format!(
        "PREFIX ex: <http://example.org/ns/> \
         SELECT ?n ?k FROM <{alias}> FROM NAMED <{alias2}> WHERE {{ \
           VALUES ?k {{ ex:uk }} \
           GRAPH <{alias2}> {{ \
             ?p ex:label ?n . \
             VALUES (?p ?k) {{ (ex:p1 ex:uk) (ex:p2 UNDEF) }} \
           }} \
         }} ORDER BY ?n"
    );
    let rows = fluree
        .query_from()
        .sparql(&q3)
        .execute_formatted()
        .await
        .expect("sparql q3");
    let bindings: Vec<(&str, &str)> = rows["results"]["bindings"]
        .as_array()
        .expect("bindings array")
        .iter()
        .map(|b| {
            (
                b["n"]["value"].as_str().expect("n"),
                b["k"]["value"].as_str().expect("k"),
            )
        })
        .collect();
    assert_eq!(
        bindings,
        vec![
            ("L1", "http://example.org/ns/uk"),
            ("L2", "http://example.org/ns/uk"),
        ],
        "{q3}"
    );
}
