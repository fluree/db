//! View-policy enforcement on an Iceberg (R2RML) graph source.
//!
//! Drives the committed local fixture `tests/fixtures/iceberg/silver/people`
//! (5 rows: alice..erin, `id`/`name`/`score`) through the same query builder
//! the server uses, with inline policies in `opts`, and checks every static
//! policy shape against the SAME policy on a native ledger holding identical
//! data — the native scan is the oracle for what a virtual source must return.
//!
//! `f:query` is the deliberate exception: a virtual source has no graph to run
//! a policy query against, so it fails closed where native would evaluate it.
//!
//! With the `sql` feature every parity shape also runs against a SQL source
//! over a fake endpoint holding the same five rows, so the SQL pushdown lane
//! (and the per-scan lane it declines to) is held to the same oracle.

#![cfg(all(feature = "iceberg", feature = "native"))]

#[cfg(feature = "sql")]
#[path = "support/fake_sql.rs"]
mod fake_sql;

#[path = "support/recording_ns.rs"]
#[allow(dead_code)]
mod recording_ns;

#[path = "support/span_capture.rs"]
mod span_capture;

use fluree_db_api::{FlureeBuilder, R2rmlCreateConfig};
use serde_json::{json, Value};

const PEOPLE_R2RML: &str = r#"
    @prefix rr: <http://www.w3.org/ns/r2rml#> .
    @prefix ex: <http://example.org/> .

    <http://example.org/mapping#PeopleMapping>
        a rr:TriplesMap ;
        rr:logicalTable [ rr:tableName "silver.people" ] ;
        rr:subjectMap [ rr:template "http://example.org/person/{id}" ; rr:class ex:Person ] ;
        rr:predicateObjectMap [ rr:predicate ex:name ; rr:objectMap [ rr:column "name" ] ] ;
        rr:predicateObjectMap [ rr:predicate ex:score ; rr:objectMap [ rr:column "score" ] ] .
"#;

/// `rdf:type` derived from a column (one class per person), no `rr:class`.
/// Keyed by `id`, so each row's class is its subject's.
const KINDS_R2RML: &str = r#"
    @prefix rr: <http://www.w3.org/ns/r2rml#> .
    @prefix rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .
    @prefix ex: <http://example.org/> .

    <http://example.org/mapping#KindMapping>
        a rr:TriplesMap ;
        rr:logicalTable [ rr:tableName "silver.people" ; <https://ns.flur.ee/db#key> ( "id" ) ] ;
        rr:subjectMap [ rr:template "http://example.org/person/{id}" ] ;
        rr:predicateObjectMap [
            rr:predicate rdf:type ;
            rr:objectMap [ rr:template "http://example.org/kind/{name}" ; rr:termType rr:IRI ]
        ] ;
        rr:predicateObjectMap [ rr:predicate ex:name ; rr:objectMap [ rr:column "name" ] ] .
"#;

const GS: &str = "local-people:main";
const KINDS_GS: &str = "local-kinds:main";
#[cfg(feature = "sql")]
const SQL_GS: &str = "sql-people:main";
#[cfg(feature = "sql")]
const SQL_KINDS: &str = "sql-kinds:main";

/// The same source twice: the Iceberg fixture, and (with `sql`) the fake
/// SQL endpoint over identical rows.
fn virtual_sources(iceberg: &'static str) -> Vec<&'static str> {
    #[cfg(feature = "sql")]
    {
        let sql = if iceberg == GS { SQL_GS } else { SQL_KINDS };
        vec![iceberg, sql]
    }
    #[cfg(not(feature = "sql"))]
    {
        vec![iceberg]
    }
}
const NATIVE: &str = "native-people:main";

fn table_location() -> String {
    format!(
        "file://{}/tests/fixtures/iceberg/silver/people",
        env!("CARGO_MANIFEST_DIR")
    )
}

fn allow_local_table() -> String {
    let loc = table_location();
    std::env::set_var(
        "FLUREE_ICEBERG_LOCAL_ROOTS",
        loc.strip_prefix("file://").unwrap_or(&loc),
    );
    loc
}

async fn setup() -> fluree_db_api::Fluree {
    let loc = allow_local_table();
    let fluree = FlureeBuilder::memory().build_memory();
    for (name, mapping) in [("local-people", PEOPLE_R2RML), ("local-kinds", KINDS_R2RML)] {
        let cfg = R2rmlCreateConfig::new_direct(name, &loc, mapping)
            .with_mapping_media_type("text/turtle");
        fluree
            .create_r2rml_graph_source(cfg)
            .await
            .expect("create graph source");
    }

    // The native twin of the fixture (same IRIs, classes, values) is the oracle.
    let ledger = fluree.create_ledger(NATIVE).await.expect("ledger");
    let people = [
        (1, "alice", 90),
        (2, "bob", 85),
        (3, "carol", 70),
        (4, "dave", 60),
        (5, "erin", 95),
    ];
    #[cfg(feature = "sql")]
    {
        let rows = people
            .iter()
            .map(|(id, name, score)| vec![json!(id), json!(name), json!(score)])
            .collect();
        let server = fake_sql::FakeSql::new()
            .table(fake_sql::Table::new(
                "silver.people",
                &[("id", "bigint"), ("name", "varchar"), ("score", "bigint")],
                rows,
            ))
            .mount()
            .await;
        for (name, mapping) in [("sql-people", PEOPLE_R2RML), ("sql-kinds", KINDS_R2RML)] {
            fluree
                .create_sql_graph_source(fluree_db_api::SqlCreateConfig::new(
                    name,
                    server.uri(),
                    mapping.to_string(),
                ))
                .await
                .expect("create sql graph source");
        }
        // The server lives on this test's runtime; dropping it would stop it.
        std::mem::forget(server);
    }
    let graph: Vec<Value> = people
        .iter()
        .map(|(id, name, score)| {
            json!({
                "@id": format!("http://example.org/person/{id}"),
                "@type": "http://example.org/Person",
                "http://example.org/name": name,
                "http://example.org/score": score,
            })
        })
        .collect();
    fluree
        .insert(ledger, &json!({ "@graph": graph }))
        .await
        .expect("seed native twin");
    fluree
}

fn context() -> Value {
    json!({
        "ex": "http://example.org/",
        "f": "https://ns.flur.ee/db#",
        "rdf": "http://www.w3.org/1999/02/22-rdf-syntax-ns#",
    })
}

fn deny(id: &str, targeting: Value) -> Value {
    let mut p =
        json!({ "@id": id, "@type": "f:AccessPolicy", "f:action": "f:view", "f:allow": false });
    for (k, v) in targeting.as_object().unwrap() {
        p[k] = v.clone();
    }
    p
}

fn allow(id: &str, targeting: Value) -> Value {
    let mut p =
        json!({ "@id": id, "@type": "f:AccessPolicy", "f:action": "f:view", "f:allow": true });
    for (k, v) in targeting.as_object().unwrap() {
        p[k] = v.clone();
    }
    p
}

fn on_property(iri: &str) -> Value {
    json!({ "f:onProperty": [{ "@id": iri }] })
}

fn on_class(iri: &str) -> Value {
    json!({ "f:onClass": [{ "@id": iri }] })
}

fn on_subject(iri: &str) -> Value {
    json!({ "f:onSubject": [{ "@id": iri }] })
}

/// Run `where`/`select` against `from` under `policies`, returning the rows
/// sorted so two sources can be compared regardless of scan order.
async fn run(
    fluree: &fluree_db_api::Fluree,
    from: &str,
    policies: Vec<Value>,
    default_allow: bool,
    select: Value,
    r#where: Value,
) -> Vec<String> {
    let q = json!({
        "@context": context(),
        "from": from,
        "opts": { "policy": policies, "default-allow": default_allow },
        "select": select,
        "where": r#where,
    });
    let rows = fluree
        .query_from()
        .jsonld(&q)
        .execute_formatted()
        .await
        .unwrap_or_else(|e| panic!("query against {from} failed: {e}"));
    // The native formatter compacts IRIs against the query context; the
    // virtual source emits them in full. Expand so row sets compare equal.
    let mut out: Vec<String> = rows
        .as_array()
        .expect("array result")
        .iter()
        .map(|r| {
            r.to_string()
                .replace("\"ex:", "\"http://example.org/")
                .replace("\"rdf:", "\"http://www.w3.org/1999/02/22-rdf-syntax-ns#")
        })
        .collect();
    out.sort();
    out
}

/// Assert the virtual source and the native twin agree on a policy + query.
async fn assert_parity(
    fluree: &fluree_db_api::Fluree,
    label: &str,
    policies: Vec<Value>,
    default_allow: bool,
    select: Value,
    r#where: Value,
    expected_rows: usize,
) {
    let native = run(
        fluree,
        NATIVE,
        policies.clone(),
        default_allow,
        select.clone(),
        r#where.clone(),
    )
    .await;
    for source in virtual_sources(GS) {
        let virt = run(
            fluree,
            source,
            policies.clone(),
            default_allow,
            select.clone(),
            r#where.clone(),
        )
        .await;
        assert_eq!(virt, native, "[{label}] {source} must match native twin");
    }
    assert_eq!(
        native.len(),
        expected_rows,
        "[{label}] oracle row count: {native:?}"
    );
}

fn name_query() -> (Value, Value) {
    (
        json!(["?s", "?name"]),
        json!({ "@id": "?s", "ex:name": "?name" }),
    )
}

#[tokio::test]
async fn static_policies_match_native_twin() {
    let fluree = setup().await;
    let (sel, wh) = name_query();

    // Baseline: no policy inputs => everything (the probe that found the gap).
    let q = json!({ "@context": context(), "from": GS, "select": sel, "where": wh });
    let rows = fluree
        .query_from()
        .jsonld(&q)
        .execute_formatted()
        .await
        .expect("baseline");
    assert_eq!(rows.as_array().unwrap().len(), 5);

    // f:onProperty
    assert_parity(
        &fluree,
        "deny name, default deny",
        vec![deny("ex:p", on_property("http://example.org/name"))],
        false,
        sel.clone(),
        wh.clone(),
        0,
    )
    .await;
    assert_parity(
        &fluree,
        "deny name, default allow",
        vec![deny("ex:p", on_property("http://example.org/name"))],
        true,
        sel.clone(),
        wh.clone(),
        0,
    )
    .await;
    assert_parity(
        &fluree,
        "allow name only, default deny",
        vec![allow("ex:p", on_property("http://example.org/name"))],
        false,
        sel.clone(),
        wh.clone(),
        5,
    )
    .await;
    assert_parity(
        &fluree,
        "allow name only, default deny: score hidden",
        vec![allow("ex:p", on_property("http://example.org/name"))],
        false,
        json!(["?s", "?score"]),
        json!({ "@id": "?s", "ex:score": "?score" }),
        0,
    )
    .await;

    // f:onClass — the class is static per triples map (rr:class), so the deny
    // covers every predicate the map declares, with no per-row work.
    assert_parity(
        &fluree,
        "deny Person, default allow",
        vec![deny("ex:c", on_class("http://example.org/Person"))],
        true,
        sel.clone(),
        wh.clone(),
        0,
    )
    .await;
    assert_parity(
        &fluree,
        "allow Person, default deny",
        vec![allow("ex:c", on_class("http://example.org/Person"))],
        false,
        sel.clone(),
        wh.clone(),
        5,
    )
    .await;
    assert_parity(
        &fluree,
        "deny other class, default allow",
        vec![deny("ex:c", on_class("http://example.org/Other"))],
        true,
        sel.clone(),
        wh.clone(),
        5,
    )
    .await;
    // onClass + onProperty intersect.
    assert_parity(
        &fluree,
        "allow Person.name only, default deny",
        vec![allow("ex:cp", json!({ "f:onClass": [{ "@id": "http://example.org/Person" }], "f:onProperty": [{ "@id": "http://example.org/name" }] }))],
        false,
        sel.clone(),
        wh.clone(),
        5,
    )
    .await;
    assert_parity(
        &fluree,
        "allow Person.name only, default deny: score hidden",
        vec![allow("ex:cp", json!({ "f:onClass": [{ "@id": "http://example.org/Person" }], "f:onProperty": [{ "@id": "http://example.org/name" }] }))],
        false,
        json!(["?s", "?score"]),
        json!({ "@id": "?s", "ex:score": "?score" }),
        0,
    )
    .await;

    // f:onSubject — per-row subject IRI compare.
    assert_parity(
        &fluree,
        "allow person/1 only",
        vec![allow("ex:s", on_subject("http://example.org/person/1"))],
        false,
        sel.clone(),
        wh.clone(),
        1,
    )
    .await;
    assert_parity(
        &fluree,
        "deny person/1, default allow",
        vec![deny("ex:s", on_subject("http://example.org/person/1"))],
        true,
        sel.clone(),
        wh.clone(),
        4,
    )
    .await;

    // Untargeted / default-only.
    assert_parity(
        &fluree,
        "no policies, default deny",
        vec![],
        false,
        sel.clone(),
        wh.clone(),
        0,
    )
    .await;
    assert_parity(
        &fluree,
        "no policies, default allow",
        vec![],
        true,
        sel.clone(),
        wh.clone(),
        5,
    )
    .await;
    assert_parity(
        &fluree,
        "untargeted deny",
        vec![deny("ex:d", json!({}))],
        true,
        sel.clone(),
        wh.clone(),
        0,
    )
    .await;
    assert_parity(
        &fluree,
        "untargeted allow",
        vec![allow("ex:a", json!({}))],
        false,
        sel.clone(),
        wh.clone(),
        5,
    )
    .await;

    // f:required gates.
    assert_parity(
        &fluree,
        "required deny beats allow",
        vec![allow("ex:a", on_property("http://example.org/name")), {
            let mut p = deny("ex:r", on_property("http://example.org/name"));
            p["f:required"] = json!(true);
            p
        }],
        true,
        sel.clone(),
        wh.clone(),
        0,
    )
    .await;
}

#[tokio::test]
async fn pattern_shapes_match_native_twin() {
    let fluree = setup().await;
    let deny_score = vec![deny("ex:p", on_property("http://example.org/score"))];

    // Same-subject star: a row needs every member viewable.
    assert_parity(
        &fluree,
        "star with hidden member",
        deny_score.clone(),
        true,
        json!(["?s", "?name", "?score"]),
        json!({ "@id": "?s", "ex:name": "?name", "ex:score": "?score" }),
        0,
    )
    .await;
    // OPTIONAL on the hidden member keeps the row, unbound.
    assert_parity(
        &fluree,
        "optional hidden member",
        deny_score.clone(),
        true,
        json!(["?s", "?name", "?score"]),
        json!([{ "@id": "?s", "ex:name": "?name" }, ["optional", { "@id": "?s", "ex:score": "?score" }]]),
        5,
    )
    .await;
    // Class-selected subject scan.
    assert_parity(
        &fluree,
        "class scan under class deny",
        vec![deny("ex:c", on_class("http://example.org/Person"))],
        true,
        json!(["?s"]),
        json!({ "@id": "?s", "@type": "ex:Person" }),
        0,
    )
    .await;
    assert_parity(
        &fluree,
        "class scan under property deny",
        deny_score.clone(),
        true,
        json!(["?s"]),
        json!({ "@id": "?s", "@type": "ex:Person" }),
        5,
    )
    .await;
    // Projected type var.
    assert_parity(
        &fluree,
        "type projection under class deny",
        vec![deny("ex:c", on_class("http://example.org/Person"))],
        true,
        json!(["?s", "?t"]),
        json!({ "@id": "?s", "@type": "?t" }),
        0,
    )
    .await;
    // Constant object.
    assert_parity(
        &fluree,
        "constant object under deny",
        vec![deny("ex:p", on_property("http://example.org/name"))],
        true,
        json!(["?s"]),
        json!({ "@id": "?s", "ex:name": "alice" }),
        0,
    )
    .await;
    assert_parity(
        &fluree,
        "constant object under allow",
        vec![allow("ex:p", on_property("http://example.org/name"))],
        false,
        json!(["?s"]),
        json!({ "@id": "?s", "ex:name": "alice" }),
        1,
    )
    .await;
    // Aggregates take the row-filtering path (the fused fold declines).
    assert_parity(
        &fluree,
        "count under deny",
        vec![deny("ex:p", on_property("http://example.org/name"))],
        true,
        json!(["(count ?s)"]),
        json!({ "@id": "?s", "ex:name": "?name" }),
        1,
    )
    .await;
    for source in virtual_sources(GS) {
        let counted = run(
            &fluree,
            source,
            vec![allow("ex:s", on_subject("http://example.org/person/1"))],
            false,
            json!(["(count ?s)"]),
            json!({ "@id": "?s", "ex:name": "?name" }),
        )
        .await;
        assert_eq!(
            counted,
            vec!["[1]".to_string()],
            "{source}: count sees only the allowed subject"
        );
    }
}

#[tokio::test]
async fn wildcard_scan_hides_denied_predicates() {
    let fluree = setup().await;
    let sel = json!(["?p", "?o"]);
    let wh = json!({ "@id": "http://example.org/person/1", "?p": "?o" });
    assert_parity(
        &fluree,
        "wildcard under score deny",
        vec![deny("ex:p", on_property("http://example.org/score"))],
        true,
        sel.clone(),
        wh.clone(),
        2, // rdf:type + ex:name
    )
    .await;
    assert_parity(
        &fluree,
        "wildcard under class deny",
        vec![deny("ex:c", on_class("http://example.org/Person"))],
        true,
        sel,
        wh,
        0,
    )
    .await;
}

#[tokio::test]
async fn query_policies_fail_closed() {
    let fluree = setup().await;
    let (sel, wh) = name_query();
    let gate = json!({
        "@id": "ex:q", "@type": "f:AccessPolicy", "f:action": "f:view",
        "f:onProperty": [{ "@id": "http://example.org/name" }],
        "f:query": { "@type": "@json", "@value": {
            "@context": { "ex": "http://example.org/" },
            "where": [{ "@id": "?$this", "ex:name": "alice" }]
        }}
    });
    // Native evaluates the query: alice's name is visible.
    let native = run(
        &fluree,
        NATIVE,
        vec![gate.clone()],
        true,
        sel.clone(),
        wh.clone(),
    )
    .await;
    assert_eq!(native.len(), 1, "oracle: {native:?}");
    // The virtual source cannot run it: the targeted flakes are denied.
    for source in virtual_sources(GS) {
        let virt = run(
            &fluree,
            source,
            vec![gate.clone()],
            true,
            sel.clone(),
            wh.clone(),
        )
        .await;
        assert!(
            virt.is_empty(),
            "f:query must fail closed on {source}: {virt:?}"
        );
    }
    // A static allow ahead of it still grants (allow-overrides, in order), as
    // native. (Listed after the gate, the failing query would deny first on
    // both sides for every subject the query rejects.)
    let both = vec![allow("ex:a", on_property("http://example.org/name")), gate];
    assert_parity(&fluree, "static allow + query", both, false, sel, wh, 5).await;
}

#[tokio::test]
async fn column_derived_classes_are_enforced_per_row() {
    let fluree = setup().await;
    for source in virtual_sources(KINDS_GS) {
        let q = |policies: Vec<Value>, default_allow: bool| {
            json!({
                "@context": context(),
                "from": source,
                "opts": { "policy": policies, "default-allow": default_allow },
                "select": ["?s", "?name"],
                "where": { "@id": "?s", "ex:name": "?name" },
            })
        };
        let count = |v: Value| v.as_array().map_or(0, Vec::len);

        let all = fluree
            .query_from()
            .jsonld(&q(vec![], true))
            .execute_formatted()
            .await
            .unwrap();
        assert_eq!(count(all), 5, "{source}");
        // Deny one row's class: only that row disappears.
        let hidden = fluree
            .query_from()
            .jsonld(&q(
                vec![deny("ex:c", on_class("http://example.org/kind/alice"))],
                true,
            ))
            .execute_formatted()
            .await
            .unwrap();
        assert_eq!(count(hidden.clone()), 4, "{source}: {hidden}");
        assert!(!hidden.to_string().contains("alice"));
        // Allow one row's class under default deny: only that row survives.
        let only = fluree
            .query_from()
            .jsonld(&q(
                vec![allow("ex:c", on_class("http://example.org/kind/bob"))],
                false,
            ))
            .execute_formatted()
            .await
            .unwrap();
        assert_eq!(count(only.clone()), 1, "{source}: {only}");
        assert!(only.to_string().contains("bob"));
    }
}

#[tokio::test]
async fn dataset_mode_enforces_per_graph() {
    let fluree = setup().await;
    for source in virtual_sources(GS) {
        // FROM NAMED + GRAPH over the virtual source, joined with the native twin.
        let q = json!({
            "@context": context(),
            "from": NATIVE,
            "from-named": [source],
            "opts": {
                "policy": [deny("ex:p", on_property("http://example.org/score"))],
                "default-allow": true
            },
            "select": ["?s", "?score"],
            "where": [["graph", source, { "@id": "?s", "ex:score": "?score" }]],
        });
        let rows = fluree
            .query_from()
            .jsonld(&q)
            .execute_formatted()
            .await
            .expect("dataset query");
        assert_eq!(rows.as_array().unwrap().len(), 0, "{rows}");
        let q_allowed = {
            let mut q = q.clone();
            q["opts"]["policy"] = json!([allow("ex:p", on_property("http://example.org/score"))]);
            q["opts"]["default-allow"] = json!(false);
            q
        };
        let rows = fluree
            .query_from()
            .jsonld(&q_allowed)
            .execute_formatted()
            .await
            .expect("dataset query");
        assert_eq!(rows.as_array().unwrap().len(), 5, "{source}: {rows}");
    }
}

/// A source registered with `--model`: its policies and class hierarchy come
/// from the model ledger's default graph, through the same cross-ledger
/// resolver a native ledger's `f:policySource` / `f:schemaSource` use.
#[tokio::test]
async fn model_ledger_supplies_policies_and_hierarchy() {
    let fluree = setup().await;
    const MODEL: &str = "governance:main";
    const GOVERNED: &str = "local-governed:main";

    // M: Person ⊑ Agent; the baseline (f:AccessPolicy) rule hides Agents;
    // a reader policy class grants Person.name; one identity holds it.
    let ledger = fluree.create_ledger(MODEL).await.expect("model ledger");
    fluree
        .insert(
            ledger,
            &json!({
                "@context": {
                    "ex": "http://example.org/",
                    "f": "https://ns.flur.ee/db#",
                    "rdfs": "http://www.w3.org/2000/01/rdf-schema#"
                },
                "@graph": [
                    { "@id": "ex:Person", "@type": "rdfs:Class", "rdfs:subClassOf": { "@id": "ex:Agent" } },
                    { "@id": "ex:Agent", "@type": "rdfs:Class" },
                    { "@id": "ex:hideAgents", "@type": "f:AccessPolicy", "f:action": { "@id": "f:view" },
                      "f:onClass": [{ "@id": "ex:Agent" }], "f:allow": false },
                    { "@id": "ex:readNames", "@type": "ex:ReaderPolicy", "f:action": { "@id": "f:view" },
                      "f:onClass": [{ "@id": "ex:Person" }], "f:onProperty": [{ "@id": "ex:name" }],
                      "f:allow": true },
                    { "@id": "http://example.org/users/reader", "f:policyClass": { "@id": "ex:ReaderPolicy" } }
                ]
            }),
        )
        .await
        .expect("seed model ledger");

    let cfg = R2rmlCreateConfig::new_direct("local-governed", table_location(), PEOPLE_R2RML)
        .with_mapping_media_type("text/turtle")
        .with_model(MODEL);
    fluree
        .create_r2rml_graph_source(cfg)
        .await
        .expect("governed source");

    let query = |opts: Value, select: Value, r#where: Value| {
        let mut q =
            json!({ "@context": context(), "from": GOVERNED, "select": select, "where": r#where });
        if !opts.is_null() {
            q["opts"] = opts;
        }
        q
    };
    let rows = |v: Value| v.as_array().map_or(0, Vec::len);
    let (sel, wh) = name_query();

    // Omitted request options still enforce the registered model defaults.
    let r = fluree
        .query_from()
        .jsonld(&query(json!(null), sel.clone(), wh.clone()))
        .execute_formatted()
        .await
        .unwrap();
    assert_eq!(rows(r), 0);

    // Anonymous governed request: the baseline f:AccessPolicy rules apply, and
    // `ex:Agent` reaches `ex:Person` through M's subclass hierarchy.
    let r = fluree
        .query_from()
        .jsonld(&query(
            json!({ "default-allow": true }),
            sel.clone(),
            wh.clone(),
        ))
        .execute_formatted()
        .await
        .unwrap();
    assert_eq!(
        rows(r.clone()),
        0,
        "subclass-expanded deny from the model: {r}"
    );

    // Identity known to M: its f:policyClass (looked up in M) selects the rules.
    let reader = json!({ "identity": "http://example.org/users/reader", "default-allow": false });
    let r = fluree
        .query_from()
        .jsonld(&query(reader.clone(), sel.clone(), wh.clone()))
        .execute_formatted()
        .await
        .unwrap();
    assert_eq!(rows(r.clone()), 5, "reader sees names: {r}");
    let r = fluree
        .query_from()
        .jsonld(&query(
            reader,
            json!(["?s", "?score"]),
            json!({ "@id": "?s", "ex:score": "?score" }),
        ))
        .execute_formatted()
        .await
        .unwrap();
    assert_eq!(rows(r.clone()), 0, "reader does not see scores: {r}");

    // Explicit policy-class selects the same rules without an identity.
    let r = fluree
        .query_from()
        .jsonld(&query(
            json!({ "policy-class": ["http://example.org/ReaderPolicy"], "default-allow": false }),
            sel.clone(),
            wh.clone(),
        ))
        .execute_formatted()
        .await
        .unwrap();
    assert_eq!(rows(r.clone()), 5, "{r}");

    // Identity unknown to M selects nothing; default-allow governs.
    let nobody = json!({ "identity": "http://example.org/users/nobody", "default-allow": false });
    let r = fluree
        .query_from()
        .jsonld(&query(nobody, sel, wh))
        .execute_formatted()
        .await
        .unwrap();
    assert_eq!(rows(r.clone()), 0, "{r}");
}

/// A source keeps the model ledger it was registered with. Once that ledger
/// is dropped and another created under its name, the source is suspended
/// rather than governed by whatever policies the new ledger holds; restoring
/// the dropped ledger lifts the suspension.
#[tokio::test]
async fn a_model_ledger_created_again_under_its_name_suspends_the_source() {
    async fn names_policy(fluree: &fluree_db_api::Fluree, allow: bool) {
        let ledger = fluree.create_ledger("swapped:main").await.expect("model");
        fluree
            .insert(
                ledger,
                &json!({
                    "@context": { "ex": "http://example.org/", "f": "https://ns.flur.ee/db#" },
                    "@id": "ex:names", "@type": "f:AccessPolicy", "f:action": { "@id": "f:view" },
                    "f:onProperty": [{ "@id": "ex:name" }], "f:allow": allow
                }),
            )
            .await
            .expect("seed model");
    }
    let fluree = setup().await;
    names_policy(&fluree, false).await;
    let cfg = R2rmlCreateConfig::new_direct("local-swapped", table_location(), PEOPLE_R2RML)
        .with_mapping_media_type("text/turtle")
        .with_model("swapped:main");
    fluree
        .create_r2rml_graph_source(cfg)
        .await
        .expect("governed source");

    let (select, r#where) = name_query();
    let query = json!({
        "@context": context(), "from": "local-swapped:main",
        "select": select, "where": r#where, "opts": { "default-allow": true }
    });
    let names = || fluree.query_from().jsonld(&query).execute_formatted();
    let rows = |v: Value| v.as_array().map_or(0, Vec::len);
    assert_eq!(rows(names().await.unwrap()), 0, "the model denies names");

    let dropped = fluree
        .drop_ledger("swapped", fluree_db_api::DropMode::Soft)
        .await
        .unwrap()
        .instance
        .unwrap();
    names_policy(&fluree, true).await;
    let err = names().await.expect_err("governed by another ledger");
    assert!(
        matches!(err, fluree_db_api::ApiError::GraphSourceSuspended(_)),
        "{err}"
    );

    fluree
        .drop_ledger("swapped", fluree_db_api::DropMode::Hard)
        .await
        .unwrap();
    fluree.restore_dropped(dropped.as_str()).await.unwrap();
    assert_eq!(rows(names().await.unwrap()), 0, "governed again");
}

/// `--model` is validated when the source is registered, and policies the
/// source will never be able to evaluate are reported up front.
#[tokio::test]
async fn registration_validates_model_and_warns_on_query_policies() {
    let fluree = setup().await;
    let cfg = |name: &str, model: &str| {
        R2rmlCreateConfig::new_direct(name, table_location(), PEOPLE_R2RML)
            .with_mapping_media_type("text/turtle")
            .with_model(model)
    };

    let err = fluree
        .create_r2rml_graph_source(cfg("bad-model", "nope:main"))
        .await
        .expect_err("unknown model ledger must be refused");
    assert!(err.to_string().contains("not found"), "{err}");

    let err = fluree
        .create_r2rml_graph_source(cfg("gs-model", GS))
        .await
        .expect_err("a graph source is not a model");
    assert!(err.to_string().contains("graph source"), "{err}");

    let ledger = fluree.create_ledger("gated:main").await.expect("model");
    fluree
        .insert(
            ledger,
            &json!({
                "@context": { "ex": "http://example.org/", "f": "https://ns.flur.ee/db#" },
                "@graph": [
                    { "@id": "ex:owners", "@type": "f:AccessPolicy", "f:action": { "@id": "f:view" },
                      "f:onClass": [{ "@id": "ex:Person" }],
                      "f:query": { "@type": "@json", "@value": { "where": [{ "@id": "?$this", "ex:owner": "?$identity" }] } } },
                    { "@id": "ex:plain", "@type": "f:AccessPolicy", "f:action": { "@id": "f:view" },
                      "f:onProperty": [{ "@id": "ex:name" }], "f:allow": true }
                ]
            }),
        )
        .await
        .expect("seed gated model");
    let created = fluree
        .create_r2rml_graph_source(cfg("gated-people", "gated:main"))
        .await
        .expect("registers with warnings");
    assert_eq!(
        created.model_warnings.len(),
        1,
        "{:?}",
        created.model_warnings
    );
    assert!(created.model_warnings[0].contains("http://example.org/owners"));
    assert!(created.model_warnings[0].contains("f:query"));
}

/// The tracked response names the policies the virtual source could not
/// evaluate, so a caller can tell a fail-closed `f:query` from an empty table.
#[tokio::test]
async fn tracked_response_lists_unevaluable_policies() {
    let fluree = setup().await;
    let (sel, wh) = name_query();
    let gate = json!({
        "@id": "ex:q", "@type": "f:AccessPolicy", "f:action": "f:view",
        "f:onProperty": [{ "@id": "http://example.org/name" }],
        "f:query": { "@type": "@json", "@value": { "where": [{ "@id": "?$this", "ex:name": "alice" }] } }
    });
    let q = json!({
        "@context": context(),
        "from": GS,
        "opts": { "policy": [gate], "default-allow": true, "meta": { "policy": true } },
        "select": sel,
        "where": wh,
    });
    let response = fluree
        .query_from()
        .jsonld(&q)
        .execute_tracked()
        .await
        .expect("tracked query");
    assert_eq!(response.result.as_array().map_or(0, Vec::len), 0);
    let enforcement = response.policy_enforcement.expect("enforced");
    assert!(enforcement.enforced);
    // Ids are reported as the policy wrote them (here the compact form).
    assert_eq!(enforcement.unevaluable_policies, vec!["ex:q".to_string()]);
}

/// A source's own `default-allow` keeps it readable to authenticated callers
/// that match no policy, without attaching a model.
#[tokio::test]
async fn source_default_allow_keeps_model_less_source_readable() {
    let fluree = setup().await;
    let cfg = R2rmlCreateConfig::new_direct("local-open", table_location(), PEOPLE_R2RML)
        .with_mapping_media_type("text/turtle")
        .with_default_allow(true);
    fluree
        .create_r2rml_graph_source(cfg)
        .await
        .expect("open source");

    let (sel, wh) = name_query();
    let q = |from: &str| {
        json!({
            "@context": context(),
            "from": from,
            "opts": { "identity": "http://example.org/users/anyone" },
            "select": sel,
            "where": wh,
        })
    };
    let open = fluree
        .query_from()
        .jsonld(&q("local-open:main"))
        .execute_formatted()
        .await
        .unwrap();
    assert_eq!(open.as_array().map_or(0, Vec::len), 5, "{open}");
    let closed = fluree
        .query_from()
        .jsonld(&q(GS))
        .execute_formatted()
        .await
        .unwrap();
    assert_eq!(closed.as_array().map_or(0, Vec::len), 0, "{closed}");
}

/// The graph-scoped builder (`fluree.graph(id).query()`, which the server's
/// SPARQL graph-source fallback uses) must enforce a governed source's model,
/// not just the `from`-driven builder.
///
/// Nothing downstream of `GraphQueryBuilder` wraps policy, so attaching the
/// model's `resolved_config` alone left the source readable.
#[tokio::test]
async fn graph_scoped_builder_enforces_governed_source() {
    let fluree = setup().await;
    const MODEL: &str = "governance-gsb:main";
    const GOVERNED: &str = "local-governed-gsb:main";

    let ledger = fluree.create_ledger(MODEL).await.expect("model ledger");
    fluree
        .insert(
            ledger,
            &json!({
                "@context": {
                    "ex": "http://example.org/",
                    "f": "https://ns.flur.ee/db#",
                    "rdfs": "http://www.w3.org/2000/01/rdf-schema#"
                },
                "@graph": [
                    { "@id": "ex:Person", "@type": "rdfs:Class" },
                    { "@id": "ex:hidePeople", "@type": "f:AccessPolicy",
                      "f:action": { "@id": "f:view" },
                      "f:onClass": [{ "@id": "ex:Person" }], "f:allow": false }
                ]
            }),
        )
        .await
        .expect("seed model ledger");

    let cfg = R2rmlCreateConfig::new_direct("local-governed-gsb", table_location(), PEOPLE_R2RML)
        .with_mapping_media_type("text/turtle")
        .with_model(MODEL);
    fluree
        .create_r2rml_graph_source(cfg)
        .await
        .expect("governed source");

    let (sel, wh) = name_query();
    let governed = json!({
        "@context": context(),
        "opts": { "default-allow": true },
        "select": sel.clone(),
        "where": wh.clone(),
    });
    let rows = |v: &Value| v.as_array().map_or(0, Vec::len);

    let via_graph = fluree
        .graph(GOVERNED)
        .query()
        .jsonld(&governed)
        .execute_formatted()
        .await
        .expect("graph-scoped query");
    assert_eq!(
        rows(&via_graph),
        0,
        "the model's deny must apply through the graph-scoped builder: {via_graph}"
    );

    // Parity with the `from`-driven builder, which already enforced it.
    let mut from_q = governed.clone();
    from_q["from"] = json!(GOVERNED);
    let via_from = fluree
        .query_from()
        .jsonld(&from_q)
        .execute_formatted()
        .await
        .expect("from-driven query");
    assert_eq!(rows(&via_from), 0, "{via_from}");

    // A request selecting no policy is governed by the model all the same, which
    // is what `apply_source_or_global_policy` has always done for the
    // `from`-driven builder. This assertion used to expect 5: the graph-scoped
    // builder returned the source unwrapped when the request carried no policy
    // input, so a bare read bypassed the model entirely.
    let open = json!({ "@context": context(), "select": sel.clone(), "where": wh.clone() });
    let via_graph_open = fluree
        .graph(GOVERNED)
        .query()
        .jsonld(&open)
        .execute_formatted()
        .await
        .expect("bare graph-scoped query");
    assert_eq!(rows(&via_graph_open), 0, "{via_graph_open}");

    let mut open_from = open.clone();
    open_from["from"] = json!(GOVERNED);
    let via_from_open = fluree
        .query_from()
        .jsonld(&open_from)
        .execute_formatted()
        .await
        .expect("bare from-driven query");
    assert_eq!(rows(&via_from_open), 0, "{via_from_open}");

    // Control: the same bare request against a source with no model stays
    // readable. Without it the two assertions above could pass on a builder that
    // denied every bare read rather than applying the model.
    const UNGOVERNED: &str = "local-open-gsb:main";
    let cfg = R2rmlCreateConfig::new_direct("local-open-gsb", table_location(), PEOPLE_R2RML)
        .with_mapping_media_type("text/turtle");
    fluree
        .create_r2rml_graph_source(cfg)
        .await
        .expect("model-less source");
    let ungoverned = json!({ "@context": context(), "select": sel, "where": wh });
    let via_graph_ungoverned = fluree
        .graph(UNGOVERNED)
        .query()
        .jsonld(&ungoverned)
        .execute_formatted()
        .await
        .expect("model-less graph-scoped query");
    assert_eq!(rows(&via_graph_ungoverned), 5, "{via_graph_ungoverned}");
}

/// `ORDER BY … LIMIT k` must not push a scan-side top-k under a view policy.
///
/// The fixture spans two data files — alice/bob/carol (score 77.25..91.5) and
/// dave/erin (64..99.9) — so a DESC top-k reads the dave/erin file first and
/// takes its k-th bound from rows the policy has NOT yet removed. With erin
/// denied and `k = 1` the bound rides at erin's 99.9, the alice file prunes
/// away, and the query answers dave (64) instead of alice (91.5).
///
/// The scan prunes by a column's bounds only where they sort as its terms do
/// (a `double` bound does not sort as the plain literals an un-annotated
/// column maps to) and only over a map whose rows cannot repeat a triple, so
/// `topk-people` declares the score's datatype and the table's key: it is
/// the source the top-k would prune. `topk-people-keyless` declares the
/// datatype alone and pins the decline over a map with no key.
///
/// Selects only `?s`: the fixture's scores differ from the native twin's, but
/// the rank order is identical, so the top-k subject set must match.
#[tokio::test]
async fn topk_limit_is_declined_under_view_policy() {
    const TOPK_GS: &str = "topk-people:main";
    const TOPK_KEYLESS: &str = "topk-people-keyless:main";
    let fluree = setup().await;
    let typed = PEOPLE_R2RML.replace(
        r#"rr:objectMap [ rr:column "score" ]"#,
        r#"rr:objectMap [ rr:column "score" ; rr:datatype <http://www.w3.org/2001/XMLSchema#double> ]"#,
    );
    let keyed = typed.replace(
        r#"rr:tableName "silver.people" ]"#,
        r#"rr:tableName "silver.people" ; <https://ns.flur.ee/db#key> ( "id" ) ]"#,
    );
    assert_eq!(typed.matches("XMLSchema#double").count(), 1);
    assert_eq!(keyed.matches("db#key").count(), 1);
    for (name, mapping) in [("topk-people", keyed), ("topk-people-keyless", typed)] {
        fluree
            .create_r2rml_graph_source(
                R2rmlCreateConfig::new_direct(name, table_location(), mapping)
                    .with_mapping_media_type("text/turtle"),
            )
            .await
            .expect("create graph source");
    }
    let policies = vec![deny(
        "ex:hide-top",
        on_subject("http://example.org/person/5"),
    )];
    let select = json!(["?s"]);
    let r#where = json!({ "@id": "?s", "ex:score": "?score" });

    let run_topk = |from: &'static str, policies: Vec<Value>, k: usize| {
        let fluree = &fluree;
        let (select, r#where) = (select.clone(), r#where.clone());
        async move {
            let q = json!({
                "@context": context(),
                "from": from,
                "opts": { "policy": policies, "default-allow": true },
                "select": select,
                "where": r#where,
                "orderBy": "(desc ?score)",
                "limit": k,
            });
            fluree
                .query_from()
                .jsonld(&q)
                .execute_formatted()
                .await
                .unwrap_or_else(|e| panic!("query against {from} failed: {e}"))
                .to_string()
                .replace("\"ex:", "\"http://example.org/")
        }
    };

    // k = 1 is the shape that prunes: the denied row alone fills the heap.
    for k in [1usize, 2, 3] {
        let native = run_topk(NATIVE, policies.clone(), k).await;
        for source in virtual_sources(GS).into_iter().chain([TOPK_GS]) {
            let virt = run_topk(source, policies.clone(), k).await;
            assert_eq!(
                virt, native,
                "top-{k} under an f:onSubject deny on {source} must match the native twin"
            );
        }
    }

    // Control: with no policy the scan-side top-k still runs over
    // `topk-people`, pruning the alice file, and still answers with the true
    // top scorer, so the guard above cannot pass vacuously by having disabled
    // the pushdown outright.
    let (store, _guard) = span_capture::init_test_tracing();
    let before = store.find_events("scan-side top-k prune").len();
    assert_eq!(
        run_topk(TOPK_GS, Vec::new(), 1).await,
        "[[\"http://example.org/person/5\"]]",
        "unpoliced top-1 must still be the highest scorer"
    );
    let prunes = &store.find_events("scan-side top-k prune")[before..];
    assert!(
        prunes
            .iter()
            .any(|e| e.fields.get("files_pruned").map(String::as_str) == Some("1")),
        "unpoliced, the top-k must prune the alice file: {:?}",
        prunes.iter().map(|e| &e.fields).collect::<Vec<_>>()
    );
    // The same typed map without the key declines the top-k even unpoliced:
    // its rows could repeat a triple, which the bound would count twice.
    let before = store.find_events("scan-side top-k prune").len();
    assert_eq!(
        run_topk(TOPK_KEYLESS, Vec::new(), 1).await,
        "[[\"http://example.org/person/5\"]]",
        "unpoliced top-1 over the keyless source"
    );
    assert!(
        store.find_events("scan-side top-k prune")[before..].is_empty(),
        "the keyless source must decline the top-k"
    );
}

/// A graph source's system graphs (`#txn-meta`) are genuinely empty, and the
/// view is deliberately not tagged as the virtual source. The model's
/// `resolved_config` must not ride along either: `wrap_policy` would take the
/// cross-ledger path with `virtual_source = false` and reject an identity that
/// carries no explicit `f:policyClass`, turning an empty result into an error.
#[tokio::test]
async fn txn_meta_on_a_governed_source_is_empty_not_an_error() {
    let fluree = setup().await;
    const MODEL: &str = "governance-tm:main";

    let ledger = fluree.create_ledger(MODEL).await.expect("model ledger");
    fluree
        .insert(
            ledger,
            &json!({
                "@context": { "ex": "http://example.org/", "f": "https://ns.flur.ee/db#" },
                "@graph": [{
                    "@id": "ex:hidePeople", "@type": "f:AccessPolicy",
                    "f:action": { "@id": "f:view" },
                    "f:onClass": [{ "@id": "ex:Person" }], "f:allow": false
                }]
            }),
        )
        .await
        .expect("seed model ledger");

    let cfg = R2rmlCreateConfig::new_direct("local-gov-tm", table_location(), PEOPLE_R2RML)
        .with_mapping_media_type("text/turtle")
        .with_model(MODEL);
    fluree
        .create_r2rml_graph_source(cfg)
        .await
        .expect("governed source");

    let (sel, wh) = name_query();
    // An identity with no explicit policy-class: the shape the cross-ledger
    // resolver rejects outright.
    let q = |from: Value| {
        json!({
            "@context": context(),
            "from": from,
            "opts": { "identity": "http://example.org/users/someone", "default-allow": false },
            "select": sel.clone(),
            "where": wh.clone(),
        })
    };

    for from in [
        json!("local-gov-tm:main#txn-meta"),
        json!({"@id": "local-gov-tm:main", "graph": "txn-meta"}),
        json!({"@id": "local-gov-tm:main", "@graph": "txn-meta"}),
    ] {
        let meta = fluree
            .query_from()
            .jsonld(&q(from.clone()))
            .execute_formatted()
            .await
            .expect("txn-meta on a governed source must not error");
        assert_eq!(meta, json!([]), "from={from}");
    }

    // The default graph still resolves the model and denies, so the assertion
    // above is not passing because governance was dropped everywhere.
    let default_graph = fluree
        .query_from()
        .jsonld(&q(json!("local-gov-tm:main")))
        .execute_formatted()
        .await
        .expect("default graph query");
    assert_eq!(default_graph.as_array().map_or(1, Vec::len), 0);
}

#[tokio::test]
async fn virtual_source_graph_selectors_preserve_routing_and_defaults() {
    let fluree = setup().await;
    for allow in [false, true] {
        let name = format!("selector-policy-{allow}");
        let source = format!("{name}:main");
        let cfg = R2rmlCreateConfig::new_direct(&name, table_location(), PEOPLE_R2RML)
            .with_mapping_media_type("text/turtle")
            .with_default_allow(allow);
        fluree.create_r2rml_graph_source(cfg).await.unwrap();

        for (from, metadata) in [
            (json!(source), false),
            (json!({"@id": source, "graph": "default"}), false),
            (json!({"@id": source, "@graph": "default"}), false),
            (json!(format!("{source}#txn-meta")), true),
            (json!({"@id": source, "graph": "txn-meta"}), true),
            (json!({"@id": source, "@graph": "txn-meta"}), true),
        ] {
            for crawl in [false, true] {
                let (select, wh) = name_query();
                let query = json!({
                    "@context": context(), "from": from,
                    "select": if crawl { json!({"?s": ["*"]}) } else { select },
                    "where": wh
                });
                let result = fluree
                    .query_from()
                    .jsonld(&query)
                    .execute_formatted()
                    .await
                    .unwrap();
                assert_eq!(
                    result.as_array().unwrap().len(),
                    if metadata || !allow { 0 } else { 5 },
                    "allow={allow}, crawl={crawl}, from={from}: {result}"
                );
            }
        }
    }
}

#[tokio::test]
async fn authorization_crawl_preserves_policy_across_formatting_terminals() {
    use fluree_db_api::{GovernanceOptions, PolicyAuthorization};
    let fluree = setup().await;
    for source in virtual_sources(GS) {
        for deny_all in [true, false] {
            let auth = PolicyAuthorization::from_trusted_options(if deny_all {
                GovernanceOptions::default()
            } else {
                GovernanceOptions {
                    policy: Some(json!([deny(
                        "ex:hideScore",
                        on_property("http://example.org/score")
                    )])),
                    default_allow: Some(true),
                    ..Default::default()
                }
            });
            let flat = json!({
                "@context": context(), "from": source, "select": ["?s"],
                "where": {"@id": "?s", "@type": "ex:Person"}
            });
            let flat_result = fluree
                .query_from()
                .jsonld(&flat)
                .authorization(&auth)
                .execute_formatted()
                .await
                .unwrap();
            assert_eq!(
                flat_result.as_array().unwrap().len(),
                if deny_all { 0 } else { 5 }
            );
            let crawl = json!({
                "@context": context(), "from": source, "select": {"?s": ["*"]},
                "where": {"@id": "?s", "@type": "ex:Person"}
            });
            let mut formatted = fluree
                .query_from()
                .jsonld(&crawl)
                .authorization(&auth)
                .execute_formatted()
                .await
                .unwrap();
            let string = fluree
                .query_from()
                .jsonld(&crawl)
                .authorization(&auth)
                .execute_formatted_string()
                .await
                .unwrap();
            let mut tracked = fluree
                .query_from()
                .jsonld(&crawl)
                .authorization(&auth)
                .execute_tracked()
                .await
                .unwrap()
                .result;
            let mut parsed_string = serde_json::from_str::<Value>(&string).unwrap();
            // Independent unordered scans may finish reading the Parquet files in
            // different orders. Normalize results without changing the query plan.
            for result in [&mut formatted, &mut parsed_string, &mut tracked] {
                result
                    .as_array_mut()
                    .unwrap()
                    .sort_by(|a, b| a["@id"].as_str().unwrap().cmp(b["@id"].as_str().unwrap()));
            }
            assert_eq!(formatted, parsed_string);
            assert_eq!(formatted, tracked);
            assert_eq!(
                formatted.as_array().unwrap().len(),
                if deny_all { 0 } else { 5 }
            );
            if !deny_all {
                assert!(formatted.to_string().contains("alice"));
                assert!(
                    !formatted.to_string().contains("score"),
                    "{source}: {formatted}"
                );
            }
        }
    }
}

/// A class-targeted view policy over a map deriving `rdf:type` from a
/// column, whose table declares no key: another row could give a subject a
/// class this row does not show, so the policy cannot be decided per row and
/// the query is refused, naming the map and the remedy.
#[tokio::test]
async fn a_class_policy_over_unkeyed_derived_classes_is_refused() {
    let fluree = setup().await;
    let keyless = KINDS_R2RML.replace(
        r#"rr:tableName "silver.people" ; <https://ns.flur.ee/db#key> ( "id" ) ]"#,
        r#"rr:tableName "silver.people" ]"#,
    );
    assert_ne!(keyless, KINDS_R2RML);
    fluree
        .create_r2rml_graph_source(
            R2rmlCreateConfig::new_direct("local-kinds-keyless", table_location(), keyless)
                .with_mapping_media_type("text/turtle"),
        )
        .await
        .expect("create graph source");
    let q = json!({
        "@context": context(),
        "from": "local-kinds-keyless:main",
        "opts": {
            "policy": [deny("ex:c", on_class("http://example.org/kind/alice"))],
            "default-allow": true
        },
        "select": ["?s", "?name"],
        "where": { "@id": "?s", "ex:name": "?name" },
    });
    let err = fluree
        .query_from()
        .jsonld(&q)
        .execute_formatted()
        .await
        .expect_err("a class policy the rows cannot decide is refused");
    let text = err.to_string();
    assert!(
        text.contains("cannot be decided")
            && text.contains("KindMapping")
            && text.contains("f:key"),
        "{text}"
    );
}

/// Graph sources governed by a model that hides every `ex:Person`: an
/// Iceberg source and, with `sql`, a SQL source over the same rows.
async fn graph_governed_sources(fluree: &fluree_db_api::Fluree) -> Vec<&'static str> {
    const MODEL: &str = "governance-graph:main";
    let ledger = fluree.create_ledger(MODEL).await.expect("model ledger");
    fluree
        .insert(
            ledger,
            &json!({
                "@context": {
                    "ex": "http://example.org/",
                    "f": "https://ns.flur.ee/db#",
                    "rdfs": "http://www.w3.org/2000/01/rdf-schema#"
                },
                "@graph": [
                    { "@id": "ex:Person", "@type": "rdfs:Class" },
                    { "@id": "ex:hidePeople", "@type": "f:AccessPolicy",
                      "f:action": { "@id": "f:view" },
                      "f:onClass": [{ "@id": "ex:Person" }], "f:allow": false }
                ]
            }),
        )
        .await
        .expect("seed model ledger");
    fluree
        .create_r2rml_graph_source(
            R2rmlCreateConfig::new_direct("graph-governed", table_location(), PEOPLE_R2RML)
                .with_mapping_media_type("text/turtle")
                .with_model(MODEL),
        )
        .await
        .expect("governed source");
    #[allow(unused_mut)]
    let mut sources = vec!["graph-governed:main"];
    #[cfg(feature = "sql")]
    {
        let rows = (1..=5)
            .map(|id| vec![json!(id), json!(format!("p{id}")), json!(50 + id)])
            .collect();
        let server = fake_sql::FakeSql::new()
            .table(fake_sql::Table::new(
                "silver.people",
                &[("id", "bigint"), ("name", "varchar"), ("score", "bigint")],
                rows,
            ))
            .mount()
            .await;
        let mut cfg = fluree_db_api::SqlCreateConfig::new(
            "graph-governed-sql",
            server.uri(),
            PEOPLE_R2RML.to_string(),
        );
        cfg.model = Some(MODEL.to_string());
        fluree
            .create_sql_graph_source(cfg)
            .await
            .expect("governed sql source");
        // The server lives on this test's runtime; dropping it would stop it.
        std::mem::forget(server);
        sources.push("graph-governed-sql:main");
    }
    sources
}

/// Rows of a formatted result, SPARQL or JSON-LD.
fn result_len(v: &Value) -> usize {
    v.as_array()
        .map(Vec::len)
        .or_else(|| v["results"]["bindings"].as_array().map(Vec::len))
        .unwrap_or(usize::MAX)
}

/// Every query in `shapes` against `source` answers as many rows as the source
/// queried directly under the same request options does (an error counts as
/// a disagreement).
async fn graph_scope_disagreements(
    fluree: &fluree_db_api::Fluree,
    source: &str,
    shapes: Vec<(String, Result<Value, String>, Option<Value>)>,
) -> Vec<String> {
    let mut wrong = Vec::new();
    for (label, got, opts) in shapes {
        let mut direct = json!({
            "@context": context(),
            "from": source,
            "select": ["?s", "?n"],
            "where": { "@id": "?s", "ex:name": "?n" },
        });
        if let Some(opts) = opts {
            direct["opts"] = opts;
        }
        let direct = fluree
            .query_from()
            .jsonld(&direct)
            .execute_formatted()
            .await
            .unwrap_or_else(|e| panic!("{source} direct: {e}"));
        assert_eq!(
            result_len(&direct),
            0,
            "{source}: the model hides every person"
        );
        match got {
            Ok(v) if result_len(&v) == result_len(&direct) => {}
            Ok(v) => wrong.push(format!(
                "{source} {label}: {} rows where the source answers {}: {v}",
                result_len(&v),
                result_len(&direct)
            )),
            Err(e) => wrong.push(format!("{source} {label}: error {e}")),
        }
    }
    wrong
}

/// A governed graph source that is a named graph of a dataset keeps its own
/// view policy when the query reaches it through `GRAPH`, whatever the
/// default graph's policy: none, or a request policy that would allow its
/// rows. Its model hides every `ex:Person`, so each shape answers as the
/// source queried directly with the same request does: no rows.
#[tokio::test]
async fn a_governed_source_in_a_dataset_keeps_its_own_policy() {
    let fluree = setup().await;
    let mut wrong = Vec::new();
    for source in graph_governed_sources(&fluree).await {
        let named = json!({
            "@context": context(),
            "from": NATIVE,
            "from-named": [source],
            "select": ["?s", "?n"],
            "where": [["graph", source, { "@id": "?s", "ex:name": "?n" }]],
        });
        let request_opts = json!({
            "policy": [allow("ex:anyName", on_property("http://example.org/name"))],
            "default-allow": true
        });
        let mut with_opts = named.clone();
        with_opts["opts"] = request_opts.clone();
        let sparql = format!(
            "SELECT ?s ?n FROM <{NATIVE}> FROM NAMED <{source}> \
             WHERE {{ GRAPH <{source}> {{ ?s <http://example.org/name> ?n }} }}"
        );
        let run_jsonld = |q: Value| {
            let fluree = &fluree;
            async move {
                fluree
                    .query_from()
                    .jsonld(&q)
                    .execute_formatted()
                    .await
                    .map_err(|e| e.to_string())
            }
        };
        let shapes = vec![
            (
                "JSON-LD from + from-named + graph".to_string(),
                run_jsonld(named).await,
                None,
            ),
            (
                "JSON-LD from + from-named + graph, request policy".to_string(),
                run_jsonld(with_opts).await,
                Some(request_opts),
            ),
            (
                "SPARQL FROM + FROM NAMED + GRAPH".to_string(),
                fluree
                    .query_from()
                    .sparql(&sparql)
                    .execute_formatted()
                    .await
                    .map_err(|e| e.to_string()),
                None,
            ),
        ];
        wrong.extend(graph_scope_disagreements(&fluree, source, shapes).await);
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// A source in a dataset is read under its own policy whatever name the
/// dataset gives it. In a dataset assembled by hand beside a ledger, with no
/// other spelling of its name to reach it by, a governed source named by its
/// `urn:fluree:` spelling or its bare id shows what its own view shows, rows
/// and a count.
#[tokio::test]
async fn a_source_named_by_any_spelling_is_read_under_its_own_policy() {
    use fluree_db_api::GovernanceOptions;
    let fluree = setup().await;
    let mut wrong = Vec::new();
    // With no request options the source's model denies everything; with
    // default-allow its class rule hides the people, which the source's own
    // policy names by its own encoding of the class.
    let allow = GovernanceOptions {
        default_allow: Some(true),
        ..Default::default()
    };
    let mut cases = Vec::new();
    for source in graph_governed_sources(&fluree).await {
        let view = fluree.db_or_graph_source(source).await.expect("view");
        let ledger = fluree.db(NATIVE).await.expect("ledger");
        cases.push((
            source,
            "no options",
            fluree
                .wrap_policy_defaults(view.clone())
                .await
                .expect("source policy"),
            fluree
                .wrap_policy_defaults(ledger.clone())
                .await
                .expect("ledger policy"),
        ));
        cases.push((
            source,
            "default-allow",
            fluree
                .wrap_policy(view, &allow)
                .await
                .expect("source policy"),
            fluree
                .wrap_policy(ledger, &allow)
                .await
                .expect("ledger policy"),
        ));
    }
    for (source, label, own, native) in cases {
        for (shape, select) in [("rows", "?s ?n"), ("count", "(COUNT(?s) AS ?c)")] {
            let body = "?s <http://example.org/name> ?n";
            let expected = fluree
                .query(&own, format!("SELECT {select} WHERE {{ {body} }}").as_str())
                .await
                .map_err(|e| e.to_string())
                .and_then(|r| r.to_sparql_json(&own.snapshot).map_err(|e| e.to_string()));
            for name in [format!("urn:fluree:{source}"), source.to_string()] {
                let dataset = fluree_db_api::DataSetDb::new()
                    .with_default(native.clone())
                    .with_named(name.as_str(), own.clone());
                let got = fluree
                    .query_dataset(
                        &dataset,
                        format!("SELECT {select} WHERE {{ GRAPH <{name}> {{ {body} }} }}").as_str(),
                    )
                    .await
                    .map_err(|e| e.to_string())
                    .and_then(|r| r.to_sparql_json(&own.snapshot).map_err(|e| e.to_string()));
                let counted = |v: &Result<Value, String>| match v {
                    Ok(v) if shape == "count" => v["results"]["bindings"][0]["c"]["value"]
                        .as_str()
                        .map(str::to_string),
                    Ok(v) => Some(result_len(v).to_string()),
                    Err(e) => Some(e.clone()),
                };
                if counted(&got) != counted(&expected) {
                    wrong.push(format!(
                        "{source} as {name} [{label}] ({shape}): {:?}, its own view {:?}",
                        counted(&got),
                        counted(&expected)
                    ));
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// A graph source is read through a graph scope only as a named graph of the
/// query's dataset. A query over one ledger that names one in a graph scope,
/// or gives it to the scope's graph variable, without naming it in
/// `from-named` / `FROM NAMED` does not read it, governed or not: it is
/// refused with a 400 that names the source and the remedy. JSON-LD's `from`
/// runs on the ledger's view, and SPARQL's `FROM` on a dataset with no such
/// named graph, which answered no rows.
#[tokio::test]
async fn a_source_named_by_graph_outside_the_dataset_is_not_read() {
    let fluree = setup().await;
    let mut sources = graph_governed_sources(&fluree).await;
    sources.extend(virtual_sources(GS));
    let pattern = json!({ "@id": "?s", "ex:name": "?n" });
    let mut wrong = Vec::new();
    for source in sources {
        let remedy = format!(
            "Name it in from-named (SPARQL: FROM NAMED <{source}>) and use GRAPH \
             <{source}> or VALUES ?g {{ <{source}> }}"
        );
        let jsonld = [
            (
                "JSON-LD from + graph",
                json!([["graph", source, pattern.clone()]]),
            ),
            (
                "JSON-LD from + values ?g + graph ?g",
                json!([
                    ["values", ["?g", [source]]],
                    ["graph", "?g", pattern.clone()]
                ]),
            ),
        ];
        for (label, wh) in jsonld {
            let q = json!({
                "@context": context(), "from": NATIVE, "select": ["?s", "?n"], "where": wh,
            });
            match fluree.query_from().jsonld(&q).execute_formatted().await {
                Err(e) if e.status_code() == 400 && e.to_string().contains(&remedy) => {}
                Err(e) => wrong.push(format!("{source} {label}: {} {e}", e.status_code())),
                Ok(v) => wrong.push(format!("{source} {label}: answered {v}")),
            }
        }
        let sparql = [
            (
                "SPARQL FROM + GRAPH",
                format!("GRAPH <{source}> {{ ?s <http://example.org/name> ?n }}"),
            ),
            (
                "SPARQL FROM + VALUES ?g + GRAPH ?g",
                format!(
                    "VALUES ?g {{ <{source}> }} GRAPH ?g {{ ?s <http://example.org/name> ?n }}"
                ),
            ),
        ];
        for (label, body) in sparql {
            let q = format!("SELECT ?s ?n FROM <{NATIVE}> WHERE {{ {body} }}");
            match fluree.query_from().sparql(&q).execute_formatted().await {
                Err(e) if e.status_code() == 400 && e.to_string().contains(&remedy) => {}
                Err(e) => wrong.push(format!("{source} {label}: {} {e}", e.status_code())),
                Ok(v) => wrong.push(format!("{source} {label}: answered {v}")),
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// Graph sources over `silver.people` registered with `model`: an Iceberg
/// source named `name` and, with `sql`, a SQL source `name-sql` over the same
/// five rows.
async fn sources_with_model(
    fluree: &fluree_db_api::Fluree,
    name: &str,
    model: &str,
) -> Vec<String> {
    fluree
        .create_r2rml_graph_source(
            R2rmlCreateConfig::new_direct(name, table_location(), PEOPLE_R2RML)
                .with_mapping_media_type("text/turtle")
                .with_model(model),
        )
        .await
        .expect("governed source");
    #[allow(unused_mut)]
    let mut sources = vec![format!("{name}:main")];
    #[cfg(feature = "sql")]
    {
        let rows = (1..=5)
            .map(|id| vec![json!(id), json!(format!("p{id}")), json!(50 + id)])
            .collect();
        let server = fake_sql::FakeSql::new()
            .table(fake_sql::Table::new(
                "silver.people",
                &[("id", "bigint"), ("name", "varchar"), ("score", "bigint")],
                rows,
            ))
            .mount()
            .await;
        let mut cfg = fluree_db_api::SqlCreateConfig::new(
            format!("{name}-sql"),
            server.uri(),
            PEOPLE_R2RML.to_string(),
        );
        cfg.model = Some(model.to_string());
        fluree
            .create_sql_graph_source(cfg)
            .await
            .expect("governed sql source");
        std::mem::forget(server);
        sources.push(format!("{name}-sql:main"));
    }
    sources
}

/// `?s ex:name ?n` against `source` queried directly with `opts`, as rows.
async fn direct_rows(fluree: &fluree_db_api::Fluree, source: &str, opts: &Option<Value>) -> usize {
    let mut q = json!({
        "@context": context(),
        "from": source,
        "select": ["?s", "?n"],
        "where": { "@id": "?s", "ex:name": "?n" },
    });
    if let Some(o) = opts {
        q["opts"] = o.clone();
    }
    let r = fluree
        .query_from()
        .jsonld(&q)
        .execute_formatted()
        .await
        .unwrap_or_else(|e| panic!("{source} direct: {e}"));
    result_len(&r)
}

/// `?s ex:name ?n` reaching `source` through a graph scope from the native
/// ledger, with the source a named graph of the dataset: JSON-LD naming it in
/// the graph pattern, JSON-LD binding a graph variable with `values`, and
/// SPARQL with `FROM NAMED` (its options as connection options). Each answers
/// as many rows as the source queried directly with the same options does.
async fn graph_scope_rows_match_direct(
    fluree: &fluree_db_api::Fluree,
    source: &str,
    opts: Option<Value>,
) -> Vec<String> {
    let want = direct_rows(fluree, source, &opts).await;
    let pattern = json!({ "@id": "?s", "ex:name": "?n" });
    let mut shapes: Vec<(&str, Value)> = vec![
        (
            "JSON-LD from + from-named + graph",
            json!({ "from": NATIVE, "from-named": [source],
                    "where": [["graph", source, pattern.clone()]] }),
        ),
        (
            "JSON-LD from + from-named + values ?g + graph ?g",
            json!({ "from": NATIVE, "from-named": [source], "where": [
                ["values", ["?g", [source]]],
                ["graph", "?g", pattern.clone()]
            ] }),
        ),
    ];
    let mut wrong = Vec::new();
    for (label, q) in &mut shapes {
        q["@context"] = context();
        q["select"] = json!(["?s", "?n"]);
        if let Some(o) = &opts {
            q["opts"] = o.clone();
        }
        match fluree.query_from().jsonld(q).execute_formatted().await {
            Ok(v) if result_len(&v) == want => {}
            other => wrong.push(format!("{source} {label}: {other:?}, direct {want}")),
        }
    }
    let sparql = format!(
        "SELECT ?s ?n FROM <{NATIVE}> FROM NAMED <{source}> \
         WHERE {{ GRAPH <{source}> {{ ?s <http://example.org/name> ?n }} }}"
    );
    let mut builder = fluree.query_from().sparql(&sparql);
    if let Some(o) = &opts {
        builder = builder.connection_opts(
            fluree_db_api::GovernanceOptions::from_json(&json!({ "opts": o }))
                .expect("governance options"),
        );
    }
    match builder.execute_formatted().await {
        Ok(v) if result_len(&v) == want => {}
        other => wrong.push(format!(
            "{source} SPARQL FROM NAMED + GRAPH: {other:?}, direct {want}"
        )),
    }
    wrong
}

/// A source named in the dataset is read through a graph scope with its own
/// policy, by name or through a graph variable bound with `values`: a governed
/// one as it answers directly, an ungoverned one wholly.
#[tokio::test]
async fn a_source_in_the_dataset_is_read_through_a_graph_scope_under_its_own_policy() {
    let fluree = setup().await;
    let mut sources: Vec<String> = graph_governed_sources(&fluree)
        .await
        .into_iter()
        .map(str::to_string)
        .collect();
    sources.extend(virtual_sources(GS).into_iter().map(str::to_string));
    let mut wrong = Vec::new();
    for source in &sources {
        wrong.extend(graph_scope_rows_match_direct(&fluree, source, None).await);
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// A graph variable bound from data to a source's name reaches it outside the
/// query's dataset, under the native ledger's policy: refused with a 400 that
/// names the source and how to read it, governed or not.
#[tokio::test]
async fn a_graph_variable_bound_from_data_is_refused_with_the_remedy() {
    let fluree = setup().await;
    let mut sources: Vec<String> = graph_governed_sources(&fluree)
        .await
        .into_iter()
        .map(str::to_string)
        .collect();
    sources.push(GS.to_string());
    let ledger = fluree.ledger(NATIVE).await.expect("native ledger");
    fluree
        .insert(
            ledger,
            &json!({ "@graph": sources.iter().enumerate().map(|(i, s)| json!({
                "@id": format!("http://example.org/pointer/{i}"),
                "http://example.org/graph": s,
            })).collect::<Vec<_>>() }),
        )
        .await
        .expect("seed pointers");
    let mut wrong = Vec::new();
    for (i, source) in sources.iter().enumerate() {
        let q = json!({
            "@context": context(),
            "from": NATIVE,
            "select": ["?s", "?n"],
            "where": [
                { "@id": format!("http://example.org/pointer/{i}"), "ex:graph": "?g" },
                ["graph", "?g", { "@id": "?s", "ex:name": "?n" }]
            ],
        });
        match fluree.query_from().jsonld(&q).execute_formatted().await {
            Err(e) => {
                let text = e.to_string();
                let remedy = format!(
                    "Name it in from-named (SPARQL: FROM NAMED <{source}>) and use GRAPH \
                     <{source}> or VALUES ?g {{ <{source}> }}"
                );
                if !text.contains(source.as_str()) || !text.contains(&remedy) {
                    wrong.push(format!("{source}: {text}"));
                }
                if e.status_code() != 400 {
                    wrong.push(format!("{source}: status {} for {text}", e.status_code()));
                }
            }
            Ok(v) => wrong.push(format!("{source}: answered {v}")),
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// An ungoverned source in a graph scope beside a native default graph under a
/// request policy keeps every row the request leaves it, as a direct query
/// with the same options does: the request's policy governs it, nothing else.
#[tokio::test]
async fn an_ungoverned_source_beside_a_governed_default_graph_keeps_its_rows() {
    let fluree = setup().await;
    let opts = json!({
        "policy": [deny("ex:noScore", on_property("http://example.org/score"))],
        "default-allow": true
    });
    let mut wrong = Vec::new();
    for source in virtual_sources(GS) {
        assert_eq!(direct_rows(&fluree, source, &Some(opts.clone())).await, 5);
        wrong.extend(graph_scope_rows_match_direct(&fluree, source, Some(opts.clone())).await);
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// A root caller reads a governed source through a graph scope unfiltered, as
/// a direct query with the root policy does, where the dataset names it.
#[tokio::test]
async fn a_root_caller_reads_a_governed_source_unfiltered_through_a_graph_scope() {
    use fluree_db_api::{PolicyContext, PolicyWrapper};
    let fluree = setup().await;
    let mut wrong = Vec::new();
    for source in graph_governed_sources(&fluree).await {
        let run = |q: Value| {
            let fluree = &fluree;
            async move {
                fluree
                    .query_from()
                    .jsonld(&q)
                    .policy(PolicyContext::new(PolicyWrapper::root(), None))
                    .execute_formatted()
                    .await
                    .map(|v| result_len(&v))
                    .map_err(|e| e.to_string())
            }
        };
        let pattern = json!({ "@id": "?s", "ex:name": "?n" });
        let direct = run(json!({ "@context": context(), "from": source,
                                 "select": ["?s", "?n"], "where": pattern.clone() }))
        .await;
        let named = run(
            json!({ "@context": context(), "from": NATIVE, "from-named": [source],
                                "select": ["?s", "?n"],
                                "where": [["graph", source, pattern.clone()]] }),
        )
        .await;
        let graph = run(json!({ "@context": context(), "from": NATIVE,
                                "select": ["?s", "?n"],
                                "where": [["graph", source, pattern.clone()]] }))
        .await;
        // Outside the dataset the source is not read, whoever asks.
        let refused = matches!(&graph, Err(e) if e.contains("Name it in from-named"));
        if direct != Ok(5) || named != direct || !refused {
            wrong.push(format!(
                "{source}: direct {direct:?}, from-named {named:?}, graph {graph:?}"
            ));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// A request selecting policy by class reaches a governed source through a
/// graph scope under both the request's options and the source's model, as a
/// direct query with the same options: the model's reader class grants names,
/// and a request policy hiding one person narrows that further.
#[tokio::test]
async fn a_request_policy_and_the_model_both_apply_through_a_graph_scope() {
    let fluree = setup().await;
    const MODEL: &str = "governance-reader:main";
    let ledger = fluree.create_ledger(MODEL).await.expect("model ledger");
    fluree
        .insert(
            ledger,
            &json!({
                "@context": {
                    "ex": "http://example.org/",
                    "f": "https://ns.flur.ee/db#",
                    "rdfs": "http://www.w3.org/2000/01/rdf-schema#"
                },
                "@graph": [
                    { "@id": "ex:Person", "@type": "rdfs:Class" },
                    { "@id": "ex:hidePeople", "@type": "f:AccessPolicy",
                      "f:action": { "@id": "f:view" },
                      "f:onClass": [{ "@id": "ex:Person" }], "f:allow": false },
                    { "@id": "ex:readNames", "@type": "ex:ReaderPolicy",
                      "f:action": { "@id": "f:view" },
                      "f:onClass": [{ "@id": "ex:Person" }],
                      "f:onProperty": [{ "@id": "ex:name" }], "f:allow": true }
                ]
            }),
        )
        .await
        .expect("seed model ledger");
    let reader = json!({
        "policy-class": ["http://example.org/ReaderPolicy"],
        "default-allow": false
    });
    let narrowed = json!({
        "policy-class": ["http://example.org/ReaderPolicy"],
        "policy": [deny("ex:hideAlice", on_subject("http://example.org/person/1"))],
        "default-allow": false
    });
    let mut wrong = Vec::new();
    for source in sources_with_model(&fluree, "graph-reader", MODEL).await {
        let all = direct_rows(&fluree, &source, &Some(reader.clone())).await;
        let fewer = direct_rows(&fluree, &source, &Some(narrowed.clone())).await;
        if !(all > 0 && fewer < all) {
            wrong.push(format!(
                "{source}: the oracle does not separate the options ({all}, {fewer})"
            ));
        }
        wrong.extend(graph_scope_rows_match_direct(&fluree, &source, Some(reader.clone())).await);
        wrong.extend(graph_scope_rows_match_direct(&fluree, &source, Some(narrowed.clone())).await);
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// An unbound graph variable ranges over the dataset's named graphs, graph
/// sources among them: each source answers under its own policy, with the
/// graph variable bound to its name. A governed source hiding every person
/// and an ungoverned one, on SPARQL and JSON-LD.
#[tokio::test]
async fn an_unbound_graph_variable_ranges_over_named_sources_under_their_own_policy() {
    let fluree = setup().await;
    let governed = graph_governed_sources(&fluree).await;
    let mut wrong = Vec::new();
    for (governed, ungoverned) in governed.iter().zip(virtual_sources(GS)) {
        let sparql = format!(
            "SELECT ?g ?s ?n FROM <{NATIVE}> FROM NAMED <{governed}> FROM NAMED <{ungoverned}> \
             WHERE {{ GRAPH ?g {{ ?s <http://example.org/name> ?n }} }}"
        );
        let jsonld = json!({
            "@context": context(),
            "from": NATIVE,
            "from-named": [governed, ungoverned],
            "select": ["?g", "?s", "?n"],
            "where": [["graph", "?g", { "@id": "?s", "ex:name": "?n" }]],
        });
        let graphs = |v: &Value| -> Vec<String> {
            let mut g: Vec<String> = match v["results"]["bindings"].as_array() {
                Some(b) => b
                    .iter()
                    .map(|r| r["g"]["value"].as_str().unwrap_or("").to_string())
                    .collect(),
                None => v
                    .as_array()
                    .map(|rows| {
                        rows.iter()
                            .map(|r| r[0].as_str().unwrap_or("").to_string())
                            .collect()
                    })
                    .unwrap_or_default(),
            };
            g.sort();
            g
        };
        for (label, got) in [
            (
                "SPARQL",
                fluree
                    .query_from()
                    .sparql(&sparql)
                    .execute_formatted()
                    .await,
            ),
            (
                "JSON-LD",
                fluree
                    .query_from()
                    .jsonld(&jsonld)
                    .execute_formatted()
                    .await,
            ),
        ] {
            match got {
                Ok(v) => {
                    let g = graphs(&v);
                    if g.len() != 5 || g.iter().any(|g| !g.ends_with(ungoverned)) {
                        wrong.push(format!("{label} {governed} + {ungoverned}: {g:?} from {v}"));
                    }
                }
                Err(e) => wrong.push(format!("{label} {governed} + {ungoverned}: {e}")),
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

// ---------------------------------------------------------------------------
// A governed source honors its model's override control
// ---------------------------------------------------------------------------

const ADMIN: &str = "did:key:admin";

/// A model ledger holding a deny on `ex:Person` (`f:AccessPolicy`), a grant of
/// `ex:name` to the `ex:ReaderPolicy` class, and an identity assigned that
/// class, with `override` (Turtle triples about `<urn:cfg:policy>`, or none)
/// as its policy defaults' override control.
async fn override_model(fluree: &fluree_db_api::Fluree, id: &str, override_ttl: Option<&str>) {
    let ledger = fluree.create_ledger(id).await.expect("model ledger");
    let r = fluree
        .insert(
            ledger,
            &json!({
                "@context": {
                    "ex": "http://example.org/",
                    "f": "https://ns.flur.ee/db#",
                    "rdfs": "http://www.w3.org/2000/01/rdf-schema#"
                },
                "@graph": [
                    { "@id": "ex:Person", "@type": "rdfs:Class" },
                    { "@id": "ex:hidePeople", "@type": "f:AccessPolicy",
                      "f:action": { "@id": "f:view" },
                      "f:onClass": [{ "@id": "ex:Person" }], "f:allow": false },
                    { "@id": "ex:readNames", "@type": "ex:ReaderPolicy",
                      "f:action": { "@id": "f:view" },
                      "f:onClass": [{ "@id": "ex:Person" }],
                      "f:onProperty": [{ "@id": "ex:name" }], "f:allow": true },
                    { "@id": "did:example:known", "f:policyClass": { "@id": "ex:ReaderPolicy" } }
                ]
            }),
        )
        .await
        .expect("seed model");
    if let Some(ttl) = override_ttl {
        let cfg = format!(
            r"@prefix f: <https://ns.flur.ee/db#> .
            @prefix rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .
            GRAPH <urn:fluree:{id}#config> {{
                <urn:cfg:main> rdf:type f:LedgerConfig .
                <urn:cfg:main> f:policyDefaults <urn:cfg:policy> .
                {ttl}
            }}"
        );
        fluree
            .stage_owned(r.ledger)
            .upsert_turtle(&cfg)
            .execute()
            .await
            .expect("model config");
    }
}

/// The override controls the tests compare: none (overrides allowed), none
/// at all permitted, and permitted only for the server identity `ADMIN`.
fn override_variants() -> [(&'static str, Option<String>); 4] {
    [
        ("no policy defaults", None),
        (
            "OverrideNone",
            Some("<urn:cfg:policy> f:overrideControl f:OverrideNone .".to_string()),
        ),
        (
            "IdentityRestricted(admin)",
            Some(format!(
                "<urn:cfg:policy> f:overrideControl <urn:cfg:oc> .
                 <urn:cfg:oc> f:controlMode f:IdentityRestricted .
                 <urn:cfg:oc> f:allowedIdentities <{ADMIN}> ."
            )),
        ),
        (
            "policy defaults, no override control",
            Some("<urn:cfg:policy> f:defaultAllow false .".to_string()),
        ),
    ]
}

/// A request in the tests: options in the body (JSON-LD `opts`, SPARQL
/// connection options), an optional server-verified identity, or the root
/// policy context.
struct OverrideCaller {
    label: &'static str,
    opts: Option<Value>,
    server: Option<&'static str>,
    root: bool,
}

fn override_callers() -> Vec<OverrideCaller> {
    let c = |label, opts, server, root| OverrideCaller {
        label,
        opts,
        server,
        root,
    };
    vec![
        c("anonymous", None, None, false),
        c(
            "default-allow:true",
            Some(json!({ "default-allow": true })),
            None,
            false,
        ),
        c(
            "unknown identity",
            Some(json!({ "identity": "did:example:unknown" })),
            None,
            false,
        ),
        c(
            "unknown identity + default-allow:true",
            Some(json!({ "identity": "did:example:unknown", "default-allow": true })),
            None,
            false,
        ),
        c(
            "unknown identity + default-allow:true, server identity admin",
            Some(json!({ "identity": "did:example:unknown", "default-allow": true })),
            Some(ADMIN),
            false,
        ),
        c(
            "known identity",
            Some(json!({ "identity": "did:example:known" })),
            None,
            false,
        ),
        c(
            "known identity + default-allow:true",
            Some(json!({ "identity": "did:example:known", "default-allow": true })),
            None,
            false,
        ),
        c("root", None, None, true),
    ]
}

/// What a refused policy option reads as in [`override_surfaces`], whatever
/// surface reported it.
const REFUSED: &str = "refused";

fn refusal_or(e: impl std::fmt::Display) -> String {
    let e = e.to_string();
    if e.contains("refused: the configured policy") {
        REFUSED.to_string()
    } else {
        e
    }
}

/// `?s ex:name ?n` against `source` by `caller`: JSON-LD and SPARQL, each
/// reading it directly and as a named graph beside the native ledger. A
/// refused policy option reads as [`REFUSED`].
async fn override_surfaces(
    fluree: &fluree_db_api::Fluree,
    source: &str,
    caller: &OverrideCaller,
) -> Vec<(&'static str, Result<usize, String>)> {
    use fluree_db_api::{GovernanceOptions, PolicyContext, PolicyWrapper, QueryExecutionOptions};
    let pattern = json!({ "@id": "?s", "ex:name": "?n" });
    let mut execution = QueryExecutionOptions::default();
    if let Some(server) = caller.server {
        execution = execution.with_server_identity(fluree_db_api::VerifiedIdentity::new(server));
    }
    let jsonld = |mut q: Value| {
        let execution = execution.clone();
        async move {
            q["@context"] = context();
            q["select"] = json!(["?s", "?n"]);
            if let Some(o) = &caller.opts {
                q["opts"] = o.clone();
            }
            let mut b = fluree.query_from().jsonld(&q).execution_options(execution);
            if caller.root {
                b = b.policy(PolicyContext::new(PolicyWrapper::root(), None));
            }
            b.execute_formatted()
                .await
                .map(|v| result_len(&v))
                .map_err(refusal_or)
        }
    };
    let sparql = |text: String| async move {
        let mut b = fluree.query_from().sparql(&text);
        if caller.root {
            b = b.policy(PolicyContext::new(PolicyWrapper::root(), None));
        } else if caller.opts.is_some() || caller.server.is_some() {
            let mut opts = match &caller.opts {
                Some(o) => GovernanceOptions::from_json(&json!({ "opts": o })).expect("opts"),
                None => GovernanceOptions::default(),
            };
            opts.server_identity = caller.server.map(fluree_db_api::VerifiedIdentity::new);
            b = b.connection_opts(opts);
        }
        b.execute_formatted()
            .await
            .map(|v| result_len(&v))
            .map_err(refusal_or)
    };
    let inner = "?s <http://example.org/name> ?n";
    vec![
        (
            "JSON-LD direct",
            jsonld(json!({ "from": source, "where": pattern.clone() })).await,
        ),
        (
            "JSON-LD from-named",
            jsonld(json!({ "from": NATIVE, "from-named": [source],
                           "where": [["graph", source, pattern.clone()]] }))
            .await,
        ),
        (
            "SPARQL direct",
            sparql(format!("SELECT ?s ?n FROM <{source}> WHERE {{ {inner} }}")).await,
        ),
        (
            "SPARQL FROM NAMED",
            sparql(format!(
                "SELECT ?s ?n FROM <{NATIVE}> FROM NAMED <{source}> \
                 WHERE {{ GRAPH <{source}> {{ {inner} }} }}"
            ))
            .await,
        ),
    ]
}

/// A governed graph source honors its model ledger's override control, as a
/// native ledger honors its own: under `f:OverrideNone`, or policy defaults
/// that name no control, a request that would replace the source's policy
/// defaults (`default-allow: true`) is refused; under `f:IdentityRestricted`
/// only the listed server-verified identity may replace them; a model with no
/// policy defaults leaves the request in charge, as a native ledger with none
/// does. An identity alone is never refused: one whose class the model
/// assigns, and the root policy, read the same whatever the model sets.
/// Iceberg and SQL sources; JSON-LD and SPARQL; direct and as a named graph.
#[tokio::test]
async fn a_governed_source_honors_its_model_override_control() {
    let fluree = setup().await;
    // Rows per caller under (no policy defaults, OverrideNone,
    // IdentityRestricted(admin), policy defaults naming no control); `R` is
    // a refusal naming the option.
    const R: Option<usize> = None;
    let want: [(&str, [Option<usize>; 4]); 8] = [
        ("anonymous", [Some(0), Some(0), Some(0), Some(0)]),
        ("default-allow:true", [Some(0), R, R, R]),
        ("unknown identity", [Some(0), Some(0), Some(0), Some(0)]),
        ("unknown identity + default-allow:true", [Some(5), R, R, R]),
        (
            "unknown identity + default-allow:true, server identity admin",
            [Some(5), R, Some(5), R],
        ),
        ("known identity", [Some(5), Some(5), Some(5), Some(5)]),
        ("known identity + default-allow:true", [Some(5), R, R, R]),
        ("root", [Some(5), Some(5), Some(5), Some(5)]),
    ];
    let mut table = Vec::new();
    let mut wrong = Vec::new();
    for (column, (variant, ttl)) in override_variants().iter().enumerate() {
        let model = format!("override-model-{column}:main");
        override_model(&fluree, &model, ttl.as_deref()).await;
        for source in sources_with_model(&fluree, &format!("override-gs-{column}"), &model).await {
            for caller in override_callers() {
                let expect = want
                    .iter()
                    .find(|(label, _)| *label == caller.label)
                    .map(|(_, rows)| rows[column].ok_or_else(|| REFUSED.to_string()))
                    .expect("expected rows for every caller");
                for (surface, got) in override_surfaces(&fluree, &source, &caller).await {
                    table.push(format!(
                        "{variant} | {source} | {} | {surface} | {got:?}",
                        caller.label
                    ));
                    if got != expect {
                        wrong.push(format!(
                            "{variant} {source} [{}] {surface}: {got:?}, want {expect:?}",
                            caller.label
                        ));
                    }
                }
            }
        }
    }
    eprintln!("OVERRIDE-MATRIX\n{}", table.join("\n"));
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// The same callers against native ledgers that hold the same policies and
/// identity themselves, with the same override control in their own config:
/// wherever identity-mode applies (an identity in the request), a governed
/// source answers as its native twin does.
#[tokio::test]
async fn a_governed_source_and_its_native_twin_agree_under_override_control() {
    let fluree = setup().await;
    let mut wrong = Vec::new();
    let mut table = Vec::new();
    for (column, (variant, ttl)) in override_variants().iter().enumerate() {
        let model = format!("twin-model-{column}:main");
        override_model(&fluree, &model, ttl.as_deref()).await;
        // The native twin: the model's policies and identity, plus the people.
        let twin = format!("override-twin-{column}:main");
        override_model(&fluree, &twin, ttl.as_deref()).await;
        let ledger = fluree.ledger(&twin).await.expect("twin");
        let people: Vec<Value> = (1..=5)
            .map(|id| {
                json!({
                    "@id": format!("http://example.org/person/{id}"),
                    "@type": "http://example.org/Person",
                    "http://example.org/name": format!("p{id}"),
                })
            })
            .collect();
        fluree
            .insert(ledger, &json!({ "@graph": people }))
            .await
            .expect("seed twin");
        let sources = sources_with_model(&fluree, &format!("twin-gs-{column}"), &model).await;
        for caller in override_callers() {
            // Identity-mode: an identity in the request. (A request with no
            // identity selects no stored policy on a native ledger, while a
            // model applies its access policies to it: that difference
            // predates override control and is not compared here.)
            let identity_mode = caller
                .opts
                .as_ref()
                .is_some_and(|o| o.get("identity").is_some());
            if !identity_mode {
                continue;
            }
            let native = override_surfaces(&fluree, &twin, &caller).await;
            let native_direct = native[0].1.clone();
            for source in &sources {
                for (surface, got) in override_surfaces(&fluree, source, &caller).await {
                    table.push(format!(
                        "{variant} | {source} | {} | {surface} | {got:?} | native {native_direct:?}",
                        caller.label
                    ));
                    if got != native_direct {
                        wrong.push(format!(
                            "{variant} {source} [{}] {surface}: {got:?}, native twin {native_direct:?}",
                            caller.label
                        ));
                    }
                }
            }
        }
    }
    eprintln!("OVERRIDE-TWIN\n{}", table.join("\n"));
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// A governed source's view reads its model at one version: the policies a
/// request applies to it, and the classes the model assigns its identity, come
/// from the model version its override control was read at, though the model
/// commits after the view is resolved. A view resolved after the commit reads
/// the new version.
///
/// The commit withdraws the grant and gives `did:example:moved` the class it
/// was granted to. That identity may read names at neither version, only under
/// the old grant and the new class together.
#[tokio::test]
async fn a_governed_source_view_reads_its_model_at_one_version() {
    use fluree_db_api::{GovernanceOptions, GraphSnapshotQueryBuilder};
    let fluree = setup().await;
    let model = "one-version-model:main";
    override_model(&fluree, model, None).await;
    let ledger = fluree.ledger(model).await.expect("model ledger");
    fluree
        .insert(
            ledger,
            &json!({
                "@context": { "ex": "http://example.org/", "f": "https://ns.flur.ee/db#" },
                "@id": "did:example:moved",
                "f:policyClass": { "@id": "ex:OtherPolicy" }
            }),
        )
        .await
        .expect("second identity");
    let names = json!({
        "@context": context(),
        "select": ["?s", "?n"],
        "where": { "@id": "?s", "ex:name": "?n" }
    });
    let rows = |view, identity: &str| {
        let (fluree, names) = (&fluree, &names);
        let opts = GovernanceOptions {
            identity: Some(identity.to_string()),
            ..Default::default()
        };
        async move {
            let view = fluree.wrap_policy(view, &opts).await.expect("wrap policy");
            GraphSnapshotQueryBuilder::new_from_parts(fluree, &view)
                .jsonld(names)
                .with_r2rml()
                .execute()
                .await
                .expect("query")
                .row_count()
        }
    };

    let sources = sources_with_model(&fluree, "one-version-gs", model).await;
    let mut before = Vec::new();
    for source in &sources {
        before.push(
            fluree
                .db_or_graph_source(source)
                .await
                .expect("source view"),
        );
    }

    let ledger = fluree.ledger(model).await.expect("model ledger");
    fluree
        .update(
            ledger,
            &json!({
                "@context": { "ex": "http://example.org/", "f": "https://ns.flur.ee/db#" },
                "where": { "@id": "ex:readNames", "?p": "?o" },
                "delete": [
                    { "@id": "ex:readNames", "?p": "?o" },
                    { "@id": "did:example:moved", "f:policyClass": { "@id": "ex:OtherPolicy" } }
                ],
                "insert": {
                    "@id": "did:example:moved", "f:policyClass": { "@id": "ex:ReaderPolicy" }
                }
            }),
        )
        .await
        .expect("withdraw grant and move the identity");

    for (source, view) in sources.iter().zip(before) {
        let after = fluree
            .db_or_graph_source(source)
            .await
            .expect("source view");
        for (identity, want_before) in [("did:example:known", 5), ("did:example:moved", 0)] {
            assert_eq!(
                rows(view.clone(), identity).await,
                want_before,
                "{source}, {identity}: view resolved before the commit"
            );
            assert_eq!(
                rows(after.clone(), identity).await,
                0,
                "{source}, {identity}: view resolved after the commit"
            );
        }
    }
}

/// Two instances over one storage and nameservice, each with its own ledger
/// cache: what one commits, the other's cached copy does not hold.
fn instances_sharing_storage() -> (fluree_db_api::Fluree, fluree_db_api::Fluree) {
    allow_local_table();
    let storage = fluree_db_core::MemoryStorage::new();
    let nameservice = std::sync::Arc::new(fluree_db_nameservice::memory::MemoryNameService::new());
    let instance = || {
        FlureeBuilder::memory().build_with(
            storage.clone(),
            fluree_db_api::NameServiceMode::ReadWrite(nameservice.clone()),
        )
    };
    (instance(), instance())
}

/// The `t` and head commit of `fluree`'s cached copy of `ledger`.
async fn cached_head(
    fluree: &fluree_db_api::Fluree,
    ledger: &str,
) -> (i64, Option<fluree_db_core::ContentId>) {
    let head = fluree
        .ledger_cached(ledger)
        .await
        .expect("cached ledger")
        .snapshot()
        .await;
    (head.t, head.head_commit_id.clone())
}

/// A governed source applies its model's current policies on an instance whose
/// cached copy of the model is behind another instance's commit to it, and the
/// read brings that copy up to the commit.
#[tokio::test]
async fn a_governed_source_applies_a_grant_another_instance_withdrew() {
    let (writer, reader) = instances_sharing_storage();
    let model = "shared-model:main";
    override_model(&writer, model, None).await;
    let sources = sources_with_model(&writer, "shared-gs", model).await;
    let known = Some(json!({ "identity": "did:example:known" }));
    for source in &sources {
        assert_eq!(direct_rows(&reader, source, &known).await, 5, "{source}");
    }

    for source in &sources {
        let ledger = writer.ledger(model).await.expect("model ledger");
        writer
            .update(
                ledger,
                &json!({
                    "@context": { "ex": "http://example.org/" },
                    "where": { "@id": "ex:readNames", "?p": "?o" },
                    "delete": { "@id": "ex:readNames", "?p": "?o" }
                }),
            )
            .await
            .expect("withdraw grant");
        let written = cached_head(&writer, model).await;
        assert!(
            cached_head(&reader, model).await.0 < written.0,
            "{source}: the reader's cached model is behind"
        );

        assert_eq!(direct_rows(&reader, source, &known).await, 0, "{source}");
        assert_eq!(
            cached_head(&reader, model).await,
            written,
            "{source}: the read brought the reader's cached model up to the commit"
        );

        // Grant it again, for the next source.
        let ledger = writer.ledger(model).await.expect("model ledger");
        writer
            .insert(
                ledger,
                &json!({
                    "@context": { "ex": "http://example.org/", "f": "https://ns.flur.ee/db#" },
                    "@id": "ex:readNames", "@type": "ex:ReaderPolicy",
                    "f:action": { "@id": "f:view" },
                    "f:onClass": [{ "@id": "ex:Person" }],
                    "f:onProperty": [{ "@id": "ex:name" }], "f:allow": true
                }),
            )
            .await
            .expect("grant again");
        assert_eq!(direct_rows(&reader, source, &known).await, 5, "{source}");
    }
}

/// A governed source whose model another instance dropped and created again
/// is refused, on an instance still caching the dropped model, though the new
/// model is at the dropped one's `t`: it is governed by the ledger it was
/// registered with, which no longer exists.
#[tokio::test]
async fn a_governed_source_applies_a_model_another_instance_recreated() {
    let (writer, reader) = instances_sharing_storage();
    let model = "recreated-model:main";
    override_model(&writer, model, None).await;
    let sources = sources_with_model(&writer, "recreated-gs", model).await;
    let known = Some(json!({ "identity": "did:example:known" }));
    for source in &sources {
        assert_eq!(direct_rows(&reader, source, &known).await, 5, "{source}");
    }

    writer
        .drop_ledger("recreated-model", fluree_db_api::DropMode::Hard)
        .await
        .expect("drop the model");
    let ledger = writer.create_ledger(model).await.expect("model ledger");
    writer
        .insert(
            ledger,
            &json!({
                "@context": { "ex": "http://example.org/", "f": "https://ns.flur.ee/db#" },
                "@id": "did:example:known", "f:policyClass": { "@id": "ex:ReaderPolicy" }
            }),
        )
        .await
        .expect("seed the new model, with no grant");
    let (written_t, written_commit) = cached_head(&writer, model).await;
    let (cached_t, cached_commit) = cached_head(&reader, model).await;
    assert_eq!(cached_t, written_t, "both models are at one t");
    assert_ne!(
        cached_commit, written_commit,
        "the reader caches the dropped model"
    );

    for source in &sources {
        let query = json!({
            "@context": context(),
            "from": source,
            "select": ["?s", "?n"],
            "where": { "@id": "?s", "ex:name": "?n" },
            "opts": known,
        });
        let refused = reader.query_from().jsonld(&query).execute_formatted().await;
        let err = refused.expect_err("a source whose model was recreated is refused");
        assert!(err.to_string().contains("was dropped"), "{source}: {err}");
    }
}

/// What each way of querying a governed source asks the nameservice about its
/// model, once the model is cached: the record that checks the source is
/// still governed by the model it was registered with, which also pins the
/// version, and the live head its policy is read at. Checking that a source
/// exists and formatting a result ask nothing.
#[tokio::test]
async fn a_governed_source_query_reads_its_model_head_a_fixed_number_of_times() {
    use recording_ns::{Asked, RecordingLookups};
    allow_local_table();
    let storage = fluree_db_core::MemoryStorage::new();
    let nameservice = std::sync::Arc::new(fluree_db_nameservice::memory::MemoryNameService::new());
    let fluree = FlureeBuilder::memory().build_with(
        storage.clone(),
        fluree_db_api::NameServiceMode::ReadWrite(nameservice.clone()),
    );
    let model = "counted-model:main";
    override_model(&fluree, model, None).await;
    let sources = sources_with_model(&fluree, "counted-gs", model).await;
    let source = sources[0].as_str();
    let twin = sources_with_model(&fluree, "counted-twin", model).await;
    let twin = twin[0].as_str();

    // An instance with a ledger cache, as a server has.
    let recording = std::sync::Arc::new(RecordingLookups::new(nameservice));
    let observed = FlureeBuilder::memory().build_with(
        storage,
        fluree_db_api::NameServiceMode::ReadOnly(recording.clone()),
    );
    let known = Some(json!({ "identity": "did:example:known" }));
    let known_opts = || fluree_db_api::GovernanceOptions {
        identity: Some("did:example:known".to_string()),
        ..Default::default()
    };
    let direct =
        format!("SELECT ?s ?n FROM <{source}> WHERE {{ ?s <http://example.org/name> ?n }}");
    let lazy = "SELECT ?s ?n WHERE { ?s <http://example.org/name> ?n }";
    let two_sources = json!({
        "@context": context(),
        "from-named": [source, twin],
        "select": ["?s", "?n"],
        "where": [["graph", source, { "@id": "?s", "ex:name": "?n" }]],
        "opts": { "identity": "did:example:known" }
    });

    // Load the model, so that only what each query asks is left to count.
    assert_eq!(direct_rows(&observed, source, &known).await, 5);

    let mut wrong = Vec::new();
    let mut count = |route: &str, asked_before: usize, sources: usize| {
        let want: Vec<Asked> = (0..sources)
            .flat_map(|_| [Asked::Record, Asked::LiveHead])
            .collect();
        let asked: Vec<Asked> = recording.asked()[asked_before..]
            .iter()
            .filter(|(_, id)| id == model)
            .map(|(kind, _)| *kind)
            .collect();
        if asked != want {
            wrong.push(format!("{route}: want {want:?}, got {asked:?}"));
        }
    };

    let before = recording.asked().len();
    assert!(observed.is_graph_source(source).await.expect("exists"));
    assert!(!observed.is_graph_source(model).await.expect("a ledger"));
    let probed = recording.asked()[before..]
        .iter()
        .filter(|(kind, id)| id == model && *kind != Asked::GraphSource)
        .count();
    assert_eq!(probed, 0, "an existence check reads no model");

    let before = recording.asked().len();
    assert_eq!(direct_rows(&observed, source, &known).await, 5);
    count("JSON-LD connection", before, 1);

    let before = recording.asked().len();
    let rows = observed
        .query_from()
        .sparql(&direct)
        .connection_opts(known_opts())
        .execute_formatted()
        .await
        .expect("SPARQL");
    assert_eq!(result_len(&rows), 5);
    count("SPARQL connection, formatted", before, 1);

    let before = recording.asked().len();
    observed
        .query_from()
        .sparql(&direct)
        .connection_opts(known_opts())
        .execute_formatted_string()
        .await
        .expect("SPARQL string");
    count("SPARQL connection, formatted string", before, 1);

    let before = recording.asked().len();
    observed
        .graph(source)
        .query()
        .sparql(lazy)
        .execute_formatted()
        .await
        .expect("graph handle");
    count("SPARQL graph handle", before, 1);

    let before = recording.asked().len();
    let rows = observed
        .query_from()
        .jsonld(&two_sources)
        .execute_formatted()
        .await
        .expect("dataset");
    assert_eq!(result_len(&rows), 5);
    count("JSON-LD dataset of two sources", before, 2);

    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// An aggregate over a graph source answers over the rows the view policy in
/// force shows, as the same pattern's rows do, whichever path reads the
/// source and whichever lane computes the aggregate: a request policy that
/// hides one row or all of them, and a source model that hides them all.
#[tokio::test]
async fn an_aggregate_over_a_source_counts_only_the_rows_its_policy_shows() {
    let fluree = setup().await;
    // Which lane each aggregate took: the fused fold proceeding, or declining
    // to the generic pipeline. Reported with every wrong answer, and the fold
    // must be reached at least once, so the test cannot pass on shapes that
    // never offer it.
    let (store, _guard) = span_capture::init_test_tracing();
    let fused_since = |from: usize| {
        store.find_events("fast-path outcome")[from..]
            .iter()
            .filter(|e| e.fields.get("site").map(String::as_str) == Some("fused_r2rml_aggregate"))
            .filter_map(|e| e.fields.get("outcome").cloned())
            .collect::<Vec<_>>()
    };
    let mut lanes = std::collections::BTreeMap::<String, usize>::new();
    let f = "https://ns.flur.ee/db#";
    let policy = |id: &str, target: (&str, &str)| {
        json!({
            "@id": format!("http://example.org/policy/{id}"),
            "@type": format!("{f}AccessPolicy"),
            format!("{f}action"): { "@id": format!("{f}view") },
            format!("{f}allow"): false,
            format!("{f}{}", target.0): [{ "@id": target.1 }],
        })
    };
    let hide_bob = json!({
        "policy": [policy("hideBob", ("onSubject", "http://example.org/person/2"))],
        "default-allow": true,
    });
    let hide_all = json!({
        "policy": [policy("hidePeople", ("onClass", "http://example.org/Person"))],
        "default-allow": true,
    });
    let mut cases: Vec<(String, Option<Value>, usize)> = virtual_sources(GS)
        .into_iter()
        .flat_map(|s| {
            [
                // The control: no policy, so the fold may run and counts all.
                (s.to_string(), None, 5),
                (s.to_string(), Some(hide_bob.clone()), 4),
                (s.to_string(), Some(hide_all.clone()), 0),
            ]
        })
        .collect();
    for s in graph_governed_sources(&fluree).await {
        cases.push((s.to_string(), None, 0));
    }

    // The count a formatted result answers: SPARQL's first binding, or
    // JSON-LD's first cell.
    fn count_of(v: &Value) -> Option<u64> {
        let cell = match v.pointer("/results/bindings/0") {
            Some(b) => b.as_object()?.values().next()?.get("value")?.clone(),
            None => {
                let first = v.as_array()?.first()?.clone();
                match first {
                    Value::Array(row) => row.first()?.clone(),
                    other => other,
                }
            }
        };
        match cell {
            Value::Number(n) => n.as_u64(),
            Value::String(s) => s.parse().ok(),
            _ => None,
        }
    }
    let pattern = json!({ "@id": "?s", "ex:name": "?n" });
    let mut wrong = Vec::new();
    for (source, opts, want) in &cases {
        let label = |path: &str| {
            format!(
                "{source} {} {path}",
                opts.as_ref()
                    .map_or("(no request policy)".to_string(), |o| o["policy"][0]["@id"]
                        .to_string())
            )
        };
        // The rows themselves: the oracle the counts must agree with.
        let rows = direct_rows(&fluree, source, opts).await;
        if rows != *want {
            wrong.push(format!("{}: rows {rows}, want {want}", label("rows")));
        }
        let jsonld: Vec<(&str, Value, bool)> = vec![
            (
                "JSON-LD from",
                json!({ "from": source, "where": pattern.clone() }),
                false,
            ),
            (
                "JSON-LD from-named + graph",
                json!({ "from-named": [source], "where": [["graph", source, pattern.clone()]] }),
                false,
            ),
            (
                "JSON-LD from ledger + from-named + graph",
                json!({ "from": NATIVE, "from-named": [source],
                        "where": [["graph", source, pattern.clone()]] }),
                false,
            ),
            (
                "JSON-LD graph().query()",
                json!({ "where": pattern.clone() }),
                true,
            ),
        ];
        for (path, mut q, scoped) in jsonld {
            q["@context"] = context();
            if let Some(o) = opts {
                q["opts"] = o.clone();
            }
            for select in [json!(["(count ?s)"]), json!(["(count ?n)"])] {
                q["select"] = select.clone();
                let before = store.find_events("fast-path outcome").len();
                let got = if scoped {
                    fluree
                        .graph(source)
                        .query()
                        .jsonld(&q)
                        .execute_formatted()
                        .await
                } else {
                    fluree.query_from().jsonld(&q).execute_formatted().await
                };
                let lane = fused_since(before);
                for l in &lane {
                    *lanes.entry(l.clone()).or_default() += 1;
                }
                match got.as_ref().map(count_of) {
                    Ok(Some(n)) if n == *want as u64 => {}
                    _ => wrong.push(format!("{} {select} [{lane:?}]: {got:?}", label(path))),
                }
            }
        }
        let gov = opts.as_ref().map(|o| {
            fluree_db_api::GovernanceOptions::from_json(&json!({ "opts": o }))
                .expect("governance options")
        });
        let name = "?s <http://example.org/name> ?n";
        for (path, sparql) in [
            (
                "SPARQL FROM",
                format!("SELECT (COUNT(*) AS ?c) FROM <{source}> WHERE {{ {name} }}"),
            ),
            (
                "SPARQL FROM NAMED + GRAPH",
                format!(
                    "SELECT (COUNT(*) AS ?c) FROM NAMED <{source}> \
                     WHERE {{ GRAPH <{source}> {{ {name} }} }}"
                ),
            ),
            (
                "SPARQL FROM + FROM NAMED + GRAPH",
                format!(
                    "SELECT (COUNT(*) AS ?c) FROM <{source}> FROM NAMED <{source}> \
                     WHERE {{ GRAPH <{source}> {{ {name} }} }}"
                ),
            ),
            (
                "SPARQL FROM ledger + FROM NAMED + GRAPH",
                format!(
                    "SELECT (COUNT(*) AS ?c) FROM <{NATIVE}> FROM NAMED <{source}> \
                     WHERE {{ GRAPH <{source}> {{ {name} }} }}"
                ),
            ),
        ] {
            let mut b = fluree.query_from().sparql(&sparql);
            if let Some(g) = &gov {
                b = b.connection_opts(g.clone());
            }
            let before = store.find_events("fast-path outcome").len();
            let got = b.execute_formatted().await;
            let lane = fused_since(before);
            for l in &lane {
                *lanes.entry(l.clone()).or_default() += 1;
            }
            match got.as_ref().map(count_of) {
                Ok(Some(n)) if n == *want as u64 => {}
                _ => wrong.push(format!("{} [{lane:?}]: {got:?}", label(path))),
            }
        }
        // A graph scope over a source the dataset does not name, from a query
        // over the native ledger: JSON-LD refuses it with the remedy, and a
        // SPARQL dataset with no such named graph counts nothing in it.
        let remedy = format!("Name it in from-named (SPARQL: FROM NAMED <{source}>)");
        let mut outside = json!({
            "@context": context(),
            "from": NATIVE,
            "select": ["(count ?s)"],
            "where": [["graph", source, pattern.clone()]],
        });
        if let Some(o) = opts {
            outside["opts"] = o.clone();
        }
        let before = store.find_events("fast-path outcome").len();
        let got = fluree
            .query_from()
            .jsonld(&outside)
            .execute_formatted()
            .await;
        let lane = fused_since(before);
        for l in &lane {
            *lanes.entry(l.clone()).or_default() += 1;
        }
        match &got {
            Err(e) if e.status_code() == 400 && e.to_string().contains(&remedy) => {}
            _ => wrong.push(format!(
                "{} [{lane:?}]: {got:?}",
                label("JSON-LD from ledger + graph outside the dataset")
            )),
        }
        let sparql = format!(
            "SELECT (COUNT(*) AS ?c) FROM <{NATIVE}> WHERE {{ GRAPH <{source}> {{ {name} }} }}"
        );
        let mut b = fluree.query_from().sparql(&sparql);
        if let Some(g) = &gov {
            b = b.connection_opts(g.clone());
        }
        let before = store.find_events("fast-path outcome").len();
        let got = b.execute_formatted().await;
        let lane = fused_since(before);
        for l in &lane {
            *lanes.entry(l.clone()).or_default() += 1;
        }
        match &got {
            Err(e) if e.status_code() == 400 && e.to_string().contains(&remedy) => {}
            _ => wrong.push(format!(
                "{} [{lane:?}]: {got:?}",
                label("SPARQL FROM ledger + GRAPH outside the dataset")
            )),
        }
        if opts.is_none() {
            let sparql = format!("SELECT (COUNT(*) AS ?c) WHERE {{ {name} }}");
            let before = store.find_events("fast-path outcome").len();
            let got = fluree
                .graph(source)
                .query()
                .sparql(&sparql)
                .execute_formatted()
                .await;
            let lane = fused_since(before);
            for l in &lane {
                *lanes.entry(l.clone()).or_default() += 1;
            }
            match got.as_ref().map(count_of) {
                Ok(Some(n)) if n == *want as u64 => {}
                _ => wrong.push(format!(
                    "{} [{lane:?}]: {got:?}",
                    label("SPARQL graph().query()")
                )),
            }
        }
    }
    assert!(
        lanes.get("proceed").is_some_and(|n| *n > 0),
        "no aggregate took the fused fold, so none tested it: {lanes:?}"
    );
    assert!(wrong.is_empty(), "lanes {lanes:?}\n{}", wrong.join("\n"));
    eprintln!("fused aggregate lanes: {lanes:?}");
}

/// A source governed by its model keeps its policy on every entry point that
/// reaches it through a graph scope. The raw graph-source query entry points
/// run over a native ledger with no request policy; a governed source reached
/// there through `GRAPH` is read under its own policy (which hides every row
/// here) or refused, never read unfiltered. Its own query is the oracle. The
/// control, an ungoverned source through the same shapes, answers all five
/// of its rows, so the source is read, not skipped.
#[tokio::test]
async fn a_governed_source_keeps_its_policy_through_graph_on_the_raw_entry_points() {
    let fluree = setup().await;
    let ledger = fluree.ledger(NATIVE).await.expect("native ledger");
    let shapes = |source: &str| {
        let jsonld = json!({
            "@context": context(),
            "select": ["?s", "?n"],
            "where": [["graph", source, { "@id": "?s", "ex:name": "?n" }]],
        });
        let sparql = format!(
            "SELECT ?s ?n WHERE {{ GRAPH <{source}> {{ ?s <http://example.org/name> ?n }} }}"
        );
        (jsonld, sparql)
    };
    let mut wrong = Vec::new();
    // Control: the ungoverned source answers its rows on both entry points.
    let (jsonld, sparql) = shapes(GS);
    for (surface, got) in [
        ("JSON-LD", fluree.query_graph_source(&ledger, &jsonld).await),
        ("SPARQL", fluree.sparql_graph_source(&ledger, &sparql).await),
    ] {
        match got {
            Ok(r) if r.row_count() == 5 => {}
            Ok(r) => wrong.push(format!("{GS} {surface}: {} rows, want 5", r.row_count())),
            Err(e) => wrong.push(format!("{GS} {surface}: {e}")),
        }
    }
    for source in graph_governed_sources(&fluree).await {
        let own = direct_rows(&fluree, source, &None).await;
        if own != 0 {
            wrong.push(format!("{source}: its own query shows {own} rows, want 0"));
        }
        let (jsonld, sparql) = shapes(source);
        for (surface, got) in [
            ("JSON-LD", fluree.query_graph_source(&ledger, &jsonld).await),
            ("SPARQL", fluree.sparql_graph_source(&ledger, &sparql).await),
        ] {
            match got {
                Ok(r) if r.row_count() == 0 => {}
                Ok(r) => wrong.push(format!("{source} {surface}: {} rows", r.row_count())),
                Err(e) if e.status_code() < 500 => {}
                Err(e) => wrong.push(format!("{source} {surface}: {e}")),
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// A graph variable bound from data to a source's name reaches the source
/// outside the query's dataset on the raw graph-source entry points too: the
/// query runs over the native ledger, under its policy, not the source's, so
/// the read is refused with the remedy, governed source or not, as on the
/// connection path. SPARQL and JSON-LD twins.
#[tokio::test]
async fn a_graph_variable_bound_from_data_is_refused_on_the_raw_entry_points() {
    let fluree = setup().await;
    let mut sources: Vec<String> = graph_governed_sources(&fluree)
        .await
        .into_iter()
        .map(str::to_string)
        .collect();
    sources.push(GS.to_string());
    let ledger = fluree.ledger(NATIVE).await.expect("native ledger");
    let ledger = fluree
        .insert(
            ledger,
            &json!({ "@graph": sources.iter().enumerate().map(|(i, s)| json!({
                "@id": format!("http://example.org/pointer/{i}"),
                "http://example.org/graph": s,
            })).collect::<Vec<_>>() }),
        )
        .await
        .expect("seed pointers")
        .ledger;
    let mut wrong = Vec::new();
    for (i, source) in sources.iter().enumerate() {
        let pointer = format!("http://example.org/pointer/{i}");
        let jsonld = json!({
            "@context": context(),
            "select": ["?s", "?n"],
            "where": [
                { "@id": pointer, "ex:graph": "?g" },
                ["graph", "?g", { "@id": "?s", "ex:name": "?n" }]
            ],
        });
        let sparql = format!(
            "SELECT ?s ?n WHERE {{ <{pointer}> <http://example.org/graph> ?g . \
             GRAPH ?g {{ ?s <http://example.org/name> ?n }} }}"
        );
        for (surface, got) in [
            ("JSON-LD", fluree.query_graph_source(&ledger, &jsonld).await),
            ("SPARQL", fluree.sparql_graph_source(&ledger, &sparql).await),
        ] {
            match got {
                Err(e) => {
                    let text = e.to_string();
                    if !text.contains(source.as_str()) || e.status_code() != 400 {
                        wrong.push(format!(
                            "{source} {surface}: status {} for {text}",
                            e.status_code()
                        ));
                    }
                }
                Ok(r) => wrong.push(format!("{source} {surface}: {} rows", r.row_count())),
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// On the raw graph-source entry points a query that names a source runs over
/// the graphs it names, so a graph variable beside the source would range over
/// those only and miss the ledger's other named graphs. Such a query is refused
/// with a 400 that says why. The control, the same graph variable with no
/// source named, still reaches the ledger's named graph. SPARQL and JSON-LD
/// twins.
#[tokio::test]
async fn a_graph_variable_beside_a_named_source_is_refused_on_the_raw_entry_points() {
    const TAGGED: &str = "http://example.org/graphs/tagged";
    let fluree = setup().await;
    let ledger = fluree.ledger(NATIVE).await.expect("native ledger");
    fluree
        .stage_owned(ledger)
        .upsert_turtle(&format!(
            "@prefix ex: <http://example.org/> .\nGRAPH <{TAGGED}> {{ ex:doc ex:tag \"t\" . }}"
        ))
        .execute()
        .await
        .expect("seed a named graph");
    let ledger = fluree.ledger(NATIVE).await.expect("native ledger");
    let mut wrong = Vec::new();

    let jsonld = json!({
        "@context": context(),
        "select": ["?g"],
        "where": [["graph", "?g", { "@id": "?d", "ex:tag": "?t" }]],
    });
    let sparql = "SELECT ?g WHERE { GRAPH ?g { ?d <http://example.org/tag> ?t } }";
    for (surface, got) in [
        ("JSON-LD", fluree.query_graph_source(&ledger, &jsonld).await),
        ("SPARQL", fluree.sparql_graph_source(&ledger, sparql).await),
    ] {
        match got {
            Ok(r) if r.row_count() == 1 => {}
            Ok(r) => wrong.push(format!(
                "control {surface}: {} rows, want the one named graph",
                r.row_count()
            )),
            Err(e) => wrong.push(format!("control {surface}: {e}")),
        }
    }

    let jsonld = json!({
        "@context": context(),
        "select": ["?n", "?g"],
        "where": [
            ["graph", GS, { "@id": "?s", "ex:name": "?n" }],
            ["graph", "?g", { "@id": "?d", "ex:tag": "?t" }]
        ],
    });
    let sparql = format!(
        "SELECT ?n ?g WHERE {{ GRAPH <{GS}> {{ ?s <http://example.org/name> ?n }} \
         GRAPH ?g {{ ?d <http://example.org/tag> ?t }} }}"
    );
    for (surface, got) in [
        ("JSON-LD", fluree.query_graph_source(&ledger, &jsonld).await),
        ("SPARQL", fluree.sparql_graph_source(&ledger, &sparql).await),
    ] {
        match got {
            Err(e)
                if e.status_code() == 400
                    && e.to_string().contains("reads graphs it does not name") => {}
            Err(e) => wrong.push(format!("{surface}: status {} for {e}", e.status_code())),
            Ok(r) => wrong.push(format!("{surface}: answered {} rows", r.row_count())),
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// The first number in a formatted result (`[[5]]`, `[5]` or `5`).
fn first_number(v: &Value) -> Option<i64> {
    match v {
        Value::Array(items) => items.iter().find_map(first_number),
        Value::Object(map) => map.values().find_map(first_number),
        Value::String(s) => s.parse().ok(),
        other => other.as_i64(),
    }
}

/// A `COUNT` over `GRAPH <source>` on the raw graph-source entry points folds
/// from the source's columns when no view policy governs the source, and
/// answers its five rows. A governed source is left to the scan, which applies
/// its policy: the fold declines and the count is what the source's own query
/// shows. SPARQL and JSON-LD twins.
#[tokio::test]
async fn a_count_through_graph_folds_an_ungoverned_source_on_the_raw_entry_points() {
    const FUSED: &str = "fused_r2rml_aggregate";
    let fluree = setup().await;
    let ledger = fluree.ledger(NATIVE).await.expect("native ledger");
    let governed = graph_governed_sources(&fluree).await;
    let (store, _guard) = span_capture::init_test_tracing();
    let mut wrong = Vec::new();
    let mut cases: Vec<(&str, usize, &str)> = vec![(GS, 5, "proceed")];
    for &source in &governed {
        cases.push((
            source,
            direct_rows(&fluree, source, &None).await,
            "declined",
        ));
    }
    for (source, want, lane) in cases {
        let jsonld = json!({
            "@context": context(),
            "select": ["(count ?n)"],
            "where": [["graph", source, { "@id": "?s", "ex:name": "?n" }]],
        });
        let sparql = format!(
            "SELECT (COUNT(?n) AS ?c) \
             WHERE {{ GRAPH <{source}> {{ ?s <http://example.org/name> ?n }} }}"
        );
        for surface in ["JSON-LD", "SPARQL"] {
            let before = store.find_events("fast-path outcome").len();
            let got = match surface {
                "JSON-LD" => fluree.query_graph_source(&ledger, &jsonld).await,
                _ => fluree.sparql_graph_source(&ledger, &sparql).await,
            };
            let outcomes: Vec<String> = store.find_events("fast-path outcome")[before..]
                .iter()
                .filter(|e| e.fields.get("site").map(String::as_str) == Some(FUSED))
                .filter_map(|e| e.fields.get("outcome").cloned())
                .collect();
            // A governed source never folds; the ungoverned one must, so its
            // count cannot pass by having taken the scan.
            let folded = outcomes.iter().any(|o| o == "proceed");
            if folded != (lane == "proceed") {
                wrong.push(format!(
                    "{source} {surface}: fused-aggregate stamps {outcomes:?}, want {lane}"
                ));
            }
            match got.map(|r| r.to_jsonld(&ledger.snapshot)) {
                Ok(Ok(json)) if first_number(&json) == i64::try_from(want).ok() => {}
                Ok(Ok(json)) => wrong.push(format!("{source} {surface}: {json}, want {want}")),
                Ok(Err(e)) => wrong.push(format!("{source} {surface}: format: {e}")),
                Err(e) => wrong.push(format!("{source} {surface}: {e}")),
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// A `COUNT` over one source of a dataset is decided by that source's own
/// policy, whatever else the dataset holds. Beside a ledger, an ungoverned
/// source folds and counts its five rows; a governed one, alone, beside the
/// ledger or beside the ungoverned source, never folds and counts what its
/// own query shows; and the ungoverned source still counts five beside it.
/// SPARQL and JSON-LD twins on the connection path.
#[tokio::test]
async fn a_count_over_one_source_of_a_dataset_follows_that_sources_policy() {
    const FUSED: &str = "fused_r2rml_aggregate";
    let fluree = setup().await;
    let governed = graph_governed_sources(&fluree).await;
    // The default graph, the named sources, the one counted, its rows, and
    // whether the fold must run (`None`: either lane may answer).
    type Case<'c> = (Option<&'c str>, Vec<&'c str>, &'c str, usize, Option<bool>);
    let mut cases: Vec<Case<'_>> = vec![(Some(NATIVE), vec![GS], GS, 5, Some(true))];
    for &source in &governed {
        let own = direct_rows(&fluree, source, &None).await;
        cases.push((None, vec![source], source, own, Some(false)));
        cases.push((Some(NATIVE), vec![source], source, own, Some(false)));
        cases.push((Some(NATIVE), vec![GS, source], source, own, Some(false)));
        cases.push((Some(NATIVE), vec![GS, source], GS, 5, None));
    }
    let (store, _guard) = span_capture::init_test_tracing();
    let mut wrong = Vec::new();
    for (default, named, counted, want, fold) in cases {
        let mut jsonld = json!({
            "@context": context(),
            "from-named": named,
            "select": ["(count ?n)"],
            "where": [["graph", counted, { "@id": "?s", "ex:name": "?n" }]],
        });
        let mut clauses = String::new();
        if let Some(default) = default {
            jsonld["from"] = json!(default);
            clauses.push_str(&format!("FROM <{default}> "));
        }
        for name in &named {
            clauses.push_str(&format!("FROM NAMED <{name}> "));
        }
        let sparql = format!(
            "SELECT (COUNT(?n) AS ?c) {clauses}\
             WHERE {{ GRAPH <{counted}> {{ ?s <http://example.org/name> ?n }} }}"
        );
        for surface in ["JSON-LD", "SPARQL"] {
            let label = format!("{counted} of {default:?} + {named:?}, {surface}");
            let before = store.find_events("fast-path outcome").len();
            let query = match surface {
                "JSON-LD" => fluree.query_from().jsonld(&jsonld),
                _ => fluree.query_from().sparql(&sparql),
            };
            let got = query.execute_formatted().await;
            let outcomes: Vec<String> = store.find_events("fast-path outcome")[before..]
                .iter()
                .filter(|e| e.fields.get("site").map(String::as_str) == Some(FUSED))
                .filter_map(|e| e.fields.get("outcome").cloned())
                .collect();
            let folded = outcomes.iter().any(|o| o == "proceed");
            if fold.is_some_and(|fold| fold != folded) {
                wrong.push(format!("{label}: stamps {outcomes:?}, want fold {fold:?}"));
            }
            match got {
                Ok(json) if first_number(&json) == i64::try_from(want).ok() => {}
                other => wrong.push(format!("{label}: {other:?}, want {want}")),
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// Named request options: the label a failure reports, and the options.
type Requests<'a> = Vec<(&'a str, Option<Value>)>;

/// What one read answered: how much of the source it showed (rows, a count,
/// or the counts of its groups added up), or the status it was refused with.
type Answer = Result<u64, u16>;

/// The shapes a read of `?s ex:name ?n` takes in the policy-source tests,
/// with the SPARQL and JSON-LD selection of each.
const SHAPES: [(&str, &str, &str); 3] = [
    ("rows", "?s ?n", r#"["?s", "?n"]"#),
    ("count", "(COUNT(?s) AS ?c)", r#"["(count ?s)"]"#),
    ("groups", "?t (COUNT(?s) AS ?c)", r#"["?t", "(count ?s)"]"#),
];

/// How much a formatted result shows for `shape`.
fn shown(shape: &str, v: &Value) -> u64 {
    let rows: Vec<Value> = v
        .pointer("/results/bindings")
        .or(Some(v))
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    match shape {
        "rows" => rows.len() as u64,
        _ => rows
            .iter()
            .map(|row| {
                let cell = match row {
                    Value::Object(b) => b.get("c").and_then(|c| c.get("value")).cloned(),
                    Value::Array(cells) => cells.last().cloned(),
                    other => Some(other.clone()),
                };
                cell.as_ref().and_then(first_number).unwrap_or(0) as u64
            })
            .sum(),
    }
}

/// The policy-source test's reads of `?s ex:name ?n`, with `GRAPH <scope>`
/// around it when the read starts from another graph.
fn policy_source_queries(shape: &str, scope: Option<&str>) -> (String, Value) {
    let (_, sparql_select, jsonld_select) = SHAPES
        .iter()
        .find(|(s, _, _)| *s == shape)
        .expect("a shape");
    let mut body = "?s <http://example.org/name> ?n".to_string();
    let mut pattern = json!({ "@id": "?s", "ex:name": "?n" });
    if shape == "groups" {
        body.push_str(" . ?s a ?t");
        pattern["@type"] = json!("?t");
    }
    let group = if shape == "groups" {
        " GROUP BY ?t"
    } else {
        ""
    };
    let (body, pattern) = match scope {
        Some(scope) => (
            format!("GRAPH <{scope}> {{ {body} }}"),
            json!([["graph", scope, pattern]]),
        ),
        None => (body, pattern),
    };
    let mut jsonld = json!({
        "@context": context(),
        "select": serde_json::from_str::<Value>(jsonld_select).expect("selection"),
        "where": pattern,
    });
    if shape == "groups" {
        jsonld["group-by"] = json!(["?t"]);
    }
    (
        format!("SELECT {sparql_select} WHERE {{ {body} }}{group}"),
        jsonld,
    )
}

/// Every entry point's answer to `shape` read from the view at `from`,
/// through `GRAPH <scope>` when given, under the request options `opts`:
/// the connection path in JSON-LD (formatted, tracked with the options in the
/// body, and `query_connection`) and in SPARQL (with the options as
/// connection options), and a view loaded by `db_with_policy` with those
/// options; and, with no request options, the graph handle in SPARQL and
/// JSON-LD, and a view loaded at `from`, raw and wrapped in its configured
/// defaults, through its builder and `Fluree::query`.
async fn policy_source_answers(
    fluree: &fluree_db_api::Fluree,
    from: &str,
    scope: Option<&str>,
    shape: &str,
    opts: &Option<Value>,
) -> Vec<(String, Answer)> {
    let (sparql, mut jsonld) = policy_source_queries(shape, scope);
    let status = |e: fluree_db_api::ApiError| e.status_code();
    let mut out = Vec::new();
    jsonld["from"] = json!(from);
    if let Some(o) = opts {
        jsonld["opts"] = o.clone();
    }
    let r = fluree
        .query_from()
        .jsonld(&jsonld)
        .execute_formatted()
        .await;
    out.push((
        "JSON-LD".into(),
        r.map(|v| shown(shape, &v)).map_err(status),
    ));
    let r = fluree.query_from().jsonld(&jsonld).execute_tracked().await;
    out.push((
        "JSON-LD tracked".into(),
        r.map(|t| shown(shape, &t.result)).map_err(|e| e.status),
    ));
    let from_clause = sparql.replacen(" WHERE ", &format!(" FROM <{from}> WHERE "), 1);
    let mut b = fluree.query_from().sparql(&from_clause);
    if let Some(o) = opts {
        b = b.connection_opts(
            fluree_db_api::GovernanceOptions::from_json(&json!({ "opts": o }))
                .expect("governance options"),
        );
    }
    let r = b.execute_formatted().await;
    out.push((
        "SPARQL FROM".into(),
        r.map(|v| shown(shape, &v)).map_err(status),
    ));
    // A result's terms decode against any snapshot here: its counts are
    // literals and its group keys IRIs.
    let decoder = fluree.ledger(NATIVE).await.expect("ledger").snapshot;
    let r = fluree.query_connection(&jsonld).await;
    out.push((
        "query_connection".into(),
        r.map_err(status).and_then(|r| {
            r.to_jsonld(&decoder)
                .map(|v| shown(shape, &v))
                .map_err(|_| 500)
        }),
    ));
    let governance = fluree_db_api::GovernanceOptions::from_json(
        &json!({ "opts": opts.clone().unwrap_or_else(|| json!({})) }),
    )
    .expect("governance options");
    match fluree.db_with_policy(from, &governance).await {
        Ok(view) => {
            let r = view.query(fluree).sparql(&sparql).execute_formatted().await;
            out.push((
                "db_with_policy view".into(),
                r.map(|v| shown(shape, &v)).map_err(status),
            ));
        }
        Err(e) => out.push(("db_with_policy view".into(), Err(e.status_code()))),
    }
    if opts.is_some() {
        return out;
    }
    let r = fluree
        .graph(from)
        .query()
        .sparql(&sparql)
        .execute_formatted()
        .await;
    out.push((
        "graph().query()".into(),
        r.map(|v| shown(shape, &v)).map_err(status),
    ));
    let mut handle_jsonld = jsonld.clone();
    handle_jsonld
        .as_object_mut()
        .expect("a query object")
        .remove("from");
    let r = fluree
        .graph(from)
        .query()
        .jsonld(&handle_jsonld)
        .execute_formatted()
        .await;
    out.push((
        "graph().query() JSON-LD".into(),
        r.map(|v| shown(shape, &v)).map_err(status),
    ));
    let raw = match fluree.db_or_graph_source(from).await {
        Ok(view) => view,
        Err(e) => {
            out.push(("db_or_graph_source".into(), Err(e.status_code())));
            return out;
        }
    };
    let wrapped = fluree
        .wrap_policy_defaults(raw.clone())
        .await
        .expect("wrap in defaults");
    for (label, view) in [("raw view", &raw), ("wrapped view", &wrapped)] {
        let r = view.query(fluree).sparql(&sparql).execute_formatted().await;
        out.push((
            format!("{label} builder"),
            r.map(|v| shown(shape, &v)).map_err(status),
        ));
        let r = view.query(fluree).jsonld(&jsonld).execute_tracked().await;
        out.push((
            format!("{label} tracked"),
            r.map(|t| shown(shape, &t.result)).map_err(|e| e.status),
        ));
        if shape == "rows" {
            let r = fluree.query(view, sparql.as_str()).await;
            out.push((
                format!("{label} Fluree::query"),
                r.map(|r| r.row_count() as u64).map_err(status),
            ));
        }
    }
    out
}

/// A view's policy source names what the view reads. A source is read under
/// its own policy only from a view of its own data, so a read that starts from
/// any other graph never shows more of the source than the source's own read
/// under the same request: rows, a count, or the counts of its groups, on
/// every entry point. Governed sources (a model policy, a default-deny source,
/// a model that permits no override) under request options that their own
/// view accepts, refuses or answers in part, and an ungoverned source under a
/// policy class with no default-allow, which denies everything; the class
/// exists, does not, or names a namespace the ledger has never seen. The
/// source's own reads, and the other graphs' reads of their own data, keep
/// answering.
#[tokio::test]
async fn a_views_policy_source_names_what_the_view_reads() {
    let fluree = setup().await;
    let mut sources: Vec<&str> = graph_governed_sources(&fluree).await;
    fluree
        .create_r2rml_graph_source(
            R2rmlCreateConfig::new_direct("default-deny", table_location(), PEOPLE_R2RML)
                .with_mapping_media_type("text/turtle")
                .with_default_allow(false),
        )
        .await
        .expect("default-deny source");
    sources.push("default-deny:main");
    let (_, override_none) = override_variants()
        .into_iter()
        .find(|(label, _)| *label == "OverrideNone")
        .expect("OverrideNone");
    override_model(&fluree, "locked-model:main", override_none.as_deref()).await;
    fluree
        .create_r2rml_graph_source(
            R2rmlCreateConfig::new_direct("locked", table_location(), PEOPLE_R2RML)
                .with_mapping_media_type("text/turtle")
                .with_model("locked-model:main"),
        )
        .await
        .expect("locked source");
    sources.push("locked:main");

    let requests: Requests<'_> = vec![
        ("none", None),
        ("default-allow true", Some(json!({ "default-allow": true }))),
        (
            "default-allow false",
            Some(json!({ "default-allow": false })),
        ),
        // An identity with no default-allow gets nothing from a governed source.
        ("identity", Some(json!({ "identity": "did:example:known" }))),
        (
            "identity + default-allow true",
            Some(json!({ "identity": "did:example:known", "default-allow": true })),
        ),
        (
            "policy class + default-allow true",
            Some(json!({
                "policy-class": ["http://www.w3.org/2000/01/rdf-schema#Class"],
                "default-allow": true,
            })),
        ),
    ];
    let mut cases: Vec<(&str, Requests<'_>)> =
        sources.iter().map(|&s| (s, requests.clone())).collect();
    // An ungoverned source under a policy class and no default-allow.
    cases.push((
        GS,
        [
            "http://www.w3.org/2000/01/rdf-schema#Class",
            "http://example.org/NoSuchPolicyClass",
            "urn:never-seen:namespace/PolicyClass",
        ]
        .into_iter()
        .map(|class| ("policy class", Some(json!({ "policy-class": [class] }))))
        .collect(),
    ));

    let mut wrong = Vec::new();
    // The ungoverned control: every entry point reads its five rows.
    for (entry, answer) in policy_source_answers(&fluree, GS, None, "rows", &None).await {
        if answer != Ok(5) {
            wrong.push(format!("{GS} control {entry}: {answer:?}, want 5"));
        }
    }
    for (source, requests) in &cases {
        // The source's other graphs, another source's data and other graph,
        // and a ledger's data and other graph: none of them is the source's
        // own data.
        let other = if *source == GS {
            "graph-governed:main"
        } else {
            GS
        };
        let others = [
            format!("{source}#txn-meta"),
            format!("{source}#config"),
            other.to_string(),
            format!("{other}#txn-meta"),
            NATIVE.to_string(),
            format!("{NATIVE}#txn-meta"),
        ];
        for (label, opts) in requests {
            for (shape, _, _) in SHAPES {
                let own = policy_source_answers(&fluree, source, None, shape, opts).await;
                // What the source shows its own reader, on the connection path.
                let limit = own
                    .iter()
                    .filter(|(entry, _)| {
                        !entry.contains("raw view")
                            && !entry.contains("wrapped view")
                            && !entry.contains("graph()")
                    })
                    .filter_map(|(_, a)| a.as_ref().ok().copied())
                    .max()
                    .unwrap_or(0);
                if opts.is_none() && own.iter().any(|(_, a)| a.is_err()) {
                    wrong.push(format!("{source} {shape}: its own read failed: {own:?}"));
                }
                for from in &others {
                    let via = policy_source_answers(&fluree, from, Some(source), shape, opts).await;
                    for (entry, answer) in via {
                        if matches!(answer, Ok(n) if n > limit) {
                            wrong.push(format!(
                                "{source} [{label}] {shape} from {from} {entry}: {answer:?}, \
                                 its own read shows {limit}"
                            ));
                        }
                    }
                }
            }
        }
        // The other graphs' reads of their own data keep answering.
        for from in [format!("{source}#txn-meta"), format!("{source}#config")] {
            let q = json!({
                "@context": context(), "from": from,
                "select": ["?s", "?p", "?o"], "where": { "@id": "?s", "?p": "?o" },
            });
            if let Err(e) = fluree.query_from().jsonld(&q).execute_formatted().await {
                wrong.push(format!("{from} read of its own data: {e}"));
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// A read that starts from one graph and names a source the dataset does not
/// hold is answered the same whether the dataset is another source's data, a
/// ledger's data, or a graph kept beside either: refused with the same error,
/// or the same rows. JSON-LD (formatted, and tracked with options in the body)
/// and SPARQL with connection options.
#[tokio::test]
async fn a_source_outside_the_dataset_is_answered_alike_from_every_graph() {
    let fluree = setup().await;
    let governed = graph_governed_sources(&fluree).await;
    let identity = Some(json!({ "identity": "did:example:known", "default-allow": true }));
    let mut wrong = Vec::new();
    for source in governed {
        for other in [GS, NATIVE] {
            for opts in [None, identity.clone()] {
                for (shape, _, _) in SHAPES {
                    let own =
                        policy_source_answers(&fluree, other, Some(source), shape, &opts).await;
                    let kept = format!("{other}#txn-meta");
                    let beside =
                        policy_source_answers(&fluree, &kept, Some(source), shape, &opts).await;
                    for ((entry, a), (_, b)) in own.iter().zip(&beside) {
                        if a != b {
                            wrong.push(format!(
                                "{source} {shape} {entry} [{opts:?}]: from {other} {a:?}, \
                                 from {kept} {b:?}"
                            ));
                        }
                    }
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// A query asks the nameservice whether a graph name is a graph source once,
/// however many rows bind its graph variable to that name and however many of
/// its readers ask (the graph operator, the SQL lane, the fused aggregate):
/// the provider keeps each answer for the query. The names are ones a graph source could have
/// (a ledger id); a name that cannot be one is never asked about.
#[tokio::test]
async fn a_query_asks_once_whether_a_graph_name_is_a_source() {
    use recording_ns::{Asked, RecordingLookups};
    allow_local_table();
    let storage = fluree_db_core::MemoryStorage::new();
    let ns = std::sync::Arc::new(fluree_db_nameservice::memory::MemoryNameService::new());
    let writer = FlureeBuilder::memory().build_with(
        storage.clone(),
        fluree_db_api::NameServiceMode::ReadWrite(ns.clone()),
    );
    let ledger = writer.create_ledger("asked:main").await.expect("ledger");
    let docs: Vec<Value> = (0..20)
        .map(|i| {
            json!({
                "@id": format!("http://example.org/doc/{i}"),
                "http://example.org/one": { "@id": "urn:one" },
                "http://example.org/two": { "@id": format!("urn:two{}", i % 2) },
            })
        })
        .collect();
    writer
        .insert(ledger, &json!({ "@graph": docs }))
        .await
        .expect("seed");
    let recording = std::sync::Arc::new(RecordingLookups::new(ns));
    let reader = FlureeBuilder::memory().build_with(
        storage,
        fluree_db_api::NameServiceMode::ReadOnly(recording.clone()),
    );
    let view = reader.db("asked:main").await.expect("view");
    let mut wrong = Vec::new();
    let bound = |predicate: &str| {
        format!(
            "SELECT ?d WHERE {{ ?d <http://example.org/{predicate}> ?g \
             OPTIONAL {{ GRAPH ?g {{ ?s <http://example.org/name> ?n }} }} }}"
        )
    };
    let constant = "GRAPH <urn:unknown> { ?s <http://example.org/name> ?n }";
    for (label, names, sparql) in [
        ("one name, 20 rows", 1, bound("one")),
        ("two names, 20 rows", 2, bound("two")),
        ("a constant", 1, format!("SELECT ?s WHERE {{ {constant} }}")),
        (
            "a constant, counted",
            1,
            format!("SELECT (COUNT(?s) AS ?c) WHERE {{ {constant} }}"),
        ),
    ] {
        let before = recording.asked().len();
        view.query(&reader)
            .sparql(&sparql)
            .execute_formatted()
            .await
            .unwrap_or_else(|e| panic!("{label}: {e}"));
        let asked: Vec<String> = recording.asked()[before..]
            .iter()
            .filter(|(kind, _)| *kind == Asked::GraphSource)
            .map(|(_, id)| id.clone())
            .collect();
        if asked.len() != names {
            wrong.push(format!("{label}: {names} names, asked {asked:?}"));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// An aggregate over a source the query's dataset does not name answers as
/// its rows do, whatever graph the dataset's default graph is (a ledger,
/// another source, or a graph kept beside either) and whether or not any
/// policy governs the source: refused with the remedy, in JSON-LD and SPARQL
/// alike, for a `COUNT` and for a `GROUP BY` that projects its key, on Iceberg
/// and SQL sources, with no request options and with an identity and
/// default-allow. The fused aggregate never folds such a source: its routing
/// stamp is checked on every read.
#[tokio::test]
async fn an_aggregate_over_a_source_outside_the_dataset_answers_as_its_rows() {
    const FUSED: &str = "fused_r2rml_aggregate";
    let fluree = setup().await;
    let governed = graph_governed_sources(&fluree).await;
    let mut unnamed: Vec<&str> = virtual_sources(GS);
    unnamed.extend(governed.iter().copied());
    let (store, _guard) = span_capture::init_test_tracing();
    let callers = [
        ("no options", None),
        (
            "identity + default-allow",
            Some(json!({ "identity": "did:example:known", "default-allow": true })),
        ),
    ];
    let mut wrong = Vec::new();
    let mut folded_anywhere = false;
    for &b in &unnamed {
        let other_source = if b == GS { governed[0] } else { GS };
        let defaults = [
            NATIVE.to_string(),
            format!("{NATIVE}#txn-meta"),
            format!("{NATIVE}#config"),
            other_source.to_string(),
            format!("{other_source}#txn-meta"),
            format!("{b}#txn-meta"),
        ];
        for a in &defaults {
            for (caller, opts) in &callers {
                for shape in ["count", "groups"] {
                    let (sparql, mut jsonld) = policy_source_queries(shape, Some(b));
                    jsonld["from"] = json!(a);
                    if let Some(o) = opts {
                        jsonld["opts"] = o.clone();
                    }
                    let sparql = sparql.replacen(" WHERE ", &format!(" FROM <{a}> WHERE "), 1);
                    let mut sparql_query = fluree.query_from().sparql(&sparql);
                    if let Some(o) = opts {
                        sparql_query = sparql_query.connection_opts(
                            fluree_db_api::GovernanceOptions::from_json(&json!({ "opts": o }))
                                .expect("governance options"),
                        );
                    }
                    let label = format!("{shape} of {b} from {a} [{caller}]");

                    let before = store.find_events("fast-path outcome").len();
                    let answer = fluree.query_from().jsonld(&jsonld).execute_tracked().await;
                    let lanes = fused_lanes(&store, FUSED, before);
                    folded_anywhere |= lanes.iter().any(|l| l == "proceed");
                    match answer {
                        Err(e) if e.status == 400 && e.error.contains("from-named") => {}
                        other => wrong.push(format!(
                            "{label} JSON-LD [{lanes:?}]: {:?}",
                            other.map(|t| t.result).map_err(|e| e.error)
                        )),
                    }

                    let before = store.find_events("fast-path outcome").len();
                    let answer = sparql_query.execute_formatted().await;
                    let lanes = fused_lanes(&store, FUSED, before);
                    folded_anywhere |= lanes.iter().any(|l| l == "proceed");
                    match answer {
                        Err(e)
                            if e.status_code() == 400 && e.to_string().contains("from-named") => {}
                        other => wrong.push(format!("{label} SPARQL [{lanes:?}]: {other:?}")),
                    }
                }
            }
        }
    }
    assert!(!folded_anywhere, "a fold read a source outside the dataset");
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// The fused-aggregate outcomes stamped since event `from`.
fn fused_lanes(store: &span_capture::SpanStore, site: &str, from: usize) -> Vec<String> {
    store.find_events("fast-path outcome")[from..]
        .iter()
        .filter(|e| e.fields.get("site").map(String::as_str) == Some(site))
        .filter_map(|e| e.fields.get("outcome").cloned())
        .collect()
}
