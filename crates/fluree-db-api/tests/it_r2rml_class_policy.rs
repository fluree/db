//! A class-targeted view policy over an R2RML graph source is decided on the
//! classes the subject holds in the graph the mapping defines, as on a native
//! ledger holding the same triples under the same policy.
//!
//! Each case maps committed local Iceberg fixtures (and, with the `sql`
//! feature, a fake SQL endpoint holding the same rows), builds the native
//! twin from the triples the mapping defines, and compares the answers on
//! SPARQL and JSON-LD, with fast paths on and off.
//!
//! Own binary: it flips the process-wide fast-path switch and sets
//! `FLUREE_ICEBERG_LOCAL_ROOTS`.

#![cfg(all(feature = "iceberg", feature = "native"))]

#[cfg(feature = "sql")]
#[path = "support/fake_sql.rs"]
mod fake_sql;
#[cfg(feature = "sql")]
#[path = "support/span_capture.rs"]
mod span_capture;

use fluree_db_api::{
    set_fast_paths_disabled, Fluree, FlureeBuilder, GovernanceOptions, R2rmlCreateConfig,
};
use serde_json::{json, Value};
use tokio::sync::Mutex;

/// Every test flips the process-wide fast-path switch.
static SERIAL: Mutex<()> = Mutex::const_new(());

const EX: &str = "http://example.org/";

const PREFIXES: &str = r"
    @prefix rr: <http://www.w3.org/ns/r2rml#> .
    @prefix rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .
    @prefix owl: <http://www.w3.org/2002/07/owl#> .
    @prefix ex: <http://example.org/> .
    @prefix f: <https://ns.flur.ee/db#> .
";

/// `silver.people`: `(id, name)`.
const PEOPLE: [(i64, &str); 5] = [
    (1, "alice"),
    (2, "bob"),
    (3, "carol"),
    (4, "dave"),
    (5, "erin"),
];

/// `sets.customers_us` and `sets.customers_eu`: `(id, name, city)`.
const US: [(i64, &str, &str); 2] = [(7, "Ada", "Miami"), (8, "Bo", "Austin")];
const EU: [(i64, &str, &str); 2] = [(7, "Ada L.", "Lyon"), (9, "Cy", "Paris")];

/// `sets.customers_history`: `(customer_id, name, city)`.
const HISTORY: [(Option<i64>, &str, Option<&str>); 11] = [
    (Some(1), "alice", Some("Boston")),
    (Some(2), "bob", Some("Austin")),
    (Some(3), "carol", Some("Chicago")),
    (Some(1), "alice", Some("Denver")),
    (Some(5), "erin", Some("Miami")),
    (Some(2), "robert", Some("Austin")),
    (Some(2), "robert", Some("Austin")),
    (Some(4), "dave", None),
    (Some(1), "alice", Some("Denver")),
    (Some(5), "erin-m", Some("Tampa")),
    (None, "ghost", Some("Nowhere")),
];

fn ex(local: &str) -> String {
    format!("{EX}{local}")
}

fn allow_fixture_roots() {
    // SAFETY: set before any storage or scan is built; every test in this
    // binary sets the same value.
    std::env::set_var(
        "FLUREE_ICEBERG_LOCAL_ROOTS",
        format!("{}/tests/fixtures/iceberg", env!("CARGO_MANIFEST_DIR")),
    );
}

fn root(namespace: &str) -> String {
    format!(
        "file://{}/tests/fixtures/iceberg/{namespace}",
        env!("CARGO_MANIFEST_DIR")
    )
}

fn policy(id: &str, allow: bool, targeting: Value) -> Value {
    let mut p = json!({
        "@id": id,
        "@type": "https://ns.flur.ee/db#AccessPolicy",
        "https://ns.flur.ee/db#action": { "@id": "https://ns.flur.ee/db#view" },
        "https://ns.flur.ee/db#allow": allow,
    });
    for (k, v) in targeting.as_object().expect("targeting is an object") {
        p[k] = v.clone();
    }
    p
}

fn on_class(class: &str) -> Value {
    json!({ "https://ns.flur.ee/db#onClass": [{ "@id": class }] })
}

fn on_class_property(class: &str, property: &str) -> Value {
    json!({
        "https://ns.flur.ee/db#onClass": [{ "@id": class }],
        "https://ns.flur.ee/db#onProperty": [{ "@id": property }],
    })
}

/// A fake SQL endpoint table: `(name, columns, rows)`.
type Table = (
    &'static str,
    Vec<(&'static str, &'static str)>,
    Vec<Vec<Value>>,
);

/// A graph source over the fixtures, with the triples its mapping defines.
struct Source {
    alias: String,
    namespace: &'static str,
    mapping: String,
    /// The native twin's `@graph`.
    graph: Vec<Value>,
    /// The fake SQL endpoint's tables: `(name, columns, rows)`.
    #[allow(dead_code)]
    tables: Vec<Table>,
}

fn people_table() -> Table {
    (
        "silver.people",
        vec![("id", "bigint"), ("name", "varchar")],
        PEOPLE
            .iter()
            .map(|(id, name)| vec![json!(id), json!(name)])
            .collect(),
    )
}

/// The lanes a case runs on: the Iceberg source and, with `sql`, its SQL twin.
async fn register(fluree: &Fluree, source: &Source) -> Vec<String> {
    fluree
        .create_r2rml_graph_source(
            R2rmlCreateConfig::new_direct(&source.alias, root(source.namespace), &source.mapping)
                .with_mapping_media_type("text/turtle"),
        )
        .await
        .unwrap_or_else(|e| panic!("create {}: {e}", source.alias));
    let native = fluree
        .create_ledger(&format!("{}-native:main", source.alias))
        .await
        .expect("native ledger");
    fluree
        .insert(native, &json!({ "@graph": source.graph }))
        .await
        .expect("seed native twin");
    #[allow(unused_mut)]
    let mut lanes = vec![format!("{}:main", source.alias)];
    #[cfg(feature = "sql")]
    {
        let mut server = fake_sql::FakeSql::new();
        for (name, cols, rows) in &source.tables {
            server = server.table(fake_sql::Table::new(name, cols, rows.clone()));
        }
        let server = server.mount().await;
        let alias = format!("{}-sql", source.alias);
        let mut cfg =
            fluree_db_api::SqlCreateConfig::new(&alias, server.uri(), source.mapping.clone());
        cfg.allow_duplicate_subjects = true;
        fluree
            .create_sql_graph_source(cfg)
            .await
            .unwrap_or_else(|e| panic!("create {alias}: {e}"));
        // The server lives on this test's runtime; dropping it would stop it.
        std::mem::forget(server);
        lanes.push(format!("{alias}:main"));
    }
    lanes
}

/// A result's rows as text, sorted (duplicates kept); an error as one row.
fn rows_of(result: Result<Value, String>) -> Vec<String> {
    let v = match result {
        Ok(v) => v,
        Err(e) => return vec![format!("ERROR {e}")],
    };
    let mut rows: Vec<String> = if let Some(b) = v["results"]["bindings"].as_array() {
        b.iter()
            .map(|row| {
                let mut cells: Vec<(String, String)> = row
                    .as_object()
                    .unwrap()
                    .iter()
                    .map(|(k, c)| (k.clone(), c["value"].as_str().unwrap_or("").to_string()))
                    .collect();
                cells.sort();
                cells
                    .into_iter()
                    .map(|(_, c)| c)
                    .collect::<Vec<_>>()
                    .join(" | ")
            })
            .collect()
    } else {
        v.as_array()
            .unwrap_or_else(|| panic!("not a result: {v}"))
            .iter()
            .map(|row| match row {
                Value::Array(cells) => cells
                    .iter()
                    .map(|c| c.as_str().map_or_else(|| c.to_string(), str::to_string))
                    .collect::<Vec<_>>()
                    .join(" | "),
                other => other.to_string(),
            })
            .collect()
    };
    rows.sort();
    rows
}

/// One query shape on both surfaces.
struct Shape {
    label: &'static str,
    /// SPARQL `WHERE` body and select list.
    sparql: (&'static str, &'static str),
    /// JSON-LD `select` and `where`.
    jsonld: (Value, Value),
}

fn names() -> Shape {
    Shape {
        label: "?s ex:name ?n",
        sparql: ("?s ?n", "?s <http://example.org/name> ?n"),
        jsonld: (
            json!(["?s", "?n"]),
            json!({ "@id": "?s", "http://example.org/name": "?n" }),
        ),
    }
}

async fn run(
    fluree: &Fluree,
    from: &str,
    shape: &Shape,
    policies: &[Value],
    default_allow: bool,
    jsonld: bool,
) -> Vec<String> {
    let result = if jsonld {
        let q = json!({
            "from": from,
            "opts": { "policy": policies, "default-allow": default_allow },
            "select": shape.jsonld.0,
            "where": shape.jsonld.1,
        });
        fluree
            .query_from()
            .jsonld(&q)
            .execute_formatted()
            .await
            .map_err(|e| e.to_string())
    } else {
        // The SPARQL select list sorted, so its cells line up with JSON-LD's.
        let sparql = format!(
            "SELECT {} FROM <{from}> WHERE {{ {} }}",
            shape.sparql.0, shape.sparql.1
        );
        fluree
            .query_from()
            .sparql(&sparql)
            .connection_opts(GovernanceOptions {
                policy: Some(json!(policies)),
                default_allow: Some(default_allow),
                ..GovernanceOptions::default()
            })
            .execute_formatted()
            .await
            .map_err(|e| e.to_string())
    };
    rows_of(result)
}

/// Every disagreement between each lane and the native twin.
async fn disagreements(
    fluree: &Fluree,
    source: &Source,
    lanes: &[String],
    shapes: &[Shape],
    policies: &[Value],
    default_allow: bool,
) -> Vec<String> {
    let native = format!("{}-native:main", source.alias);
    let mut wrong = Vec::new();
    for shape in shapes {
        for jsonld in [false, true] {
            let surface = if jsonld { "JSON-LD" } else { "SPARQL" };
            let want = run(fluree, &native, shape, policies, default_allow, jsonld).await;
            for lane in lanes {
                for fast in [true, false] {
                    set_fast_paths_disabled(!fast);
                    let got = run(fluree, lane, shape, policies, default_allow, jsonld).await;
                    set_fast_paths_disabled(false);
                    if got != want {
                        wrong.push(format!(
                            "{lane} {} {surface} fast={fast}: {got:?}, native {want:?}",
                            shape.label
                        ));
                    }
                }
            }
        }
    }
    wrong
}

fn person(id: i64) -> String {
    ex(&format!("person/{id}"))
}

fn kind(name: &str) -> String {
    ex(&format!("kind/{name}"))
}

/// People typed from their name column, keyed by `id`.
fn kinds_source(alias: &str) -> Source {
    Source {
        alias: alias.to_string(),
        namespace: "silver",
        mapping: format!(
            r#"{PREFIXES}
            <http://example.org/mapping#Kinds> a rr:TriplesMap ;
                rr:logicalTable [ rr:tableName "silver.people" ; f:key ( "id" ) ] ;
                rr:subjectMap [ rr:template "http://example.org/person/{{id}}" ] ;
                rr:predicateObjectMap [
                    rr:predicate rdf:type ;
                    rr:objectMap [ rr:template "http://example.org/kind/{{name}}" ; rr:termType rr:IRI ]
                ] ;
                rr:predicateObjectMap [ rr:predicate ex:name ; rr:objectMap [ rr:column "name" ] ] .
            "#
        ),
        graph: PEOPLE
            .iter()
            .map(|(id, name)| json!({ "@id": person(*id), "@type": kind(name), ex("name"): name }))
            .collect(),
        tables: vec![people_table()],
    }
}

/// R2: a combined class and property restriction decides a map whose class
/// comes from a column.
#[tokio::test]
async fn a_class_and_property_policy_decides_a_column_typed_map() {
    let _serial = SERIAL.lock().await;
    allow_fixture_roots();
    let fluree = FlureeBuilder::memory().build_memory();
    let source = kinds_source("cp-kinds");
    let lanes = register(&fluree, &source).await;
    let policies = [policy(
        "ex:p",
        false,
        on_class_property(&kind("alice"), &ex("name")),
    )];
    let wrong = disagreements(&fluree, &source, &lanes, &[names()], &policies, true).await;
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// R3: a class the map derives through a reference to another map's
/// subjects is a class of the row's subject.
#[tokio::test]
async fn a_class_derived_through_a_reference_is_the_subjects() {
    let _serial = SERIAL.lock().await;
    allow_fixture_roots();
    let fluree = FlureeBuilder::memory().build_memory();
    let mut graph: Vec<Value> = PEOPLE
        .iter()
        .map(|(id, name)| json!({ "@id": person(*id), "@type": kind(name), ex("name"): name }))
        .collect();
    graph.extend(
        PEOPLE
            .iter()
            .map(|(_, name)| json!({ "@id": kind(name), ex("label"): name })),
    );
    let source = Source {
        alias: "ref-kinds".to_string(),
        namespace: "silver",
        mapping: format!(
            r#"{PREFIXES}
            <http://example.org/mapping#People> a rr:TriplesMap ;
                rr:logicalTable [ rr:tableName "silver.people" ; f:key ( "id" ) ] ;
                rr:subjectMap [ rr:template "http://example.org/person/{{id}}" ] ;
                rr:predicateObjectMap [
                    rr:predicate rdf:type ;
                    rr:objectMap [
                        rr:parentTriplesMap <http://example.org/mapping#Kind> ;
                        rr:joinCondition [ rr:child "id" ; rr:parent "id" ]
                    ]
                ] ;
                rr:predicateObjectMap [ rr:predicate ex:name ; rr:objectMap [ rr:column "name" ] ] .
            <http://example.org/mapping#Kind> a rr:TriplesMap ;
                rr:logicalTable [ rr:tableName "silver.people" ; f:key ( "id" ) ] ;
                rr:subjectMap [ rr:template "http://example.org/kind/{{name}}" ] ;
                rr:predicateObjectMap [ rr:predicate ex:label ; rr:objectMap [ rr:column "name" ] ] .
            "#
        ),
        graph,
        tables: vec![people_table()],
    };
    let lanes = register(&fluree, &source).await;
    let policies = [policy("ex:p", false, on_class(&kind("alice")))];
    let wrong = disagreements(&fluree, &source, &lanes, &[names()], &policies, true).await;
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// R4: a predicate one classed map and one column-typed map both mint is
/// decided on each subject's own classes, not credited to the classed map's.
#[tokio::test]
async fn a_shared_predicate_is_decided_on_each_subjects_classes() {
    let _serial = SERIAL.lock().await;
    allow_fixture_roots();
    let fluree = FlureeBuilder::memory().build_memory();
    let mut graph: Vec<Value> = PEOPLE
        .iter()
        .map(|(id, name)| json!({ "@id": person(*id), "@type": ex("Customer"), ex("name"): name }))
        .collect();
    graph.extend(PEOPLE.iter().map(|(id, name)| {
        json!({ "@id": ex(&format!("other/{id}")), "@type": kind(name), ex("name"): name })
    }));
    let source = Source {
        alias: "shared-name".to_string(),
        namespace: "silver",
        mapping: format!(
            r#"{PREFIXES}
            <http://example.org/mapping#Customers> a rr:TriplesMap ;
                rr:logicalTable [ rr:tableName "silver.people" ; f:key ( "id" ) ] ;
                rr:subjectMap [ rr:template "http://example.org/person/{{id}}" ; rr:class ex:Customer ] ;
                rr:predicateObjectMap [ rr:predicate ex:name ; rr:objectMap [ rr:column "name" ] ] .
            <http://example.org/mapping#Others> a rr:TriplesMap ;
                rr:logicalTable [ rr:tableName "silver.people" ; f:key ( "id" ) ] ;
                rr:subjectMap [ rr:template "http://example.org/other/{{id}}" ] ;
                rr:predicateObjectMap [
                    rr:predicate rdf:type ;
                    rr:objectMap [ rr:template "http://example.org/kind/{{name}}" ; rr:termType rr:IRI ]
                ] ;
                rr:predicateObjectMap [ rr:predicate ex:name ; rr:objectMap [ rr:column "name" ] ] .
            "#
        ),
        graph,
        tables: vec![people_table()],
    };
    let lanes = register(&fluree, &source).await;
    let policies = [policy("ex:p", true, on_class(&ex("Customer")))];
    let wrong = disagreements(&fluree, &source, &lanes, &[names()], &policies, false).await;
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// A view policy decides every triple of a predicate two object maps of one map
/// supply, and shows the ones it allows from both.
#[tokio::test]
async fn both_object_maps_of_a_predicate_are_governed() {
    let _serial = SERIAL.lock().await;
    allow_fixture_roots();
    let fluree = FlureeBuilder::memory().build_memory();
    let source = Source {
        alias: "two-labels".to_string(),
        namespace: "sets",
        mapping: format!(
            r#"{PREFIXES}
            <http://example.org/mapping#Us> a rr:TriplesMap ;
                rr:logicalTable [ rr:tableName "sets.customers_us" ; f:key ( "id" ) ] ;
                rr:subjectMap [ rr:template "http://example.org/person/{{id}}" ] ;
                rr:predicateObjectMap [
                    rr:predicate rdf:type ;
                    rr:objectMap [ rr:template "http://example.org/kind/{{city}}" ; rr:termType rr:IRI ]
                ] ;
                rr:predicateObjectMap [ rr:predicate ex:name ; rr:objectMap [ rr:column "name" ] ] ;
                rr:predicateObjectMap [ rr:predicate ex:label ; rr:objectMap [ rr:column "name" ] ] ;
                rr:predicateObjectMap [ rr:predicate ex:label ; rr:objectMap [ rr:column "city" ] ] .
            "#
        ),
        graph: US
            .iter()
            .map(|(id, name, city)| {
                json!({
                    "@id": person(*id),
                    "@type": kind(city),
                    ex("name"): name,
                    ex("label"): [name, city]
                })
            })
            .collect(),
        tables: vec![(
            "sets.customers_us",
            vec![("id", "bigint"), ("name", "varchar"), ("city", "varchar")],
            US.iter()
                .map(|(id, name, city)| vec![json!(id), json!(name), json!(city)])
                .collect(),
        )],
    };
    let lanes = register(&fluree, &source).await;
    let label = || Shape {
        label: "?s ex:label ?l",
        sparql: ("?l ?s", "?s <http://example.org/label> ?l"),
        jsonld: (
            json!(["?l", "?s"]),
            json!({ "@id": "?s", "http://example.org/label": "?l" }),
        ),
    };
    let shapes = [
        label(),
        names(),
        Shape {
            label: "?s ex:name ?n ; ex:label ?l",
            sparql: (
                "?l ?n ?s",
                "?s <http://example.org/name> ?n ; <http://example.org/label> ?l",
            ),
            jsonld: (
                json!(["?l", "?n", "?s"]),
                json!({ "@id": "?s", "http://example.org/name": "?n", "http://example.org/label": "?l" }),
            ),
        },
        Shape {
            label: "?s ex:label \"Austin\"",
            sparql: ("?s", "?s <http://example.org/label> \"Austin\""),
            jsonld: (
                json!(["?s"]),
                json!({ "@id": "?s", "http://example.org/label": "Austin" }),
            ),
        },
    ];
    // Ungoverned, both values of each of the two subjects.
    let open = run(&fluree, &lanes[0], &label(), &[], true, false).await;
    assert_eq!(open.len(), 4, "{open:?}");
    for policies in [
        vec![],
        vec![policy("ex:p", false, on_class(&kind("Miami")))],
        vec![policy(
            "ex:p",
            false,
            on_class_property(&kind("Miami"), &ex("label")),
        )],
        vec![policy(
            "ex:p",
            false,
            json!({ "https://ns.flur.ee/db#onProperty": [{ "@id": ex("name") }] }),
        )],
    ] {
        let wrong = disagreements(&fluree, &source, &lanes, &shapes, &policies, true).await;
        assert!(wrong.is_empty(), "{policies:?}:\n{}", wrong.join("\n"));
    }
}

/// R5: a map declaring a schema class beside a data class decides each
/// `rdf:type` triple on the class it states.
#[tokio::test]
async fn each_type_triple_is_decided_on_the_class_it_states() {
    let _serial = SERIAL.lock().await;
    allow_fixture_roots();
    let fluree = FlureeBuilder::memory().build_memory();
    let secret = "https://example.org/Secret";
    let owl_class = "http://www.w3.org/2002/07/owl#Class";
    let source = Source {
        alias: "schema-typed".to_string(),
        namespace: "silver",
        mapping: format!(
            r#"{PREFIXES}
            <http://example.org/mapping#Secrets> a rr:TriplesMap ;
                rr:logicalTable [ rr:tableName "silver.people" ; f:key ( "id" ) ] ;
                rr:subjectMap [
                    rr:template "http://example.org/person/{{id}}" ;
                    rr:class owl:Class , <{secret}>
                ] ;
                rr:predicateObjectMap [ rr:predicate ex:name ; rr:objectMap [ rr:column "name" ] ] .
            "#
        ),
        graph: PEOPLE
            .iter()
            .map(|(id, name)| {
                json!({ "@id": person(*id), "@type": [owl_class, secret], ex("name"): name })
            })
            .collect(),
        tables: vec![people_table()],
    };
    let lanes = register(&fluree, &source).await;
    let shapes = [
        Shape {
            label: "?s a <Secret>",
            sparql: ("?s", "?s a <https://example.org/Secret>"),
            jsonld: (json!(["?s"]), json!({ "@id": "?s", "@type": secret })),
        },
        Shape {
            label: "?s a ?t",
            sparql: ("?s ?t", "?s a ?t"),
            jsonld: (json!(["?s", "?t"]), json!({ "@id": "?s", "@type": "?t" })),
        },
        Shape {
            label: "?s ?p ?o",
            sparql: ("?o ?p ?s", "?s ?p ?o"),
            jsonld: (
                json!(["?o", "?p", "?s"]),
                json!({ "@id": "?s", "?p": "?o" }),
            ),
        },
    ];
    let policies = [policy("ex:p", false, on_class(secret))];
    let wrong = disagreements(&fluree, &source, &lanes, &shapes, &policies, true).await;
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// A subject two maps mint, each with its own `rr:class`, holds both
/// classes. A row shows only its own map's, so it is shown only when every
/// class set its subject could hold allows it: the answer holds no row the
/// native ledger hides, and the rows of subjects only one map mints that the
/// other map's class would hide are hidden too (customer 8 under a deny of
/// the EU map's class). The map whose rows were decided that way is
/// reported on the tracked response.
#[tokio::test]
async fn a_subject_two_maps_mint_holds_both_maps_classes() {
    let _serial = SERIAL.lock().await;
    allow_fixture_roots();
    let fluree = FlureeBuilder::memory().build_memory();
    let regional = |name: &str, table: &str, class: &str| {
        format!(
            r#"
            <http://example.org/mapping#{name}> a rr:TriplesMap ;
                rr:logicalTable [ rr:tableName "{table}" ; f:key ( "id" ) ] ;
                rr:subjectMap [ rr:template "http://example.org/customer/{{id}}" ; rr:class ex:{class} ] ;
                rr:predicateObjectMap [ rr:predicate ex:name ; rr:objectMap [ rr:column "name" ] ] .
            "#
        )
    };
    let table = |name: &'static str, rows: &[(i64, &str, &str)]| {
        (
            name,
            vec![("id", "bigint"), ("name", "varchar"), ("city", "varchar")],
            rows.iter()
                .map(|(i, n, c)| vec![json!(i), json!(n), json!(c)])
                .collect(),
        )
    };
    let mut graph = Vec::new();
    for (class, rows) in [("Customer", &US), ("Restricted", &EU)] {
        for (id, name, _) in rows {
            graph.push(json!({
                "@id": ex(&format!("customer/{id}")),
                "@type": ex(class),
                ex("name"): name
            }));
        }
    }
    let source = Source {
        alias: "two-classes".to_string(),
        namespace: "sets",
        mapping: format!(
            "{PREFIXES}{}{}",
            regional("Us", "sets.customers_us", "Customer"),
            regional("Eu", "sets.customers_eu", "Restricted")
        ),
        graph,
        tables: vec![
            table("sets.customers_us", &US),
            table("sets.customers_eu", &EU),
        ],
    };
    let lanes = register(&fluree, &source).await;
    let native = format!("{}-native:main", source.alias);
    let customer = |id: i64| ex(&format!("customer/{id}"));
    let mut wrong = Vec::new();
    for (policies, default_allow, want) in [
        (
            vec![policy("ex:p", false, on_class(&ex("Restricted")))],
            true,
            Vec::<(i64, &str)>::new(),
        ),
        (
            vec![policy("ex:p", true, on_class(&ex("Customer")))],
            false,
            vec![(7, "Ada"), (8, "Bo")],
        ),
    ] {
        for jsonld in [false, true] {
            let oracle = run(&fluree, &native, &names(), &policies, default_allow, jsonld).await;
            let mut expected: Vec<String> = want
                .iter()
                .map(|(id, name)| {
                    if jsonld {
                        format!("{} | {name}", customer(*id))
                    } else {
                        format!("{name} | {}", customer(*id))
                    }
                })
                .collect();
            expected.sort();
            for lane in &lanes {
                for fast in [true, false] {
                    set_fast_paths_disabled(!fast);
                    let got = run(&fluree, lane, &names(), &policies, default_allow, jsonld).await;
                    set_fast_paths_disabled(false);
                    if got != expected || !got.iter().all(|r| oracle.contains(r)) {
                        wrong.push(format!(
                            "{lane} jsonld={jsonld} fast={fast}: {got:?}, expected {expected:?} \
                             within native {oracle:?}"
                        ));
                    }
                }
            }
        }
    }
    // The tracked response names the map whose rows were hidden.
    for lane in &lanes {
        let q = json!({
            "from": lane,
            "opts": {
                "policy": [policy("ex:p", false, on_class(&ex("Restricted")))],
                "default-allow": true,
                "meta": { "policy": true }
            },
            "select": ["?s", "?n"],
            "where": { "@id": "?s", "http://example.org/name": "?n" },
        });
        let response = fluree
            .query_from()
            .jsonld(&q)
            .execute_tracked()
            .await
            .expect("tracked query");
        let maps = response
            .policy_enforcement
            .map(|e| e.undecidable_class_maps)
            .unwrap_or_default();
        if maps != vec!["http://example.org/mapping#Us".to_string()] {
            wrong.push(format!("{lane}: undecidable_class_maps {maps:?}"));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// A subject several rows mint, each deriving a class from a column, holds
/// every row's class, which one row does not show. Where a class a policy
/// targets could be derived by another row and the decision turns on it, the
/// query is refused, naming the map and the remedies; where no row can
/// derive a targeted class, the rows are decided as on the native ledger.
#[tokio::test]
async fn a_subject_several_rows_mint_holds_every_rows_class() {
    let _serial = SERIAL.lock().await;
    allow_fixture_roots();
    let fluree = FlureeBuilder::memory().build_memory();
    let source = history_source(history_graph());
    let lanes = register(&fluree, &source).await;
    let mut wrong = Vec::new();
    let policies = [policy("ex:p", false, on_class(&ex("city/Boston")))];
    for jsonld in [false, true] {
        for lane in &lanes {
            for fast in [true, false] {
                set_fast_paths_disabled(!fast);
                let got = run(&fluree, lane, &names(), &policies, true, jsonld).await;
                set_fast_paths_disabled(false);
                if !refused_on_history(&got) {
                    wrong.push(format!("{lane} jsonld={jsonld} fast={fast}: {got:?}"));
                }
            }
        }
    }
    // A class no row's template can mint changes no decision.
    let other = [policy("ex:p", false, on_class(&ex("Other")))];
    wrong.extend(disagreements(&fluree, &source, &lanes, &[names()], &other, true).await);
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// The refusal naming the history map and its remedies, as the only row.
fn refused_on_history(got: &[String]) -> bool {
    got.len() == 1
        && got[0].contains("cannot be decided")
        && got[0].contains("mapping#History")
        && got[0].contains("f:key")
        && got[0].contains("rr:sqlQuery")
}

/// `sets.customers_history`, typed by city, with no key: several rows mint
/// one customer.
fn history_source(graph: Vec<Value>) -> Source {
    Source {
        alias: "history-classes".to_string(),
        namespace: "sets",
        mapping: format!(
            r#"{PREFIXES}
            <http://example.org/mapping#History> a rr:TriplesMap ;
                rr:logicalTable [ rr:tableName "sets.customers_history" ] ;
                rr:subjectMap [ rr:template "http://example.org/customer/{{customer_id}}" ] ;
                rr:predicateObjectMap [
                    rr:predicate rdf:type ;
                    rr:objectMap [ rr:template "http://example.org/city/{{city}}" ; rr:termType rr:IRI ]
                ] ;
                rr:predicateObjectMap [ rr:predicate ex:name ; rr:objectMap [ rr:column "name" ] ] .
            "#
        ),
        graph,
        tables: vec![(
            "sets.customers_history",
            vec![
                ("customer_id", "bigint"),
                ("name", "varchar"),
                ("city", "varchar"),
            ],
            HISTORY
                .iter()
                .map(|(id, n, c)| vec![json!(id), json!(n), json!(c)])
                .collect(),
        )],
    }
}

fn history_graph() -> Vec<Value> {
    let mut graph = Vec::new();
    for (id, name, city) in HISTORY {
        let Some(id) = id else { continue };
        let mut node = json!({ "@id": ex(&format!("customer/{id}")), ex("name"): name });
        if let Some(c) = city {
            node["@type"] = json!(ex(&format!("city/{c}")));
        }
        graph.push(node);
    }
    graph
}

/// The SQL lane's answers come from the pushdown lane when fast paths are on
/// (its routing stamp proceeds, and its per-class verdicts are what decide)
/// and from the per-scan lane when they are off (no stamp): the class and
/// property policy over the column-typed map agrees with the native ledger on
/// both, and the history map's refusal comes from each lane, the pushdown
/// lane refusing while it plans the block.
#[cfg(feature = "sql")]
#[tokio::test]
async fn the_sql_cases_run_on_each_sql_lane() {
    let _serial = SERIAL.lock().await;
    allow_fixture_roots();
    let fluree = FlureeBuilder::memory().build_memory();
    let (store, _tracing) = span_capture::init_test_tracing();
    let site_outcomes = |from: usize| -> Vec<String> {
        store.find_events("fast-path outcome")[from..]
            .iter()
            .filter(|e| e.fields.get("site").map(String::as_str) == Some("sql_block_pushdown"))
            .filter_map(|e| e.fields.get("outcome").cloned())
            .collect()
    };
    let lane_refusals =
        |from: usize| store.find_events("sql pushdown refused: policy").len() - from;
    let mut wrong = Vec::new();

    let kinds = kinds_source("lane-kinds");
    let lanes = register(&fluree, &kinds).await;
    let sql = lanes.last().expect("the SQL lane").clone();
    let policies = [policy(
        "ex:p",
        false,
        on_class_property(&kind("alice"), &ex("name")),
    )];
    for jsonld in [false, true] {
        let native = format!("{}-native:main", kinds.alias);
        let want = run(&fluree, &native, &names(), &policies, true, jsonld).await;
        assert_eq!(want.len(), 4, "native hides alice's name: {want:?}");
        for fast in [true, false] {
            set_fast_paths_disabled(!fast);
            let from = store.find_events("fast-path outcome").len();
            let got = run(&fluree, &sql, &names(), &policies, true, jsonld).await;
            set_fast_paths_disabled(false);
            let outcomes = site_outcomes(from);
            let expected: Vec<String> = if fast {
                vec!["proceed".into()]
            } else {
                Vec::new()
            };
            if got != want || outcomes != expected {
                wrong.push(format!(
                    "kinds jsonld={jsonld} fast={fast}: {got:?} (native {want:?}), \
                     stamps {outcomes:?}, expected {expected:?}"
                ));
            }
        }
    }

    let history = history_source(history_graph());
    let lanes = register(&fluree, &history).await;
    let sql = lanes.last().expect("the SQL lane").clone();
    let policies = [policy("ex:p", false, on_class(&ex("city/Boston")))];
    for jsonld in [false, true] {
        for fast in [true, false] {
            set_fast_paths_disabled(!fast);
            let from = store.find_events("sql pushdown refused: policy").len();
            let stamps_from = store.find_events("fast-path outcome").len();
            let got = run(&fluree, &sql, &names(), &policies, true, jsonld).await;
            set_fast_paths_disabled(false);
            let by_lane = lane_refusals(from);
            let stamps = site_outcomes(stamps_from);
            if !refused_on_history(&got) || (by_lane > 0) != fast || !stamps.is_empty() {
                wrong.push(format!(
                    "history jsonld={jsonld} fast={fast}: {got:?}, pushdown-lane refusals \
                     {by_lane}, stamps {stamps:?}"
                ));
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// A decision is not monotone in the subject's classes: an `f:required`
/// restriction, once it applies, sets the others aside, so a denial can
/// vanish as classes are added. Three maps mint one template: one declares
/// no class, one declares `ex:D`, one `ex:R`; `ex:D` is denied and `ex:R`
/// carries a required allow. Customer 7 is minted by the classless map and
/// the `ex:D` map only, so it holds `ex:D` and the native ledger hides it;
/// its row from the classless map is decided over every class set it could
/// hold, so it is not shown, though no class and both classes would allow
/// it.
#[tokio::test]
async fn a_required_restriction_is_decided_over_every_class_set() {
    let _serial = SERIAL.lock().await;
    allow_fixture_roots();
    let fluree = FlureeBuilder::memory().build_memory();
    let map = |name: &str, table: &str, class: Option<&str>| {
        let class = class.map_or(String::new(), |c| format!(" ; rr:class ex:{c}"));
        format!(
            r#"
            <http://example.org/mapping#{name}> a rr:TriplesMap ;
                rr:logicalTable [ rr:tableName "{table}" ; f:key ( "{key}" ) ] ;
                rr:subjectMap [ rr:template "http://example.org/customer/{{{key}}}"{class} ] ;
                rr:predicateObjectMap [ rr:predicate ex:name ; rr:objectMap [ rr:column "name" ] ] .
            "#,
            key = if table == "sets.customers_current" {
                "customer_id"
            } else {
                "id"
            }
        )
    };
    let current: [(i64, &str); 6] = [
        (1, "alice"),
        (2, "robert"),
        (3, "carol"),
        (4, "dave"),
        (5, "erin-m"),
        (6, "frank"),
    ];
    let mut graph = Vec::new();
    for (id, name, _) in US {
        graph.push(json!({ "@id": ex(&format!("customer/{id}")), ex("name"): name }));
    }
    for (id, name, _) in EU {
        graph.push(
            json!({ "@id": ex(&format!("customer/{id}")), "@type": ex("D"), ex("name"): name }),
        );
    }
    for (id, name) in current {
        graph.push(
            json!({ "@id": ex(&format!("customer/{id}")), "@type": ex("R"), ex("name"): name }),
        );
    }
    let three = |rows: Vec<Vec<Value>>,
                 name: &'static str,
                 cols: Vec<(&'static str, &'static str)>| { (name, cols, rows) };
    let source = Source {
        alias: "required-classes".to_string(),
        namespace: "sets",
        mapping: format!(
            "{PREFIXES}{}{}{}",
            map("Plain", "sets.customers_us", None),
            map("Denied", "sets.customers_eu", Some("D")),
            map("Required", "sets.customers_current", Some("R"))
        ),
        graph,
        tables: vec![
            three(
                US.iter()
                    .map(|(i, n, c)| vec![json!(i), json!(n), json!(c)])
                    .collect(),
                "sets.customers_us",
                vec![("id", "bigint"), ("name", "varchar"), ("city", "varchar")],
            ),
            three(
                EU.iter()
                    .map(|(i, n, c)| vec![json!(i), json!(n), json!(c)])
                    .collect(),
                "sets.customers_eu",
                vec![("id", "bigint"), ("name", "varchar"), ("city", "varchar")],
            ),
            three(
                current
                    .iter()
                    .map(|(i, n)| vec![json!(i), json!(n)])
                    .collect(),
                "sets.customers_current",
                vec![("customer_id", "bigint"), ("name", "varchar")],
            ),
        ],
    };
    let lanes = register(&fluree, &source).await;
    let mut required = policy("ex:r", true, on_class(&ex("R")));
    required["https://ns.flur.ee/db#required"] = json!(true);
    let policies = [policy("ex:d", false, on_class(&ex("D"))), required];
    let native = format!("{}-native:main", source.alias);
    let mut wrong = Vec::new();
    for jsonld in [false, true] {
        let oracle = run(&fluree, &native, &names(), &policies, true, jsonld).await;
        assert!(
            !oracle.iter().any(|r| r.contains("customer/7")),
            "native hides customer 7: {oracle:?}"
        );
        for lane in &lanes {
            for fast in [true, false] {
                set_fast_paths_disabled(!fast);
                let got = run(&fluree, lane, &names(), &policies, true, jsonld).await;
                set_fast_paths_disabled(false);
                if !got.iter().all(|r| oracle.contains(r)) || got.is_empty() {
                    wrong.push(format!(
                        "{lane} jsonld={jsonld} fast={fast}: {got:?} not within native {oracle:?}"
                    ));
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}
