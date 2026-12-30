//! The SQL pushdown lane: one statement per GRAPH block over a SQL source.
//!
//! Every admitted shape is pinned three ways against a fake endpoint that
//! executes the statement it receives: the exact SQL (the statement a SQL
//! expert would write for the mapping), the rows, and the routing stamp
//! (`MustFire` for admitted shapes, `MustNotFire` for declined ones). Every
//! shape then runs again with fast paths disabled and must return the same
//! rows — the per-scan lane is the oracle.

#![cfg(all(feature = "sql", feature = "native"))]

#[path = "support/fake_sql.rs"]
mod fake_sql;
#[path = "support/span_capture.rs"]
mod span_capture;

use fake_sql::{FakeSql, Table};
use fluree_db_api::{set_fast_paths_disabled, Fluree, FlureeBuilder, SqlCreateConfig, SqlDialect};
use serde_json::{json, Value};
use tokio::sync::Mutex;
use wiremock::MockServer;

/// The shop mapping over `shop.customers` / `shop.orders` (the fixture) or,
/// for a live run, unqualified table names.
fn shop_mapping(prefix: &str) -> String {
    SHOP_R2RML.replace("shop.", prefix)
}

const SHOP_R2RML: &str = r#"
    @prefix rr: <http://www.w3.org/ns/r2rml#> .
    @prefix xsd: <http://www.w3.org/2001/XMLSchema#> .
    @prefix ex: <http://example.org/> .

    <http://example.org/mapping#Customer>
        a rr:TriplesMap ;
        rr:logicalTable [ rr:tableName "shop.customers" ] ;
        rr:subjectMap [ rr:template "http://example.org/customer/{id}" ; rr:class ex:Customer ] ;
        rr:predicateObjectMap [ rr:predicate ex:name ; rr:objectMap [ rr:column "name" ] ] ;
        rr:predicateObjectMap [ rr:predicate ex:country ; rr:objectMap [ rr:column "country" ] ] .

    <http://example.org/mapping#Order>
        a rr:TriplesMap ;
        rr:logicalTable [ rr:tableName "shop.orders" ] ;
        rr:subjectMap [ rr:template "http://example.org/order/{id}" ; rr:class ex:Order ] ;
        rr:predicateObjectMap [
            rr:predicate ex:total ;
            rr:objectMap [ rr:column "total" ; rr:datatype xsd:decimal ]
        ] ;
        rr:predicateObjectMap [
            rr:predicate ex:placed ;
            rr:objectMap [ rr:column "placed" ; rr:datatype xsd:date ]
        ] ;
        rr:predicateObjectMap [
            rr:predicate ex:shipped ;
            rr:objectMap [ rr:column "shipped" ; rr:datatype xsd:dateTime ]
        ] ;
        rr:predicateObjectMap [
            rr:predicate ex:updated ;
            rr:objectMap [ rr:column "updated" ; rr:datatype xsd:dateTime ]
        ] ;
        rr:predicateObjectMap [
            rr:predicate ex:discount ;
            rr:objectMap [ rr:column "discount" ; rr:datatype xsd:decimal ]
        ] ;
        rr:predicateObjectMap [
            rr:predicate ex:customer ;
            rr:objectMap [
                rr:parentTriplesMap <http://example.org/mapping#Customer> ;
                rr:joinCondition [ rr:child "customer_id" ; rr:parent "id" ]
            ]
        ] .

    # The legacy shape: the foreign key is text where the parent key is a
    # bigint, so the database cannot compare them and the lane must decline
    # rather than let the renderer refuse after the fallback decision is past.
    <http://example.org/mapping#Note>
        a rr:TriplesMap ;
        rr:logicalTable [ rr:tableName "shop.notes" ] ;
        rr:subjectMap [ rr:template "http://example.org/note/{id}" ] ;
        rr:predicateObjectMap [ rr:predicate ex:body ; rr:objectMap [ rr:column "body" ] ] ;
        rr:predicateObjectMap [
            rr:predicate ex:aboutOrder ;
            rr:objectMap [
                rr:parentTriplesMap <http://example.org/mapping#Order> ;
                rr:joinCondition [ rr:child "order_ref" ; rr:parent "id" ]
            ]
        ] .

    # Two more maps minting order subjects from their own key columns: the
    # shipment key is a bigint like the order's, the memo key is the text
    # `order_ref`, which the database cannot compare with a bigint.
    <http://example.org/mapping#Shipment>
        a rr:TriplesMap ;
        rr:logicalTable [ rr:tableName "shop.shipments" ] ;
        rr:subjectMap [ rr:template "http://example.org/order/{order_no}" ] ;
        rr:predicateObjectMap [ rr:predicate ex:carrier ; rr:objectMap [ rr:column "carrier" ] ] .

    <http://example.org/mapping#OrderMemo>
        a rr:TriplesMap ;
        rr:logicalTable [ rr:tableName "shop.notes" ] ;
        rr:subjectMap [ rr:template "http://example.org/order/{order_ref}" ] ;
        rr:predicateObjectMap [ rr:predicate ex:memo ; rr:objectMap [ rr:column "body" ] ] .

    # A subject under the order prefix with a different skeleton: an
    # `order_ref` of `10/note` would collide with an order, so the lane can
    # neither join nor rule the pair out.
    <http://example.org/mapping#OrderNote>
        a rr:TriplesMap ;
        rr:logicalTable [ rr:tableName "shop.notes" ] ;
        rr:subjectMap [ rr:template "http://example.org/order/{order_ref}/note" ] ;
        rr:predicateObjectMap [ rr:predicate ex:noteBody ; rr:objectMap [ rr:column "body" ] ] .
"#;

/// The customer entity split across three triples maps sharing its subject
/// template: two over `customers` (vertical partitioning by column) and one
/// over `profiles` (by table). `ex:label` is on both `customers` maps.
fn vp_mapping(prefix: &str) -> String {
    VP_R2RML.replace("shop.", prefix)
}

/// Two maps minting `ex:memo` for subjects under the order prefix from one
/// table: `order/{order_ref}` and `order/{order_ref}-note`, whose subjects
/// meet where one key is another's under the suffix, and a pointer whose
/// foreign key targets the first.
fn memo_mapping(prefix: &str) -> String {
    format!(
        r#"
    @prefix rr: <http://www.w3.org/ns/r2rml#> .
    @prefix ex: <http://example.org/> .

    <http://example.org/mapping#Memo>
        a rr:TriplesMap ;
        rr:logicalTable [ rr:tableName "{prefix}memos" ] ;
        rr:subjectMap [ rr:template "http://example.org/order/{{order_ref}}" ] ;
        rr:predicateObjectMap [ rr:predicate ex:memo ; rr:objectMap [ rr:column "body" ] ] .

    <http://example.org/mapping#MemoNote>
        a rr:TriplesMap ;
        rr:logicalTable [ rr:tableName "{prefix}memos" ] ;
        rr:subjectMap [ rr:template "http://example.org/order/{{order_ref}}-note" ] ;
        rr:predicateObjectMap [ rr:predicate ex:memo ; rr:objectMap [ rr:column "body" ] ] .

    <http://example.org/mapping#Pointer>
        a rr:TriplesMap ;
        rr:logicalTable [ rr:tableName "{prefix}pointers" ] ;
        rr:subjectMap [ rr:template "http://example.org/pointer/{{id}}" ] ;
        rr:predicateObjectMap [
            rr:predicate ex:about ;
            rr:objectMap [
                rr:parentTriplesMap <http://example.org/mapping#Memo> ;
                rr:joinCondition [ rr:child "ref" ; rr:parent "order_ref" ]
            ]
        ] .
"#
    )
}

fn typed_mapping(prefix: &str) -> String {
    TYPED_R2RML.replace("shop.", prefix)
}

/// `rdf:type` derived from a column (one class per person), no `rr:class`.
const TYPED_R2RML: &str = r#"
    @prefix rr: <http://www.w3.org/ns/r2rml#> .
    @prefix rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .
    @prefix ex: <http://example.org/> .

    <http://example.org/mapping#Person>
        a rr:TriplesMap ;
        rr:logicalTable [ rr:tableName "shop.people" ] ;
        rr:subjectMap [ rr:template "http://example.org/person/{id}" ] ;
        rr:predicateObjectMap [
            rr:predicate rdf:type ;
            rr:objectMap [ rr:template "http://example.org/kind/{kind}" ; rr:termType rr:IRI ]
        ] ;
        rr:predicateObjectMap [ rr:predicate ex:name ; rr:objectMap [ rr:column "name" ] ] .
"#;

const VP_R2RML: &str = r#"
    @prefix rr: <http://www.w3.org/ns/r2rml#> .
    @prefix xsd: <http://www.w3.org/2001/XMLSchema#> .
    @prefix ex: <http://example.org/> .

    <http://example.org/mapping#Customer>
        a rr:TriplesMap ;
        rr:logicalTable [ rr:tableName "shop.customers" ] ;
        rr:subjectMap [ rr:template "http://example.org/customer/{id}" ; rr:class ex:Customer ] ;
        rr:predicateObjectMap [ rr:predicate ex:name ; rr:objectMap [ rr:column "name" ] ] ;
        rr:predicateObjectMap [ rr:predicate ex:label ; rr:objectMap [ rr:column "name" ] ] ;
        rr:predicateObjectMap [ rr:predicate ex:code ; rr:objectMap [ rr:column "country" ] ] .

    # Another subject minting `ex:label`, and `ex:code` from a column of
    # another type than the customers' one.
    <http://example.org/mapping#Person>
        a rr:TriplesMap ;
        rr:logicalTable [ rr:tableName "shop.people" ] ;
        rr:subjectMap [ rr:template "http://example.org/person/{id}" ; rr:class ex:Person ] ;
        rr:predicateObjectMap [ rr:predicate ex:label ; rr:objectMap [ rr:column "name" ] ] ;
        rr:predicateObjectMap [
            rr:predicate ex:code ;
            rr:objectMap [ rr:column "id" ; rr:datatype xsd:integer ]
        ] .

    <http://example.org/mapping#CustomerCountry>
        a rr:TriplesMap ;
        rr:logicalTable [ rr:tableName "shop.customers" ] ;
        rr:subjectMap [ rr:template "http://example.org/customer/{id}" ] ;
        rr:predicateObjectMap [ rr:predicate ex:country ; rr:objectMap [ rr:column "country" ] ] ;
        rr:predicateObjectMap [ rr:predicate ex:label ; rr:objectMap [ rr:column "name" ] ] .

    <http://example.org/mapping#CustomerProfile>
        a rr:TriplesMap ;
        rr:logicalTable [ rr:tableName "shop.profiles" ] ;
        rr:subjectMap [ rr:template "http://example.org/customer/{id}" ] ;
        rr:predicateObjectMap [ rr:predicate ex:email ; rr:objectMap [ rr:column "email" ] ] .

    # The same subject minting `ex:label` from another table's column: a
    # second provider proper, unlike CustomerCountry's copy of Customer's.
    <http://example.org/mapping#CustomerAlias>
        a rr:TriplesMap ;
        rr:logicalTable [ rr:tableName "shop.profiles" ] ;
        rr:subjectMap [ rr:template "http://example.org/customer/{id}" ] ;
        rr:predicateObjectMap [ rr:predicate ex:label ; rr:objectMap [ rr:column "email" ] ] .

    <http://example.org/mapping#Order>
        a rr:TriplesMap ;
        rr:logicalTable [ rr:tableName "shop.orders" ] ;
        rr:subjectMap [ rr:template "http://example.org/order/{id}" ; rr:class ex:Order ] ;
        rr:predicateObjectMap [
            rr:predicate ex:total ;
            rr:objectMap [ rr:column "total" ; rr:datatype xsd:decimal ]
        ] ;
        rr:predicateObjectMap [
            rr:predicate ex:customer ;
            rr:objectMap [
                rr:parentTriplesMap <http://example.org/mapping#Customer> ;
                rr:joinCondition [ rr:child "customer_id" ; rr:parent "id" ]
            ]
        ] .
"#;

const SITE: &str = "sql_block_pushdown";

/// The global kill switch is process-wide; tests that flip it take this.
static KILL_SWITCH: Mutex<()> = Mutex::const_new(());

async fn shop() -> MockServer {
    FakeSql::new()
        .table(Table::new(
            "shop.customers",
            &[
                ("id", "bigint"),
                ("name", "varchar"),
                ("country", "varchar"),
            ],
            vec![
                vec![json!(1), json!("Ada"), json!("UK")],
                vec![json!(2), json!("Bo"), Value::Null],
                vec![json!(3), json!("Cy"), json!("US")],
            ],
        ))
        .table(Table::new(
            "shop.profiles",
            &[("id", "bigint"), ("email", "varchar")],
            vec![
                vec![json!(1), json!("ada@example.org")],
                vec![json!(3), json!("cy@example.org")],
            ],
        ))
        .table(Table::new(
            "shop.people",
            &[("id", "bigint"), ("kind", "varchar"), ("name", "varchar")],
            vec![
                vec![json!(1), json!("staff"), json!("Ada")],
                vec![json!(2), json!("guest"), json!("Bo")],
                vec![json!(3), json!("staff"), json!("Cy")],
                vec![json!(4), Value::Null, json!("Di")],
            ],
        ))
        .table(Table::new(
            "shop.orders",
            &[
                ("id", "bigint"),
                ("customer_id", "bigint"),
                ("total", "decimal(10,2)"),
                ("placed", "date"),
                // A zoned and a naive timestamp: only the zoned one compares
                // exactly with an xsd:dateTime literal in SQL.
                ("shipped", "timestamp(6) with time zone"),
                ("updated", "timestamp(6)"),
                // Nullable numeric: a group whose rows are all NULL here sums
                // to SPARQL's identity 0, which SQL cannot order as 0.
                ("discount", "decimal(10,2)"),
            ],
            vec![
                vec![
                    json!(10),
                    json!(1),
                    json!("99.50"),
                    json!("2024-01-05"),
                    json!("2024-01-06 09:30:00.000000 UTC"),
                    json!("2024-01-06 09:30:00.000000"),
                    Value::Null,
                ],
                vec![
                    json!(11),
                    json!(1),
                    json!("5.00"),
                    json!("2024-02-01"),
                    json!("2024-02-02 18:00:00.000000 UTC"),
                    json!("2024-02-02 18:00:00.000000"),
                    Value::Null,
                ],
                vec![
                    json!(12),
                    json!(2),
                    json!("42.00"),
                    json!("2024-03-01"),
                    Value::Null,
                    Value::Null,
                    json!("-5.00"),
                ],
                vec![
                    json!(13),
                    Value::Null,
                    json!("7.00"),
                    Value::Null,
                    Value::Null,
                    Value::Null,
                    Value::Null,
                ],
            ],
        ))
        .table(Table::new(
            "shop.notes",
            &[
                ("id", "bigint"),
                ("order_ref", "varchar"),
                ("body", "varchar"),
            ],
            vec![
                vec![json!(1), json!("10"), json!("gift wrap")],
                vec![json!(2), json!("12"), json!("call first")],
            ],
        ))
        .table(Table::new(
            "shop.shipments",
            &[("order_no", "bigint"), ("carrier", "varchar")],
            vec![vec![json!(10), json!("UPS")], vec![json!(12), json!("DHL")]],
        ))
        // Memos keyed by text under the order prefix, where one key is
        // another's under a `-note` suffix; pointers into them.
        .table(Table::new(
            "shop.memos",
            &[
                ("id", "bigint"),
                ("order_ref", "varchar"),
                ("body", "varchar"),
            ],
            vec![
                vec![json!(1), json!("10"), json!("gift wrap")],
                vec![json!(2), json!("10-note"), json!("wrapped")],
                vec![json!(3), json!("12"), json!("call first")],
            ],
        ))
        .table(Table::new(
            "shop.pointers",
            &[("id", "bigint"), ("ref", "varchar")],
            vec![
                vec![json!(1), json!("10")],
                vec![json!(2), json!("10-note")],
            ],
        ))
        .mount()
        .await
}

async fn setup() -> (MockServer, Fluree) {
    let server = shop().await;
    let fluree = FlureeBuilder::memory().build_memory();
    fluree
        .create_sql_graph_source(SqlCreateConfig::new(
            "shop-sql",
            server.uri(),
            shop_mapping("shop."),
        ))
        .await
        .expect("create sql source");
    fluree
        .create_sql_graph_source(SqlCreateConfig::new(
            "shop-vp",
            server.uri(),
            vp_mapping("shop."),
        ))
        .await
        .expect("create partitioned sql source");
    fluree
        .create_sql_graph_source(SqlCreateConfig::new(
            "shop-typed",
            server.uri(),
            typed_mapping("shop."),
        ))
        .await
        .expect("create typed sql source");
    fluree
        .create_sql_graph_source(SqlCreateConfig::new(
            "shop-memo",
            server.uri(),
            memo_mapping("shop."),
        ))
        .await
        .expect("create memo sql source");
    seed_native_twin(&fluree).await;
    (server, fluree)
}

/// Sub-select cases, checked against the native twin of the shop fixture as
/// well as against the per-scan lane: both lanes evaluate a sub-select by
/// lowering its body through the R2RML rewrite, so a defect in that shared
/// plan would be invisible to the lane comparison alone.
const SUB_SELECT_CASES: &[&str] = &[
    "a sub-select projects an OPTIONAL variable as nullable",
    "a grouped sub-select joins its counts to the outer rows",
    "a grouped sub-select sums in the database and finalizes in the engine",
    "a DISTINCT sub-select pushes as a distinct derived table",
    "a top-k sub-select orders and limits inside the derived table",
    "a sub-select's HAVING pushes inside its derived table",
];

/// The shop fixture as a native ledger (`shop-native:main`): the oracle for
/// the sub-select shapes, whose plan the two graph-source lanes share.
async fn seed_native_twin(fluree: &Fluree) {
    let ledger = fluree
        .create_ledger("shop-native:main")
        .await
        .expect("native twin ledger");
    let ex = "http://example.org/";
    let customer = |id: u32, name: &str, country: Option<&str>| {
        let mut c = json!({
            "@id": format!("{ex}customer/{id}"),
            "@type": format!("{ex}Customer"),
            format!("{ex}name"): name,
        });
        if let Some(k) = country {
            c[format!("{ex}country")] = json!(k);
        }
        c
    };
    let order = |id: u32,
                 customer: Option<u32>,
                 total: &str,
                 placed: Option<&str>,
                 at: Option<&str>| {
        let mut o = json!({
            "@id": format!("{ex}order/{id}"),
            "@type": format!("{ex}Order"),
            format!("{ex}total"): {"@value": total, "@type": "http://www.w3.org/2001/XMLSchema#decimal"},
        });
        if let Some(c) = customer {
            o[format!("{ex}customer")] = json!({"@id": format!("{ex}customer/{c}")});
        }
        if let Some(p) = placed {
            o[format!("{ex}placed")] =
                json!({"@value": p, "@type": "http://www.w3.org/2001/XMLSchema#date"});
        }
        if let Some(t) = at {
            for pred in ["shipped", "updated"] {
                o[format!("{ex}{pred}")] =
                    json!({"@value": t, "@type": "http://www.w3.org/2001/XMLSchema#dateTime"});
            }
        }
        o
    };
    let graph = json!({"@graph": [
        customer(1, "Ada", Some("UK")),
        customer(2, "Bo", None),
        customer(3, "Cy", Some("US")),
        order(10, Some(1), "99.50", Some("2024-01-05"), Some("2024-01-06T09:30:00Z")),
        order(11, Some(1), "5.00", Some("2024-02-01"), Some("2024-02-02T18:00:00Z")),
        order(12, Some(2), "42.00", Some("2024-03-01"), None),
        order(13, None, "7.00", None, None),
    ]});
    fluree
        .insert(ledger, &graph)
        .await
        .expect("seed native twin");
}

/// A case's rows from the native twin, comparable by value with the lane's.
async fn native_rows(fluree: &Fluree, sparql: &str) -> Vec<String> {
    let sparql = sparql
        .replace("shop-sql:main", "shop-native:main")
        .replace("shop-live:main", "shop-native:main");
    by_value(&rows_of(&query(fluree, &sparql).await))
}

/// SPARQL JSON results as sorted rows of `var=value` pairs (variables in
/// alphabetical order, which is also the order SPARQL JSON reports them).
fn rows_of(v: &Value) -> Vec<String> {
    let mut out = ordered_rows_of(v);
    out.sort();
    out
}

/// [`rows_of`] in the order the query returned them.
fn ordered_rows_of(v: &Value) -> Vec<String> {
    let mut vars: Vec<String> = v["head"]["vars"]
        .as_array()
        .map(|a| {
            a.iter()
                .filter_map(|x| x.as_str().map(String::from))
                .collect()
        })
        .unwrap_or_default();
    vars.sort();
    v["results"]["bindings"]
        .as_array()
        .unwrap_or_else(|| panic!("not SPARQL JSON: {v}"))
        .iter()
        .map(|b| {
            vars.iter()
                .map(|var| {
                    let val = b[var]["value"].as_str().unwrap_or("").to_string();
                    format!("{var}={val}")
                })
                .collect::<Vec<_>>()
                .join(" ")
        })
        .collect()
}

async fn query(fluree: &Fluree, sparql: &str) -> Value {
    fluree
        .query_from()
        .sparql(sparql)
        .execute_formatted()
        .await
        .unwrap_or_else(|e| panic!("query failed: {e}\n{sparql}"))
}

async fn block_statements(server: &MockServer) -> Vec<String> {
    server
        .received_requests()
        .await
        .unwrap_or_default()
        .iter()
        .filter(|r| r.method == "POST")
        .map(|r| String::from_utf8_lossy(&r.body).to_string())
        // Only the lane aliases its accesses; per-scan statements and the
        // probes never carry `AS "t0"`.
        .filter(|s| s.contains(r#" AS "t0""#))
        .collect()
}

fn proceeded_sites(store: &span_capture::SpanStore, from: usize) -> Vec<String> {
    store.find_events("fast-path outcome")[from..]
        .iter()
        .filter(|e| e.fields.get("outcome").map(String::as_str) == Some("proceed"))
        .filter_map(|e| e.fields.get("site").cloned())
        .collect()
}

enum Routing {
    MustFire,
    MustNotFire,
}

struct Case {
    name: &'static str,
    sparql: &'static str,
    /// The exact statements, in order, when the lane fires.
    sql: &'static [&'static str],
    rows: &'static [&'static str],
    routing: Routing,
    /// The decline reason the lowering must report, for `MustNotFire` shapes.
    declined: Option<&'static str>,
}

const PREFIX: &str =
    "PREFIX ex: <http://example.org/>\nPREFIX xsd: <http://www.w3.org/2001/XMLSchema#>\n";

fn cases() -> Vec<Case> {
    vec![
        Case {
            name: "star with an exact numeric filter",
            sparql: "SELECT ?o ?t FROM <shop-sql:main> WHERE { ?o ex:total ?t FILTER(?t > 40) }",
            sql: &[r#"SELECT "t0"."id" AS "c0", "t0"."total" AS "c1" FROM "shop"."orders" AS "t0" WHERE "t0"."id" IS NOT NULL AND "t0"."total" IS NOT NULL AND "t0"."total" > 40"#],
            rows: &[
                "o=http://example.org/order/10 t=99.50",
                "o=http://example.org/order/12 t=42.00",
            ],
            routing: Routing::MustFire,
            declined: None,
        },
        Case {
            name: "foreign-key join between two entities",
            sparql: "SELECT ?o ?n FROM <shop-sql:main> WHERE { ?o ex:customer ?c . ?c ex:name ?n }",
            sql: &[r#"SELECT "t0"."id" AS "c0", "t1"."id" AS "c1", "t1"."name" AS "c2" FROM "shop"."orders" AS "t0" JOIN "shop"."customers" AS "t1" ON "t0"."customer_id" = "t1"."id" WHERE "t0"."id" IS NOT NULL AND "t0"."customer_id" IS NOT NULL AND "t1"."id" IS NOT NULL AND "t1"."name" IS NOT NULL"#],
            rows: &[
                "n=Ada o=http://example.org/order/10",
                "n=Ada o=http://example.org/order/11",
                "n=Bo o=http://example.org/order/12",
            ],
            routing: Routing::MustFire,
            declined: None,
        },
        Case {
            name: "foreign-key object alone joins the parent for its IRI",
            sparql: "SELECT ?o ?c FROM <shop-sql:main> WHERE { ?o ex:customer ?c }",
            sql: &[r#"SELECT "t0"."id" AS "c0", "t1"."id" AS "c1" FROM "shop"."orders" AS "t0" JOIN "shop"."customers" AS "t1" ON "t0"."customer_id" = "t1"."id" WHERE "t0"."id" IS NOT NULL AND "t0"."customer_id" IS NOT NULL AND "t1"."id" IS NOT NULL"#],
            rows: &[
                "c=http://example.org/customer/1 o=http://example.org/order/10",
                "c=http://example.org/customer/1 o=http://example.org/order/11",
                "c=http://example.org/customer/2 o=http://example.org/order/12",
            ],
            routing: Routing::MustFire,
            declined: None,
        },
        Case {
            name: "constant subject reverses through the template",
            sparql: "SELECT ?t FROM <shop-sql:main> WHERE { <http://example.org/order/10> ex:total ?t }",
            sql: &[r#"SELECT "t0"."total" AS "c0" FROM "shop"."orders" AS "t0" WHERE "t0"."id" IS NOT NULL AND "t0"."id" = 10 AND "t0"."total" IS NOT NULL"#],
            rows: &["t=99.50"],
            routing: Routing::MustFire,
            declined: None,
        },
        Case {
            name: "optional member of the same entity is a nullable column",
            sparql: "SELECT ?n ?k FROM <shop-sql:main> WHERE { ?c ex:name ?n OPTIONAL { ?c ex:country ?k } }",
            sql: &[r#"SELECT "t0"."id" AS "c0", "t0"."name" AS "c1", "t0"."country" AS "c2" FROM "shop"."customers" AS "t0" WHERE "t0"."id" IS NOT NULL AND "t0"."name" IS NOT NULL"#],
            rows: &["k= n=Bo", "k=UK n=Ada", "k=US n=Cy"],
            routing: Routing::MustFire,
            declined: None,
        },
        Case {
            name: "optional entity hanging off a foreign key is a left join",
            sparql: "SELECT ?n ?o FROM <shop-sql:main> WHERE { ?c ex:name ?n OPTIONAL { ?o ex:customer ?c } }",
            sql: &[r#"SELECT "t0"."id" AS "c0", "t0"."name" AS "c1", "t1"."id" AS "c2" FROM "shop"."customers" AS "t0" LEFT JOIN "shop"."orders" AS "t1" ON "t1"."id" IS NOT NULL AND "t1"."customer_id" IS NOT NULL AND "t1"."customer_id" = "t0"."id" WHERE "t0"."id" IS NOT NULL AND "t0"."name" IS NOT NULL"#],
            rows: &[
                "n=Ada o=http://example.org/order/10",
                "n=Ada o=http://example.org/order/11",
                "n=Bo o=http://example.org/order/12",
                "n=Cy o=",
            ],
            routing: Routing::MustFire,
            declined: None,
        },
        Case {
            name: "unpushable filter stays in the engine as a residual",
            sparql: "SELECT ?n FROM <shop-sql:main> WHERE { ?c ex:name ?n FILTER(REGEX(?n, \"a$\")) }",
            sql: &[r#"SELECT "t0"."id" AS "c0", "t0"."name" AS "c1" FROM "shop"."customers" AS "t0" WHERE "t0"."id" IS NOT NULL AND "t0"."name" IS NOT NULL"#],
            rows: &["n=Ada"],
            routing: Routing::MustFire,
            declined: None,
        },
        Case {
            name: "typed date filter pushes as a DATE literal",
            sparql: "SELECT ?o FROM <shop-sql:main> WHERE { ?o ex:placed ?p FILTER(?p >= \"2024-02-01\"^^xsd:date) }",
            sql: &[r#"SELECT "t0"."id" AS "c0", "t0"."placed" AS "c1" FROM "shop"."orders" AS "t0" WHERE "t0"."id" IS NOT NULL AND "t0"."placed" IS NOT NULL AND "t0"."placed" >= DATE '2024-02-01'"#],
            rows: &["o=http://example.org/order/11", "o=http://example.org/order/12"],
            routing: Routing::MustFire,
            declined: None,
        },
        Case {
            name: "IN list pushes as a set",
            sparql: "SELECT ?n FROM <shop-sql:main> WHERE { ?c ex:name ?n FILTER(?n IN (\"Ada\", \"Cy\")) }",
            sql: &[r#"SELECT "t0"."id" AS "c0", "t0"."name" AS "c1" FROM "shop"."customers" AS "t0" WHERE "t0"."id" IS NOT NULL AND "t0"."name" IS NOT NULL AND "t0"."name" IN ('Ada', 'Cy')"#],
            rows: &["n=Ada", "n=Cy"],
            routing: Routing::MustFire,
            declined: None,
        },
        Case {
            name: "VALUES in the block is a static key set",
            sparql: "SELECT ?n FROM <shop-sql:main> WHERE { VALUES ?c { <http://example.org/customer/2> } ?c ex:name ?n }",
            sql: &[r#"SELECT "t0"."id" AS "c0", "t0"."name" AS "c1" FROM "shop"."customers" AS "t0" JOIN (VALUES (2)) AS "v0" ("k0") ON "v0"."k0" = "t0"."id" WHERE "t0"."id" IS NOT NULL AND "t0"."name" IS NOT NULL"#],
            rows: &["n=Bo"],
            routing: Routing::MustFire,
            declined: None,
        },
        Case {
            name: "LIMIT without ORDER BY pushes a LIMIT",
            sparql: "SELECT ?o FROM <shop-sql:main> WHERE { ?o ex:total ?t } LIMIT 2",
            sql: &[r#"SELECT "t0"."id" AS "c0", "t0"."total" AS "c1" FROM "shop"."orders" AS "t0" WHERE "t0"."id" IS NOT NULL AND "t0"."total" IS NOT NULL LIMIT 2"#],
            rows: &["o=http://example.org/order/10", "o=http://example.org/order/11"],
            routing: Routing::MustFire,
            declined: None,
        },
        Case {
            name: "dateTime filter pushes as a zoned TIMESTAMP against a zoned column",
            sparql: "SELECT ?o FROM <shop-sql:main> WHERE { ?o ex:shipped ?s FILTER(?s > \"2024-01-10T00:00:00Z\"^^xsd:dateTime) }",
            sql: &[r#"SELECT "t0"."id" AS "c0", "t0"."shipped" AT TIME ZONE 'UTC' AS "c1" FROM "shop"."orders" AS "t0" WHERE "t0"."id" IS NOT NULL AND "t0"."shipped" IS NOT NULL AND "t0"."shipped" > TIMESTAMP '2024-01-10 00:00:00.000000 UTC'"#],
            rows: &["o=http://example.org/order/11"],
            routing: Routing::MustFire,
            declined: None,
        },
        // A zoneless column is read as UTC when its term is built, so a
        // comparison against it is exact rendered as a naive TIMESTAMP.
        Case {
            name: "dateTime filter on a naive timestamp column pushes exactly, rendered naive",
            sparql: "SELECT ?o FROM <shop-sql:main> WHERE { ?o ex:updated ?u FILTER(?u > \"2024-01-10T00:00:00Z\"^^xsd:dateTime) }",
            sql: &[r#"SELECT "t0"."id" AS "c0", "t0"."updated" AS "c1" FROM "shop"."orders" AS "t0" WHERE "t0"."id" IS NOT NULL AND "t0"."updated" IS NOT NULL AND "t0"."updated" > TIMESTAMP '2024-01-10 00:00:00.000000'"#],
            rows: &["o=http://example.org/order/11"],
            routing: Routing::MustFire,
            declined: None,
        },
        Case {
            name: "dateTime equality on a naive timestamp column pushes exactly",
            sparql: "SELECT ?o FROM <shop-sql:main> WHERE { ?o ex:updated ?u FILTER(?u = \"2024-02-02T18:00:00Z\"^^xsd:dateTime) }",
            sql: &[r#"SELECT "t0"."id" AS "c0", "t0"."updated" AS "c1" FROM "shop"."orders" AS "t0" WHERE "t0"."id" IS NOT NULL AND "t0"."updated" IS NOT NULL AND "t0"."updated" = TIMESTAMP '2024-02-02 18:00:00.000000'"#],
            rows: &["o=http://example.org/order/11"],
            routing: Routing::MustFire,
            declined: None,
        },
        Case {
            name: "dateTime upper bound on a naive timestamp column pushes the LIMIT",
            sparql: "SELECT ?o FROM <shop-sql:main> WHERE { ?o ex:updated ?u FILTER(\"2024-01-10T00:00:00Z\"^^xsd:dateTime > ?u) } LIMIT 1",
            sql: &[r#"SELECT "t0"."id" AS "c0", "t0"."updated" AS "c1" FROM "shop"."orders" AS "t0" WHERE "t0"."id" IS NOT NULL AND "t0"."updated" IS NOT NULL AND "t0"."updated" < TIMESTAMP '2024-01-10 00:00:00.000000' LIMIT 1"#],
            rows: &["o=http://example.org/order/10"],
            routing: Routing::MustFire,
            declined: None,
        },
        Case {
            name: "dateTime inequality on a naive timestamp column pushes exactly",
            sparql: "SELECT ?o FROM <shop-sql:main> WHERE { ?o ex:updated ?u FILTER(?u != \"2024-01-10T00:00:00Z\"^^xsd:dateTime) }",
            sql: &[r#"SELECT "t0"."id" AS "c0", "t0"."updated" AS "c1" FROM "shop"."orders" AS "t0" WHERE "t0"."id" IS NOT NULL AND "t0"."updated" IS NOT NULL AND "t0"."updated" <> TIMESTAMP '2024-01-10 00:00:00.000000'"#],
            rows: &["o=http://example.org/order/10", "o=http://example.org/order/11"],
            routing: Routing::MustFire,
            declined: None,
        },
        Case {
            name: "ORDER BY DESC LIMIT pushes a top-k",
            sparql: "SELECT ?o ?t FROM <shop-sql:main> WHERE { ?o ex:total ?t } ORDER BY DESC(?t) LIMIT 2",
            sql: &[r#"SELECT "t0"."id" AS "c0", "t0"."total" AS "c1" FROM "shop"."orders" AS "t0" WHERE "t0"."id" IS NOT NULL AND "t0"."total" IS NOT NULL ORDER BY "t0"."total" DESC LIMIT 2"#],
            rows: &[
                "o=http://example.org/order/10 t=99.50",
                "o=http://example.org/order/12 t=42.00",
            ],
            routing: Routing::MustFire,
            declined: None,
        },
        Case {
            name: "OFFSET widens the pushed top-k",
            sparql: "SELECT ?o ?t FROM <shop-sql:main> WHERE { ?o ex:total ?t } ORDER BY DESC(?t) OFFSET 1 LIMIT 1",
            sql: &[r#"SELECT "t0"."id" AS "c0", "t0"."total" AS "c1" FROM "shop"."orders" AS "t0" WHERE "t0"."id" IS NOT NULL AND "t0"."total" IS NOT NULL ORDER BY "t0"."total" DESC LIMIT 2"#],
            rows: &["o=http://example.org/order/12 t=42.00"],
            routing: Routing::MustFire,
            declined: None,
        },
        Case {
            name: "a compound ORDER BY on required columns pushes a multi-key top-k",
            sparql: "SELECT ?o ?p ?t FROM <shop-sql:main> WHERE { ?o ex:total ?t ; ex:placed ?p } ORDER BY DESC(?p) ?t LIMIT 2",
            sql: &[r#"SELECT "t0"."id" AS "c0", "t0"."total" AS "c1", "t0"."placed" AS "c2" FROM "shop"."orders" AS "t0" WHERE "t0"."id" IS NOT NULL AND "t0"."total" IS NOT NULL AND "t0"."placed" IS NOT NULL ORDER BY "t0"."placed" DESC, "t0"."total" ASC LIMIT 2"#],
            rows: &[
                "o=http://example.org/order/11 p=2024-02-01 t=5.00",
                "o=http://example.org/order/12 p=2024-03-01 t=42.00",
            ],
            routing: Routing::MustFire,
            declined: None,
        },
        Case {
            name: "a secondary ORDER BY key on the subject keeps LIMIT in the engine",
            sparql: "SELECT ?o ?t FROM <shop-sql:main> WHERE { ?o ex:total ?t } ORDER BY DESC(?t) ?o LIMIT 2",
            sql: &[r#"SELECT "t0"."id" AS "c0", "t0"."total" AS "c1" FROM "shop"."orders" AS "t0" WHERE "t0"."id" IS NOT NULL AND "t0"."total" IS NOT NULL"#],
            rows: &[
                "o=http://example.org/order/10 t=99.50",
                "o=http://example.org/order/12 t=42.00",
            ],
            routing: Routing::MustFire,
            declined: None,
        },
        Case {
            // Ada has two orders: a LIMIT pushed with only the primary key
            // would let the database pick either of them.
            name: "a secondary ORDER BY key the statement cannot order on keeps LIMIT in the engine",
            sparql: "SELECT ?o ?n FROM <shop-sql:main> WHERE { ?o ex:customer ?c . ?c ex:name ?n } ORDER BY ?n DESC(?o) LIMIT 1",
            sql: &[r#"SELECT "t0"."id" AS "c0", "t1"."id" AS "c1", "t1"."name" AS "c2" FROM "shop"."orders" AS "t0" JOIN "shop"."customers" AS "t1" ON "t0"."customer_id" = "t1"."id" WHERE "t0"."id" IS NOT NULL AND "t0"."customer_id" IS NOT NULL AND "t1"."id" IS NOT NULL AND "t1"."name" IS NOT NULL"#],
            rows: &["n=Ada o=http://example.org/order/11"],
            routing: Routing::MustFire,
            declined: None,
        },
        Case {
            name: "a residual filter keeps LIMIT in the engine",
            sparql: "SELECT ?n FROM <shop-sql:main> WHERE { ?c ex:name ?n FILTER(REGEX(?n, \"[a-z]$\")) } LIMIT 1",
            sql: &[r#"SELECT "t0"."id" AS "c0", "t0"."name" AS "c1" FROM "shop"."customers" AS "t0" WHERE "t0"."id" IS NOT NULL AND "t0"."name" IS NOT NULL"#],
            rows: &["n=Ada"],
            routing: Routing::MustFire,
            declined: None,
        },
        Case {
            name: "constant subject whose key cannot be the column's type is empty without a round trip",
            sparql: "SELECT ?t FROM <shop-sql:main> WHERE { <http://example.org/order/abc> ex:total ?t }",
            sql: &[],
            rows: &[],
            routing: Routing::MustFire,
            declined: None,
        },
        Case {
            name: "predicates of two triples maps on one subject are empty without a round trip",
            sparql: "SELECT ?n ?t FROM <shop-sql:main> WHERE { ?x ex:name ?n . ?x ex:total ?t }",
            sql: &[],
            rows: &[],
            routing: Routing::MustFire,
            declined: None,
        },
        Case {
            name: "a BIND over block columns is computed in the engine",
            sparql: "SELECT ?o ?d FROM <shop-sql:main> WHERE { ?o ex:total ?t BIND(?t * 2 AS ?d) }",
            sql: &[r#"SELECT "t0"."id" AS "c0", "t0"."total" AS "c1" FROM "shop"."orders" AS "t0" WHERE "t0"."id" IS NOT NULL AND "t0"."total" IS NOT NULL"#],
            rows: &[
                "d=10.00 o=http://example.org/order/11",
                "d=14.00 o=http://example.org/order/13",
                "d=199.00 o=http://example.org/order/10",
                "d=84.00 o=http://example.org/order/12",
            ],
            routing: Routing::MustFire,
            declined: None,
        },
        // A numeric BIND of `+`, `-`, `*` over native numeric columns is an
        // expression the statement can compute: a filter over it pushes
        // exactly, a top-k orders by it, and the engine still builds the
        // bound value itself. Division stays in the engine (SPARQL divides
        // integers into a decimal, SQL into an integer).
        Case {
            name: "a filter over a numeric BIND pushes the expression",
            sparql: "SELECT ?o FROM <shop-sql:main> WHERE { ?o ex:total ?t BIND(?t * 2 AS ?d) FILTER(?d > 50) }",
            sql: &[r#"SELECT "t0"."id" AS "c0", "t0"."total" AS "c1" FROM "shop"."orders" AS "t0" WHERE "t0"."id" IS NOT NULL AND "t0"."total" IS NOT NULL AND ("t0"."total" * 2) > 50"#],
            rows: &["o=http://example.org/order/10", "o=http://example.org/order/12"],
            routing: Routing::MustFire,
            declined: None,
        },
        Case {
            // A decimal constant is typed per dialect (SQLite would compute
            // 99.50 * 0.1 in floating point and miss 9.95), so the
            // expression stays a residual in the engine.
            name: "an expression over a decimal constant stays in the engine",
            sparql: "SELECT ?o FROM <shop-sql:main> WHERE { ?o ex:total ?t FILTER(?t * 0.1 = 9.95) }",
            sql: &[r#"SELECT "t0"."id" AS "c0", "t0"."total" AS "c1" FROM "shop"."orders" AS "t0" WHERE "t0"."id" IS NOT NULL AND "t0"."total" IS NOT NULL"#],
            rows: &["o=http://example.org/order/10"],
            routing: Routing::MustFire,
            declined: None,
        },
        Case {
            name: "a nested BIND expression pushes with the plan's precedence",
            sparql: "SELECT ?o FROM <shop-sql:main> WHERE { ?o ex:total ?t BIND(?t * 2 + 1 AS ?d) FILTER(100 < ?d) }",
            sql: &[r#"SELECT "t0"."id" AS "c0", "t0"."total" AS "c1" FROM "shop"."orders" AS "t0" WHERE "t0"."id" IS NOT NULL AND "t0"."total" IS NOT NULL AND (("t0"."total" * 2) + 1) > 100"#],
            rows: &["o=http://example.org/order/10"],
            routing: Routing::MustFire,
            declined: None,
        },
        Case {
            name: "a top-k over a numeric BIND orders by the expression",
            sparql: "SELECT ?o ?d FROM <shop-sql:main> WHERE { ?o ex:total ?t BIND(?t * 2 AS ?d) } ORDER BY DESC(?d) LIMIT 2",
            sql: &[r#"SELECT "t0"."id" AS "c0", "t0"."total" AS "c1" FROM "shop"."orders" AS "t0" WHERE "t0"."id" IS NOT NULL AND "t0"."total" IS NOT NULL ORDER BY ("t0"."total" * 2) DESC LIMIT 2"#],
            rows: &["d=199.00 o=http://example.org/order/10", "d=84.00 o=http://example.org/order/12"],
            routing: Routing::MustFire,
            declined: None,
        },
        Case {
            name: "a filter over a BIND that divides stays in the engine",
            sparql: "SELECT ?o FROM <shop-sql:main> WHERE { ?o ex:total ?t BIND(?t / 2 AS ?h) FILTER(?h > 40) }",
            sql: &[r#"SELECT "t0"."id" AS "c0", "t0"."total" AS "c1" FROM "shop"."orders" AS "t0" WHERE "t0"."id" IS NOT NULL AND "t0"."total" IS NOT NULL"#],
            rows: &["o=http://example.org/order/10"],
            routing: Routing::MustFire,
            declined: None,
        },
        Case {
            name: "DISTINCT over a BIND keeps the columns the BIND reads",
            sparql: "SELECT DISTINCT ?d FROM <shop-sql:main> WHERE { ?o ex:total ?t BIND(?t * 2 AS ?d) }",
            sql: &[r#"SELECT DISTINCT "t0"."total" AS "c0" FROM "shop"."orders" AS "t0" WHERE "t0"."id" IS NOT NULL AND "t0"."total" IS NOT NULL"#],
            rows: &["d=10.00", "d=14.00", "d=199.00", "d=84.00"],
            routing: Routing::MustFire,
            declined: None,
        },
        Case {
            name: "a BIND after a UNION reads the union's variable",
            sparql: "SELECT ?o ?s FROM <shop-sql:main> WHERE { { ?o ex:total ?v } UNION { ?o ex:placed ?v } BIND(STR(?v) AS ?s) }",
            sql: &[r#"SELECT "u"."c0" AS "c0", "u"."c1" AS "c1", "u"."c2" AS "c2", "u"."c3" AS "c3" FROM (SELECT "t0"."id" AS "c0", "t0"."total" AS "c1", NULL AS "c2", 0 AS "c3" FROM "shop"."orders" AS "t0" WHERE "t0"."id" IS NOT NULL AND "t0"."total" IS NOT NULL UNION ALL SELECT "t0"."id" AS "c0", NULL AS "c1", "t0"."placed" AS "c2", 1 AS "c3" FROM "shop"."orders" AS "t0" WHERE "t0"."id" IS NOT NULL AND "t0"."placed" IS NOT NULL) AS "u""#],
            rows: &[
                "o=http://example.org/order/10 s=2024-01-05",
                "o=http://example.org/order/10 s=99.50",
                "o=http://example.org/order/11 s=2024-02-01",
                "o=http://example.org/order/11 s=5.00",
                "o=http://example.org/order/12 s=2024-03-01",
                "o=http://example.org/order/12 s=42.00",
                "o=http://example.org/order/13 s=7.00",
            ],
            routing: Routing::MustFire,
            declined: None,
        },
        Case {
            name: "a BIND reading a variable bound after it is not admitted",
            sparql: "SELECT ?o ?d FROM <shop-sql:main> WHERE { BIND(?t * 2 AS ?d) ?o ex:total ?t }",
            sql: &[],
            // The engine binds ?t before the BIND runs; the lane leaves the
            // shape to it rather than assume that order.
            rows: &[
                "d=10.00 o=http://example.org/order/11",
                "d=14.00 o=http://example.org/order/13",
                "d=199.00 o=http://example.org/order/10",
                "d=84.00 o=http://example.org/order/12",
            ],
            routing: Routing::MustNotFire,
            declined: None,
        },
        Case {
            name: "a BIND variable joined by a triple is not admitted",
            sparql: "SELECT ?o ?d FROM <shop-sql:main> WHERE { ?o ex:total ?t BIND(?t AS ?d) ?x ex:total ?d }",
            sql: &[],
            rows: &[
                "d=42.00 o=http://example.org/order/12",
                "d=5.00 o=http://example.org/order/11",
                "d=7.00 o=http://example.org/order/13",
                "d=99.50 o=http://example.org/order/10",
            ],
            routing: Routing::MustNotFire,
            declined: None,
        },
        Case {
            name: "a BIND inside a UNION branch is not admitted",
            sparql: "SELECT ?o ?s FROM <shop-sql:main> WHERE { ?o ex:total ?v { BIND(STR(?v) AS ?s) } UNION { ?o ex:placed ?p } }",
            sql: &[],
            rows: &[
                "o=http://example.org/order/10 s=",
                "o=http://example.org/order/10 s=99.50",
                "o=http://example.org/order/11 s=",
                "o=http://example.org/order/11 s=5.00",
                "o=http://example.org/order/12 s=",
                "o=http://example.org/order/12 s=42.00",
                "o=http://example.org/order/13 s=7.00",
            ],
            routing: Routing::MustNotFire,
            declined: None,
        },
        Case {
            name: "STRSTARTS pushes a LIKE prefix and keeps the exact filter in the engine",
            sparql: "SELECT ?n FROM <shop-sql:main> WHERE { ?c ex:name ?n FILTER(STRSTARTS(?n, \"A\")) }",
            sql: &[r#"SELECT "t0"."id" AS "c0", "t0"."name" AS "c1" FROM "shop"."customers" AS "t0" WHERE "t0"."id" IS NOT NULL AND "t0"."name" IS NOT NULL AND "t0"."name" LIKE 'A%' ESCAPE '!'"#],
            rows: &["n=Ada"],
            routing: Routing::MustFire,
            declined: None,
        },
        Case {
            name: "CONTAINS and STRENDS push LIKE patterns",
            sparql: "SELECT ?n FROM <shop-sql:main> WHERE { ?c ex:name ?n FILTER(CONTAINS(?n, \"d\") || STRENDS(?n, \"o\")) }",
            sql: &[r#"SELECT "t0"."id" AS "c0", "t0"."name" AS "c1" FROM "shop"."customers" AS "t0" WHERE "t0"."id" IS NOT NULL AND "t0"."name" IS NOT NULL AND (("t0"."name" LIKE '%d%' ESCAPE '!') OR ("t0"."name" LIKE '%o' ESCAPE '!'))"#],
            rows: &["n=Ada", "n=Bo"],
            routing: Routing::MustFire,
            declined: None,
        },
        Case {
            name: "LIKE wildcards in the needle are escaped",
            sparql: "SELECT ?n FROM <shop-sql:main> WHERE { ?c ex:name ?n FILTER(CONTAINS(?n, \"%\") || CONTAINS(?n, \"_\") || CONTAINS(?n, \"!\")) }",
            sql: &[r#"SELECT "t0"."id" AS "c0", "t0"."name" AS "c1" FROM "shop"."customers" AS "t0" WHERE "t0"."id" IS NOT NULL AND "t0"."name" IS NOT NULL AND ((("t0"."name" LIKE '%!%%' ESCAPE '!') OR ("t0"."name" LIKE '%!_%' ESCAPE '!')) OR ("t0"."name" LIKE '%!!%' ESCAPE '!'))"#],
            rows: &[],
            routing: Routing::MustFire,
            declined: None,
        },
        Case {
            name: "an anchored literal REGEX pushes a LIKE prefix",
            sparql: "SELECT ?n FROM <shop-sql:main> WHERE { ?c ex:name ?n FILTER(REGEX(?n, \"^B\")) }",
            sql: &[r#"SELECT "t0"."id" AS "c0", "t0"."name" AS "c1" FROM "shop"."customers" AS "t0" WHERE "t0"."id" IS NOT NULL AND "t0"."name" IS NOT NULL AND "t0"."name" LIKE 'B%' ESCAPE '!'"#],
            rows: &["n=Bo"],
            routing: Routing::MustFire,
            declined: None,
        },
        Case {
            // `\w` is a class, not the literal `\w`: a prefix ending in a
            // backslash is no prefix at all.
            name: "a REGEX whose anchored literal holds a backslash stays a plain residual",
            sparql: "SELECT ?n FROM <shop-sql:main> WHERE { ?c ex:name ?n FILTER(REGEX(?n, \"^A\\\\w\")) }",
            sql: &[r#"SELECT "t0"."id" AS "c0", "t0"."name" AS "c1" FROM "shop"."customers" AS "t0" WHERE "t0"."id" IS NOT NULL AND "t0"."name" IS NOT NULL"#],
            rows: &["n=Ada"],
            routing: Routing::MustFire,
            declined: None,
        },
        Case {
            name: "a REGEX with flags or metacharacters stays a plain residual",
            sparql: "SELECT ?n FROM <shop-sql:main> WHERE { ?c ex:name ?n FILTER(REGEX(?n, \"^b\", \"i\") || REGEX(?n, \"^C.\")) }",
            sql: &[r#"SELECT "t0"."id" AS "c0", "t0"."name" AS "c1" FROM "shop"."customers" AS "t0" WHERE "t0"."id" IS NOT NULL AND "t0"."name" IS NOT NULL"#],
            rows: &["n=Bo", "n=Cy"],
            routing: Routing::MustFire,
            declined: None,
        },
        Case {
            name: "a widened conjunction drops what it cannot widen and keeps the exact part",
            sparql: "SELECT ?n FROM <shop-sql:main> WHERE { ?c ex:name ?n ; ex:country ?k FILTER(STRSTARTS(?n, \"A\") && REGEX(?k, \"K$\") && ?k = \"UK\") }",
            sql: &[r#"SELECT "t0"."id" AS "c0", "t0"."name" AS "c1", "t0"."country" AS "c2" FROM "shop"."customers" AS "t0" WHERE "t0"."id" IS NOT NULL AND "t0"."name" IS NOT NULL AND "t0"."country" IS NOT NULL AND "t0"."name" LIKE 'A%' ESCAPE '!' AND "t0"."country" = 'UK'"#],
            rows: &["n=Ada"],
            routing: Routing::MustFire,
            declined: None,
        },
        Case {
            name: "a widened filter keeps LIMIT in the engine",
            sparql: "SELECT ?n FROM <shop-sql:main> WHERE { ?c ex:name ?n FILTER(STRSTARTS(?n, \"A\")) } LIMIT 1",
            sql: &[r#"SELECT "t0"."id" AS "c0", "t0"."name" AS "c1" FROM "shop"."customers" AS "t0" WHERE "t0"."id" IS NOT NULL AND "t0"."name" IS NOT NULL AND "t0"."name" LIKE 'A%' ESCAPE '!'"#],
            rows: &["n=Ada"],
            routing: Routing::MustFire,
            declined: None,
        },
        Case {
            name: "a widened filter over an optional variable is a top-level WHERE",
            sparql: "SELECT ?n ?k FROM <shop-sql:main> WHERE { ?c ex:name ?n OPTIONAL { ?c ex:country ?k } FILTER(STRSTARTS(?k, \"U\")) }",
            sql: &[r#"SELECT "t0"."id" AS "c0", "t0"."name" AS "c1", "t0"."country" AS "c2" FROM "shop"."customers" AS "t0" WHERE "t0"."id" IS NOT NULL AND "t0"."name" IS NOT NULL AND "t0"."country" LIKE 'U%' ESCAPE '!'"#],
            rows: &["k=UK n=Ada", "k=US n=Cy"],
            routing: Routing::MustFire,
            declined: None,
        },
        Case {
            name: "members split across two maps over one table share one access",
            sparql: "SELECT ?n ?k FROM <shop-vp:main> WHERE { ?c ex:name ?n ; ex:country ?k }",
            sql: &[r#"SELECT "t0"."id" AS "c0", "t0"."name" AS "c1", "t0"."country" AS "c2" FROM "shop"."customers" AS "t0" WHERE "t0"."id" IS NOT NULL AND "t0"."name" IS NOT NULL AND "t0"."country" IS NOT NULL"#],
            rows: &["k=UK n=Ada", "k=US n=Cy"],
            routing: Routing::MustFire,
            declined: None,
        },
        Case {
            name: "a class from one map and a member from another share one access",
            sparql: "SELECT ?k FROM <shop-vp:main> WHERE { ?c a ex:Customer ; ex:country ?k }",
            sql: &[r#"SELECT "t0"."id" AS "c0", "t0"."country" AS "c1" FROM "shop"."customers" AS "t0" WHERE "t0"."id" IS NOT NULL AND "t0"."country" IS NOT NULL"#],
            rows: &["k=UK", "k=US"],
            routing: Routing::MustFire,
            declined: None,
        },
        Case {
            name: "members split across two tables join on the subject's key",
            sparql: "SELECT ?n ?e FROM <shop-vp:main> WHERE { ?c ex:name ?n ; ex:email ?e }",
            sql: &[r#"SELECT "t0"."id" AS "c0", "t0"."name" AS "c1", "t1"."email" AS "c2" FROM "shop"."customers" AS "t0" JOIN "shop"."profiles" AS "t1" ON "t0"."id" = "t1"."id" WHERE "t0"."id" IS NOT NULL AND "t0"."name" IS NOT NULL AND "t1"."id" IS NOT NULL AND "t1"."email" IS NOT NULL"#],
            rows: &["e=ada@example.org n=Ada", "e=cy@example.org n=Cy"],
            routing: Routing::MustFire,
            declined: None,
        },
        Case {
            name: "a foreign key joins a partitioned entity on its shared subject",
            sparql: "SELECT ?o ?k FROM <shop-vp:main> WHERE { ?o ex:customer ?c . ?c ex:country ?k }",
            sql: &[r#"SELECT "t0"."id" AS "c0", "t1"."id" AS "c1", "t1"."country" AS "c2" FROM "shop"."orders" AS "t0" JOIN "shop"."customers" AS "t1" ON "t0"."customer_id" = "t1"."id" WHERE "t0"."id" IS NOT NULL AND "t0"."customer_id" IS NOT NULL AND "t1"."id" IS NOT NULL AND "t1"."country" IS NOT NULL"#],
            rows: &["k=UK o=http://example.org/order/10", "k=UK o=http://example.org/order/11"],
            routing: Routing::MustFire,
            declined: None,
        },
        // An entity several resolutions provide (a predicate two maps
        // mint, on the same subject or on different ones) is one derived
        // table: the resolutions `UNION ALL`ed, each row tagged with how its
        // terms decode. Two maps minting a triple alike (CustomerCountry's
        // copy of Customer's label) count as one provider: the graph holds
        // the triple once. Resolutions over `customers` and `profiles` both
        // mint `customer/{id}`, so a name equal to an email would give one
        // solution twice: they decode alike, share a tag, and the statement
        // is a `SELECT DISTINCT`; `people` mints subjects apart and keeps a
        // tag of its own.
        Case {
            name: "a predicate two maps provide unions the resolutions at the node",
            sparql: "SELECT ?l ?e FROM <shop-vp:main> WHERE { ?c ex:label ?l ; ex:email ?e }",
            sql: &[r#"SELECT DISTINCT "u0"."c3" AS "c0", "u0"."c0" AS "c1", "u0"."c1" AS "c2", "u0"."c2" AS "c3" FROM (SELECT "t0"."id" AS "c0", "t0"."name" AS "c1", "t1"."email" AS "c2", 0 AS "c3" FROM "shop"."customers" AS "t0" JOIN "shop"."profiles" AS "t1" ON "t0"."id" = "t1"."id" WHERE "t0"."id" IS NOT NULL AND "t0"."name" IS NOT NULL AND "t1"."id" IS NOT NULL AND "t1"."email" IS NOT NULL UNION ALL SELECT "t2"."id" AS "c0", "t2"."email" AS "c1", "t2"."email" AS "c2", 0 AS "c3" FROM "shop"."profiles" AS "t2" WHERE "t2"."id" IS NOT NULL AND "t2"."email" IS NOT NULL) AS "u0""#],
            rows: &[
                "e=ada@example.org l=Ada",
                "e=ada@example.org l=ada@example.org",
                "e=cy@example.org l=Cy",
                "e=cy@example.org l=cy@example.org",
            ],
            routing: Routing::MustFire,
            declined: None,
        },
        Case {
            name: "maps with different subjects providing a predicate union their accesses",
            sparql: "SELECT ?s ?l FROM <shop-vp:main> WHERE { ?s ex:label ?l }",
            sql: &[r#"SELECT DISTINCT "u0"."c2" AS "c0", "u0"."c0" AS "c1", "u0"."c1" AS "c2" FROM (SELECT "t0"."id" AS "c0", "t0"."name" AS "c1", 0 AS "c2" FROM "shop"."customers" AS "t0" WHERE "t0"."id" IS NOT NULL AND "t0"."name" IS NOT NULL UNION ALL SELECT "t1"."id" AS "c0", "t1"."email" AS "c1", 0 AS "c2" FROM "shop"."profiles" AS "t1" WHERE "t1"."id" IS NOT NULL AND "t1"."email" IS NOT NULL UNION ALL SELECT "t2"."id" AS "c0", "t2"."name" AS "c1", 1 AS "c2" FROM "shop"."people" AS "t2" WHERE "t2"."id" IS NOT NULL AND "t2"."name" IS NOT NULL) AS "u0""#],
            // The subject has no key over the union (two templates), so it
            // decodes per branch; the object is one string column.
            rows: &[
                "l=Ada s=http://example.org/customer/1",
                "l=Ada s=http://example.org/person/1",
                "l=Bo s=http://example.org/customer/2",
                "l=Bo s=http://example.org/person/2",
                "l=Cy s=http://example.org/customer/3",
                "l=Cy s=http://example.org/person/3",
                "l=Di s=http://example.org/person/4",
                "l=ada@example.org s=http://example.org/customer/1",
                "l=cy@example.org s=http://example.org/customer/3",
            ],
            routing: Routing::MustFire,
            declined: None,
        },
        Case {
            name: "a filter on a union variable pushes on the union's column",
            sparql: "SELECT ?s ?l FROM <shop-vp:main> WHERE { ?s ex:label ?l FILTER(?l = \"Ada\") }",
            sql: &[r#"SELECT DISTINCT "u0"."c2" AS "c0", "u0"."c0" AS "c1", "u0"."c1" AS "c2" FROM (SELECT "t0"."id" AS "c0", "t0"."name" AS "c1", 0 AS "c2" FROM "shop"."customers" AS "t0" WHERE "t0"."id" IS NOT NULL AND "t0"."name" IS NOT NULL UNION ALL SELECT "t1"."id" AS "c0", "t1"."email" AS "c1", 0 AS "c2" FROM "shop"."profiles" AS "t1" WHERE "t1"."id" IS NOT NULL AND "t1"."email" IS NOT NULL UNION ALL SELECT "t2"."id" AS "c0", "t2"."name" AS "c1", 1 AS "c2" FROM "shop"."people" AS "t2" WHERE "t2"."id" IS NOT NULL AND "t2"."name" IS NOT NULL) AS "u0" WHERE "u0"."c1" = 'Ada'"#],
            rows: &[
                "l=Ada s=http://example.org/customer/1",
                "l=Ada s=http://example.org/person/1",
            ],
            routing: Routing::MustFire,
            declined: None,
        },
        Case {
            name: "a top-k on a union variable pushes its LIMIT",
            sparql: "SELECT ?s ?l FROM <shop-vp:main> WHERE { ?s ex:label ?l } ORDER BY DESC(?l) LIMIT 1",
            // Every branch requires the column, so the union's is required
            // and orders exactly.
            sql: &[r#"SELECT DISTINCT "u0"."c2" AS "c0", "u0"."c0" AS "c1", "u0"."c1" AS "c2" FROM (SELECT "t0"."id" AS "c0", "t0"."name" AS "c1", 0 AS "c2" FROM "shop"."customers" AS "t0" WHERE "t0"."id" IS NOT NULL AND "t0"."name" IS NOT NULL UNION ALL SELECT "t1"."id" AS "c0", "t1"."email" AS "c1", 0 AS "c2" FROM "shop"."profiles" AS "t1" WHERE "t1"."id" IS NOT NULL AND "t1"."email" IS NOT NULL UNION ALL SELECT "t2"."id" AS "c0", "t2"."name" AS "c1", 1 AS "c2" FROM "shop"."people" AS "t2" WHERE "t2"."id" IS NOT NULL AND "t2"."name" IS NOT NULL) AS "u0" ORDER BY "u0"."c1" DESC LIMIT 1"#],
            rows: &["l=cy@example.org s=http://example.org/customer/3"],
            routing: Routing::MustFire,
            declined: None,
        },
        // A foreign key into a union entity joins the parent's columns the
        // union exposes: a branch on the parent's row carries them as its
        // own, one on the parent's subject over another table (the alias
        // on profiles) takes the parent's row as a part joined on the
        // subject key, and one minting another subject (people) can never
        // meet a key that is certain to be placed, so it is dropped.
        Case {
            name: "a foreign key into a union entity joins the parent's columns",
            sparql: "SELECT ?o ?l FROM <shop-vp:main> WHERE { ?o ex:customer ?c . ?c ex:label ?l }",
            sql: &[r#"SELECT DISTINCT "t0"."id" AS "c0", "u0"."c3" AS "c1", "u0"."c0" AS "c2", "u0"."c1" AS "c3", "u0"."c2" AS "c4" FROM "shop"."orders" AS "t0" JOIN (SELECT "t1"."id" AS "c0", "t1"."name" AS "c1", "t1"."id" AS "c2", 0 AS "c3" FROM "shop"."customers" AS "t1" WHERE "t1"."id" IS NOT NULL AND "t1"."name" IS NOT NULL UNION ALL SELECT "t2"."id" AS "c0", "t2"."email" AS "c1", "t3"."id" AS "c2", 0 AS "c3" FROM "shop"."profiles" AS "t2" JOIN "shop"."customers" AS "t3" ON "t2"."id" = "t3"."id" WHERE "t2"."id" IS NOT NULL AND "t2"."email" IS NOT NULL AND "t3"."id" IS NOT NULL) AS "u0" ON "t0"."customer_id" = "u0"."c2" WHERE "t0"."id" IS NOT NULL AND "t0"."customer_id" IS NOT NULL"#],
            rows: &[
                "l=Ada o=http://example.org/order/10",
                "l=Ada o=http://example.org/order/11",
                "l=Bo o=http://example.org/order/12",
                "l=ada@example.org o=http://example.org/order/10",
                "l=ada@example.org o=http://example.org/order/11",
            ],
            routing: Routing::MustFire,
            declined: None,
        },
        Case {
            name: "a foreign key into a partitioned union entity keeps its other parts",
            sparql: "SELECT ?o ?l ?k FROM <shop-vp:main> WHERE { ?o ex:customer ?c . ?c ex:label ?l ; ex:country ?k }",
            sql: &[r#"SELECT DISTINCT "t0"."id" AS "c0", "u0"."c4" AS "c1", "u0"."c0" AS "c2", "u0"."c1" AS "c3", "u0"."c2" AS "c4", "u0"."c3" AS "c5" FROM "shop"."orders" AS "t0" JOIN (SELECT "t1"."id" AS "c0", "t1"."name" AS "c1", "t1"."country" AS "c2", "t1"."id" AS "c3", 0 AS "c4" FROM "shop"."customers" AS "t1" WHERE "t1"."id" IS NOT NULL AND "t1"."name" IS NOT NULL AND "t1"."country" IS NOT NULL UNION ALL SELECT "t2"."id" AS "c0", "t2"."email" AS "c1", "t3"."country" AS "c2", "t3"."id" AS "c3", 0 AS "c4" FROM "shop"."profiles" AS "t2" JOIN "shop"."customers" AS "t3" ON "t2"."id" = "t3"."id" WHERE "t2"."id" IS NOT NULL AND "t2"."email" IS NOT NULL AND "t3"."id" IS NOT NULL AND "t3"."country" IS NOT NULL) AS "u0" ON "t0"."customer_id" = "u0"."c3" WHERE "t0"."id" IS NOT NULL AND "t0"."customer_id" IS NOT NULL"#],
            rows: &[
                "k=UK l=Ada o=http://example.org/order/10",
                "k=UK l=Ada o=http://example.org/order/11",
                "k=UK l=ada@example.org o=http://example.org/order/10",
                "k=UK l=ada@example.org o=http://example.org/order/11",
            ],
            routing: Routing::MustFire,
            declined: None,
        },
        Case {
            name: "union branches whose column types differ decline",
            sparql: "SELECT ?s ?v FROM <shop-vp:main> WHERE { ?s ex:code ?v }",
            sql: &[],
            rows: &[
                "s=http://example.org/customer/1 v=UK",
                "s=http://example.org/customer/3 v=US",
                "s=http://example.org/person/1 v=1",
                "s=http://example.org/person/2 v=2",
                "s=http://example.org/person/3 v=3",
                "s=http://example.org/person/4 v=4",
            ],
            routing: Routing::MustNotFire,
            declined: Some("union branch column types differ"),
        },
        // A sub-select is a derived table joined on its projected keys: a
        // grouped one carries its aggregates as outputs the engine decodes
        // like the grouped lane's; DISTINCT and ORDER BY … LIMIT push inside
        // it. HAVING, OFFSET, a nested sub-select and a hidden inner
        // variable the block reuses decline.
        Case {
            // The derived table keeps the inner LEFT JOIN's column nullable,
            // so a customer without a country still comes back unbound.
            name: "a sub-select projects an OPTIONAL variable as nullable",
            sparql: "SELECT ?n ?k FROM <shop-sql:main> WHERE { ?c ex:name ?n { SELECT ?c ?k WHERE { ?c ex:name ?x OPTIONAL { ?c ex:country ?k } } } }",
            sql: &[r#"SELECT "t0"."id" AS "c0", "t0"."name" AS "c1", "d0"."c0" AS "c2", "d0"."c1" AS "c3" FROM "shop"."customers" AS "t0" JOIN (SELECT "t1"."id" AS "c0", "t1"."country" AS "c1" FROM "shop"."customers" AS "t1" WHERE "t1"."id" IS NOT NULL AND "t1"."name" IS NOT NULL) AS "d0" ON "t0"."id" = "d0"."c0" WHERE "t0"."id" IS NOT NULL AND "t0"."name" IS NOT NULL"#],
            rows: &["k= n=Bo", "k=UK n=Ada", "k=US n=Cy"],
            routing: Routing::MustFire,
            declined: None,
        },
        Case {
            name: "a sub-select's HAVING pushes inside its derived table",
            sparql: "SELECT ?n ?k FROM <shop-sql:main> WHERE { ?c ex:name ?n { SELECT ?c (COUNT(?o) AS ?k) WHERE { ?o ex:customer ?c } GROUP BY ?c HAVING (COUNT(?o) > 1) } }",
            sql: &[r#"SELECT "t0"."id" AS "c0", "t0"."name" AS "c1", "d0"."c1" AS "c2" FROM "shop"."customers" AS "t0" JOIN (SELECT "t2"."id" AS "c0", COUNT("t1"."id") AS "c1" FROM "shop"."orders" AS "t1" JOIN "shop"."customers" AS "t2" ON "t1"."customer_id" = "t2"."id" WHERE "t1"."id" IS NOT NULL AND "t1"."customer_id" IS NOT NULL AND "t2"."id" IS NOT NULL GROUP BY "t2"."id" HAVING COUNT("t1"."id") > 1) AS "d0" ON "t0"."id" = "d0"."c0" WHERE "t0"."id" IS NOT NULL AND "t0"."name" IS NOT NULL"#],
            rows: &[
                "k=2 n=Ada",
            ],
            routing: Routing::MustFire,
            declined: None,
        },
        Case {
            name: "a grouped sub-select joins its counts to the outer rows",
            sparql: "SELECT ?n ?k FROM <shop-sql:main> WHERE { ?c ex:name ?n { SELECT ?c (COUNT(?o) AS ?k) WHERE { ?o ex:customer ?c } GROUP BY ?c } }",
            sql: &[r#"SELECT "t0"."id" AS "c0", "t0"."name" AS "c1", "d0"."c1" AS "c2" FROM "shop"."customers" AS "t0" JOIN (SELECT "t2"."id" AS "c0", COUNT("t1"."id") AS "c1" FROM "shop"."orders" AS "t1" JOIN "shop"."customers" AS "t2" ON "t1"."customer_id" = "t2"."id" WHERE "t1"."id" IS NOT NULL AND "t1"."customer_id" IS NOT NULL AND "t2"."id" IS NOT NULL GROUP BY "t2"."id") AS "d0" ON "t0"."id" = "d0"."c0" WHERE "t0"."id" IS NOT NULL AND "t0"."name" IS NOT NULL"#],
            rows: &["k=1 n=Bo", "k=2 n=Ada"],
            routing: Routing::MustFire,
            declined: None,
        },
        Case {
            name: "a grouped sub-select sums in the database and finalizes in the engine",
            sparql: "SELECT ?n ?s FROM <shop-sql:main> WHERE { ?c ex:name ?n { SELECT ?c (SUM(?t) AS ?s) WHERE { ?o ex:customer ?c ; ex:total ?t } GROUP BY ?c } }",
            sql: &[r#"SELECT "t0"."id" AS "c0", "t0"."name" AS "c1", "d0"."c1" AS "c2", "d0"."c2" AS "c3" FROM "shop"."customers" AS "t0" JOIN (SELECT "t2"."id" AS "c0", SUM("t1"."total") AS "c1", COUNT("t1"."total") AS "c2" FROM "shop"."orders" AS "t1" JOIN "shop"."customers" AS "t2" ON "t1"."customer_id" = "t2"."id" WHERE "t1"."id" IS NOT NULL AND "t1"."customer_id" IS NOT NULL AND "t1"."total" IS NOT NULL AND "t2"."id" IS NOT NULL GROUP BY "t2"."id") AS "d0" ON "t0"."id" = "d0"."c0" WHERE "t0"."id" IS NOT NULL AND "t0"."name" IS NOT NULL"#],
            rows: &["n=Ada s=104.50", "n=Bo s=42.00"],
            routing: Routing::MustFire,
            declined: None,
        },
        Case {
            name: "a DISTINCT sub-select pushes as a distinct derived table",
            sparql: "SELECT ?n FROM <shop-sql:main> WHERE { { SELECT DISTINCT ?c WHERE { ?o ex:customer ?c } } ?c ex:name ?n }",
            sql: &[r#"SELECT "t0"."id" AS "c0", "t0"."name" AS "c1" FROM "shop"."customers" AS "t0" JOIN (SELECT DISTINCT "t2"."id" AS "c0" FROM "shop"."orders" AS "t1" JOIN "shop"."customers" AS "t2" ON "t1"."customer_id" = "t2"."id" WHERE "t1"."id" IS NOT NULL AND "t1"."customer_id" IS NOT NULL AND "t2"."id" IS NOT NULL) AS "d0" ON "t0"."id" = "d0"."c0" WHERE "t0"."id" IS NOT NULL AND "t0"."name" IS NOT NULL"#],
            rows: &["n=Ada", "n=Bo"],
            routing: Routing::MustFire,
            declined: None,
        },
        Case {
            name: "a top-k sub-select orders and limits inside the derived table",
            sparql: "SELECT ?o ?p FROM <shop-sql:main> WHERE { { SELECT ?o WHERE { ?o ex:total ?t } ORDER BY DESC(?t) LIMIT 2 } ?o ex:placed ?p }",
            sql: &[r#"SELECT "t0"."id" AS "c0", "t0"."placed" AS "c1" FROM "shop"."orders" AS "t0" JOIN (SELECT "t1"."id" AS "c0" FROM "shop"."orders" AS "t1" WHERE "t1"."id" IS NOT NULL AND "t1"."total" IS NOT NULL ORDER BY "t1"."total" DESC LIMIT 2) AS "d0" ON "t0"."id" = "d0"."c0" WHERE "t0"."id" IS NOT NULL AND "t0"."placed" IS NOT NULL"#],
            rows: &["o=http://example.org/order/10 p=2024-01-05", "o=http://example.org/order/12 p=2024-03-01"],
            routing: Routing::MustFire,
            declined: None,
        },
        Case {
            name: "UNION branch combinations above the cap decline",
            sparql: "SELECT ?a ?b ?c ?d FROM <shop-sql:main> WHERE { { <http://example.org/order/13> ex:total ?a } UNION { <http://example.org/order/13> ex:placed ?a } { <http://example.org/order/13> ex:total ?b } UNION { <http://example.org/order/13> ex:placed ?b } { <http://example.org/order/13> ex:total ?c } UNION { <http://example.org/order/13> ex:placed ?c } { <http://example.org/order/13> ex:total ?d } UNION { <http://example.org/order/13> ex:placed ?d } }",
            sql: &[],
            rows: &["a=7.00 b=7.00 c=7.00 d=7.00"],
            routing: Routing::MustNotFire,
            declined: Some("too many UNION branch combinations"),
        },
        Case {
            name: "a variable shared by two value classes declines",
            sparql: "SELECT ?c ?o FROM <shop-sql:main> WHERE { ?c ex:name ?v . ?o ex:total ?v }",
            sql: &[],
            rows: &[],
            routing: Routing::MustNotFire,
            declined: Some("repeated variable joins two value classes"),
        },
        Case {
            // SPARQL's LeftJoin binds the group as a unit: order 12 has
            // `placed` but no `shipped`, so BOTH ?p and ?s are unbound. Folded
            // into two nullable columns of the required access they would be
            // independently NULL, binding ?p and leaving ?s unbound.
            name: "an optional with several members on the same entity declines",
            sparql: "SELECT ?o ?p ?s FROM <shop-sql:main> WHERE { ?o ex:total ?t OPTIONAL { ?o ex:placed ?p . ?o ex:shipped ?s } }",
            sql: &[],
            rows: &[
                "o=http://example.org/order/10 p=2024-01-05 s=2024-01-06T09:30:00Z",
                "o=http://example.org/order/11 p=2024-02-01 s=2024-02-02T18:00:00Z",
                "o=http://example.org/order/12 p= s=",
                "o=http://example.org/order/13 p= s=",
            ],
            routing: Routing::MustNotFire,
            declined: Some("several members in a folded optional"),
        },
        Case {
            // The constant's equality would land in the WHERE of the REQUIRED
            // access, so the OPTIONAL would filter the rows it must leave
            // alone: one order back instead of every order.
            name: "a constant object inside a folded optional declines",
            sparql: "SELECT ?o FROM <shop-sql:main> WHERE { ?o ex:total ?t OPTIONAL { ?o ex:placed \"2024-01-05\"^^xsd:date } }",
            sql: &[],
            rows: &[
                "o=http://example.org/order/10",
                "o=http://example.org/order/11",
                "o=http://example.org/order/12",
                "o=http://example.org/order/13",
            ],
            routing: Routing::MustNotFire,
            declined: Some("constant object in a folded optional"),
        },
        Case {
            // varchar FK against a bigint key. The renderer refuses this pair,
            // but only after `open` committed to the lane, so the query used to
            // hard-fail where the per-scan lane answers it.
            name: "a join between two column classes declines instead of failing to render",
            sparql: "SELECT ?b ?o FROM <shop-sql:main> WHERE { ?n ex:body ?b . ?n ex:aboutOrder ?o }",
            sql: &[],
            rows: &[
                "b=call first o=http://example.org/order/12",
                "b=gift wrap o=http://example.org/order/10",
            ],
            routing: Routing::MustNotFire,
            declined: Some("join between two column classes"),
        },
        Case {
            // Two templates of one skeleton mint one IRI when their
            // placeholder values agree, whatever the columns are called.
            name: "a subject shared by templates over different key columns joins the columns",
            sparql: "SELECT ?o ?t ?k FROM <shop-sql:main> WHERE { ?o ex:total ?t . ?o ex:carrier ?k }",
            sql: &[r#"SELECT "t0"."id" AS "c0", "t0"."total" AS "c1", "t1"."carrier" AS "c2" FROM "shop"."orders" AS "t0" JOIN "shop"."shipments" AS "t1" ON "t0"."id" = "t1"."order_no" WHERE "t0"."id" IS NOT NULL AND "t0"."total" IS NOT NULL AND "t1"."order_no" IS NOT NULL AND "t1"."carrier" IS NOT NULL"#],
            rows: &[
                "k=DHL o=http://example.org/order/12 t=42.00",
                "k=UPS o=http://example.org/order/10 t=99.50",
            ],
            routing: Routing::MustFire,
            declined: None,
        },
        Case {
            name: "a shared subject over key columns of two classes declines instead of failing to render",
            sparql: "SELECT ?o ?t ?m FROM <shop-sql:main> WHERE { ?o ex:total ?t . ?o ex:memo ?m }",
            sql: &[],
            rows: &[
                "m=call first o=http://example.org/order/12 t=42.00",
                "m=gift wrap o=http://example.org/order/10 t=99.50",
            ],
            routing: Routing::MustNotFire,
            declined: Some("join between two column classes"),
        },
        Case {
            name: "a subject shared by templates of one prefix but different skeletons declines",
            sparql: "SELECT ?o ?t ?b FROM <shop-sql:main> WHERE { ?o ex:total ?t . ?o ex:noteBody ?b }",
            sql: &[],
            rows: &[],
            routing: Routing::MustNotFire,
            declined: Some("entity spans subject templates the lane cannot relate"),
        },
        Case {
            // Pointer 2 targets order/10-note, which the `-note` map mints
            // from the `10` memo as well as the plain map from the `10-note`
            // one: a branch the lane can neither join to the parent nor
            // rule out declines rather than drops.
            name: "a foreign key into a union entity over templates of one prefix but different skeletons declines",
            sparql: "SELECT ?n ?o ?m FROM <shop-memo:main> WHERE { ?n ex:about ?o . ?o ex:memo ?m }",
            sql: &[],
            rows: &[
                "m=gift wrap n=http://example.org/pointer/1 o=http://example.org/order/10",
                "m=gift wrap n=http://example.org/pointer/2 o=http://example.org/order/10-note",
                "m=wrapped n=http://example.org/pointer/2 o=http://example.org/order/10-note",
            ],
            routing: Routing::MustNotFire,
            declined: Some("ref object map into a union entity over templates the lane cannot relate"),
        },
        Case {
            // Cy has no orders, so ?o stays unbound and the second OPTIONAL
            // joins every order's total, including the customerless one.
            name: "an optional hanging off an optional entity declines",
            sparql: "SELECT ?n ?t FROM <shop-sql:main> WHERE { ?c ex:name ?n OPTIONAL { ?o ex:customer ?c } OPTIONAL { ?o ex:total ?t } }",
            sql: &[],
            rows: &[
                "n=Ada t=5.00",
                "n=Ada t=99.50",
                "n=Bo t=42.00",
                "n=Cy t=42.00",
                "n=Cy t=5.00",
                "n=Cy t=7.00",
                "n=Cy t=99.50",
            ],
            routing: Routing::MustNotFire,
            declined: Some("optional chained on an optional entity"),
        },
        Case {
            // The second `?c ex:name` shares ?k with the OPTIONAL, so it must not
            // join the star opened above it: Ada and Cy bind ?k to a country no
            // name equals, and only Bo, with no country, survives.
            name: "a triple after an optional that reuses its variable declines",
            sparql: "SELECT ?n ?k FROM <shop-sql:main> WHERE { ?c ex:name ?n OPTIONAL { ?c ex:country ?k } ?c ex:name ?k }",
            sql: &[],
            rows: &["k=Bo n=Bo"],
            routing: Routing::MustNotFire,
            declined: Some("optional variable already bound"),
        },
        Case {
            name: "an inexact filter inside OPTIONAL declines",
            sparql: "SELECT ?n ?k FROM <shop-sql:main> WHERE { ?c ex:name ?n OPTIONAL { ?c ex:country ?k FILTER(STRLEN(?k) > 1) } }",
            sql: &[],
            rows: &["k= n=Bo", "k=UK n=Ada", "k=US n=Cy"],
            routing: Routing::MustNotFire,
            declined: Some("filter inside a folded optional"),
        },
        Case {
            name: "VALUES over an optional variable declines",
            sparql: "SELECT ?n ?k FROM <shop-sql:main> WHERE { ?c ex:name ?n OPTIONAL { ?c ex:country ?k } VALUES ?k { \"UK\" } }",
            sql: &[],
            // An unbound ?k is compatible with the VALUES row, so Bo keeps it;
            // a WHERE on the column would have dropped that row.
            rows: &["k=UK n=Ada", "k=UK n=Bo"],
            routing: Routing::MustNotFire,
            declined: Some("VALUES over an optional variable"),
        },
        Case {
            name: "variable predicate is not admitted",
            sparql: "SELECT ?p ?v FROM <shop-sql:main> WHERE { <http://example.org/customer/1> ?p ?v }",
            sql: &[],
            rows: &[
                "p=http://example.org/country v=UK",
                "p=http://example.org/name v=Ada",
                "p=http://www.w3.org/1999/02/22-rdf-syntax-ns#type v=http://example.org/Customer",
            ],
            routing: Routing::MustNotFire,
            declined: None,
        },
        Case {
            name: "ORDER BY ASC LIMIT pushes a top-k",
            sparql: "SELECT ?o ?t FROM <shop-sql:main> WHERE { ?o ex:total ?t } ORDER BY ?t LIMIT 2",
            sql: &[r#"SELECT "t0"."id" AS "c0", "t0"."total" AS "c1" FROM "shop"."orders" AS "t0" WHERE "t0"."id" IS NOT NULL AND "t0"."total" IS NOT NULL ORDER BY "t0"."total" ASC LIMIT 2"#],
            rows: &[
                "o=http://example.org/order/11 t=5.00",
                "o=http://example.org/order/13 t=7.00",
            ],
            routing: Routing::MustFire,
            declined: None,
        },
        Case {
            name: "SELECT DISTINCT is DISTINCT over the projected columns",
            sparql: "SELECT DISTINCT ?n FROM <shop-sql:main> WHERE { ?o ex:customer ?c . ?c ex:name ?n }",
            sql: &[r#"SELECT DISTINCT "t1"."name" AS "c0" FROM "shop"."orders" AS "t0" JOIN "shop"."customers" AS "t1" ON "t0"."customer_id" = "t1"."id" WHERE "t0"."id" IS NOT NULL AND "t0"."customer_id" IS NOT NULL AND "t1"."id" IS NOT NULL AND "t1"."name" IS NOT NULL"#],
            rows: &["n=Ada", "n=Bo"],
            routing: Routing::MustFire,
            declined: None,
        },
        Case {
            name: "DISTINCT keeps the columns a residual filter reads",
            sparql: "SELECT DISTINCT ?c FROM <shop-sql:main> WHERE { ?o ex:customer ?c . ?c ex:name ?n FILTER(REGEX(?n, \"a$\")) }",
            sql: &[r#"SELECT DISTINCT "t1"."id" AS "c0", "t1"."name" AS "c1" FROM "shop"."orders" AS "t0" JOIN "shop"."customers" AS "t1" ON "t0"."customer_id" = "t1"."id" WHERE "t0"."id" IS NOT NULL AND "t0"."customer_id" IS NOT NULL AND "t1"."id" IS NOT NULL AND "t1"."name" IS NOT NULL"#],
            rows: &["c=http://example.org/customer/1"],
            routing: Routing::MustFire,
            declined: None,
        },
        Case {
            // `UNION` branches share one statement: `UNION ALL`ed under
            // typed slots (a variable bound on columns of different types
            // takes one per type, padded with NULL where a branch does not
            // bind it), each row tagged with its branch, whose own
            // materializer and residuals still run over it.
            name: "UNION branches share one statement",
            sparql: "SELECT ?o ?v FROM <shop-sql:main> WHERE { { ?o ex:total ?v } UNION { ?o ex:placed ?v } }",
            sql: &[r#"SELECT "u"."c0" AS "c0", "u"."c1" AS "c1", "u"."c2" AS "c2", "u"."c3" AS "c3" FROM (SELECT "t0"."id" AS "c0", "t0"."total" AS "c1", NULL AS "c2", 0 AS "c3" FROM "shop"."orders" AS "t0" WHERE "t0"."id" IS NOT NULL AND "t0"."total" IS NOT NULL UNION ALL SELECT "t0"."id" AS "c0", NULL AS "c1", "t0"."placed" AS "c2", 1 AS "c3" FROM "shop"."orders" AS "t0" WHERE "t0"."id" IS NOT NULL AND "t0"."placed" IS NOT NULL) AS "u""#],
            rows: &[
                "o=http://example.org/order/10 v=2024-01-05",
                "o=http://example.org/order/10 v=99.50",
                "o=http://example.org/order/11 v=2024-02-01",
                "o=http://example.org/order/11 v=5.00",
                "o=http://example.org/order/12 v=2024-03-01",
                "o=http://example.org/order/12 v=42.00",
                "o=http://example.org/order/13 v=7.00",
            ],
            routing: Routing::MustFire,
            declined: None,
        },
        Case {
            name: "UNION branches carry the block's other triples and their own filters",
            sparql: "SELECT ?o ?n FROM <shop-sql:main> WHERE { ?o ex:customer ?c . ?c ex:name ?n . { ?c ex:country \"UK\" } UNION { ?o ex:total ?t FILTER(?t > 40) } }",
            sql: &[r#"SELECT "u"."c0" AS "c0", "u"."c1" AS "c1", "u"."c2" AS "c2", "u"."c3" AS "c3", "u"."c4" AS "c4" FROM (SELECT "t0"."id" AS "c0", "t1"."id" AS "c1", "t1"."name" AS "c2", NULL AS "c3", 0 AS "c4" FROM "shop"."orders" AS "t0" JOIN "shop"."customers" AS "t1" ON "t0"."customer_id" = "t1"."id" WHERE "t0"."id" IS NOT NULL AND "t0"."customer_id" IS NOT NULL AND "t1"."id" IS NOT NULL AND "t1"."name" IS NOT NULL AND "t1"."country" IS NOT NULL AND "t1"."country" = 'UK' UNION ALL SELECT "t0"."id" AS "c0", "t1"."id" AS "c1", "t1"."name" AS "c2", "t0"."total" AS "c3", 1 AS "c4" FROM "shop"."orders" AS "t0" JOIN "shop"."customers" AS "t1" ON "t0"."customer_id" = "t1"."id" WHERE "t0"."id" IS NOT NULL AND "t0"."customer_id" IS NOT NULL AND "t0"."total" IS NOT NULL AND "t0"."total" > 40 AND "t1"."id" IS NOT NULL AND "t1"."name" IS NOT NULL) AS "u""#],
            rows: &[
                "n=Ada o=http://example.org/order/10",
                "n=Ada o=http://example.org/order/10",
                "n=Ada o=http://example.org/order/11",
                "n=Bo o=http://example.org/order/12",
            ],
            routing: Routing::MustFire,
            declined: None,
        },
        Case {
            name: "a top-k on a variable every UNION branch orders pushes on the union",
            sparql: "SELECT ?o ?t FROM <shop-sql:main> WHERE { { ?o ex:total ?t FILTER(?t > 40) } UNION { ?o ex:total ?t FILTER(?t < 6) } } ORDER BY DESC(?t) LIMIT 2",
            sql: &[r#"SELECT "u"."c0" AS "c0", "u"."c1" AS "c1", "u"."c2" AS "c2" FROM (SELECT "t0"."id" AS "c0", "t0"."total" AS "c1", 0 AS "c2" FROM "shop"."orders" AS "t0" WHERE "t0"."id" IS NOT NULL AND "t0"."total" IS NOT NULL AND "t0"."total" > 40 UNION ALL SELECT "t0"."id" AS "c0", "t0"."total" AS "c1", 1 AS "c2" FROM "shop"."orders" AS "t0" WHERE "t0"."id" IS NOT NULL AND "t0"."total" IS NOT NULL AND "t0"."total" < 6) AS "u" ORDER BY "u"."c1" DESC LIMIT 2"#],
            rows: &[
                "o=http://example.org/order/10 t=99.50",
                "o=http://example.org/order/12 t=42.00",
            ],
            routing: Routing::MustFire,
            declined: None,
        },
        Case {
            // Grouped, the union could not push the branch's own LIMIT.
            name: "a top-k on a variable one UNION branch lacks keeps one statement per branch",
            sparql: "SELECT ?o ?t ?p FROM <shop-sql:main> WHERE { { ?o ex:total ?t } UNION { ?o ex:placed ?p } } ORDER BY DESC(?t) LIMIT 2",
            sql: &[
                r#"SELECT "t0"."id" AS "c0", "t0"."total" AS "c1" FROM "shop"."orders" AS "t0" WHERE "t0"."id" IS NOT NULL AND "t0"."total" IS NOT NULL ORDER BY "t0"."total" DESC LIMIT 2"#,
                r#"SELECT "t0"."id" AS "c0", "t0"."placed" AS "c1" FROM "shop"."orders" AS "t0" WHERE "t0"."id" IS NOT NULL AND "t0"."placed" IS NOT NULL"#,
            ],
            rows: &[
                "o=http://example.org/order/10 p= t=99.50",
                "o=http://example.org/order/12 p= t=42.00",
            ],
            routing: Routing::MustFire,
            declined: None,
        },
        Case {
            name: "a VALUES key set joins inside every branch of a shared UNION statement",
            sparql: "SELECT ?o ?v FROM <shop-sql:main> WHERE { VALUES ?o { <http://example.org/order/10> <http://example.org/order/12> } { ?o ex:total ?v } UNION { ?o ex:placed ?v } }",
            sql: &[r#"SELECT "u"."c0" AS "c0", "u"."c1" AS "c1", "u"."c2" AS "c2", "u"."c3" AS "c3" FROM (SELECT "t0"."id" AS "c0", "t0"."total" AS "c1", NULL AS "c2", 0 AS "c3" FROM "shop"."orders" AS "t0" JOIN (VALUES (10), (12)) AS "v0" ("k0") ON "v0"."k0" = "t0"."id" WHERE "t0"."id" IS NOT NULL AND "t0"."total" IS NOT NULL UNION ALL SELECT "t0"."id" AS "c0", NULL AS "c1", "t0"."placed" AS "c2", 1 AS "c3" FROM "shop"."orders" AS "t0" JOIN (VALUES (10), (12)) AS "v0" ("k0") ON "v0"."k0" = "t0"."id" WHERE "t0"."id" IS NOT NULL AND "t0"."placed" IS NOT NULL) AS "u""#],
            rows: &[
                "o=http://example.org/order/10 v=2024-01-05",
                "o=http://example.org/order/10 v=99.50",
                "o=http://example.org/order/12 v=2024-03-01",
                "o=http://example.org/order/12 v=42.00",
            ],
            routing: Routing::MustFire,
            declined: None,
        },
        Case {
            // An outer key set (bound above the graph block) joins the
            // union once, on the slot the seed's key column shares across
            // the branches, rather than once per branch.
            name: "an outer key set joins a shared UNION statement once",
            sparql: "SELECT ?c ?v FROM NAMED <shop-sql:main> WHERE { VALUES ?c { <http://example.org/customer/1> <http://example.org/customer/3> } GRAPH <shop-sql:main> { { ?c ex:name ?v } UNION { ?c ex:country ?v } } }",
            sql: &[r#"SELECT "u"."c0" AS "c0", "u"."c1" AS "c1", "u"."c2" AS "c2" FROM (SELECT "t0"."id" AS "c0", "t0"."name" AS "c1", 0 AS "c2" FROM "shop"."customers" AS "t0" WHERE "t0"."id" IS NOT NULL AND "t0"."name" IS NOT NULL UNION ALL SELECT "t0"."id" AS "c0", "t0"."country" AS "c1", 1 AS "c2" FROM "shop"."customers" AS "t0" WHERE "t0"."id" IS NOT NULL AND "t0"."country" IS NOT NULL) AS "u" JOIN (VALUES (1), (3)) AS "k" ("k0") ON "k"."k0" = "u"."c0""#],
            rows: &[
                "c=http://example.org/customer/1 v=Ada",
                "c=http://example.org/customer/1 v=UK",
                "c=http://example.org/customer/3 v=Cy",
                "c=http://example.org/customer/3 v=US",
            ],
            routing: Routing::MustFire,
            declined: None,
        },
        Case {
            // Bo has no country, so his row is compatible with the outer
            // "UK" and takes it.
            name: "an outer value joins a row whose OPTIONAL variable is unbound",
            sparql: "SELECT ?n ?k FROM NAMED <shop-sql:main> WHERE { VALUES (?c ?k) { (<http://example.org/customer/1> \"UK\") (<http://example.org/customer/2> \"UK\") } GRAPH <shop-sql:main> { ?c ex:name ?n OPTIONAL { ?c ex:country ?k } } }",
            sql: &[r#"SELECT "t0"."id" AS "c0", "t0"."name" AS "c1", "t0"."country" AS "c2" FROM "shop"."customers" AS "t0" JOIN (VALUES (1), (2)) AS "k" ("k0") ON "k"."k0" = "t0"."id" WHERE "t0"."id" IS NOT NULL AND "t0"."name" IS NOT NULL"#],
            rows: &["k=UK n=Ada", "k=UK n=Bo"],
            routing: Routing::MustFire,
            declined: None,
        },
        // String expressions push as the dialect's own functions where
        // their definition is SPARQL's: CONCAT, STRLEN and SUBSTR from a
        // positive position, over plain string columns; the bound value is
        // still computed in the engine. LCASE/UCASE equality widens: the
        // fold is exact on printable ASCII, other values come back.
        Case {
            name: "a CONCAT bind compares in the database",
            sparql: "SELECT ?c ?x FROM <shop-sql:main> WHERE { ?c ex:name ?n ; ex:country ?k BIND(CONCAT(?n, \"-\", ?k) AS ?x) FILTER(?x = \"Ada-UK\") }",
            sql: &[r#"SELECT "t0"."id" AS "c0", "t0"."name" AS "c1", "t0"."country" AS "c2" FROM "shop"."customers" AS "t0" WHERE "t0"."id" IS NOT NULL AND "t0"."name" IS NOT NULL AND "t0"."country" IS NOT NULL AND ("t0"."name" || '-' || "t0"."country") = 'Ada-UK'"#],
            rows: &[
                "c=http://example.org/customer/1 x=Ada-UK",
            ],
            routing: Routing::MustFire,
            declined: None,
        },
        Case {
            name: "STRLEN and SUBSTR compare in the database without a BIND",
            sparql: "SELECT ?c ?n FROM <shop-sql:main> WHERE { ?c ex:name ?n FILTER(STRLEN(?n) > 2 && SUBSTR(?n, 1, 1) = \"A\") }",
            sql: &[r#"SELECT "t0"."id" AS "c0", "t0"."name" AS "c1" FROM "shop"."customers" AS "t0" WHERE "t0"."id" IS NOT NULL AND "t0"."name" IS NOT NULL AND LENGTH("t0"."name") > 2 AND SUBSTR("t0"."name", 1, 1) = 'A'"#],
            rows: &[
                "c=http://example.org/customer/1 n=Ada",
            ],
            routing: Routing::MustFire,
            declined: None,
        },
        Case {
            name: "a string bind orders and limits in the database",
            sparql: "SELECT ?c ?x FROM <shop-sql:main> WHERE { ?c ex:name ?n ; ex:country ?k BIND(CONCAT(?k, ?n) AS ?x) } ORDER BY DESC(?x) LIMIT 1",
            sql: &[r#"SELECT "t0"."id" AS "c0", "t0"."name" AS "c1", "t0"."country" AS "c2" FROM "shop"."customers" AS "t0" WHERE "t0"."id" IS NOT NULL AND "t0"."name" IS NOT NULL AND "t0"."country" IS NOT NULL ORDER BY ("t0"."country" || "t0"."name") DESC LIMIT 1"#],
            rows: &[
                "c=http://example.org/customer/3 x=USCy",
            ],
            routing: Routing::MustFire,
            declined: None,
        },
        Case {
            name: "a CONCAT over a numeric column stays in the engine",
            sparql: "SELECT ?o ?x FROM <shop-sql:main> WHERE { ?o ex:total ?t BIND(CONCAT(\"$\", ?t) AS ?x) FILTER(?x = \"$42.00\") }",
            // CONCAT over a decimal is a type error in SPARQL: no row.
            sql: &[r#"SELECT "t0"."id" AS "c0", "t0"."total" AS "c1" FROM "shop"."orders" AS "t0" WHERE "t0"."id" IS NOT NULL AND "t0"."total" IS NOT NULL"#],
            rows: &[],
            routing: Routing::MustFire,
            declined: None,
        },
        Case {
            name: "LCASE equality widens to the dialect's fold on ASCII",
            sparql: "SELECT ?c ?n FROM <shop-sql:main> WHERE { ?c ex:name ?n FILTER(LCASE(?n) = \"ada\") }",
            sql: &[r#"SELECT "t0"."id" AS "c0", "t0"."name" AS "c1" FROM "shop"."customers" AS "t0" WHERE "t0"."id" IS NOT NULL AND "t0"."name" IS NOT NULL AND ((LOWER("t0"."name") = 'ada') OR (NOT regexp_like("t0"."name", '^[ -~]*$')))"#],
            rows: &[
                "c=http://example.org/customer/1 n=Ada",
            ],
            routing: Routing::MustFire,
            declined: None,
        },
        Case {
            name: "UCASE equality widens with the literal first",
            sparql: "SELECT ?c ?n FROM <shop-sql:main> WHERE { ?c ex:name ?n FILTER(\"CY\" = UCASE(?n)) }",
            sql: &[r#"SELECT "t0"."id" AS "c0", "t0"."name" AS "c1" FROM "shop"."customers" AS "t0" WHERE "t0"."id" IS NOT NULL AND "t0"."name" IS NOT NULL AND ((UPPER("t0"."name") = 'CY') OR (NOT regexp_like("t0"."name", '^[ -~]*$')))"#],
            rows: &[
                "c=http://example.org/customer/3 n=Cy",
            ],
            routing: Routing::MustFire,
            declined: None,
        },
        Case {
            name: "a UNION branch that can yield nothing sends no statement",
            sparql: "SELECT ?o ?t FROM <shop-sql:main> WHERE { { ?o ex:total ?t } UNION { ?o ex:total ?t . ?o ex:name ?x } }",
            sql: &[r#"SELECT "t0"."id" AS "c0", "t0"."total" AS "c1" FROM "shop"."orders" AS "t0" WHERE "t0"."id" IS NOT NULL AND "t0"."total" IS NOT NULL"#],
            rows: &[
                "o=http://example.org/order/10 t=99.50",
                "o=http://example.org/order/11 t=5.00",
                "o=http://example.org/order/12 t=42.00",
                "o=http://example.org/order/13 t=7.00",
            ],
            routing: Routing::MustFire,
            declined: None,
        },
        Case {
            name: "a UNION branch with a nested OPTIONAL is not admitted",
            sparql: "SELECT ?o ?v FROM <shop-sql:main> WHERE { { ?o ex:total ?v } UNION { ?o ex:placed ?v OPTIONAL { ?o ex:customer ?c OPTIONAL { ?c ex:name ?n } } } }",
            sql: &[],
            rows: &[
                "o=http://example.org/order/10 v=2024-01-05",
                "o=http://example.org/order/10 v=99.50",
                "o=http://example.org/order/11 v=2024-02-01",
                "o=http://example.org/order/11 v=5.00",
                "o=http://example.org/order/12 v=2024-03-01",
                "o=http://example.org/order/12 v=42.00",
                "o=http://example.org/order/13 v=7.00",
            ],
            routing: Routing::MustNotFire,
            declined: None,
        },
        Case {
            name: "disconnected entities decline (no cartesian product)",
            sparql: "SELECT ?n ?t FROM <shop-sql:main> WHERE { ?c ex:name ?n . ?o ex:total ?t FILTER(?t > 90) }",
            sql: &[],
            rows: &["n=Ada t=99.50", "n=Bo t=99.50", "n=Cy t=99.50"],
            routing: Routing::MustNotFire,
            declined: Some("disconnected entities (cartesian product)"),
        },
    ]
}

#[tokio::test]
async fn admitted_shapes_send_the_expert_statement_and_match_the_scan_lane() {
    assert!(
        std::env::var_os("FLUREE_DISABLE_QUERY_FAST_PATHS").is_none(),
        "unset FLUREE_DISABLE_QUERY_FAST_PATHS: the lane phase would pin nothing"
    );
    let _lock = KILL_SWITCH.lock().await;
    let (server, fluree) = setup().await;
    let cases = cases();

    let (store, tracing_guard) = span_capture::init_test_tracing();
    set_fast_paths_disabled(false);
    let mut failures: Vec<String> = Vec::new();
    let mut lane_rows: Vec<Vec<String>> = Vec::new();
    for c in &cases {
        let before_events = store.find_events("fast-path outcome").len();
        let before_declines = store.find_events("sql pushdown declined").len();
        let before_stmts = block_statements(&server).await.len();
        let sparql = format!("{PREFIX}{}", c.sparql);
        let rows = match fluree.query_from().sparql(&sparql).execute_tracked().await {
            Ok(t) => rows_of(&t.result),
            Err(e) => {
                let declines: Vec<String> = store.find_events("sql pushdown declined")
                    [before_declines..]
                    .iter()
                    .map(|ev| format!("{ev:?}"))
                    .collect();
                failures.push(format!(
                    "{}: query failed: {}\n  declines: {declines:?}",
                    c.name, e.error
                ));
                lane_rows.push(Vec::new());
                continue;
            }
        };
        let proceeded = proceeded_sites(&store, before_events);
        let declined: Vec<String> = store.find_events("sql pushdown declined")[before_declines..]
            .iter()
            .filter_map(|e| e.fields.get("why").cloned())
            .collect();
        let sent: Vec<String> = block_statements(&server).await[before_stmts..].to_vec();
        let expected: Vec<String> = c.rows.iter().map(|s| (*s).to_string()).collect();
        if rows != expected {
            failures.push(format!(
                "{}: lane rows {rows:?}, expected {expected:?}",
                c.name
            ));
        }
        match c.routing {
            Routing::MustFire => {
                if !proceeded.iter().any(|s| s == SITE) {
                    failures.push(format!(
                        "{}: expected `{SITE}` to proceed [proceeded: {proceeded:?}, declined: {declined:?}]",
                        c.name
                    ));
                }
            }
            Routing::MustNotFire => {
                if proceeded.iter().any(|s| s == SITE) {
                    failures.push(format!(
                        "{}: `{SITE}` proceeded on a declined shape",
                        c.name
                    ));
                }
                if let Some(why) = c.declined {
                    if !declined.iter().any(|d| d == why) {
                        failures.push(format!(
                            "{}: expected decline `{why}`, got {declined:?}",
                            c.name
                        ));
                    }
                }
            }
        }
        if !c.sql.is_empty() {
            if sent != c.sql {
                failures.push(format!(
                    "{}: statements sent {sent:#?}\nexpected exactly:\n{}",
                    c.name,
                    c.sql.join("\n")
                ));
            }
        } else if !sent.is_empty() {
            failures.push(format!("{}: unexpected block statements {sent:#?}", c.name));
        }
        lane_rows.push(rows);
    }
    drop(tracing_guard);

    for (i, c) in cases.iter().enumerate() {
        let sparql = format!("{PREFIX}{}", c.sparql);
        if SUB_SELECT_CASES.contains(&c.name) {
            let native = native_rows(&fluree, &sparql).await;
            if native != by_value(&lane_rows[i]) {
                failures.push(format!(
                    "{}: native twin rows {native:?} differ from lane rows {:?}",
                    c.name, lane_rows[i]
                ));
            }
        }
        set_fast_paths_disabled(true);
        let rows = rows_of(&query(&fluree, &sparql).await);
        set_fast_paths_disabled(false);
        if rows != lane_rows[i] {
            failures.push(format!(
                "{}: scan lane rows {rows:?} differ from lane rows {:?}",
                c.name, lane_rows[i]
            ));
        }
    }

    assert!(failures.is_empty(), "\n{}", failures.join("\n\n"));
}

/// A static view policy prunes the mapping before the statement is built:
/// a hidden required predicate empties the block without a round trip, a
/// hidden column is never selected, and a subject-targeted policy (not
/// static) declines to the per-scan lane, which enforces it row by row.
#[tokio::test]
async fn static_policy_prunes_the_statement() {
    let _lock = KILL_SWITCH.lock().await;
    let (server, fluree) = setup().await;
    let context = json!({"ex": "http://example.org/", "f": "https://ns.flur.ee/db#"});
    let deny_country = json!([{
        "@id": "http://example.org/noCountry", "@type": "f:AccessPolicy", "f:action": "f:view",
        "f:allow": false, "f:onProperty": [{"@id": "http://example.org/country"}]
    }]);

    let run = |policy: Value, r#where: Value, select: Value| {
        let fluree = &fluree;
        let context = context.clone();
        async move {
            let q = json!({
                "@context": context,
                "from": "shop-sql:main",
                "opts": {"policy": policy, "default-allow": true},
                "select": select,
                "where": r#where,
            });
            fluree
                .query_from()
                .jsonld(&q)
                .execute_formatted()
                .await
                .unwrap_or_else(|e| panic!("policy query failed: {e}"))
        }
    };

    let (store, tracing_guard) = span_capture::init_test_tracing();
    set_fast_paths_disabled(false);

    // A required hidden predicate: nothing to send.
    let before = block_statements(&server).await.len();
    let rows = run(
        deny_country.clone(),
        json!({"@id": "?c", "ex:name": "?n", "ex:country": "?k"}),
        json!(["?n", "?k"]),
    )
    .await;
    assert_eq!(rows.as_array().map(Vec::len), Some(0), "{rows}");
    assert_eq!(
        block_statements(&server).await.len(),
        before,
        "no statement for an empty block"
    );

    // Only the visible column is selected.
    let rows = run(
        deny_country.clone(),
        json!({"@id": "?c", "ex:name": "?n"}),
        json!(["?n"]),
    )
    .await;
    assert_eq!(rows, json!([["Ada"], ["Bo"], ["Cy"]]), "{rows}");
    let sent = block_statements(&server).await;
    assert_eq!(
        sent.last().map(String::as_str),
        Some(
            r#"SELECT "t0"."id" AS "c0", "t0"."name" AS "c1" FROM "shop"."customers" AS "t0" WHERE "t0"."id" IS NOT NULL AND "t0"."name" IS NOT NULL"#
        )
    );

    // A hidden optional member: the variable stays unbound, no column.
    let rows = run(
        deny_country,
        json!([{"@id": "?c", "ex:name": "?n"}, ["optional", {"@id": "?c", "ex:country": "?k"}]]),
        json!(["?n", "?k"]),
    )
    .await;
    assert_eq!(
        rows,
        json!([["Ada", null], ["Bo", null], ["Cy", null]]),
        "{rows}"
    );

    // A subject-targeted policy is a key predicate (see
    // `subject_policy_pushes_a_key_predicate`); a policy on both a subject
    // and a class the map derives per row is not static: the lane declines
    // and the scan lane decides per row.
    let before = block_statements(&server).await.len();
    let before_events = store.find_events("fast-path outcome").len();
    let rows = run(
        json!([{
            "@id": "http://example.org/noAda", "@type": "f:AccessPolicy", "f:action": "f:view",
            "f:allow": false, "f:onSubject": [{"@id": "http://example.org/customer/1"}]
        }]),
        json!({"@id": "?c", "ex:name": "?n"}),
        json!(["?n"]),
    )
    .await;
    assert_eq!(rows, json!([["Bo"], ["Cy"]]), "{rows}");
    assert_eq!(block_statements(&server).await.len(), before + 1);
    let proceeded = proceeded_sites(&store, before_events);
    assert!(proceeded.iter().any(|s| s == SITE), "{proceeded:?}");
    drop(tracing_guard);
}

/// A subject-targeted view policy is decided per targeted subject and
/// pushed as a predicate on the subject key columns, where the lane used to
/// decline; a subject the map cannot mint adds nothing, and on an optional
/// entity the predicate joins as a condition so hidden rows leave the
/// variables unbound. The per-scan lane, deciding per row, is the oracle.
#[tokio::test]
async fn subject_policy_pushes_a_key_predicate() {
    let _lock = KILL_SWITCH.lock().await;
    let (server, fluree) = setup().await;
    let context = json!({"ex": "http://example.org/", "f": "https://ns.flur.ee/db#"});
    let on_subjects = |allow: bool, subjects: &[&str]| {
        json!([{
            "@id": "http://example.org/p", "@type": "f:AccessPolicy", "f:action": "f:view",
            "f:allow": allow,
            "f:onSubject": subjects.iter().map(|s| json!({"@id": s})).collect::<Vec<_>>()
        }])
    };
    let run = |from: &str, policy: Value, default_allow: bool, r#where: Value, select: Value| {
        let fluree = &fluree;
        let context = context.clone();
        let from = from.to_string();
        async move {
            let q = json!({
                "@context": context,
                "from": from,
                "opts": {"policy": policy, "default-allow": default_allow},
                "select": select,
                "where": r#where,
            });
            let lane = fluree
                .query_from()
                .jsonld(&q)
                .execute_formatted()
                .await
                .unwrap_or_else(|e| panic!("policy query failed: {e}"));
            set_fast_paths_disabled(true);
            let scan = fluree
                .query_from()
                .jsonld(&q)
                .execute_formatted()
                .await
                .unwrap_or_else(|e| panic!("policy query failed: {e}"));
            set_fast_paths_disabled(false);
            assert_eq!(lane, scan, "scan lane disagrees");
            lane
        }
    };
    let names = json!({"@id": "?c", "ex:name": "?n"});
    let name = json!(["?n"]);

    let before = block_statements(&server).await.len();
    let rows = run(
        "shop-sql:main",
        on_subjects(false, &["http://example.org/customer/1"]),
        true,
        names.clone(),
        name.clone(),
    )
    .await;
    assert_eq!(rows, json!([["Bo"], ["Cy"]]), "{rows}");
    assert_eq!(
        block_statements(&server).await[before..],
        [r#"SELECT "t0"."id" AS "c0", "t0"."name" AS "c1" FROM "shop"."customers" AS "t0" WHERE "t0"."id" IS NOT NULL AND NOT ("t0"."id" = 1) AND "t0"."name" IS NOT NULL"#.to_string()]
    );

    // Allowed subjects under a deny default: only their rows stay.
    let before = block_statements(&server).await.len();
    let rows = run(
        "shop-sql:main",
        on_subjects(
            true,
            &[
                "http://example.org/customer/2",
                "http://example.org/customer/3",
            ],
        ),
        false,
        names.clone(),
        name.clone(),
    )
    .await;
    assert_eq!(rows, json!([["Bo"], ["Cy"]]), "{rows}");
    assert_eq!(
        block_statements(&server).await[before..],
        [r#"SELECT "t0"."id" AS "c0", "t0"."name" AS "c1" FROM "shop"."customers" AS "t0" WHERE "t0"."id" IS NOT NULL AND "t0"."id" IN (2, 3) AND "t0"."name" IS NOT NULL"#.to_string()]
    );

    // A subject outside the template names no row of this map.
    let before = block_statements(&server).await.len();
    let rows = run(
        "shop-sql:main",
        on_subjects(false, &["http://example.org/order/10"]),
        true,
        names.clone(),
        name.clone(),
    )
    .await;
    assert_eq!(rows, json!([["Ada"], ["Bo"], ["Cy"]]), "{rows}");
    let sent = block_statements(&server).await[before..].to_vec();
    assert!(!sent[0].contains(" IN "), "{}", sent[0]);

    // On an optional entity the predicate is a join condition: the hidden
    // order does not join, and Ada keeps her other order.
    let before = block_statements(&server).await.len();
    let rows = run(
        "shop-sql:main",
        on_subjects(false, &["http://example.org/order/10"]),
        true,
        json!([
            {"@id": "?c", "ex:name": "?n"},
            ["optional", {"@id": "?o", "ex:customer": "?c"}]
        ]),
        json!(["?n", "?o"]),
    )
    .await;
    let orders: Vec<String> = rows
        .as_array()
        .unwrap()
        .iter()
        .map(|r| {
            format!(
                "{}:{}",
                r[0].as_str().unwrap(),
                r[1].as_str().unwrap_or("-")
            )
        })
        .collect();
    assert_eq!(
        orders
            .iter()
            .map(|s| s.rsplit('/').next().unwrap_or(s))
            .collect::<Vec<_>>(),
        vec!["11", "12", "Cy:-"],
        "{rows}"
    );
    let sent = block_statements(&server).await[before..].to_vec();
    assert!(
        sent[0].contains(r#"LEFT JOIN "shop"."orders" AS "t1" ON NOT ("t1"."id" = 10) AND"#),
        "{}",
        sent[0]
    );

    // A subject policy beside a class policy over a column-derived type is
    // decided per row: the lane declines.
    let before = block_statements(&server).await.len();
    let rows = run(
        "shop-typed:main",
        json!([
            {"@id": "http://example.org/p1", "@type": "f:AccessPolicy", "f:action": "f:view",
             "f:allow": false, "f:onSubject": [{"@id": "http://example.org/person/1"}]},
            {"@id": "http://example.org/p2", "@type": "f:AccessPolicy", "f:action": "f:view",
             "f:allow": false, "f:onClass": [{"@id": "http://example.org/kind/guest"}]}
        ]),
        true,
        json!({"@id": "?p", "ex:name": "?n"}),
        name,
    )
    .await;
    assert_eq!(rows, json!([["Cy"], ["Di"]]), "{rows}");
    assert_eq!(block_statements(&server).await.len(), before, "declined");
}

/// Bindings the outer query already holds are sent into the statement as a
/// key set, so the source does the semi-join instead of the engine rescanning
/// it per outer row. A ledger pattern joins the same way; its placement
/// relative to the block is the planner's, so the pinned statement uses an
/// outer VALUES seed.
#[tokio::test]
async fn outer_bindings_become_a_key_set() {
    let _lock = KILL_SWITCH.lock().await;
    let (server, fluree) = setup().await;
    let ledger = fluree.create_ledger("crm:main").await.expect("ledger");
    fluree
        .insert_turtle_with_opts(
            ledger,
            "@prefix ex: <http://example.org/> .\n\
             <http://example.org/customer/1> ex:tier \"gold\" .\n\
             <http://example.org/customer/3> ex:tier \"silver\" .\n\
             <http://example.org/customer/9> ex:tier \"none\" .",
            fluree_db_api::TxnOpts::default(),
            fluree_db_api::CommitOpts::default(),
            &fluree_db_api::IndexConfig {
                reindex_min_bytes: 5_000_000_000,
                reindex_max_bytes: 5_000_000_000,
            },
            None,
        )
        .await
        .expect("insert");

    let sparql = "
        PREFIX ex: <http://example.org/>
        SELECT ?c ?n FROM <crm:main> FROM NAMED <shop-sql:main>
        WHERE {
            VALUES ?c { <http://example.org/customer/1> <http://example.org/customer/3> <http://example.org/customer/9> }
            GRAPH <shop-sql:main> { ?c ex:name ?n }
        }
    ";
    let rows = rows_of(&query(&fluree, sparql).await);
    assert_eq!(
        rows,
        vec![
            "c=http://example.org/customer/1 n=Ada",
            "c=http://example.org/customer/3 n=Cy"
        ]
    );
    let sent = block_statements(&server).await;
    assert_eq!(
        sent,
        vec![r#"SELECT "t0"."id" AS "c0", "t0"."name" AS "c1" FROM "shop"."customers" AS "t0" JOIN (VALUES (1), (3), (9)) AS "k" ("k0") ON "k"."k0" = "t0"."id" WHERE "t0"."id" IS NOT NULL AND "t0"."name" IS NOT NULL"#.to_string()]
    );

    // The ledger-driven join returns the same rows whichever side the planner
    // drives from.
    let sparql = "
        PREFIX ex: <http://example.org/>
        SELECT ?tier ?n FROM <crm:main> FROM NAMED <shop-sql:main>
        WHERE { ?c ex:tier ?tier . GRAPH <shop-sql:main> { ?c ex:name ?n } }
    ";
    let rows = rows_of(&query(&fluree, sparql).await);
    assert_eq!(rows, vec!["n=Ada tier=gold", "n=Cy tier=silver"]);
}

/// An outer ledger read through its index binds its terms by their store ids,
/// which the block's own scope cannot decode. The block joins them as it joins
/// an unindexed ledger's, seeded or cached, on both query surfaces.
#[tokio::test]
async fn an_indexed_outer_ledger_joins_a_block_as_an_unindexed_one_does() {
    struct Shape {
        what: &'static str,
        body: String,
        jsonld_where: Value,
        select: &'static [&'static str],
        expected: &'static [&'static str],
    }
    let _lock = KILL_SWITCH.lock().await;
    let block = json!(["graph", "shop-sql:main", {"@id": "?c", "ex:name": "?n"}]);
    let tier = json!({"@id": "?c", "ex:tier": "?tier"});
    let customers: Vec<Value> = [1, 3, 9]
        .iter()
        .map(|i| json!({"@type": "@id", "@value": format!("http://example.org/customer/{i}")}))
        .collect();
    let customers = json!(["values", ["?c", customers]]);
    let values = "VALUES ?c { <http://example.org/customer/1> <http://example.org/customer/3> <http://example.org/customer/9> }";
    let graph = "GRAPH <shop-sql:main> { ?c ex:name ?n }";
    let shapes = [
        Shape {
            what: "a join",
            body: format!("?c ex:tier ?tier . {graph}"),
            jsonld_where: json!([tier, block]),
            select: &["?tier", "?n"],
            expected: &["n=Ada tier=gold", "n=Cy tier=silver"],
        },
        Shape {
            what: "an OPTIONAL block",
            body: format!("?c ex:tier ?tier . OPTIONAL {{ {graph} }}"),
            jsonld_where: json!([tier, ["optional", block]]),
            select: &["?tier", "?n"],
            expected: &["n= tier=none", "n=Ada tier=gold", "n=Cy tier=silver"],
        },
        Shape {
            what: "a VALUES join",
            body: format!("{values} ?c ex:tier ?tier . {graph}"),
            jsonld_where: json!([customers, tier, block]),
            select: &["?tier", "?n"],
            expected: &["n=Ada tier=gold", "n=Cy tier=silver"],
        },
        Shape {
            what: "a join on a literal",
            body: "?a ex:home ?k . GRAPH <shop-sql:main> { ?c ex:country ?k ; ex:name ?n }"
                .to_string(),
            jsonld_where: json!([
                {"@id": "?a", "ex:home": "?k"},
                ["graph", "shop-sql:main", {"@id": "?c", "ex:country": "?k", "ex:name": "?n"}]
            ]),
            select: &["?a", "?n"],
            expected: &[
                "a=http://example.org/customer/1 n=Ada",
                "a=http://example.org/customer/3 n=Cy",
            ],
        },
        // More outer rows than one key set holds: the block is read whole, and
        // an outer row that met none of it would go missing without an error.
        Shape {
            what: "a join past the key-set cap",
            body: format!("?c ex:visit ?v . {graph}"),
            jsonld_where: json!([{"@id": "?c", "ex:visit": "?v"}, block]),
            select: &["?c", "?n"],
            expected: &[
                "c=http://example.org/customer/1 n=Ada",
                "c=http://example.org/customer/3 n=Cy",
            ],
        },
        // No outer row is read through the index.
        Shape {
            what: "VALUES alone",
            body: format!("{values} {graph}"),
            jsonld_where: json!([customers, block]),
            select: &["?c", "?n"],
            expected: &[
                "c=http://example.org/customer/1 n=Ada",
                "c=http://example.org/customer/3 n=Cy",
            ],
        },
    ];

    let visits: String = (1_000..3_100)
        .chain([1])
        .map(|i| format!("<http://example.org/customer/{i}> ex:visit {i} .\n"))
        .collect();
    let first = format!(
        "@prefix ex: <http://example.org/> .\n\
         <http://example.org/customer/1> ex:tier \"gold\" ; ex:home \"UK\" .\n\
         <http://example.org/customer/9> ex:tier \"none\" ; ex:home \"FR\" .\n{visits}"
    );
    let second = "@prefix ex: <http://example.org/> .\n\
         <http://example.org/customer/3> ex:tier \"silver\" ; ex:home \"US\" ; ex:visit 3 .";
    let mut failures: Vec<String> = Vec::new();
    for (state, index_after) in [
        ("unindexed", None),
        ("indexed", Some(1)),
        ("indexed before its last commit", Some(0)),
    ] {
        let (server, fluree) = setup().await;
        for (i, turtle) in [first.as_str(), second].into_iter().enumerate() {
            let ledger = match i {
                0 => fluree.create_ledger("crm:main").await.expect("ledger"),
                _ => fluree.ledger("crm:main").await.expect("ledger"),
            };
            fluree
                .insert_turtle_with_opts(
                    ledger,
                    turtle,
                    fluree_db_api::TxnOpts::default(),
                    fluree_db_api::CommitOpts::default(),
                    &fluree_db_api::IndexConfig {
                        reindex_min_bytes: 5_000_000_000,
                        reindex_max_bytes: 5_000_000_000,
                    },
                    None,
                )
                .await
                .expect("insert");
            if index_after == Some(i) {
                fluree
                    .reindex("crm:main", fluree_db_api::ReindexOptions::default())
                    .await
                    .expect("reindex");
            }
        }

        for shape in &shapes {
            let Shape {
                what,
                body,
                jsonld_where,
                select,
                expected,
            } = shape;
            let sparql = format!(
                "{PREFIX}SELECT {} FROM <crm:main> FROM NAMED <shop-sql:main> WHERE {{ {body} }}",
                select.join(" ")
            );
            let jsonld = json!({
                "@context": {"ex": "http://example.org/"},
                "from": "crm:main",
                "fromNamed": ["shop-sql:main"],
                "select": select,
                "where": jsonld_where,
            });
            for surface in ["sparql", "json-ld"] {
                let before = block_statements(&server).await.len();
                let builder = fluree.query_from();
                let rows = match surface {
                    "sparql" => builder
                        .sparql(&sparql)
                        .execute_formatted()
                        .await
                        .map(|out| rows_of(&out)),
                    _ => builder
                        .jsonld(&jsonld)
                        .execute_formatted()
                        .await
                        .map(|out| jsonld_rows_of(&out, select)),
                };
                let case = format!("{what}, {surface}, {state}");
                match rows {
                    Ok(rows) if rows == *expected => {}
                    Ok(rows) => failures.push(format!("{case}: {rows:?}, expected {expected:?}")),
                    Err(e) => failures.push(format!("{case}: {e}")),
                }
                let sent = block_statements(&server).await[before..].to_vec();
                if sent.is_empty() {
                    failures.push(format!("{case}: the lane sent nothing"));
                }
                let counted = sent.iter().any(|s| s.starts_with("SELECT COUNT(*)"));
                if counted != (*what == "a join past the key-set cap") {
                    failures.push(format!("{case}: cached: {counted}: {sent:?}"));
                }
            }
        }
    }
    assert!(failures.is_empty(), "\n{}", failures.join("\n"));
}

/// A class a map derives from a column is a value of that column: the
/// constraint is a predicate on it, and a class the template cannot
/// produce empties the block without a round trip. Lane-only: the per-scan
/// lane matches a constant class against `rr:class` alone and answers this
/// shape with no rows (tracked separately), so it is no oracle here.
#[tokio::test]
async fn a_column_derived_class_constrains_the_column() {
    let _lock = KILL_SWITCH.lock().await;
    let (server, fluree) = setup().await;
    let before = block_statements(&server).await.len();
    let rows = rows_of(
        &query(
            &fluree,
            &format!("{PREFIX}SELECT ?n ?p FROM <shop-typed:main> WHERE {{ ?p a <http://example.org/kind/staff> ; ex:name ?n }}"),
        )
        .await,
    );
    assert_eq!(
        rows,
        vec![
            "n=Ada p=http://example.org/person/1",
            "n=Cy p=http://example.org/person/3"
        ]
    );
    assert_eq!(
        block_statements(&server).await[before..],
        [r#"SELECT "t0"."id" AS "c0", "t0"."name" AS "c1" FROM "shop"."people" AS "t0" WHERE "t0"."id" IS NOT NULL AND "t0"."kind" = 'staff' AND "t0"."name" IS NOT NULL"#.to_string()]
    );

    let before = block_statements(&server).await.len();
    let rows = rows_of(
        &query(
            &fluree,
            &format!(
                "{PREFIX}SELECT ?n FROM <shop-typed:main> WHERE {{ ?p a ex:Nobody ; ex:name ?n }}"
            ),
        )
        .await,
    );
    assert!(rows.is_empty(), "{rows:?}");
    assert_eq!(
        block_statements(&server).await.len(),
        before,
        "no round trip"
    );
}

/// A class policy over a map deriving `rdf:type` from a column is decided
/// per targeted class and pushed as a predicate on that column, where the
/// lane used to decline the whole block. The per-scan lane, enforcing per
/// row, is the oracle.
#[tokio::test]
async fn class_policy_on_a_derived_type_pushes_a_predicate() {
    let _lock = KILL_SWITCH.lock().await;
    let (server, fluree) = setup().await;
    let context = json!({"ex": "http://example.org/", "f": "https://ns.flur.ee/db#"});
    let on_class = |allow: bool, class: &str| {
        json!([{
            "@id": "http://example.org/p", "@type": "f:AccessPolicy", "f:action": "f:view",
            "f:allow": allow, "f:onClass": [{"@id": class}]
        }])
    };
    let run = |policy: Value, default_allow: bool, r#where: Value, oracle: bool| {
        let fluree = &fluree;
        let context = context.clone();
        async move {
            let q = json!({
                "@context": context,
                "from": "shop-typed:main",
                "opts": {"policy": policy, "default-allow": default_allow},
                "select": ["?n"],
                "where": r#where,
            });
            let lane = fluree
                .query_from()
                .jsonld(&q)
                .execute_formatted()
                .await
                .unwrap_or_else(|e| panic!("policy query failed: {e}"));
            if oracle {
                set_fast_paths_disabled(true);
                let scan = fluree
                    .query_from()
                    .jsonld(&q)
                    .execute_formatted()
                    .await
                    .unwrap_or_else(|e| panic!("policy query failed: {e}"));
                set_fast_paths_disabled(false);
                assert_eq!(lane, scan, "scan lane disagrees");
            }
            lane
        }
    };
    let names = json!({"@id": "?p", "ex:name": "?n"});

    // Denied class: its rows drop out, rows without a class keep the default.
    let before = block_statements(&server).await.len();
    let rows = run(
        on_class(false, "http://example.org/kind/staff"),
        true,
        names.clone(),
        true,
    )
    .await;
    assert_eq!(rows, json!([["Bo"], ["Di"]]), "{rows}");
    let sent = block_statements(&server).await[before..].to_vec();
    assert_eq!(
        sent,
        vec![r#"SELECT "t0"."id" AS "c0", "t0"."name" AS "c1" FROM "shop"."people" AS "t0" WHERE "t0"."id" IS NOT NULL AND (("t0"."kind" IS NULL) OR (NOT ("t0"."kind" IN ('staff')))) AND "t0"."name" IS NOT NULL"#.to_string()]
    );

    // Allowed class under a deny default: only its rows stay.
    let before = block_statements(&server).await.len();
    let rows = run(
        on_class(true, "http://example.org/kind/guest"),
        false,
        names.clone(),
        true,
    )
    .await;
    assert_eq!(rows, json!([["Bo"]]), "{rows}");
    let sent = block_statements(&server).await[before..].to_vec();
    assert_eq!(
        sent,
        vec![r#"SELECT "t0"."id" AS "c0", "t0"."name" AS "c1" FROM "shop"."people" AS "t0" WHERE "t0"."id" IS NOT NULL AND "t0"."kind" IN ('guest') AND "t0"."name" IS NOT NULL"#.to_string()]
    );

    // A denied class the block also asks for: nothing can pass, decided in
    // the statement (lane-only: the per-scan lane cannot answer a derived
    // class constraint, see `a_column_derived_class_constrains_the_column`).
    let before = block_statements(&server).await.len();
    let rows = run(
        on_class(false, "http://example.org/kind/staff"),
        true,
        json!({"@id": "?p", "@type": "http://example.org/kind/staff", "ex:name": "?n"}),
        false,
    )
    .await;
    assert_eq!(rows, json!([]), "{rows}");
    assert_eq!(block_statements(&server).await.len(), before + 1);

    // A class no policy names leaves the verdict static: no predicate.
    let before = block_statements(&server).await.len();
    let rows = run(
        on_class(false, "http://example.org/Customer"),
        true,
        names,
        true,
    )
    .await;
    assert_eq!(rows, json!([["Ada"], ["Bo"], ["Cy"], ["Di"]]), "{rows}");
    let sent = block_statements(&server).await[before..].to_vec();
    assert!(!sent[0].contains("kind"), "{}", sent[0]);
}

/// A sub-select the lane cannot take falls back to the per-scan lane, which
/// evaluates it by lowering its body through the R2RML rewrite. Its rows
/// match the native twin; never a refusal, never a silent empty answer from
/// the source's (empty) native index. Each shape is stamped `MustNotFire`, so
/// a change that moves one into the lane shows here, paired with a canary the
/// lane takes so the absence is not a capture that saw nothing.
#[tokio::test]
async fn sub_selects_the_lane_cannot_take_are_answered_by_the_scan_lane() {
    let _lock = KILL_SWITCH.lock().await;
    let (_server, fluree) = setup().await;
    let (store, _tracing_guard) = span_capture::init_test_tracing();
    set_fast_paths_disabled(false);

    let canary = format!(
        "{PREFIX}SELECT ?n ?k FROM <shop-sql:main> WHERE {{ ?c ex:name ?n {{ SELECT ?c (COUNT(?o) AS ?k) WHERE {{ ?o ex:customer ?c }} GROUP BY ?c }} }}"
    );
    let before = store.find_events("fast-path outcome").len();
    query(&fluree, &canary).await;
    assert!(
        proceeded_sites(&store, before).iter().any(|s| s == SITE),
        "canary: the lane takes a grouped sub-select, so the capture sees `{SITE}`"
    );
    let shapes = [
        (
            "a HAVING over an AVG",
            "SELECT ?n ?k FROM <shop-sql:main> WHERE { ?c ex:name ?n { SELECT ?c (COUNT(?o) AS ?k) WHERE { ?o ex:customer ?c ; ex:total ?t } GROUP BY ?c HAVING (AVG(?t) > 1) } }",
        ),
        (
            "an OPTIONAL variable the outer block binds",
            "SELECT ?c ?k ?x FROM <shop-sql:main> WHERE { ?x ex:country ?k { SELECT ?c ?k WHERE { ?c ex:name ?n OPTIONAL { ?c ex:country ?k } } } }",
        ),
        (
            "a hidden variable the block reuses",
            "SELECT ?n ?t FROM <shop-sql:main> WHERE { ?c ex:name ?n { SELECT ?c WHERE { ?o ex:customer ?c } } ?o ex:total ?t }",
        ),
        (
            "OFFSET",
            "SELECT ?o ?p FROM <shop-sql:main> WHERE { { SELECT ?o WHERE { ?o ex:total ?t } ORDER BY DESC(?t) LIMIT 2 OFFSET 1 } ?o ex:placed ?p }",
        ),
        (
            "a nested sub-select",
            "SELECT ?n FROM <shop-sql:main> WHERE { ?c ex:name ?n { SELECT ?c WHERE { { SELECT ?c WHERE { ?o ex:customer ?c } } } } }",
        ),
    ];
    for (what, sparql) in shapes {
        let sparql = format!("{PREFIX}{sparql}");
        let before = store.find_events("fast-path outcome").len();
        let result = fluree
            .query_from()
            .sparql(&sparql)
            .execute_tracked()
            .await
            .unwrap_or_else(|e| panic!("{what}: {}", e.error));
        assert!(
            !proceeded_sites(&store, before).iter().any(|s| s == SITE),
            "{what}: `{SITE}` proceeded on a shape the lane does not take"
        );
        let rows = by_value(&rows_of(&result.result));
        assert!(!rows.is_empty(), "{what}: no rows");
        assert_eq!(rows, native_rows(&fluree, &sparql).await, "{what}");
    }
}

/// Outer bindings above the provider's key-set row cap go out as several
/// statements. Inside the block, the key set is not chunked: an `IN` list
/// above the cap stays a residual on the lane, and a `VALUES` block above it
/// declines the block to the engine.
#[tokio::test]
async fn key_sets_above_the_cap_chunk_or_stay_in_the_engine() {
    let _lock = KILL_SWITCH.lock().await;
    let (server, fluree) = setup().await;
    // 2001 distinct keys: 1..=3 exist, the rest match nothing.
    let iris: Vec<String> = (1..=2001)
        .map(|i| format!("<http://example.org/customer/{i}>"))
        .collect();
    let values = iris.join(" ");

    let sparql = format!(
        "{PREFIX}SELECT ?c ?n FROM NAMED <shop-sql:main> WHERE {{ VALUES ?c {{ {values} }} GRAPH <shop-sql:main> {{ ?c ex:name ?n }} }}"
    );
    let expected = vec![
        "c=http://example.org/customer/1 n=Ada",
        "c=http://example.org/customer/2 n=Bo",
        "c=http://example.org/customer/3 n=Cy",
    ];
    // An outer side past one key set probes the block's size; the fake's
    // three customers fit, so one unseeded statement answers every batch.
    let before = block_statements(&server).await.len();
    let rows = rows_of(&query(&fluree, &sparql).await);
    assert_eq!(rows, expected);
    let sent = block_statements(&server).await[before..].to_vec();
    assert_eq!(
        sent.len(),
        2,
        "a COUNT(*) probe then the whole block: {sent:?}"
    );
    assert_eq!(
        sent[0],
        r#"SELECT COUNT(*) AS "n" FROM (SELECT "t0"."id" AS "c0", "t0"."name" AS "c1" FROM "shop"."customers" AS "t0" WHERE "t0"."id" IS NOT NULL AND "t0"."name" IS NOT NULL LIMIT 100001) AS "p""#
    );
    assert_eq!(
        sent[1],
        r#"SELECT "t0"."id" AS "c0", "t0"."name" AS "c1" FROM "shop"."customers" AS "t0" WHERE "t0"."id" IS NOT NULL AND "t0"."name" IS NOT NULL"#
    );
    set_fast_paths_disabled(true);
    let scan = rows_of(&query(&fluree, &sparql).await);
    set_fast_paths_disabled(false);
    assert_eq!(scan, rows, "scan lane disagrees");

    // A block above the cache cap (here: three rows against a cap of two)
    // stays seeded, chunked at the key-set cap.
    std::env::set_var("FLUREE_SQL_PUSHDOWN_CACHE_ROWS", "2");
    let before = block_statements(&server).await.len();
    let rows = rows_of(&query(&fluree, &sparql).await);
    assert_eq!(rows, expected);
    let sent = block_statements(&server).await[before..].to_vec();
    assert_eq!(
        sent.len(),
        3,
        "a COUNT(*) probe, then 2000 + 1 keys: {sent:?}"
    );
    // The probe is bounded at the cap plus one: it never scans past the cap.
    assert!(
        sent[0].starts_with("SELECT COUNT(*)") && sent[0].contains("LIMIT 3) AS \"p\""),
        "{}",
        sent[0]
    );
    assert!(sent[1].contains("(2000)") && !sent[1].contains("(2001)"));
    assert!(sent[2].contains("(VALUES (2001)) AS \"k\""), "{}", sent[2]);

    // Caching off: no probe, every batch seeded.
    std::env::set_var("FLUREE_SQL_PUSHDOWN_CACHE_ROWS", "0");
    let before = block_statements(&server).await.len();
    let rows = rows_of(&query(&fluree, &sparql).await);
    assert_eq!(rows, expected);
    let sent = block_statements(&server).await[before..].to_vec();
    std::env::remove_var("FLUREE_SQL_PUSHDOWN_CACHE_ROWS");
    assert_eq!(sent.len(), 2, "2001 keys chunk into 2000 + 1: {sent:?}");
    assert!(sent[0].contains("(2000)") && !sent[0].contains("(2001)"));
    assert!(sent[1].contains("(VALUES (2001)) AS \"k\""), "{}", sent[1]);

    // The key set joins a shared UNION ALL statement once, outside the
    // union, so two branches still chunk at the cap: 2000 + 1.
    std::env::set_var("FLUREE_SQL_PUSHDOWN_CACHE_ROWS", "0");
    let union = format!(
        "{PREFIX}SELECT ?c ?n FROM NAMED <shop-sql:main> WHERE {{ VALUES ?c {{ {values} }} GRAPH <shop-sql:main> {{ {{ ?c ex:name ?n }} UNION {{ ?c ex:country ?n }} }} }}"
    );
    let before = block_statements(&server).await.len();
    let rows = rows_of(&query(&fluree, &union).await);
    let sent = block_statements(&server).await[before..].to_vec();
    std::env::remove_var("FLUREE_SQL_PUSHDOWN_CACHE_ROWS");
    assert_eq!(
        rows,
        vec![
            "c=http://example.org/customer/1 n=Ada",
            "c=http://example.org/customer/1 n=UK",
            "c=http://example.org/customer/2 n=Bo",
            "c=http://example.org/customer/3 n=Cy",
            "c=http://example.org/customer/3 n=US",
        ]
    );
    assert_eq!(sent.len(), 2, "2001 keys chunk into 2000 + 1: {sent:?}");
    assert!(
        sent[0].contains(") AS \"u\" JOIN (VALUES ") && sent[0].matches("VALUES").count() == 1,
        "the key set joins the union once, outside it: {}",
        sent[0]
    );
    assert!(
        sent[0].contains("(2000)") && !sent[0].contains("(2001)"),
        "{}",
        sent[0]
    );
    assert!(sent[1].contains("(VALUES (2001)) AS \"k\""), "{}", sent[1]);

    let sparql = format!(
        "{PREFIX}SELECT ?c ?n FROM <shop-sql:main> WHERE {{ ?c ex:name ?n VALUES ?c {{ {values} }} }}"
    );
    let before = block_statements(&server).await.len();
    let rows = rows_of(&query(&fluree, &sparql).await);
    assert_eq!(rows.len(), 3);
    let sent = block_statements(&server).await[before..].to_vec();
    assert!(
        sent.is_empty(),
        "an oversized VALUES in the block declines the lane: {sent:?}"
    );

    let names: Vec<String> = (1..=2001).map(|i| format!("\"n{i}\"")).collect();
    let sparql = format!(
        "{PREFIX}SELECT ?n FROM <shop-sql:main> WHERE {{ ?c ex:name ?n FILTER(?n IN (\"Ada\", {})) }}",
        names.join(", ")
    );
    let before = block_statements(&server).await.len();
    let rows = rows_of(&query(&fluree, &sparql).await);
    assert_eq!(rows, vec!["n=Ada"]);
    let sent = block_statements(&server).await[before..].to_vec();
    assert_eq!(sent.len(), 1, "{sent:?}");
    assert!(
        !sent[0].contains(" IN ("),
        "an oversized IN list stays a residual: {}",
        sent[0]
    );
}

const AGG_SITE: &str = "sql_aggregate_pushdown";

fn aggregate_cases() -> Vec<Case> {
    vec![
        Case {
            name: "COUNT(*) over a star is one counting statement",
            sparql: "SELECT (COUNT(*) AS ?n) FROM <shop-sql:main> WHERE { ?o ex:total ?t }",
            sql: &[r#"SELECT COUNT(*) AS "c0" FROM "shop"."orders" AS "t0" WHERE "t0"."id" IS NOT NULL AND "t0"."total" IS NOT NULL"#],
            rows: &["n=4"],
            routing: Routing::MustFire,
            declined: None,
        },
        Case {
            name: "GROUP BY a foreign-key object with COUNT and SUM",
            sparql: "SELECT ?c (COUNT(?o) AS ?n) (SUM(?t) AS ?s) FROM <shop-sql:main> WHERE { ?o ex:customer ?c . ?o ex:total ?t } GROUP BY ?c",
            sql: &[r#"SELECT "t1"."id" AS "c0", COUNT("t0"."id") AS "c1", SUM("t0"."total") AS "c2", COUNT("t0"."total") AS "c3" FROM "shop"."orders" AS "t0" JOIN "shop"."customers" AS "t1" ON "t0"."customer_id" = "t1"."id" WHERE "t0"."id" IS NOT NULL AND "t0"."customer_id" IS NOT NULL AND "t0"."total" IS NOT NULL AND "t1"."id" IS NOT NULL GROUP BY "t1"."id""#],
            rows: &[
                "c=http://example.org/customer/1 n=2 s=104.50",
                "c=http://example.org/customer/2 n=1 s=42.00",
            ],
            routing: Routing::MustFire,
            declined: None,
        },
        // A canary pair: the key-only grouping is one grouped statement, and the
        // same grouping with a SELECT expression stays in the engine, which
        // evaluates the expression once per group (#1978); the lane pushes no
        // per-group BIND.
        Case {
            name: "GROUP BY a foreign-key object with COUNT",
            sparql: "SELECT ?c (COUNT(?o) AS ?n) FROM <shop-sql:main> WHERE { ?o ex:customer ?c } GROUP BY ?c",
            sql: &[r#"SELECT "t1"."id" AS "c0", COUNT("t0"."id") AS "c1" FROM "shop"."orders" AS "t0" JOIN "shop"."customers" AS "t1" ON "t0"."customer_id" = "t1"."id" WHERE "t0"."id" IS NOT NULL AND "t0"."customer_id" IS NOT NULL AND "t1"."id" IS NOT NULL GROUP BY "t1"."id""#],
            rows: &[
                "c=http://example.org/customer/1 n=2",
                "c=http://example.org/customer/2 n=1",
            ],
            routing: Routing::MustFire,
            declined: None,
        },
        Case {
            name: "a grouped SELECT expression stays in the engine",
            sparql: "SELECT ?c (COUNT(?o) AS ?n) (?n * 10 AS ?m) FROM <shop-sql:main> WHERE { ?o ex:customer ?c } GROUP BY ?c",
            sql: &[],
            rows: &[
                "c=http://example.org/customer/1 m=20 n=2",
                "c=http://example.org/customer/2 m=10 n=1",
            ],
            routing: Routing::MustNotFire,
            declined: None,
        },
        Case {
            name: "AVG pushes SUM and COUNT and divides in the engine",
            sparql: "SELECT ?c (AVG(?t) AS ?a) FROM <shop-sql:main> WHERE { ?o ex:customer ?c . ?o ex:total ?t } GROUP BY ?c",
            sql: &[r#"SELECT "t1"."id" AS "c0", SUM("t0"."total") AS "c1", COUNT("t0"."total") AS "c2" FROM "shop"."orders" AS "t0" JOIN "shop"."customers" AS "t1" ON "t0"."customer_id" = "t1"."id" WHERE "t0"."id" IS NOT NULL AND "t0"."customer_id" IS NOT NULL AND "t0"."total" IS NOT NULL AND "t1"."id" IS NOT NULL GROUP BY "t1"."id""#],
            rows: &[
                "a=42 c=http://example.org/customer/2",
                "a=52.25 c=http://example.org/customer/1",
            ],
            routing: Routing::MustFire,
            declined: None,
        },
        Case {
            name: "MIN and MAX come back as terms of the mapping's datatype",
            sparql: "SELECT (MIN(?t) AS ?lo) (MAX(?p) AS ?last) FROM <shop-sql:main> WHERE { ?o ex:total ?t . ?o ex:placed ?p }",
            sql: &[r#"SELECT MIN("t0"."total") AS "c0", MAX("t0"."placed") AS "c1" FROM "shop"."orders" AS "t0" WHERE "t0"."id" IS NOT NULL AND "t0"."total" IS NOT NULL AND "t0"."placed" IS NOT NULL"#],
            rows: &["last=2024-03-01 lo=5.00"],
            routing: Routing::MustFire,
            declined: None,
        },
        Case {
            name: "MIN and MAX of the same variable are two outputs of one column",
            sparql: "SELECT (MIN(?t) AS ?lo) (MAX(?t) AS ?hi) FROM <shop-sql:main> WHERE { ?o ex:total ?t }",
            sql: &[r#"SELECT MIN("t0"."total") AS "c0", MAX("t0"."total") AS "c1" FROM "shop"."orders" AS "t0" WHERE "t0"."id" IS NOT NULL AND "t0"."total" IS NOT NULL"#],
            rows: &["hi=99.50 lo=5.00"],
            routing: Routing::MustFire,
            declined: None,
        },
        Case {
            name: "MIN and MAX of the same variable per group",
            sparql: "SELECT ?c (MIN(?t) AS ?lo) (MAX(?t) AS ?hi) FROM <shop-sql:main> WHERE { ?o ex:customer ?c . ?o ex:total ?t } GROUP BY ?c",
            sql: &[r#"SELECT "t1"."id" AS "c0", MIN("t0"."total") AS "c1", MAX("t0"."total") AS "c2" FROM "shop"."orders" AS "t0" JOIN "shop"."customers" AS "t1" ON "t0"."customer_id" = "t1"."id" WHERE "t0"."id" IS NOT NULL AND "t0"."customer_id" IS NOT NULL AND "t0"."total" IS NOT NULL AND "t1"."id" IS NOT NULL GROUP BY "t1"."id""#],
            rows: &[
                "c=http://example.org/customer/1 hi=99.50 lo=5.00",
                "c=http://example.org/customer/2 hi=42.00 lo=42.00",
            ],
            routing: Routing::MustFire,
            declined: None,
        },
        Case {
            name: "a BIND the aggregates do not read leaves the grouped statement alone",
            sparql: "SELECT ?c (SUM(?t) AS ?s) FROM <shop-sql:main> WHERE { ?o ex:customer ?c . ?o ex:total ?t BIND(?t * 2 AS ?d) } GROUP BY ?c",
            sql: &[r#"SELECT "t1"."id" AS "c0", SUM("t0"."total") AS "c1", COUNT("t0"."total") AS "c2" FROM "shop"."orders" AS "t0" JOIN "shop"."customers" AS "t1" ON "t0"."customer_id" = "t1"."id" WHERE "t0"."id" IS NOT NULL AND "t0"."customer_id" IS NOT NULL AND "t0"."total" IS NOT NULL AND "t1"."id" IS NOT NULL GROUP BY "t1"."id""#],
            rows: &[
                "c=http://example.org/customer/1 s=104.50",
                "c=http://example.org/customer/2 s=42.00",
            ],
            routing: Routing::MustFire,
            declined: None,
        },
        Case {
            name: "an aggregate over a BIND variable declines",
            sparql: "SELECT ?c (SUM(?d) AS ?s) FROM <shop-sql:main> WHERE { ?o ex:customer ?c . ?o ex:total ?t BIND(?t * 2 AS ?d) } GROUP BY ?c",
            sql: &[],
            rows: &[
                "c=http://example.org/customer/1 s=209.00",
                "c=http://example.org/customer/2 s=84.00",
            ],
            routing: Routing::MustNotFire,
            declined: Some("aggregate over a variable without columns"),
        },
        Case {
            name: "a widened filter under an aggregate declines",
            sparql: "SELECT (COUNT(*) AS ?n) FROM <shop-sql:main> WHERE { ?c ex:name ?nm FILTER(STRSTARTS(?nm, \"A\")) }",
            sql: &[],
            rows: &["n=1"],
            routing: Routing::MustNotFire,
            declined: Some("residual filter under an aggregate"),
        },
        Case {
            name: "COUNT DISTINCT of a foreign-key object",
            sparql: "SELECT (COUNT(DISTINCT ?c) AS ?n) FROM <shop-sql:main> WHERE { ?o ex:customer ?c }",
            sql: &[r#"SELECT COUNT(DISTINCT "t1"."id") AS "c0" FROM "shop"."orders" AS "t0" JOIN "shop"."customers" AS "t1" ON "t0"."customer_id" = "t1"."id" WHERE "t0"."id" IS NOT NULL AND "t0"."customer_id" IS NOT NULL AND "t1"."id" IS NOT NULL"#],
            rows: &["n=2"],
            routing: Routing::MustFire,
            declined: None,
        },
        Case {
            name: "GROUP BY without aggregates is SELECT DISTINCT",
            sparql: "SELECT ?k FROM <shop-sql:main> WHERE { ?c ex:country ?k } GROUP BY ?k",
            sql: &[r#"SELECT DISTINCT "t0"."country" AS "c0" FROM "shop"."customers" AS "t0" WHERE "t0"."id" IS NOT NULL AND "t0"."country" IS NOT NULL"#],
            rows: &["k=UK", "k=US"],
            routing: Routing::MustFire,
            declined: None,
        },
        Case {
            // The database applies ORDER BY … LIMIT before the engine maps a
            // NULL sum to SPARQL's empty-sum identity of 0. Customer 1's orders
            // have no discount at all, so its sum is 0 and must sort ahead of
            // customer 2's -5.00 — but SQL has only NULL to order, and puts it
            // at one end. The grouped statement still pushes; the top-k does
            // not, and the engine picks k after decoding.
            name: "a top-k over SUM of a nullable variable keeps the ordering in the engine",
            sparql: "SELECT ?c (SUM(?d) AS ?s) FROM <shop-sql:main> WHERE { ?o ex:customer ?c OPTIONAL { ?o ex:discount ?d } } GROUP BY ?c ORDER BY ?s LIMIT 1",
            sql: &[r#"SELECT "t1"."id" AS "c0", SUM("t0"."discount") AS "c1", COUNT("t0"."discount") AS "c2" FROM "shop"."orders" AS "t0" JOIN "shop"."customers" AS "t1" ON "t0"."customer_id" = "t1"."id" WHERE "t0"."id" IS NOT NULL AND "t0"."customer_id" IS NOT NULL AND "t1"."id" IS NOT NULL GROUP BY "t1"."id""#],
            rows: &["c=http://example.org/customer/2 s=-5.00"],
            routing: Routing::MustFire,
            declined: None,
        },
        Case {
            name: "ORDER BY an aggregate with LIMIT pushes a top-k on the output",
            sparql: "SELECT ?c (COUNT(?o) AS ?n) FROM <shop-sql:main> WHERE { ?o ex:customer ?c } GROUP BY ?c ORDER BY DESC(?n) LIMIT 1",
            sql: &[r#"SELECT "t1"."id" AS "c0", COUNT("t0"."id") AS "c1" FROM "shop"."orders" AS "t0" JOIN "shop"."customers" AS "t1" ON "t0"."customer_id" = "t1"."id" WHERE "t0"."id" IS NOT NULL AND "t0"."customer_id" IS NOT NULL AND "t1"."id" IS NOT NULL GROUP BY "t1"."id" ORDER BY "c1" DESC LIMIT 1"#],
            rows: &["c=http://example.org/customer/1 n=2"],
            routing: Routing::MustFire,
            declined: None,
        },
        Case {
            // Every total is its own group, so the counts all tie.
            name: "a compound ORDER BY over an aggregate and a group key pushes a multi-key top-k",
            sparql: "SELECT ?t (COUNT(?o) AS ?n) FROM <shop-sql:main> WHERE { ?o ex:total ?t } GROUP BY ?t ORDER BY ?n ?t LIMIT 1",
            sql: &[r#"SELECT "t0"."total" AS "c0", COUNT("t0"."id") AS "c1" FROM "shop"."orders" AS "t0" WHERE "t0"."id" IS NOT NULL AND "t0"."total" IS NOT NULL GROUP BY "t0"."total" ORDER BY "c1" ASC, "t0"."total" ASC LIMIT 1"#],
            rows: &["n=1 t=5.00"],
            routing: Routing::MustFire,
            declined: None,
        },
        Case {
            name: "a secondary ORDER BY key over a template subject keeps LIMIT in the engine",
            sparql: "SELECT ?c (COUNT(?o) AS ?n) FROM <shop-sql:main> WHERE { ?o ex:customer ?c } GROUP BY ?c ORDER BY DESC(?n) ?c LIMIT 1",
            sql: &[r#"SELECT "t1"."id" AS "c0", COUNT("t0"."id") AS "c1" FROM "shop"."orders" AS "t0" JOIN "shop"."customers" AS "t1" ON "t0"."customer_id" = "t1"."id" WHERE "t0"."id" IS NOT NULL AND "t0"."customer_id" IS NOT NULL AND "t1"."id" IS NOT NULL GROUP BY "t1"."id""#],
            rows: &["c=http://example.org/customer/1 n=2"],
            routing: Routing::MustFire,
            declined: None,
        },
        // A HAVING comparing COUNT or an exact SUM with a constant goes
        // with the statement (the engine's HAVING still runs above it); a
        // top-k may then follow it. One over an AVG, divided in the engine,
        // stays there and keeps the LIMIT with it.
        Case {
            name: "HAVING filters the groups in the database",
            sparql: "SELECT ?c (COUNT(?o) AS ?n) FROM <shop-sql:main> WHERE { ?o ex:customer ?c } GROUP BY ?c HAVING (COUNT(?o) > 1) LIMIT 5",
            sql: &[r#"SELECT "t1"."id" AS "c0", COUNT("t0"."id") AS "c1" FROM "shop"."orders" AS "t0" JOIN "shop"."customers" AS "t1" ON "t0"."customer_id" = "t1"."id" WHERE "t0"."id" IS NOT NULL AND "t0"."customer_id" IS NOT NULL AND "t1"."id" IS NOT NULL GROUP BY "t1"."id" HAVING COUNT("t0"."id") > 1"#],
            rows: &["c=http://example.org/customer/1 n=2"],
            routing: Routing::MustFire,
            declined: None,
        },
        Case {
            name: "HAVING over a SUM and a COUNT pushes with a top-k",
            sparql: "SELECT ?c (SUM(?t) AS ?s) FROM <shop-sql:main> WHERE { ?o ex:customer ?c ; ex:total ?t } GROUP BY ?c HAVING (SUM(?t) > 10 && COUNT(?o) >= 1) ORDER BY DESC(?s) LIMIT 1",
            sql: &[r#"SELECT "t1"."id" AS "c0", SUM("t0"."total") AS "c1", COUNT("t0"."total") AS "c2", COUNT("t0"."id") AS "c3" FROM "shop"."orders" AS "t0" JOIN "shop"."customers" AS "t1" ON "t0"."customer_id" = "t1"."id" WHERE "t0"."id" IS NOT NULL AND "t0"."customer_id" IS NOT NULL AND "t0"."total" IS NOT NULL AND "t1"."id" IS NOT NULL GROUP BY "t1"."id" HAVING (SUM("t0"."total") > 10) AND (COUNT("t0"."id") >= 1) ORDER BY "c1" DESC LIMIT 1"#],
            rows: &[
                "c=http://example.org/customer/1 s=104.50",
            ],
            routing: Routing::MustFire,
            declined: None,
        },
        Case {
            name: "HAVING over an AVG stays in the engine with the LIMIT",
            sparql: "SELECT ?c (COUNT(?o) AS ?n) FROM <shop-sql:main> WHERE { ?o ex:customer ?c ; ex:total ?t } GROUP BY ?c HAVING (AVG(?t) > 30) ORDER BY DESC(?n) LIMIT 1",
            sql: &[r#"SELECT "t1"."id" AS "c0", COUNT("t0"."id") AS "c1", SUM("t0"."total") AS "c2", COUNT("t0"."total") AS "c3" FROM "shop"."orders" AS "t0" JOIN "shop"."customers" AS "t1" ON "t0"."customer_id" = "t1"."id" WHERE "t0"."id" IS NOT NULL AND "t0"."customer_id" IS NOT NULL AND "t0"."total" IS NOT NULL AND "t1"."id" IS NOT NULL GROUP BY "t1"."id""#],
            rows: &[
                "c=http://example.org/customer/1 n=2",
            ],
            routing: Routing::MustFire,
            declined: None,
        },
        Case {
            // SQL's SUM over a group NULL throughout is NULL, and no HAVING
            // comparison keeps a NULL, where SPARQL's empty sum is 0 and
            // `>= 0` does: the HAVING stays in the engine, above the
            // grouped statement.
            name: "HAVING over SUM of a nullable variable stays in the engine",
            sparql: "SELECT ?c (SUM(?d) AS ?s) FROM <shop-sql:main> WHERE { ?o ex:customer ?c OPTIONAL { ?o ex:discount ?d } } GROUP BY ?c HAVING (SUM(?d) >= 0)",
            sql: &[r#"SELECT "t1"."id" AS "c0", SUM("t0"."discount") AS "c1", COUNT("t0"."discount") AS "c2" FROM "shop"."orders" AS "t0" JOIN "shop"."customers" AS "t1" ON "t0"."customer_id" = "t1"."id" WHERE "t0"."id" IS NOT NULL AND "t0"."customer_id" IS NOT NULL AND "t1"."id" IS NOT NULL GROUP BY "t1"."id""#],
            rows: &["c=http://example.org/customer/1 s=0"],
            routing: Routing::MustFire,
            declined: None,
        },
        Case {
            name: "HAVING under NOT over SUM of a nullable variable stays in the engine",
            sparql: "SELECT ?c (SUM(?d) AS ?s) FROM <shop-sql:main> WHERE { ?o ex:customer ?c OPTIONAL { ?o ex:discount ?d } } GROUP BY ?c HAVING (!(SUM(?d) < 0))",
            sql: &[r#"SELECT "t1"."id" AS "c0", SUM("t0"."discount") AS "c1", COUNT("t0"."discount") AS "c2" FROM "shop"."orders" AS "t0" JOIN "shop"."customers" AS "t1" ON "t0"."customer_id" = "t1"."id" WHERE "t0"."id" IS NOT NULL AND "t0"."customer_id" IS NOT NULL AND "t1"."id" IS NOT NULL GROUP BY "t1"."id""#],
            rows: &["c=http://example.org/customer/1 s=0"],
            routing: Routing::MustFire,
            declined: None,
        },
        Case {
            // The fast path returns before the generic tail applies the
            // DISTINCT over a projection narrower than the outputs.
            name: "SELECT DISTINCT over a narrower projection of a grouped statement declines",
            sparql: "SELECT DISTINCT (COUNT(*) AS ?n) FROM <shop-sql:main> WHERE { ?o ex:total ?t } GROUP BY ?o",
            sql: &[],
            rows: &["n=1"],
            routing: Routing::MustNotFire,
            declined: None,
        },
        Case {
            name: "an optional member counts only bound values",
            sparql: "SELECT (COUNT(?k) AS ?n) (COUNT(*) AS ?all) FROM <shop-sql:main> WHERE { ?c ex:name ?x OPTIONAL { ?c ex:country ?k } }",
            sql: &[r#"SELECT COUNT("t0"."country") AS "c0", COUNT(*) AS "c1" FROM "shop"."customers" AS "t0" WHERE "t0"."id" IS NOT NULL AND "t0"."name" IS NOT NULL"#],
            rows: &["all=3 n=2"],
            routing: Routing::MustFire,
            declined: None,
        },
        Case {
            name: "a residual filter under an aggregate declines",
            sparql: "SELECT (COUNT(*) AS ?n) FROM <shop-sql:main> WHERE { ?c ex:name ?x FILTER(REGEX(?x, \"a$\")) }",
            sql: &[],
            rows: &["n=1"],
            routing: Routing::MustNotFire,
            declined: Some("residual filter under an aggregate"),
        },
    ]
}

/// Grouped queries over a SQL block are one grouped statement; each shape
/// is pinned like the join layer's, and replayed against the per-scan lane.
#[tokio::test]
async fn grouped_queries_send_one_grouped_statement() {
    let _lock = KILL_SWITCH.lock().await;
    let (server, fluree) = setup().await;
    let cases = aggregate_cases();
    let (store, tracing_guard) = span_capture::init_test_tracing();
    set_fast_paths_disabled(false);
    let mut failures: Vec<String> = Vec::new();
    let mut lane_rows: Vec<Vec<String>> = Vec::new();
    for c in &cases {
        let before_events = store.find_events("fast-path outcome").len();
        let before_declines = store.find_events("sql aggregate pushdown declined").len();
        let before_stmts = block_statements(&server).await.len();
        let rows = rows_of(&query(&fluree, &format!("{PREFIX}{}", c.sparql)).await);
        let proceeded = proceeded_sites(&store, before_events);
        let declined: Vec<String> = store.find_events("sql aggregate pushdown declined")
            [before_declines..]
            .iter()
            .filter_map(|e| e.fields.get("why").cloned())
            .collect();
        let sent: Vec<String> = block_statements(&server).await[before_stmts..].to_vec();
        let expected: Vec<String> = c.rows.iter().map(|s| (*s).to_string()).collect();
        if rows != expected {
            failures.push(format!(
                "{}: lane rows {rows:?}, expected {expected:?}",
                c.name
            ));
        }
        match c.routing {
            Routing::MustFire => {
                if !proceeded.iter().any(|s| s == AGG_SITE) {
                    failures.push(format!(
                        "{}: expected `{AGG_SITE}` to proceed [proceeded: {proceeded:?}, declined: {declined:?}]",
                        c.name
                    ));
                }
            }
            Routing::MustNotFire => {
                if proceeded.iter().any(|s| s == AGG_SITE) {
                    failures.push(format!(
                        "{}: `{AGG_SITE}` proceeded on a declined shape",
                        c.name
                    ));
                }
                if let Some(why) = c.declined {
                    if !declined.iter().any(|d| d == why) {
                        failures.push(format!(
                            "{}: expected decline `{why}`, got {declined:?}",
                            c.name
                        ));
                    }
                }
            }
        }
        if !c.sql.is_empty() {
            if sent != c.sql {
                failures.push(format!(
                    "{}: statements sent {sent:#?}\nexpected exactly:\n{}",
                    c.name,
                    c.sql.join("\n")
                ));
            }
        } else if sent
            .iter()
            .any(|s| s.contains("GROUP BY") || s.contains("COUNT("))
        {
            failures.push(format!(
                "{}: unexpected grouped statement {sent:#?}",
                c.name
            ));
        }
        lane_rows.push(rows);
    }
    drop(tracing_guard);

    set_fast_paths_disabled(true);
    for (i, c) in cases.iter().enumerate() {
        let rows = rows_of(&query(&fluree, &format!("{PREFIX}{}", c.sparql)).await);
        if rows != lane_rows[i] {
            failures.push(format!(
                "{}: scan lane rows {rows:?} differ from lane rows {:?}",
                c.name, lane_rows[i]
            ));
        }
    }
    set_fast_paths_disabled(false);
    assert!(failures.is_empty(), "\n{}", failures.join("\n\n"));
}

const TEXT_AMOUNT_R2RML: &str = r#"
    @prefix rr: <http://www.w3.org/ns/r2rml#> .
    @prefix xsd: <http://www.w3.org/2001/XMLSchema#> .
    @prefix ex: <http://example.org/> .

    <http://example.org/mapping#Entry>
        a rr:TriplesMap ;
        rr:logicalTable [ rr:tableName "shop.entries" ] ;
        rr:subjectMap [ rr:template "http://example.org/entry/{id}" ] ;
        rr:predicateObjectMap [
            rr:predicate ex:amount ;
            rr:objectMap [ rr:column "amount" ; rr:datatype xsd:decimal ]
        ] .
"#;

/// A numeric datatype over a text column (a SQLite `NUMERIC` the bridge
/// reports as varchar): the lane declines the SUM, and every path below it
/// must still parse the text as the generic pipeline does.
#[tokio::test]
async fn text_typed_numeric_columns_sum_the_same_on_every_path() {
    let _lock = KILL_SWITCH.lock().await;
    let server = FakeSql::new()
        .table(Table::new(
            "shop.entries",
            &[("id", "bigint"), ("amount", "varchar")],
            vec![
                vec![json!(1), json!("99.50")],
                vec![json!(2), json!("5")],
                vec![json!(3), Value::Null],
            ],
        ))
        .mount()
        .await;
    let fluree = FlureeBuilder::memory().build_memory();
    fluree
        .create_sql_graph_source(SqlCreateConfig::new(
            "entries-sql",
            server.uri(),
            TEXT_AMOUNT_R2RML,
        ))
        .await
        .expect("create");
    let sparql = "PREFIX ex: <http://example.org/>\nSELECT (SUM(?a) AS ?s) (COUNT(?a) AS ?n) FROM <entries-sql:main> WHERE { ?e ex:amount ?a }";
    set_fast_paths_disabled(true);
    let scan = rows_of(&query(&fluree, sparql).await);
    set_fast_paths_disabled(false);
    let fast = rows_of(&query(&fluree, sparql).await);
    assert_eq!(scan, vec!["n=2 s=104.50"]);
    assert_eq!(fast, scan, "fast paths disagree with the scan lane");
}

/// A tracked query reports every statement the lane sent, in order, so a
/// caller can see what ran remotely without reading the server log.
#[tokio::test]
async fn tracked_queries_report_the_statements_sent() {
    let _lock = KILL_SWITCH.lock().await;
    let (_server, fluree) = setup().await;
    set_fast_paths_disabled(false);
    let response = fluree
        .query_from()
        .sparql(&format!(
            "{PREFIX}SELECT ?o ?n FROM <shop-sql:main> WHERE {{ ?o ex:customer ?c . ?c ex:name ?n }}"
        ))
        .execute_tracked()
        .await
        .unwrap_or_else(|e| panic!("tracked query failed: {}", e.error));
    let sent: Vec<(String, String)> = response
        .sql
        .unwrap_or_default()
        .into_iter()
        .map(|s| (s.source, s.sql))
        .collect();
    assert_eq!(
        sent,
        vec![(
            "shop-sql:main".to_string(),
            r#"SELECT "t0"."id" AS "c0", "t1"."id" AS "c1", "t1"."name" AS "c2" FROM "shop"."orders" AS "t0" JOIN "shop"."customers" AS "t1" ON "t0"."customer_id" = "t1"."id" WHERE "t0"."id" IS NOT NULL AND "t0"."customer_id" IS NOT NULL AND "t1"."id" IS NOT NULL AND "t1"."name" IS NOT NULL"#.to_string()
        )]
    );

    // A query the lane never ran reports nothing.
    let response = fluree
        .query_from()
        .sparql(&format!(
            "{PREFIX}SELECT ?p ?v FROM <shop-sql:main> WHERE {{ <http://example.org/customer/1> ?p ?v }}"
        ))
        .execute_tracked()
        .await
        .unwrap_or_else(|e| panic!("tracked query failed: {}", e.error));
    assert!(response.sql.is_none(), "{:?}", response.sql);
}

// ---------------------------------------------------------------------------
// Live differential: every case replayed against real databases
// ---------------------------------------------------------------------------
//
// The fake endpoint pins the statements; only a database can confirm those
// statements return the rows the per-scan lane returns *and* the rows the
// fake pinned. Each backend below runs behind `fluree-sql-bridge`, seeded
// through the bridge itself. The base tables carry exactly the fake's rows,
// so the fake's expected rows hold here too; `words`, `tags` and `events`
// carry the values on which dialects disagree (collation, zones) for the
// dialect cases in `live_cases`. Gated on the backend's URL variable; CI's
// bridge job sets all three.

/// A database behind the bridge, with the fixture in its own types.
struct LiveBackend {
    dialect: SqlDialect,
    /// Environment variable carrying the bridge URL.
    url_var: &'static str,
    seed: &'static [&'static str],
    /// Grouped cases the aggregate lane must decline here because a fixture
    /// column reaches the bridge as a type it cannot fold exactly.
    declines: &'static [&'static str],
}

const CUSTOMER_ROWS: &str =
    "INSERT INTO customers VALUES (1, 'Ada', 'UK'), (2, 'Bo', NULL), (3, 'Cy', 'US')";
/// `words` holds strings a case-folding collation equates (`Ada`/`ada`), a
/// padding one equates (`Bo`/`Bo `), and one a locale sorts among the ASCII
/// letters (`Émile`, which code-point order puts last).
const PROFILE_ROWS: &str =
    "INSERT INTO profiles VALUES (1, 'ada@example.org'), (3, 'cy@example.org')";
const PEOPLE_ROWS: &str = "INSERT INTO people VALUES (1, 'staff', 'Ada'), (2, 'guest', 'Bo'), (3, 'staff', 'Cy'), (4, NULL, 'Di')";
const WORD_ROWS: &str = "INSERT INTO words VALUES (1, 'Ada', 3), (2, 'ada', 3), (3, 'Bo', 2), (4, 'Bo ', 3), (5, 'Émile', 5)";
/// `tags` is keyed by a string column, so its subjects are minted from
/// values a collation would merge.
const TAG_ROWS: &str = "INSERT INTO tags VALUES ('Ada', 1), ('ada', 2), ('Bo ', 3)";

const SQLITE: LiveBackend = LiveBackend {
    dialect: SqlDialect::Sqlite,
    url_var: "FLUREE_SQL_BRIDGE_URL",
    seed: &[
        "DROP TABLE IF EXISTS customers",
        "DROP TABLE IF EXISTS orders",
        "DROP TABLE IF EXISTS words",
        "DROP TABLE IF EXISTS tags",
        "DROP TABLE IF EXISTS events",
        "DROP TABLE IF EXISTS profiles",
        "DROP TABLE IF EXISTS people",
        "DROP TABLE IF EXISTS notes",
        "DROP TABLE IF EXISTS shipments",
        "DROP TABLE IF EXISTS memos",
        "DROP TABLE IF EXISTS pointers",
        "CREATE TABLE customers (id INTEGER, name TEXT, country TEXT)",
        "CREATE TABLE profiles (id INTEGER, email TEXT)",
        "CREATE TABLE people (id INTEGER, kind TEXT, name TEXT)",
        "CREATE TABLE orders (id INTEGER, customer_id INTEGER, total NUMERIC, placed DATE, shipped TIMESTAMP, updated TIMESTAMP, discount NUMERIC)",
        "CREATE TABLE words (id INTEGER, word TEXT, len INTEGER)",
        "CREATE TABLE tags (tag TEXT, n INTEGER)",
        "CREATE TABLE events (id INTEGER, at_tz TIMESTAMP, at_local TIMESTAMP)",
        "CREATE TABLE notes (id INTEGER, order_ref TEXT, body TEXT)",
        "CREATE TABLE shipments (order_no INTEGER, carrier TEXT)",
        "CREATE TABLE memos (id INTEGER, order_ref TEXT, body TEXT)",
        "CREATE TABLE pointers (id INTEGER, ref TEXT)",
        CUSTOMER_ROWS,
        PROFILE_ROWS,
        PEOPLE_ROWS,
        "INSERT INTO orders VALUES \
            (10, 1, 99.50, '2024-01-05', '2024-01-06 09:30:00', '2024-01-06 09:30:00', NULL), \
            (11, 1, 5.00, '2024-02-01', '2024-02-02 18:00:00', '2024-02-02 18:00:00', NULL), \
            (12, 2, 42.00, '2024-03-01', NULL, NULL, -5.00), \
            (13, NULL, 7.00, NULL, NULL, NULL, NULL)",
        WORD_ROWS,
        TAG_ROWS,
        "INSERT INTO events VALUES (1, '2024-01-10 03:00:00', '2024-01-10 03:00:00'), (2, '2024-01-09 21:00:00', '2024-01-09 21:00:00')",
        "INSERT INTO notes VALUES (1, '10', 'gift wrap'), (2, '12', 'call first')",
        "INSERT INTO shipments VALUES (10, 'UPS'), (12, 'DHL')",
        "INSERT INTO memos VALUES (1, '10', 'gift wrap'), (2, '10-note', 'wrapped'), (3, '12', 'call first')",
        "INSERT INTO pointers VALUES (1, '10'), (2, '10-note')",
    ],
    // SQLite's `NUMERIC` reaches the bridge as text or double, so a SUM/AVG
    // over it declines (its datatype is decimal).
    declines: &[
        "GROUP BY a foreign-key object with COUNT and SUM",
        "AVG pushes SUM and COUNT and divides in the engine",
        "a grouped sub-select sums in the database and finalizes in the engine",
    ],
};

/// Zoned values are inserted with an explicit offset so the server's own
/// zone (deliberately not UTC in CI) cannot leak into the fixture.
const POSTGRES: LiveBackend = LiveBackend {
    dialect: SqlDialect::Postgres,
    url_var: "FLUREE_SQL_BRIDGE_POSTGRES_URL",
    seed: &[
        "DROP TABLE IF EXISTS customers",
        "DROP TABLE IF EXISTS orders",
        "DROP TABLE IF EXISTS words",
        "DROP TABLE IF EXISTS tags",
        "DROP TABLE IF EXISTS events",
        "DROP TABLE IF EXISTS profiles",
        "DROP TABLE IF EXISTS people",
        "DROP TABLE IF EXISTS notes",
        "DROP TABLE IF EXISTS shipments",
        "DROP TABLE IF EXISTS memos",
        "DROP TABLE IF EXISTS pointers",
        "CREATE TABLE customers (id BIGINT, name TEXT, country TEXT)",
        "CREATE TABLE profiles (id BIGINT, email TEXT)",
        "CREATE TABLE people (id BIGINT, kind TEXT, name TEXT)",
        "CREATE TABLE orders (id BIGINT, customer_id BIGINT, total NUMERIC(10,2), placed DATE, shipped TIMESTAMPTZ, updated TIMESTAMP, discount NUMERIC(10,2))",
        "CREATE TABLE words (id BIGINT, word TEXT, len INTEGER)",
        "CREATE TABLE tags (tag TEXT, n INTEGER)",
        "CREATE TABLE events (id BIGINT, at_tz TIMESTAMPTZ, at_local TIMESTAMP)",
        "CREATE TABLE notes (id BIGINT, order_ref TEXT, body TEXT)",
        "CREATE TABLE shipments (order_no BIGINT, carrier TEXT)",
        "CREATE TABLE memos (id BIGINT, order_ref TEXT, body TEXT)",
        "CREATE TABLE pointers (id BIGINT, ref TEXT)",
        CUSTOMER_ROWS,
        PROFILE_ROWS,
        PEOPLE_ROWS,
        "INSERT INTO orders VALUES \
            (10, 1, 99.50, '2024-01-05', '2024-01-06 09:30:00+00:00', '2024-01-06 09:30:00', NULL), \
            (11, 1, 5.00, '2024-02-01', '2024-02-02 18:00:00+00:00', '2024-02-02 18:00:00', NULL), \
            (12, 2, 42.00, '2024-03-01', NULL, NULL, -5.00), \
            (13, NULL, 7.00, NULL, NULL, NULL, NULL)",
        WORD_ROWS,
        TAG_ROWS,
        "INSERT INTO events VALUES (1, '2024-01-10 03:00:00+00:00', '2024-01-10 03:00:00'), (2, '2024-01-09 21:00:00+00:00', '2024-01-09 21:00:00')",
        "INSERT INTO notes VALUES (1, '10', 'gift wrap'), (2, '12', 'call first')",
        "INSERT INTO shipments VALUES (10, 'UPS'), (12, 'DHL')",
        "INSERT INTO memos VALUES (1, '10', 'gift wrap'), (2, '10-note', 'wrapped'), (3, '12', 'call first')",
        "INSERT INTO pointers VALUES (1, '10'), (2, '10-note')",
    ],
    declines: &[],
};

const MYSQL: LiveBackend = LiveBackend {
    dialect: SqlDialect::Mysql,
    url_var: "FLUREE_SQL_BRIDGE_MYSQL_URL",
    seed: &[
        "DROP TABLE IF EXISTS customers",
        "DROP TABLE IF EXISTS orders",
        "DROP TABLE IF EXISTS words",
        "DROP TABLE IF EXISTS tags",
        "DROP TABLE IF EXISTS events",
        "DROP TABLE IF EXISTS profiles",
        "DROP TABLE IF EXISTS people",
        "DROP TABLE IF EXISTS notes",
        "DROP TABLE IF EXISTS shipments",
        "DROP TABLE IF EXISTS memos",
        "DROP TABLE IF EXISTS pointers",
        "CREATE TABLE customers (id BIGINT, name VARCHAR(64), country VARCHAR(64))",
        "CREATE TABLE profiles (id BIGINT, email VARCHAR(64))",
        "CREATE TABLE people (id BIGINT, kind VARCHAR(64), name VARCHAR(64))",
        "CREATE TABLE orders (id BIGINT, customer_id BIGINT, total DECIMAL(10,2), placed DATE, shipped TIMESTAMP NULL, updated DATETIME, discount DECIMAL(10,2))",
        "CREATE TABLE words (id BIGINT, word VARCHAR(64), len INT)",
        "CREATE TABLE tags (tag VARCHAR(64), n INT)",
        "CREATE TABLE events (id BIGINT, at_tz TIMESTAMP NULL, at_local DATETIME)",
        "CREATE TABLE notes (id BIGINT, order_ref VARCHAR(64), body VARCHAR(64))",
        "CREATE TABLE shipments (order_no BIGINT, carrier VARCHAR(64))",
        "CREATE TABLE memos (id BIGINT, order_ref VARCHAR(64), body VARCHAR(64))",
        "CREATE TABLE pointers (id BIGINT, ref VARCHAR(64))",
        CUSTOMER_ROWS,
        PROFILE_ROWS,
        PEOPLE_ROWS,
        "INSERT INTO orders VALUES \
            (10, 1, 99.50, '2024-01-05', '2024-01-06 09:30:00+00:00', '2024-01-06 09:30:00', NULL), \
            (11, 1, 5.00, '2024-02-01', '2024-02-02 18:00:00+00:00', '2024-02-02 18:00:00', NULL), \
            (12, 2, 42.00, '2024-03-01', NULL, NULL, -5.00), \
            (13, NULL, 7.00, NULL, NULL, NULL, NULL)",
        WORD_ROWS,
        TAG_ROWS,
        "INSERT INTO events VALUES (1, '2024-01-10 03:00:00+00:00', '2024-01-10 03:00:00'), (2, '2024-01-09 21:00:00+00:00', '2024-01-09 21:00:00')",
        "INSERT INTO notes VALUES (1, '10', 'gift wrap'), (2, '12', 'call first')",
        "INSERT INTO shipments VALUES (10, 'UPS'), (12, 'DHL')",
        "INSERT INTO memos VALUES (1, '10', 'gift wrap'), (2, '10-note', 'wrapped'), (3, '12', 'call first')",
        "INSERT INTO pointers VALUES (1, '10'), (2, '10-note')",
    ],
    // A union entity's statement needs a `SELECT DISTINCT` over string
    // columns to answer with set semantics (its maps can mint one subject).
    // MySQL's default collations fold case and accents, so that DISTINCT
    // could merge two distinct values ('Ada' and 'ada'): the lane declines to
    // the per-scan lane ("repeated solutions the statement cannot remove
    // exactly"), whose rows these cases still check. The same rule as the
    // live case "DISTINCT over strings runs in the engine where the database
    // folds case".
    declines: &[
        "a predicate two maps provide unions the resolutions at the node",
        "maps with different subjects providing a predicate union their accesses",
        "a filter on a union variable pushes on the union's column",
        "a top-k on a union variable pushes its LIMIT",
        "a foreign key into a union entity joins the parent's columns",
        "a foreign key into a partitioned union entity keeps its other parts",
    ],
};

/// Maps over the dialect tables, appended to the shop mapping for live runs.
///
/// `tags` references `words` on `word`, which is not the word's subject
/// column, so the registration probe checks `(id, word)` together and proves
/// `id` alone unique for no map; the declared key does.
const LIVE_R2RML: &str = r#"
    @prefix f: <https://ns.flur.ee/db#> .

    <http://example.org/mapping#Word>
        a rr:TriplesMap ;
        rr:logicalTable [ rr:tableName "words" ; f:key ( "id" ) ] ;
        rr:subjectMap [ rr:template "http://example.org/word/{id}" ; rr:class ex:Word ] ;
        rr:predicateObjectMap [ rr:predicate ex:word ; rr:objectMap [ rr:column "word" ] ] ;
        rr:predicateObjectMap [ rr:predicate ex:len ; rr:objectMap [ rr:column "len" ] ] .

    <http://example.org/mapping#Tag>
        a rr:TriplesMap ;
        rr:logicalTable [ rr:tableName "tags" ] ;
        rr:subjectMap [ rr:template "http://example.org/tag/{tag}" ; rr:class ex:Tag ] ;
        rr:predicateObjectMap [ rr:predicate ex:n ; rr:objectMap [ rr:column "n" ] ] ;
        rr:predicateObjectMap [
            rr:predicate ex:wordOf ;
            rr:objectMap [
                rr:parentTriplesMap <http://example.org/mapping#Word> ;
                rr:joinCondition [ rr:child "tag" ; rr:parent "word" ]
            ]
        ] .

    <http://example.org/mapping#Event>
        a rr:TriplesMap ;
        rr:logicalTable [ rr:tableName "events" ] ;
        rr:subjectMap [ rr:template "http://example.org/event/{id}" ; rr:class ex:Event ] ;
        rr:predicateObjectMap [
            rr:predicate ex:at ;
            rr:objectMap [ rr:column "at_tz" ; rr:datatype xsd:dateTime ]
        ] ;
        rr:predicateObjectMap [
            rr:predicate ex:atLocal ;
            rr:objectMap [ rr:column "at_local" ; rr:datatype xsd:dateTime ]
        ] .
"#;

/// What the statements the lane sent must look like on one backend.
enum Sent {
    /// Some statement carries this fragment.
    Contains(&'static str),
    /// No statement carries this fragment (the shape ran in the engine).
    Lacks(&'static str),
    /// The lane sent nothing: the whole query ran through the per-scan lane.
    Nothing,
}

/// A case whose answer depends on the database's string, time or numeric
/// semantics. The lane must fire on every backend unless `sent` says
/// `Nothing`; `sent` pins *how* per backend, and `rows` pins the SPARQL
/// answer (bytes, code points, instants, lexical forms) on all of them.
struct LiveCase {
    name: &'static str,
    sparql: &'static str,
    rows: &'static [&'static str],
    /// Backends the case runs on; empty = all.
    only: &'static [SqlDialect],
    sent: &'static [(SqlDialect, Sent)],
}

/// Live cases the per-scan lane cannot answer (it has no column-derived
/// classes), so their rows are pinned without the oracle.
const LANE_ONLY_LIVE: &[&str] = &["a column-derived class constrains the column"];

fn live_cases() -> Vec<LiveCase> {
    use SqlDialect::{Mysql, Postgres, Sqlite};
    vec![
        LiveCase {
            name: "string equality compares bytes",
            sparql: "SELECT ?w FROM <shop-live:main> WHERE { ?x ex:word ?w FILTER(?w = \"ada\") }",
            rows: &["w=ada"],
            only: &[],
            sent: &[(Mysql, Sent::Contains("= BINARY 'ada'"))],
        },
        LiveCase {
            name: "string equality does not pad",
            sparql: "SELECT ?w FROM <shop-live:main> WHERE { ?x ex:word ?w FILTER(?w = \"Bo\") }",
            rows: &["w=Bo"],
            only: &[],
            sent: &[(Mysql, Sent::Contains("= BINARY 'Bo'"))],
        },
        LiveCase {
            name: "IN list compares bytes",
            sparql: "SELECT ?w FROM <shop-live:main> WHERE { ?x ex:word ?w FILTER(?w IN (\"ada\", \"Bo\")) }",
            rows: &["w=Bo", "w=ada"],
            only: &[],
            sent: &[(Mysql, Sent::Contains("IN (BINARY 'ada', BINARY 'Bo')"))],
        },
        LiveCase {
            name: "a constant subject on a string key compares bytes",
            sparql: "SELECT ?n FROM <shop-live:main> WHERE { <http://example.org/tag/ada> ex:n ?n }",
            rows: &["n=2"],
            only: &[],
            sent: &[(Mysql, Sent::Contains("= BINARY 'ada'"))],
        },
        LiveCase {
            name: "a key set on a string key compares bytes",
            sparql: "SELECT ?t ?n FROM <shop-live:main> WHERE { VALUES ?t { <http://example.org/tag/ada> <http://example.org/tag/Bo%20> } ?t ex:n ?n }",
            rows: &[
                "n=2 t=http://example.org/tag/ada",
                "n=3 t=http://example.org/tag/Bo%20",
            ],
            only: &[],
            sent: &[(Mysql, Sent::Contains("BINARY 'ada'"))],
        },
        LiveCase {
            name: "a string join compares bytes",
            sparql: "SELECT ?t ?l FROM <shop-live:main> WHERE { ?t ex:wordOf ?w . ?w ex:len ?l }",
            rows: &[
                "l=3 t=http://example.org/tag/Ada",
                "l=3 t=http://example.org/tag/Bo%20",
                "l=3 t=http://example.org/tag/ada",
            ],
            only: &[],
            sent: &[(Mysql, Sent::Contains("= BINARY `t"))],
        },
        LiveCase {
            name: "DISTINCT over strings runs in the engine where the database folds case",
            sparql: "SELECT DISTINCT ?w FROM <shop-live:main> WHERE { ?x ex:word ?w }",
            rows: &["w=Ada", "w=Bo", "w=Bo ", "w=ada", "w=Émile"],
            only: &[],
            sent: &[
                (Sqlite, Sent::Contains("SELECT DISTINCT")),
                (Postgres, Sent::Contains("SELECT DISTINCT")),
                (Mysql, Sent::Lacks("DISTINCT")),
            ],
        },
        LiveCase {
            name: "GROUP BY a string runs in the engine where the database folds case",
            sparql: "SELECT ?w (COUNT(*) AS ?c) FROM <shop-live:main> WHERE { ?x ex:word ?w } GROUP BY ?w",
            rows: &[
                "c=1 w=Ada",
                "c=1 w=Bo",
                "c=1 w=Bo ",
                "c=1 w=ada",
                "c=1 w=Émile",
            ],
            only: &[],
            sent: &[
                (Sqlite, Sent::Contains("GROUP BY")),
                (Postgres, Sent::Contains("GROUP BY")),
                (Mysql, Sent::Nothing),
            ],
        },
        LiveCase {
            name: "COUNT DISTINCT of strings runs in the engine where the database folds case",
            sparql: "SELECT (COUNT(DISTINCT ?w) AS ?c) FROM <shop-live:main> WHERE { ?x ex:word ?w }",
            rows: &["c=5"],
            only: &[],
            sent: &[
                (Sqlite, Sent::Contains("COUNT(DISTINCT")),
                (Postgres, Sent::Contains("COUNT(DISTINCT")),
                (Mysql, Sent::Lacks("COUNT(DISTINCT")),
            ],
        },
        LiveCase {
            name: "string ORDER BY LIMIT pushes a top-k only under code-point order",
            sparql: "SELECT ?w FROM <shop-live:main> WHERE { ?x ex:word ?w } ORDER BY ?w LIMIT 2",
            rows: &["w=Ada", "w=Bo"],
            only: &[],
            sent: &[
                (Sqlite, Sent::Contains("ORDER BY")),
                (Postgres, Sent::Lacks("ORDER BY")),
                (Mysql, Sent::Lacks("ORDER BY")),
            ],
        },
        LiveCase {
            name: "string ORDER BY DESC LIMIT pushes a top-k only under code-point order",
            sparql: "SELECT ?w FROM <shop-live:main> WHERE { ?x ex:word ?w } ORDER BY DESC(?w) LIMIT 2",
            rows: &["w=ada", "w=Émile"],
            only: &[],
            sent: &[
                (Sqlite, Sent::Contains("ORDER BY")),
                (Postgres, Sent::Lacks("ORDER BY")),
                (Mysql, Sent::Lacks("ORDER BY")),
            ],
        },
        LiveCase {
            name: "MIN of strings runs in the engine where order is a collation",
            sparql: "SELECT (MIN(?w) AS ?lo) FROM <shop-live:main> WHERE { ?x ex:word ?w }",
            rows: &["lo=Ada"],
            only: &[],
            sent: &[
                (Sqlite, Sent::Contains("MIN(")),
                (Postgres, Sent::Lacks("MIN(")),
                (Mysql, Sent::Lacks("MIN(")),
            ],
        },
        LiveCase {
            name: "MAX of strings runs in the engine where order is a collation",
            sparql: "SELECT (MAX(?w) AS ?hi) FROM <shop-live:main> WHERE { ?x ex:word ?w }",
            rows: &["hi=Émile"],
            only: &[],
            sent: &[
                (Sqlite, Sent::Contains("MAX(")),
                (Postgres, Sent::Lacks("MAX(")),
                (Mysql, Sent::Lacks("MAX(")),
            ],
        },
        // The servers run in a zone five hours behind UTC in CI. A literal
        // that lost its zone would move by that much, which is why the
        // fixture's instants sit within five hours of the boundary.
        LiveCase {
            name: "a zoned filter compares the instant whatever the server's zone",
            sparql: "SELECT ?e FROM <shop-live:main> WHERE { ?e ex:at ?t FILTER(?t > \"2024-01-10T00:00:00Z\"^^xsd:dateTime) }",
            rows: &["e=http://example.org/event/1"],
            only: &[Postgres, Mysql],
            sent: &[
                (
                    Postgres,
                    Sent::Contains("> TIMESTAMP WITH TIME ZONE '2024-01-10 00:00:00.000000 UTC'"),
                ),
                (Mysql, Sent::Contains("> TIMESTAMP '2024-01-10 00:00:00.000000+00:00'")),
            ],
        },
        LiveCase {
            name: "a zoned value reads back as the instant stored",
            sparql: "SELECT ?t FROM <shop-live:main> WHERE { <http://example.org/event/1> ex:at ?t }",
            rows: &["t=2024-01-10T03:00:00Z"],
            only: &[Postgres, Mysql],
            sent: &[],
        },
        // The engine's xsd:dateTime carries no offset, so a naive timestamp
        // is taken as UTC and renders with `Z`, on every backend.
        LiveCase {
            name: "a naive value reads back as UTC",
            sparql: "SELECT ?t FROM <shop-live:main> WHERE { <http://example.org/event/1> ex:atLocal ?t }",
            rows: &["t=2024-01-10T03:00:00Z"],
            only: &[],
            sent: &[],
        },
        // A filter on a naive column pushes the literal rendered naive, so
        // the server's zone never enters; SQLite's text timestamps get
        // whole-day bounds, which order right with either time separator.
        LiveCase {
            name: "a column-derived class constrains the column",
            sparql: "SELECT ?n FROM <shop-typed-live:main> WHERE { ?p a <http://example.org/kind/staff> ; ex:name ?n }",
            rows: &["n=Ada", "n=Cy"],
            only: &[],
            sent: &[
                (Sqlite, Sent::Contains("\"kind\" = 'staff'")),
                (Postgres, Sent::Contains("\"kind\" = 'staff'")),
                (Mysql, Sent::Contains("`kind` = BINARY 'staff'")),
            ],
        },
        LiveCase {
            name: "a filter on a naive column pushes the literal naive, day bounds on text",
            sparql: "SELECT ?e FROM <shop-live:main> WHERE { ?e ex:atLocal ?t FILTER(?t > \"2024-01-10T00:00:00Z\"^^xsd:dateTime) }",
            rows: &["e=http://example.org/event/1"],
            only: &[],
            sent: &[
                (Sqlite, Sent::Contains("\"at_local\" >= '2024-01-10'")),
                (Postgres, Sent::Contains("\"at_local\" > TIMESTAMP '2024-01-10 00:00:00.000000'")),
                (Mysql, Sent::Contains("`at_local` > TIMESTAMP '2024-01-10 00:00:00.000000'")),
            ],
        },
        LiveCase {
            name: "equality on a naive column pushes exactly, both day bounds on text",
            sparql: "SELECT ?e FROM <shop-live:main> WHERE { ?e ex:atLocal ?t FILTER(?t = \"2024-01-09T21:00:00Z\"^^xsd:dateTime) }",
            rows: &["e=http://example.org/event/2"],
            only: &[],
            sent: &[
                (Sqlite, Sent::Contains("\"at_local\" < '2024-01-10'")),
                (Postgres, Sent::Contains("\"at_local\" = TIMESTAMP '2024-01-09 21:00:00.000000'")),
                (Mysql, Sent::Contains("`at_local` = TIMESTAMP '2024-01-09 21:00:00.000000'")),
            ],
        },
        // A decimal's lexical form follows the scale the endpoint reports for
        // the column: the bridge reports NUMERIC/DECIMAL as `decimal(38, 6)`
        // unless started with `--decimal-scale`, and SQLite's NUMERIC is a
        // double. Same value everywhere; pinned so a change is deliberate.
        LiveCase {
            name: "a decimal value reads back at the reported scale",
            sparql: "SELECT ?t FROM <shop-live:main> WHERE { <http://example.org/order/10> ex:total ?t }",
            rows: &["t=99.500000"],
            only: &[Postgres, Mysql],
            sent: &[],
        },
        LiveCase {
            name: "a decimal value reads back as a double on SQLite",
            sparql: "SELECT ?t FROM <shop-live:main> WHERE { <http://example.org/order/10> ex:total ?t }",
            rows: &["t=99.5"],
            only: &[Sqlite],
            sent: &[],
        },
        LiveCase {
            name: "SUM and AVG of a decimal column fold in the database",
            sparql: "SELECT (SUM(?t) AS ?s) (AVG(?t) AS ?a) FROM <shop-live:main> WHERE { ?o ex:total ?t }",
            rows: &["a=38.375 s=153.500000"],
            only: &[Postgres, Mysql],
            sent: &[(Postgres, Sent::Contains("SUM(")), (Mysql, Sent::Contains("SUM("))],
        },
        // The filter over the BIND pushes as an expression; the bound value
        // itself is still the engine's (its lexical follows the column).
        LiveCase {
            name: "a filter over a BIND pushes the expression and the engine binds the value",
            sparql: "SELECT ?o ?d FROM <shop-live:main> WHERE { ?o ex:total ?t BIND(?t * 2 AS ?d) FILTER(?d > 50) }",
            rows: &[
                "d=199.000000 o=http://example.org/order/10",
                "d=84.000000 o=http://example.org/order/12",
            ],
            only: &[Postgres, Mysql],
            sent: &[(Postgres, Sent::Contains("* 2) > 50")), (Mysql, Sent::Contains("* 2) > 50"))],
        },
        LiveCase {
            name: "a filter over a BIND pushes the expression on SQLite",
            sparql: "SELECT ?o ?d FROM <shop-live:main> WHERE { ?o ex:total ?t BIND(?t * 2 AS ?d) FILTER(?d > 50) }",
            rows: &["d=199.0 o=http://example.org/order/10", "d=84 o=http://example.org/order/12"],
            only: &[Sqlite],
            sent: &[(Sqlite, Sent::Contains("* 2) > 50"))],
        },
        LiveCase {
            name: "a top-k over a BIND orders by the expression",
            sparql: "SELECT ?o FROM <shop-live:main> WHERE { ?o ex:total ?t BIND(?t * 2 AS ?d) } ORDER BY DESC(?d) LIMIT 1",
            rows: &["o=http://example.org/order/10"],
            only: &[],
            sent: &[
                (Sqlite, Sent::Contains("ORDER BY (\"t0\".\"total\" * 2) DESC LIMIT 1")),
                (Postgres, Sent::Contains("ORDER BY (\"t0\".\"total\" * 2) DESC LIMIT 1")),
                (Mysql, Sent::Contains("ORDER BY (`t0`.`total` * 2) DESC LIMIT 1")),
            ],
        },
        LiveCase {
            name: "STRSTARTS widens to a LIKE the engine narrows back",
            sparql: "SELECT ?w FROM <shop-live:main> WHERE { ?x ex:word ?w FILTER(STRSTARTS(?w, \"A\")) }",
            rows: &["w=Ada"],
            only: &[],
            sent: &[
                (Sqlite, Sent::Contains("LIKE 'A%' ESCAPE '!'")),
                (Postgres, Sent::Contains("LIKE 'A%' ESCAPE '!'")),
                (Mysql, Sent::Contains("LIKE BINARY 'A%' ESCAPE '!'")),
            ],
        },
        LiveCase {
            name: "CONTAINS widens to a LIKE on a non-ASCII word",
            sparql: "SELECT ?w FROM <shop-live:main> WHERE { ?x ex:word ?w FILTER(CONTAINS(?w, \"mile\")) }",
            rows: &["w=Émile"],
            only: &[],
            sent: &[
                (Sqlite, Sent::Contains("LIKE '%mile%' ESCAPE '!'")),
                (Postgres, Sent::Contains("LIKE '%mile%' ESCAPE '!'")),
                (Mysql, Sent::Contains("LIKE BINARY '%mile%' ESCAPE '!'")),
            ],
        },
        LiveCase {
            // Outer rows past the key-set cap probe the block's size with a
            // COUNT(*) over the fetch statement as a derived table under a
            // LIMIT of the cache cap plus one; the block then comes back
            // whole and every batch joins in memory. Every dialect here must
            // accept a LIMIT inside a derived table.
            name: "the block-size probe is bounded at the cache cap on every database",
            sparql: Box::leak(
                format!(
                    "SELECT ?c ?n FROM NAMED <shop-live:main> WHERE {{ VALUES ?c {{ {} }} GRAPH <shop-live:main> {{ ?c ex:name ?n }} }}",
                    (1..=2001)
                        .map(|i| format!("<http://example.org/customer/{i}>"))
                        .collect::<Vec<_>>()
                        .join(" ")
                )
                .into_boxed_str(),
            ),
            rows: &[
                "c=http://example.org/customer/1 n=Ada",
                "c=http://example.org/customer/2 n=Bo",
                "c=http://example.org/customer/3 n=Cy",
            ],
            only: &[],
            sent: &[
                (Sqlite, Sent::Contains("SELECT COUNT(*) AS \"n\" FROM (SELECT")),
                (Sqlite, Sent::Contains("LIMIT 100001) AS \"p\"")),
                (Postgres, Sent::Contains("SELECT COUNT(*) AS \"n\" FROM (SELECT")),
                (Postgres, Sent::Contains("LIMIT 100001) AS \"p\"")),
                (Mysql, Sent::Contains("SELECT COUNT(*) AS")),
                (Mysql, Sent::Contains("LIMIT 100001) AS")),
            ],
        },
        LiveCase {
            name: "an OPTIONAL block's key set on a string key compares bytes",
            sparql: "SELECT ?t ?n FROM NAMED <shop-live:main> WHERE { VALUES ?t { <http://example.org/tag/ada> <http://example.org/tag/ADA> <http://example.org/tag/Bo> <http://example.org/tag/Bo%20> } OPTIONAL { GRAPH <shop-live:main> { ?t ex:n ?n } } }",
            rows: &[
                "n= t=http://example.org/tag/ADA",
                "n= t=http://example.org/tag/Bo",
                "n=2 t=http://example.org/tag/ada",
                "n=3 t=http://example.org/tag/Bo%20",
            ],
            only: &[],
            sent: &[(Mysql, Sent::Contains("BINARY 'ada'"))],
        },
        LiveCase {
            name: "UNION branch blocks' key sets on a string key compare bytes",
            sparql: "SELECT ?t ?v FROM NAMED <shop-live:main> WHERE { VALUES ?t { <http://example.org/tag/ada> <http://example.org/tag/ADA> <http://example.org/tag/Bo> <http://example.org/tag/Bo%20> } { GRAPH <shop-live:main> { ?t ex:n ?v } } UNION { GRAPH <shop-live:main> { ?t ex:wordOf ?w . ?w ex:word ?v } } }",
            rows: &[
                "t=http://example.org/tag/Bo%20 v=3",
                "t=http://example.org/tag/Bo%20 v=Bo ",
                "t=http://example.org/tag/ada v=2",
                "t=http://example.org/tag/ada v=ada",
            ],
            only: &[],
            sent: &[(Mysql, Sent::Contains("BINARY 'ada'"))],
        },
        LiveCase {
            name: "an OPTIONAL block matches an integer key only as a row writes it",
            sparql: "SELECT ?c ?n FROM NAMED <shop-live:main> WHERE { VALUES ?c { <http://example.org/customer/1> <http://example.org/customer/01> <http://example.org/customer/9> } OPTIONAL { GRAPH <shop-live:main> { ?c ex:name ?n } } }",
            rows: &[
                "c=http://example.org/customer/01 n=",
                "c=http://example.org/customer/1 n=Ada",
                "c=http://example.org/customer/9 n=",
            ],
            only: &[],
            sent: &[],
        },
        LiveCase {
            name: "a filter in an OPTIONAL block compares bytes",
            sparql: "SELECT ?x ?w FROM NAMED <shop-live:main> WHERE { VALUES ?x { <http://example.org/word/1> <http://example.org/word/2> } OPTIONAL { GRAPH <shop-live:main> { ?x ex:word ?w FILTER(?w = \"ada\") } } }",
            rows: &[
                "w= x=http://example.org/word/1",
                "w=ada x=http://example.org/word/2",
            ],
            only: &[],
            sent: &[(Mysql, Sent::Contains("= BINARY 'ada'"))],
        },
        LiveCase {
            name: "MIN and MAX of one decimal column fold in the database",
            sparql: "SELECT (MIN(?t) AS ?lo) (MAX(?t) AS ?hi) FROM <shop-live:main> WHERE { ?o ex:total ?t }",
            rows: &["hi=99.500000 lo=5.000000"],
            only: &[Postgres, Mysql],
            sent: &[
                (Postgres, Sent::Contains("MIN(")),
                (Postgres, Sent::Contains("MAX(")),
                (Mysql, Sent::Contains("MIN(")),
                (Mysql, Sent::Contains("MAX(")),
            ],
        },
        LiveCase {
            name: "MIN and MAX of one decimal column fold in the database on SQLite",
            sparql: "SELECT (MIN(?t) AS ?lo) (MAX(?t) AS ?hi) FROM <shop-live:main> WHERE { ?o ex:total ?t }",
            rows: &["hi=99.5 lo=5"],
            only: &[Sqlite],
            sent: &[(Sqlite, Sent::Contains("MIN(")), (Sqlite, Sent::Contains("MAX("))],
        },
    ]
}

/// Rows with every plain decimal lexical reduced to its shortest form, so a
/// fixture pinned against the fake's `decimal(10,2)` (`99.50`) compares by
/// value with a backend that reports the column at another scale (`99.5` as
/// a SQLite double, `99.500000` through the bridge's default scale).
fn by_value(rows: &[String]) -> Vec<String> {
    fn canon(v: &str) -> String {
        let plain = v.strip_prefix('-').unwrap_or(v);
        let (int, frac) = match plain.split_once('.') {
            Some(parts) => parts,
            None => return v.to_string(),
        };
        if int.is_empty()
            || !int.bytes().all(|b| b.is_ascii_digit())
            || !frac.bytes().all(|b| b.is_ascii_digit())
        {
            return v.to_string();
        }
        let frac = frac.trim_end_matches('0');
        let sign = if v.starts_with('-') { "-" } else { "" };
        if frac.is_empty() {
            format!("{sign}{int}")
        } else {
            format!("{sign}{int}.{frac}")
        }
    }
    let mut out: Vec<String> = rows
        .iter()
        .map(|row| {
            row.split(' ')
                .map(|tok| match tok.split_once('=') {
                    Some((var, val)) => format!("{var}={}", canon(val)),
                    None => tok.to_string(),
                })
                .collect::<Vec<_>>()
                .join(" ")
        })
        .collect();
    out.sort();
    out
}

/// The lane's rows and the statements it sent for `sparql`.
async fn lane_run(fluree: &Fluree, sparql: &str, name: &str) -> (Vec<String>, Vec<String>) {
    set_fast_paths_disabled(false);
    let tracked = fluree
        .query_from()
        .sparql(sparql)
        .execute_tracked()
        .await
        .unwrap_or_else(|e| panic!("{name}: lane query failed: {}\n{sparql}", e.error));
    let sent = tracked
        .sql
        .unwrap_or_default()
        .into_iter()
        .map(|s| s.sql)
        .collect();
    (rows_of(&tracked.result), sent)
}

/// The per-scan lane's rows for `sparql`.
async fn scan_run(fluree: &Fluree, sparql: &str) -> Vec<String> {
    set_fast_paths_disabled(true);
    let rows = rows_of(&query(fluree, sparql).await);
    set_fast_paths_disabled(false);
    rows
}

async fn live_differential(backend: &LiveBackend) {
    let Ok(url) = std::env::var(backend.url_var) else {
        eprintln!(
            "{} unset: live {:?} differential skipped",
            backend.url_var, backend.dialect
        );
        return;
    };
    let _lock = KILL_SWITCH.lock().await;

    let mut cfg = fluree_db_sql::SqlGsConfig::new(url.clone());
    cfg.dialect = backend.dialect;
    let cfg = cfg.hydrate(None).await.expect("hydrate");
    let auth = cfg
        .auth
        .create_provider_arc(&fluree_db_iceberg::IdentityContext::default())
        .expect("auth");
    let client = fluree_db_sql::TrinoClient::new(&cfg, auth).expect("client");
    for stmt in backend.seed {
        client
            .execute_collect(stmt)
            .await
            .unwrap_or_else(|e| panic!("seed failed: {e}\n{stmt}"));
    }

    let fluree = FlureeBuilder::memory().build_memory();
    let mut source = SqlCreateConfig::new(
        "shop-live",
        url.clone(),
        format!("{}{LIVE_R2RML}", shop_mapping("")),
    );
    source.dialect = backend.dialect;
    fluree
        .create_sql_graph_source(source)
        .await
        .expect("create live sql source");
    let mut partitioned = SqlCreateConfig::new("shop-vp-live", url.clone(), vp_mapping(""));
    partitioned.dialect = backend.dialect;
    fluree
        .create_sql_graph_source(partitioned)
        .await
        .expect("create live partitioned sql source");
    let mut typed = SqlCreateConfig::new("shop-typed-live", url.clone(), typed_mapping(""));
    typed.dialect = backend.dialect;
    fluree
        .create_sql_graph_source(typed)
        .await
        .expect("create live typed sql source");
    let mut memo = SqlCreateConfig::new("shop-memo-live", url, memo_mapping(""));
    memo.dialect = backend.dialect;
    fluree
        .create_sql_graph_source(memo)
        .await
        .expect("create live memo sql source");
    seed_native_twin(&fluree).await;

    let mut failures: Vec<String> = Vec::new();
    for c in cases().into_iter().chain(aggregate_cases()) {
        let sparql = format!("{PREFIX}{}", c.sparql)
            .replace("shop-sql:main", "shop-live:main")
            .replace("shop-vp:main", "shop-vp-live:main")
            .replace("shop-typed:main", "shop-typed-live:main")
            .replace("shop-memo:main", "shop-memo-live:main");
        // A sub-select a dialect declines falls back to the per-scan lane,
        // which lowers its body like any other shape, so its rows are checked
        // like the rest.
        let declines = backend.declines.contains(&c.name);
        let (lane_rows, sent) = lane_run(&fluree, &sparql, c.name).await;
        match (&c.routing, c.sql.is_empty()) {
            (Routing::MustFire, false) if declines && !sent.is_empty() => {
                failures.push(format!(
                    "{}: expected a decline on {:?}, sent {sent:?}",
                    c.name, backend.dialect
                ));
            }
            (Routing::MustFire, false) if !declines && sent.is_empty() => {
                failures.push(format!("{}: the lane sent no statement", c.name));
            }
            // A declined grouped shape may still run its block through the
            // join layer under the engine's grouping; only a grouped
            // statement would be wrong.
            (Routing::MustNotFire, _)
                if sent
                    .iter()
                    .any(|s| s.contains("GROUP BY") || s.contains("COUNT(")) =>
            {
                failures.push(format!("{}: a declined shape sent {sent:?}", c.name));
            }
            _ => {}
        }
        let pinned: Vec<String> = c.rows.iter().map(ToString::to_string).collect();
        if by_value(&lane_rows) != by_value(&pinned) {
            failures.push(format!(
                "{}: lane rows {lane_rows:?} differ from the pinned rows {:?} [sent: {sent:?}]",
                c.name, c.rows
            ));
        }
        if SUB_SELECT_CASES.contains(&c.name) {
            let native = native_rows(&fluree, &sparql).await;
            if native != by_value(&lane_rows) {
                failures.push(format!(
                    "{}: native twin rows {native:?} differ from lane rows {lane_rows:?}",
                    c.name
                ));
            }
        }
        let scan_rows = scan_run(&fluree, &sparql).await;
        if lane_rows != scan_rows {
            failures.push(format!(
                "{}: lane rows {lane_rows:?} differ from scan lane rows {scan_rows:?} [sent: {sent:?}]",
                c.name
            ));
        }
    }

    for c in live_cases() {
        if !c.only.is_empty() && !c.only.contains(&backend.dialect) {
            continue;
        }
        let sparql = format!("{PREFIX}{}", c.sparql);
        let (lane_rows, sent) = lane_run(&fluree, &sparql, c.name).await;
        let expects_nothing = c
            .sent
            .iter()
            .any(|(d, e)| *d == backend.dialect && matches!(e, Sent::Nothing));
        if sent.is_empty() != expects_nothing {
            failures.push(format!(
                "{}: the lane sent {sent:?}, expected {}",
                c.name,
                if expects_nothing {
                    "nothing"
                } else {
                    "a statement"
                }
            ));
        }
        for (dialect, expect) in c.sent {
            if *dialect != backend.dialect {
                continue;
            }
            match expect {
                Sent::Contains(frag) if !sent.iter().any(|s| s.contains(frag)) => {
                    failures.push(format!(
                        "{}: no statement contains {frag:?}; sent {sent:?}",
                        c.name
                    ));
                }
                Sent::Lacks(frag) if sent.iter().any(|s| s.contains(frag)) => {
                    failures.push(format!(
                        "{}: a statement contains {frag:?}; sent {sent:?}",
                        c.name
                    ));
                }
                _ => {}
            }
        }
        if lane_rows != c.rows {
            failures.push(format!(
                "{}: lane rows {lane_rows:?} differ from the pinned rows {:?} [sent: {sent:?}]",
                c.name, c.rows
            ));
        }
        if LANE_ONLY_LIVE.contains(&c.name) {
            continue;
        }
        let scan_rows = scan_run(&fluree, &sparql).await;
        if lane_rows != scan_rows {
            failures.push(format!(
                "{}: lane rows {lane_rows:?} differ from scan lane rows {scan_rows:?} [sent: {sent:?}]",
                c.name
            ));
        }
    }
    set_fast_paths_disabled(false);
    assert!(
        failures.is_empty(),
        "{:?}:\n{}",
        backend.dialect,
        failures.join("\n\n")
    );
}

#[tokio::test]
async fn live_bridge_sqlite_agrees_with_the_scan_lane() {
    live_differential(&SQLITE).await;
}

#[tokio::test]
async fn live_bridge_postgres_agrees_with_the_scan_lane() {
    live_differential(&POSTGRES).await;
}

#[tokio::test]
async fn live_bridge_mysql_agrees_with_the_scan_lane() {
    live_differential(&MYSQL).await;
}

/// A skipped differential is not a passing one: the job that runs it must
/// supply every backend.
///
/// Gated on the marker the differential step sets rather than on `CI`, because
/// the workspace `test` job also runs with `CI` set and is not the job that
/// starts the bridges — there this asserted three URLs that were never meant to
/// be present, and failed. The marker sits beside the URLs in the same `env:`
/// block, so removing a backend still trips this.
#[test]
fn live_bridge_backends_are_configured_in_ci() {
    if std::env::var("FLUREE_LIVE_BRIDGE").is_err() {
        eprintln!("SKIPPED: not the live-bridge job");
        return;
    }
    for b in [&SQLITE, &POSTGRES, &MYSQL] {
        assert!(
            std::env::var(b.url_var).is_ok_and(|v| !v.is_empty()),
            "{} must be set in CI, or the {:?} differential passes by doing nothing",
            b.url_var,
            b.dialect
        );
    }
}

const DUP_R2RML: &str = r#"
    @prefix rr: <http://www.w3.org/ns/r2rml#> .
    @prefix ex: <http://example.org/> .

    <http://example.org/mapping#Tag>
        a rr:TriplesMap ;
        rr:logicalTable [ rr:tableName "shop.item_tags" ] ;
        rr:subjectMap [ rr:template "http://example.org/item/{item_id}" ] ;
        rr:predicateObjectMap [ rr:predicate ex:tag ; rr:objectMap [ rr:column "tag" ] ] .
"#;

/// A subject minted from a non-unique column: registration reports it, the
/// lane refuses a statement over the table, and `--allow-duplicate-subjects`
/// lets the query run with the duplicates it implies.
#[tokio::test]
async fn duplicate_subject_keys_are_detected_and_refused() {
    let _lock = KILL_SWITCH.lock().await;
    let server = FakeSql::new()
        .table(Table::new(
            "shop.item_tags",
            &[("item_id", "bigint"), ("tag", "varchar")],
            vec![
                vec![json!(1), json!("red")],
                vec![json!(1), json!("sale")],
                vec![json!(2), json!("blue")],
            ],
        ))
        .mount()
        .await;
    let fluree = FlureeBuilder::memory().build_memory();

    let created = fluree
        .create_sql_graph_source(SqlCreateConfig::new("tags-sql", server.uri(), DUP_R2RML))
        .await
        .expect("create");
    assert!(
        created
            .mapping_warnings
            .iter()
            .any(|w| w.contains("shop.item_tags") && w.contains("not unique")),
        "{:?}",
        created.mapping_warnings
    );
    let probes: Vec<String> = server
        .received_requests()
        .await
        .unwrap_or_default()
        .iter()
        .map(|r| String::from_utf8_lossy(&r.body).to_string())
        .filter(|s| s.contains("HAVING"))
        .collect();
    assert_eq!(
        probes,
        vec![r#"SELECT 1 FROM "shop"."item_tags" WHERE "item_id" IS NOT NULL GROUP BY "item_id" HAVING COUNT(*) > 1 LIMIT 1"#.to_string()]
    );

    let sparql = "PREFIX ex: <http://example.org/>\nSELECT ?i ?t FROM <tags-sql:main> WHERE { ?i ex:tag ?t }";
    let err = fluree
        .query_from()
        .sparql(sparql)
        .execute_formatted()
        .await
        .expect_err("the lane refuses a flagged table");
    assert!(
        err.to_string().contains("shop.item_tags") && err.to_string().contains("non-unique"),
        "{err}"
    );

    // Re-check reports the same finding and keeps the flag.
    let checked = fluree
        .check_sql_graph_source("tags-sql:main")
        .await
        .expect("check");
    assert_eq!(
        checked.duplicate_subject_tables,
        vec!["shop.item_tags".to_string()]
    );
    assert!(!checked.allow_duplicate_subjects);

    // Accepting duplicates: the same query runs, with one row per table row.
    let mut config = SqlCreateConfig::new("tags-ok", server.uri(), DUP_R2RML);
    config.allow_duplicate_subjects = true;
    fluree
        .create_sql_graph_source(config)
        .await
        .expect("create with duplicates accepted");
    let rows = rows_of(
        &query(
            &fluree,
            "PREFIX ex: <http://example.org/>\nSELECT ?i ?t FROM <tags-ok:main> WHERE { ?i ex:tag ?t }",
        )
        .await,
    );
    assert_eq!(
        rows,
        vec![
            "i=http://example.org/item/1 t=red",
            "i=http://example.org/item/1 t=sale",
            "i=http://example.org/item/2 t=blue",
        ]
    );
}

/// A JSON-LD twin for the shapes whose routing depends on how the *parser*
/// groups a block.
///
/// The lane keys on `Pattern::Graph { name: GraphName::Iri(..) }`, which both
/// query surfaces lower to (`parse/lower.rs` for JSON-LD), so every admission
/// and decline in this file is reachable from JSON-LD as well — yet every case
/// above is written in SPARQL. That matters most for the folded-OPTIONAL rules,
/// which count the members of the optional group: `["optional", {a}, {b}]` is
/// one conjunctive OPTIONAL and a single node object may itself carry two
/// predicates, so the two surfaces could plausibly present the same query to
/// the lowering as a different number of members — and a group that folds where
/// it should decline gives the wrong answer, not a slower one.
///
/// Each twin asserts the routing stamp, that the rows equal what the same query
/// returns through SPARQL, and that they equal what the per-scan lane returns
/// for the JSON-LD query itself. The last is the one that is an oracle: if a
/// decline regressed, both surfaces would fold and be wrong the same way, so
/// surface-to-surface agreement alone would still pass.
struct Twin {
    name: &'static str,
    /// The SPARQL spelling, the oracle for the rows.
    sparql: &'static str,
    /// The JSON-LD `where`, run with the same `from`.
    jsonld_where: Value,
    select: &'static [&'static str],
    routing: Routing,
}

fn twins() -> Vec<Twin> {
    vec![
        Twin {
            name: "star with a filter fires on both surfaces",
            sparql: "SELECT ?o ?t FROM <shop-sql:main> WHERE { ?o ex:total ?t FILTER(?t > 40) }",
            jsonld_where: json!([
                {"@id": "?o", "ex:total": "?t"},
                ["filter", "(> ?t 40)"]
            ]),
            select: &["?o", "?t"],
            routing: Routing::MustFire,
        },
        Twin {
            // The control for the two declines below: one member still folds.
            name: "a single-member optional folds on both surfaces",
            sparql: "SELECT ?n ?k FROM <shop-sql:main> WHERE { ?c ex:name ?n OPTIONAL { ?c ex:country ?k } }",
            jsonld_where: json!([
                {"@id": "?c", "ex:name": "?n"},
                ["optional", {"@id": "?c", "ex:country": "?k"}]
            ]),
            select: &["?n", "?k"],
            routing: Routing::MustFire,
        },
        Twin {
            // Two node objects on the same subject inside one OPTIONAL.
            name: "a several-member optional declines on both surfaces",
            sparql: "SELECT ?o ?p ?s FROM <shop-sql:main> WHERE { ?o ex:total ?t OPTIONAL { ?o ex:placed ?p . ?o ex:shipped ?s } }",
            jsonld_where: json!([
                {"@id": "?o", "ex:total": "?t"},
                ["optional",
                    {"@id": "?o", "ex:placed": "?p"},
                    {"@id": "?o", "ex:shipped": "?s"}]
            ]),
            select: &["?o", "?p", "?s"],
            routing: Routing::MustNotFire,
        },
        Twin {
            // The same group written as ONE node object carrying two
            // predicates — the spelling with no SPARQL counterpart, and the
            // one most likely to reach the lowering shaped differently.
            name: "one optional node object with two predicates declines",
            sparql: "SELECT ?o ?p ?s FROM <shop-sql:main> WHERE { ?o ex:total ?t OPTIONAL { ?o ex:placed ?p . ?o ex:shipped ?s } }",
            jsonld_where: json!([
                {"@id": "?o", "ex:total": "?t"},
                ["optional", {"@id": "?o", "ex:placed": "?p", "ex:shipped": "?s"}]
            ]),
            select: &["?o", "?p", "?s"],
            routing: Routing::MustNotFire,
        },
        Twin {
            name: "a constant object inside an optional declines on both surfaces",
            sparql: "SELECT ?o FROM <shop-sql:main> WHERE { ?o ex:total ?t OPTIONAL { ?o ex:placed \"2024-01-05\"^^xsd:date } }",
            jsonld_where: json!([
                {"@id": "?o", "ex:total": "?t"},
                ["optional", {"@id": "?o", "ex:placed": {"@value": "2024-01-05", "@type": "xsd:date"}}]
            ]),
            select: &["?o"],
            routing: Routing::MustNotFire,
        },
        Twin {
            name: "an explicit graph block fires",
            sparql: "SELECT ?o ?t FROM <shop-sql:main> WHERE { ?o ex:total ?t }",
            jsonld_where: json!([
                ["graph", "shop-sql:main", {"@id": "?o", "ex:total": "?t"}]
            ]),
            select: &["?o", "?t"],
            routing: Routing::MustFire,
        },
        Twin {
            name: "an outer value joins a row whose optional variable is unbound",
            sparql: "SELECT ?n ?k FROM NAMED <shop-sql:main> WHERE { VALUES (?c ?k) { (<http://example.org/customer/1> \"UK\") (<http://example.org/customer/2> \"UK\") } GRAPH <shop-sql:main> { ?c ex:name ?n OPTIONAL { ?c ex:country ?k } } }",
            jsonld_where: json!([
                ["values", [["?c", "?k"], [
                    [{"@id": "http://example.org/customer/1"}, "UK"],
                    [{"@id": "http://example.org/customer/2"}, "UK"]
                ]]],
                ["graph", "shop-sql:main",
                    {"@id": "?c", "ex:name": "?n"},
                    ["optional", {"@id": "?c", "ex:country": "?k"}]]
            ]),
            select: &["?n", "?k"],
            routing: Routing::MustFire,
        },
    ]
}

/// JSON-LD select rows rendered like [`rows_of`], so the two surfaces compare:
/// a node the twins' `ex:` prefix compacted is written as its absolute IRI, as
/// SPARQL JSON writes it.
fn jsonld_rows_of(v: &Value, select: &[&str]) -> Vec<String> {
    let mut order: Vec<(usize, String)> = select
        .iter()
        .enumerate()
        .map(|(i, s)| (i, s.trim_start_matches('?').to_string()))
        .collect();
    order.sort_by(|a, b| a.1.cmp(&b.1));
    let mut out: Vec<String> = v
        .as_array()
        .unwrap_or_else(|| panic!("not JSON-LD select results: {v}"))
        .iter()
        .map(|row| {
            order
                .iter()
                .map(|(i, var)| {
                    let cell = &row[*i];
                    let val = match cell {
                        Value::Null => String::new(),
                        Value::String(s) => s
                            .strip_prefix("ex:")
                            .map_or_else(|| s.clone(), |name| format!("http://example.org/{name}")),
                        Value::Object(o) => o
                            .get("@value")
                            .map(|x| match x {
                                Value::String(s) => s.clone(),
                                other => other.to_string(),
                            })
                            .unwrap_or_default(),
                        other => other.to_string(),
                    };
                    format!("{var}={val}")
                })
                .collect::<Vec<_>>()
                .join(" ")
        })
        .collect();
    out.sort();
    out
}

#[tokio::test]
async fn jsonld_blocks_route_like_their_sparql_twins() {
    assert!(
        std::env::var_os("FLUREE_DISABLE_QUERY_FAST_PATHS").is_none(),
        "unset FLUREE_DISABLE_QUERY_FAST_PATHS: this pins nothing otherwise"
    );
    let _lock = KILL_SWITCH.lock().await;
    let (_server, fluree) = setup().await;
    let twins = twins();

    let (store, tracing_guard) = span_capture::init_test_tracing();
    set_fast_paths_disabled(false);
    let mut failures: Vec<String> = Vec::new();
    let mut lane_rows: Vec<(Value, Vec<String>)> = Vec::new();
    for t in &twins {
        let q = json!({
            "@context": {"ex": "http://example.org/", "xsd": "http://www.w3.org/2001/XMLSchema#"},
            "from": "shop-sql:main",
            "select": t.select,
            "where": t.jsonld_where,
        });
        let before_events = store.find_events("fast-path outcome").len();
        let out = fluree
            .query_from()
            .jsonld(&q)
            .execute_formatted()
            .await
            .unwrap_or_else(|e| panic!("{}: json-ld query failed: {e}", t.name));
        let proceeded = proceeded_sites(&store, before_events);
        let rows = jsonld_rows_of(&out, t.select);

        match t.routing {
            Routing::MustFire => {
                if !proceeded.iter().any(|s| s == SITE) {
                    failures.push(format!(
                        "{}: expected `{SITE}` to proceed on JSON-LD [proceeded: {proceeded:?}]",
                        t.name
                    ));
                }
            }
            Routing::MustNotFire => {
                if proceeded.iter().any(|s| s == SITE) {
                    failures.push(format!(
                        "{}: `{SITE}` proceeded on JSON-LD for a shape SPARQL declines",
                        t.name
                    ));
                }
            }
        }

        let sparql_rows = rows_of(&query(&fluree, &format!("{PREFIX}{}", t.sparql)).await);
        if rows != sparql_rows {
            failures.push(format!(
                "{}: json-ld rows {rows:?} differ from sparql rows {sparql_rows:?}",
                t.name
            ));
        }
        lane_rows.push((q, rows));
    }
    drop(tracing_guard);

    // The oracle: the same JSON-LD queries with the lane off.
    set_fast_paths_disabled(true);
    for (t, (q, lane)) in twins.iter().zip(&lane_rows) {
        let out = fluree
            .query_from()
            .jsonld(q)
            .execute_formatted()
            .await
            .unwrap_or_else(|e| panic!("{}: scan-lane json-ld query failed: {e}", t.name));
        let scan = jsonld_rows_of(&out, t.select);
        if &scan != lane {
            failures.push(format!(
                "{}: scan lane rows {scan:?} differ from lane rows {lane:?}",
                t.name
            ));
        }
    }
    set_fast_paths_disabled(false);

    assert!(failures.is_empty(), "\n{}", failures.join("\n\n"));
}

// ---------------------------------------------------------------------------
// The capability probe and IRIs that name no source
// ---------------------------------------------------------------------------

/// `docs:main`: one default-graph triple, one in `<urn:ex:doc:1>`, one commit.
async fn docs_ledger(fluree: &Fluree) {
    let ledger = fluree
        .create_ledger("docs:main")
        .await
        .expect("docs ledger");
    fluree
        .stage_owned(ledger)
        .upsert_turtle(
            r#"@prefix ex: <http://example.org/> .
               ex:d ex:title "default graph title" .
               GRAPH <urn:ex:doc:1> { ex:ep1 ex:title "episode one" . }"#,
        )
        .execute()
        .await
        .expect("seed docs:main");
}

/// The outcomes `SITE` stamped since event `from`.
fn lane_outcomes(store: &span_capture::SpanStore, from: usize) -> Vec<String> {
    store.find_events("fast-path outcome")[from..]
        .iter()
        .filter(|e| e.fields.get("site").map(String::as_str) == Some(SITE))
        .filter_map(|e| e.fields.get("outcome").cloned())
        .collect()
}

/// A GRAPH IRI that addresses a ledger's own graph is not a graph-source id,
/// and the lane's capability probe must decline it rather than fail the query.
///
/// The probe sees every constant `GRAPH <iri>` that names a dataset member,
/// and `ledger#graph` members (any spelling, `#txn-meta` included) do not
/// parse as source ids. v4.2.2 turned that parse failure into a 400 ("Invalid
/// ID format ... branch cannot contain '#'"), which broke the form
/// `docs/query/datasets.md` documents. Each case also checks that the block
/// reached the lane's gate, so it keeps exercising the probe.
#[tokio::test]
async fn a_ledgers_own_graphs_are_not_sources_to_the_lane() {
    assert!(
        std::env::var_os("FLUREE_DISABLE_QUERY_FAST_PATHS").is_none(),
        "unset FLUREE_DISABLE_QUERY_FAST_PATHS: the lane would never probe"
    );
    let _lock = KILL_SWITCH.lock().await;
    set_fast_paths_disabled(false);
    let fluree = FlureeBuilder::memory().build_memory();
    docs_ledger(&fluree).await;

    let ep1 = "e=http://example.org/ep1 t=episode one";
    let cases: &[(&str, &str, &[&str])] = &[
        (
            "a named graph as ledger#graph",
            "SELECT ?e ?t FROM NAMED <docs:main#urn:ex:doc:1> \
             WHERE { GRAPH <docs:main#urn:ex:doc:1> { ?e ex:title ?t } }",
            &[ep1],
        ),
        (
            "a named graph as urn:fluree:ledger#graph",
            "SELECT ?e ?t FROM NAMED <urn:fluree:docs:main#urn:ex:doc:1> \
             WHERE { GRAPH <urn:fluree:docs:main#urn:ex:doc:1> { ?e ex:title ?t } }",
            &[ep1],
        ),
        (
            "txn-meta beside the default graph (datasets.md, Mixed Patterns)",
            "SELECT ?title ?t FROM <docs:main> FROM NAMED <docs:main#txn-meta> \
             WHERE { ?d ex:title ?title . \
                     GRAPH <docs:main#txn-meta> { ?c <https://ns.flur.ee/db#t> ?t } }",
            &["t=1 title=default graph title"],
        ),
        (
            "the ledger itself, loaded as a member, is declined without a lookup",
            "SELECT ?d ?t FROM NAMED <docs:main> \
             WHERE { GRAPH <docs:main> { ?d ex:title ?t } }",
            &["d=http://example.org/d t=default graph title"],
        ),
    ];

    let (store, tracing_guard) = span_capture::init_test_tracing();
    let mut failures: Vec<String> = Vec::new();
    for (name, body, expected) in cases {
        let before = store.find_events("fast-path outcome").len();
        match fluree
            .query_from()
            .sparql(&format!("{PREFIX}{body}"))
            .execute_formatted()
            .await
        {
            Ok(v) if rows_of(&v) == *expected => {}
            Ok(v) => failures.push(format!("{name}: rows {:?}", rows_of(&v))),
            Err(e) => failures.push(format!("{name}: query failed: {e}")),
        }
        let outcomes = lane_outcomes(&store, before);
        if outcomes.is_empty() || outcomes.iter().any(|o| o == "proceed") {
            failures.push(format!(
                "{name}: expected `{SITE}` declined, got {outcomes:?}"
            ));
        }
    }

    // The JSON-LD twin of the first case reaches the same probe.
    let before = store.find_events("fast-path outcome").len();
    let q = json!({
        "fromNamed": ["docs:main#urn:ex:doc:1"],
        "select": ["?e", "?t"],
        "where": [[
            "graph",
            "docs:main#urn:ex:doc:1",
            {"@id": "?e", "http://example.org/title": "?t"}
        ]],
    });
    match fluree.query_from().jsonld(&q).execute_formatted().await {
        Ok(v) if jsonld_rows_of(&v, &["?e", "?t"]) == [ep1] => {}
        Ok(v) => failures.push(format!("json-ld fromNamed: rows {v}")),
        Err(e) => failures.push(format!("json-ld fromNamed: query failed: {e}")),
    }
    if lane_outcomes(&store, before).is_empty() {
        failures.push("json-ld fromNamed: the block never reached the lane".to_string());
    }

    // No dataset: a GRAPH IRI the ledger does not hold is probed too, and
    // matches nothing.
    let before = store.find_events("fast-path outcome").len();
    match fluree
        .graph("docs:main")
        .query()
        .with_r2rml()
        .sparql(&format!(
            "{PREFIX}SELECT ?e ?t WHERE {{ GRAPH <urn:ex:doc:404> {{ ?e ex:title ?t }} }}"
        ))
        .execute_formatted()
        .await
    {
        Ok(v) if rows_of(&v).is_empty() => {}
        Ok(v) => failures.push(format!("graph(): rows {:?}", rows_of(&v))),
        Err(e) => failures.push(format!("graph(): query failed: {e}")),
    }
    if lane_outcomes(&store, before).is_empty() {
        failures.push("graph(): the block never reached the lane".to_string());
    }
    drop(tracing_guard);

    // An id that names nothing still fails at dataset resolution, as before.
    let err = fluree
        .query_from()
        .sparql("SELECT ?s FROM NAMED <nosuch:main> WHERE { GRAPH <nosuch:main> { ?s ?p ?o } }")
        .execute_formatted()
        .await
        .expect_err("an unknown source must not resolve");
    if !err.is_not_found() {
        failures.push(format!("unknown source: expected not-found, got {err}"));
    }

    assert!(failures.is_empty(), "\n{}", failures.join("\n"));
}

/// A nameservice whose graph-source lookups fail, as an unreachable backend's
/// would. Every other read goes to the real nameservice.
#[derive(Debug)]
struct SourceLookupsFail(std::sync::Arc<dyn fluree_db_nameservice::NameServicePublisher>);

const INJECTED: &str = "injected graph-source lookup failure";

mod source_lookups_fail {
    use super::SourceLookupsFail;
    use async_trait::async_trait;
    use fluree_db_nameservice::{
        ConfigLookup, ConfigValue, GraphSourceLookup, GraphSourceRecord, LedgerHeads,
        NameServiceError, NameServiceLookup, NsLookupResult, NsRecord, RefKind, RefLookup,
        RefValue, Result, StatusLookup, StatusValue,
    };

    #[async_trait]
    impl GraphSourceLookup for SourceLookupsFail {
        async fn lookup_graph_source(&self, _: &str) -> Result<Option<GraphSourceRecord>> {
            Err(NameServiceError::storage(super::INJECTED))
        }
        async fn lookup_any(&self, id: &str) -> Result<NsLookupResult> {
            self.0.lookup_any(id).await
        }
        async fn all_graph_source_records(&self) -> Result<Vec<GraphSourceRecord>> {
            self.0.all_graph_source_records().await
        }
    }

    #[async_trait]
    impl RefLookup for SourceLookupsFail {
        async fn get_ref(&self, id: &str, kind: RefKind) -> Result<Option<RefValue>> {
            self.0.get_ref(id, kind).await
        }
    }

    #[async_trait]
    impl StatusLookup for SourceLookupsFail {
        async fn get_status(&self, id: &str) -> Result<Option<StatusValue>> {
            self.0.get_status(id).await
        }
    }

    #[async_trait]
    impl ConfigLookup for SourceLookupsFail {
        async fn get_config(&self, id: &str) -> Result<Option<ConfigValue>> {
            self.0.get_config(id).await
        }
    }

    #[async_trait]
    impl fluree_db_nameservice::ReasoningIndexesLookup for SourceLookupsFail {
        async fn get_reasoning_indexes(
            &self,
            id: &str,
        ) -> Result<Option<fluree_db_nameservice::ReasoningIndexes>> {
            self.0.get_reasoning_indexes(id).await
        }
    }

    #[async_trait]
    impl NameServiceLookup for SourceLookupsFail {
        async fn lookup(&self, id: &str) -> Result<Option<NsRecord>> {
            self.0.lookup(id).await
        }
        async fn all_records(&self) -> Result<Vec<NsRecord>> {
            self.0.all_records().await
        }
        async fn branch_records(&self, name: &str) -> Result<Vec<NsRecord>> {
            self.0.branch_records(name).await
        }
        async fn heads(&self, id: &str) -> Result<Option<LedgerHeads>> {
            self.0.heads(id).await
        }
    }
}

/// `fluree`'s storage and nameservice, with every graph-source lookup failing.
fn with_source_lookups_failing(fluree: &Fluree) -> Fluree {
    let real = fluree
        .nameservice_mode()
        .publisher_arc()
        .expect("read-write nameservice");
    Fluree::from_backend(
        fluree.config().clone(),
        fluree.backend().clone(),
        fluree_db_api::NameServiceMode::ReadOnly(std::sync::Arc::new(SourceLookupsFail(real))),
    )
}

/// A query on the native twin's own view.
async fn on_twin(fluree: &Fluree, sparql: &str) -> fluree_db_api::Result<Value> {
    fluree
        .graph("shop-native:main")
        .query()
        .sparql(sparql)
        .execute_formatted()
        .await
}

/// A GRAPH IRI that is not a member of the query's dataset is asked about at
/// run time. When the nameservice cannot say whether it names a mapped source,
/// the query fails rather than reading the source as an empty graph, off the
/// lane (the executor's probe) and on it (the lane's capability lookup). A
/// graph loaded as a ledger graph is never asked about, so queries over
/// ledgers answer as they do with a healthy nameservice; and an IRI that is no
/// graph-source id needs no lookup.
#[tokio::test]
async fn graph_source_probes_fail_closed_and_skip_ledger_graphs() {
    let _lock = KILL_SWITCH.lock().await;
    set_fast_paths_disabled(false);
    let (_server, fluree) = setup().await;
    let down = with_source_lookups_failing(&fluree);

    let into_source = format!(
        "{PREFIX}SELECT ?o ?t WHERE {{ GRAPH <shop-sql:main> {{ ?o ex:total ?t FILTER(?t > 40) }} }}"
    );
    let into_source_jsonld = json!({
        "@context": {"ex": "http://example.org/"},
        "select": ["?o", "?t"],
        "where": [["graph", "shop-sql:main", {"@id": "?o", "ex:total": "?t"}]]
    });
    let native = format!("{PREFIX}SELECT ?o ?t WHERE {{ ?o ex:total ?t FILTER(?t > 40) }}");
    let native_member = format!(
        "{PREFIX}SELECT ?o ?t FROM NAMED <shop-native:main> \
         WHERE {{ GRAPH <shop-native:main> {{ ?o ex:total ?t FILTER(?t > 40) }} }}"
    );
    let native_default = format!(
        "{PREFIX}SELECT ?o ?t FROM <shop-native:main> WHERE {{ ?o ex:total ?t FILTER(?t > 40) }}"
    );
    let no_source_id =
        format!("{PREFIX}SELECT ?s WHERE {{ GRAPH <http://example.org/nowhere> {{ ?s ?p ?o }} }}");
    // A single GRAPH block feeding a COUNT: on the lane this plans the fused
    // source aggregate, which decides at open whether the graph is a source.
    let member_count = format!(
        "{PREFIX}SELECT (COUNT(?o) AS ?n) FROM NAMED <shop-native:main> \
         WHERE {{ GRAPH <shop-native:main> {{ ?o ex:total ?t }} }}"
    );
    let own_id_count = format!(
        "{PREFIX}SELECT (COUNT(?o) AS ?n) WHERE {{ GRAPH <shop-native:main> {{ ?o ex:total ?t }} }}"
    );

    let native_rows = rows_of(&on_twin(&fluree, &native).await.expect("native"));
    assert_eq!(native_rows.len(), 2, "{native_rows:?}");
    let count_rows = rows_of(&query(&fluree, &member_count).await);
    assert_eq!(count_rows, ["n=4"]);
    assert_eq!(
        rows_of(&on_twin(&fluree, &own_id_count).await.expect("own id")),
        count_rows
    );

    let mut failures = Vec::new();
    for lane_off in [false, true] {
        set_fast_paths_disabled(lane_off);
        let lane = if lane_off { "lane off" } else { "lane on" };

        // The backend's fault, so a 500 the client may retry, not a 400.
        match on_twin(&down, &into_source).await {
            Err(e) if e.to_string().contains(INJECTED) && e.status_code() == 500 => {}
            other => failures.push(format!("{lane}: GRAPH <source> gave {other:?}")),
        }
        let jsonld = down
            .graph("shop-native:main")
            .query()
            .jsonld(&into_source_jsonld)
            .execute_formatted()
            .await;
        match jsonld {
            Err(e) if e.to_string().contains(INJECTED) && e.status_code() == 500 => {}
            other => failures.push(format!("{lane}: JSON-LD graph <source> gave {other:?}")),
        }

        match on_twin(&down, &native).await {
            Ok(v) if rows_of(&v) == native_rows => {}
            other => failures.push(format!("{lane}: the twin's own view gave {other:?}")),
        }
        for (name, sparql) in [
            ("FROM NAMED <ledger> + GRAPH", &native_member),
            ("FROM <ledger>", &native_default),
        ] {
            match down.query_from().sparql(sparql).execute_formatted().await {
                Ok(v) if rows_of(&v) == native_rows => {}
                other => failures.push(format!("{lane}: {name} gave {other:?}")),
            }
        }
        match down
            .query_from()
            .sparql(&member_count)
            .execute_formatted()
            .await
        {
            Ok(v) if rows_of(&v) == count_rows => {}
            other => failures.push(format!(
                "{lane}: COUNT over the ledger member gave {other:?}"
            )),
        }
        match on_twin(&down, &own_id_count).await {
            Ok(v) if rows_of(&v) == count_rows => {}
            other => failures.push(format!("{lane}: COUNT over the own id gave {other:?}")),
        }
        match on_twin(&down, &no_source_id).await {
            Ok(v) if rows_of(&v).is_empty() => {}
            other => failures.push(format!("{lane}: a non-id GRAPH IRI gave {other:?}")),
        }
    }
    set_fast_paths_disabled(false);

    assert!(failures.is_empty(), "\n{}", failures.join("\n"));
}

/// A union default graph reads the ledger's own graphs, loaded as ledger
/// graphs, so it answers while every graph-source lookup fails: none of its
/// members is asked about as a source, including under the names a `GRAPH`
/// pattern reaches the default graph by (the ledger's address,
/// `urn:default`), which no registry entry vouches for.
#[tokio::test]
async fn a_union_default_graph_never_probes_its_members() {
    let _lock = KILL_SWITCH.lock().await;
    set_fast_paths_disabled(false);
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger = fluree
        .create_ledger("union-native:main")
        .await
        .expect("create");
    fluree
        .stage_owned(ledger)
        .upsert_turtle(
            "@prefix ex: <http://example.org/> .\n\
             ex:a ex:v \"default\" .\n\
             GRAPH <http://example.org/g> { ex:b ex:v \"named\" . }\n",
        )
        .execute()
        .await
        .expect("seed");
    let down = with_source_lookups_failing(&fluree);
    let mut failures = Vec::new();
    for (pattern, expected) in [
        ("?s ex:v ?v", &["v=default", "v=named"][..]),
        (
            "GRAPH <union-native:main> { ?s ex:v ?v }",
            &["v=default"][..],
        ),
        ("GRAPH <urn:default> { ?s ex:v ?v }", &["v=default"][..]),
        (
            "GRAPH <http://example.org/g> { ?s ex:v ?v }",
            &["v=named"][..],
        ),
    ] {
        let sparql = format!(
            "# PRAGMA union-default-graph: true\n\
             PREFIX ex: <http://example.org/>\n\
             SELECT ?v WHERE {{ {pattern} }}"
        );
        match down
            .graph("union-native:main")
            .query()
            .sparql(&sparql)
            .execute_formatted()
            .await
        {
            Ok(v) if rows_of(&v) == expected => {}
            other => failures.push(format!("{pattern}: {other:?}")),
        }
    }
    assert!(failures.is_empty(), "\n{}", failures.join("\n"));
}

/// Declining an IRI that names no source is not swallowing a failure: when
/// the nameservice cannot answer for a well-formed id, the probe fails the
/// query rather than quietly plan a possible SQL source as a native graph.
/// The id here, `maybe-source:main`, is a `GRAPH` IRI that a query on the
/// ledger's view (no dataset) names and the ledger has no graph by, which is
/// what is still asked about at run time: on the lane (its capability lookup)
/// and off it (the executor's probe). A dataset member's `GRAPH` never is: a
/// graph the query loaded as a ledger graph is never asked about, so the
/// ledger's own graph and the ledger itself, named as dataset members, answer
/// with the same nameservice down.
#[tokio::test]
async fn a_failed_source_lookup_still_fails_the_query() {
    let _lock = KILL_SWITCH.lock().await;
    set_fast_paths_disabled(false);
    let fluree = FlureeBuilder::memory().build_memory();
    docs_ledger(&fluree).await;
    let down = with_source_lookups_failing(&fluree);

    let well_formed =
        format!("{PREFIX}SELECT ?d ?t WHERE {{ GRAPH <maybe-source:main> {{ ?d ex:title ?t }} }}");
    let lane_on = down
        .graph("docs:main")
        .query()
        .sparql(&well_formed)
        .execute_formatted()
        .await;
    let own_graph = format!(
        "{PREFIX}SELECT ?e ?t FROM NAMED <docs:main#urn:ex:doc:1> \
         WHERE {{ GRAPH <docs:main#urn:ex:doc:1> {{ ?e ex:title ?t }} }}"
    );
    let own_graph = down
        .query_from()
        .sparql(&own_graph)
        .execute_formatted()
        .await;
    let own_ledger = format!(
        "{PREFIX}SELECT ?d ?t FROM NAMED <docs:main> \
         WHERE {{ GRAPH <docs:main> {{ ?d ex:title ?t }} }}"
    );
    let own_ledger = down
        .query_from()
        .sparql(&own_ledger)
        .execute_formatted()
        .await;
    set_fast_paths_disabled(true);
    let lane_off = down
        .graph("docs:main")
        .query()
        .sparql(&well_formed)
        .execute_formatted()
        .await;
    set_fast_paths_disabled(false);

    for (lane, result) in [("lane on", lane_on), ("lane off", lane_off)] {
        let err = result.expect_err(&format!("{lane}: a failed lookup must fail the query"));
        assert!(
            err.to_string().contains(INJECTED),
            "{lane}: unexpected error: {err}"
        );
        assert_eq!(err.status_code(), 500, "{lane}: {err}");
    }
    assert_eq!(
        rows_of(&own_graph.expect("a ledger's own graph needs no lookup")),
        ["e=http://example.org/ep1 t=episode one"]
    );
    assert_eq!(
        rows_of(&own_ledger.expect("a ledger loaded as a member needs no lookup")),
        ["d=http://example.org/d t=default graph title"]
    );
}

// ---------------------------------------------------------------------------
// An outer value and a row whose OPTIONAL variable is unbound
// ---------------------------------------------------------------------------

/// Bo has no country, so the block leaves `?k` unbound on his row, which is
/// compatible with any outer `?k`: the joined row keeps the outer value. It
/// must be so whether the block's rows come from a statement or from the
/// cache, and whether or not the outer side binds another variable to join
/// on. The block's own `BIND` and `FILTER` run before that join, so they see
/// `?k` unbound. Both lanes give the rows of SPARQL's bottom-up join.
#[tokio::test]
async fn an_outer_value_fills_an_optional_variable_the_block_leaves_unbound() {
    let _lock = KILL_SWITCH.lock().await;
    let (server, fluree) = setup().await;
    let (store, _tracing_guard) = span_capture::init_test_tracing();
    set_fast_paths_disabled(false);

    // Past the dialect's 2,000-row key-set cap the block is cached, so after
    // 2,001 outer rows that name no customer the rest meet the cached rows.
    // The planner runs a large `VALUES` after the block, where no outer value
    // reaches it; a sub-select around it keeps it first.
    for (path, misses) in [("seeded", 0), ("cached", 2_001)] {
        let misses = 1_000..1_000 + misses;
        let both: String = misses
            .clone()
            .map(|i| format!("(<http://example.org/customer/{i}> \"UK\") "))
            .chain((1..=3).map(|i| format!("(<http://example.org/customer/{i}> \"UK\") ")))
            .collect();
        let only_k: String = misses
            .clone()
            .map(|i| format!("\"none-{i}\" "))
            .chain(["\"UK\"".to_string()])
            .collect();
        // With only `?k` to join on, Bo meets every outer row.
        let mut every_k: Vec<String> = misses
            .map(|i| format!("k=none-{i} n=Bo"))
            .chain(["k=UK n=Ada".to_string(), "k=UK n=Bo".to_string()])
            .collect();
        every_k.sort();

        let shapes = [
            (
                "two join variables",
                format!(
                    "SELECT ?n ?k FROM NAMED <shop-sql:main> WHERE {{ {{ SELECT ?c ?k WHERE {{ VALUES (?c ?k) {{ {both}}} }} }} \
                     GRAPH <shop-sql:main> {{ ?c ex:name ?n OPTIONAL {{ ?c ex:country ?k }} }} }}"
                ),
                vec!["k=UK n=Ada".to_string(), "k=UK n=Bo".to_string()],
            ),
            (
                "only the OPTIONAL variable",
                format!(
                    "SELECT ?n ?k FROM NAMED <shop-sql:main> WHERE {{ {{ SELECT ?k WHERE {{ VALUES ?k {{ {only_k} }} }} }} \
                     GRAPH <shop-sql:main> {{ ?c ex:name ?n OPTIONAL {{ ?c ex:country ?k }} }} }}"
                ),
                every_k,
            ),
            (
                "a BIND and a FILTER the engine runs",
                format!(
                    "SELECT ?n ?k ?z FROM NAMED <shop-sql:main> WHERE {{ {{ SELECT ?c ?k WHERE {{ VALUES (?c ?k) {{ {both}}} }} }} \
                     GRAPH <shop-sql:main> {{ ?c ex:name ?n OPTIONAL {{ ?c ex:country ?k }} \
                     BIND(COALESCE(?k, \"unset\") AS ?z) \
                     FILTER(COALESCE(?k, \"unset\") = \"unset\") }} }}"
                ),
                vec!["k=UK n=Bo z=unset".to_string()],
            ),
        ];
        for (what, sparql, expected) in shapes {
            let before_events = store.find_events("fast-path outcome").len();
            let before_lowered = store.find_events("sql pushdown lowered").len();
            let before_stmts = block_statements(&server).await.len();
            let rows = rows_of(&query(&fluree, &format!("{PREFIX}{sparql}")).await);
            assert_eq!(rows, expected, "{path}, {what}");
            let lowered = &store.find_events("sql pushdown lowered")[before_lowered..];
            assert!(
                !lowered.is_empty()
                    && lowered
                        .iter()
                        .all(|e| e.fields.get("child_vars").is_some_and(|v| v != "[]")),
                "{path}, {what}: the outer values reach the block: {lowered:?}"
            );
            assert!(
                proceeded_sites(&store, before_events)
                    .iter()
                    .any(|s| s == SITE),
                "{path}, {what}: the block ran on the SQL lane"
            );
            let sent = block_statements(&server).await[before_stmts..].to_vec();
            assert_eq!(
                sent.iter().any(|s| s.starts_with("SELECT COUNT(*)")),
                path == "cached",
                "{path}, {what}: {sent:?}"
            );

            set_fast_paths_disabled(true);
            let rows = rows_of(&query(&fluree, &format!("{PREFIX}{sparql}")).await);
            set_fast_paths_disabled(false);
            assert_eq!(rows, expected, "{path}, {what}, lane off");
        }
    }
}

// ---------------------------------------------------------------------------
// A join on few keys is emitted a batch at a time
// ---------------------------------------------------------------------------

/// `buckets.events`: an event per row, in the bucket its `bucket` column
/// names.
const BUCKETS_R2RML: &str = r#"
    @prefix rr: <http://www.w3.org/ns/r2rml#> .
    @prefix ex: <http://example.org/> .

    <http://example.org/mapping#Event>
        a rr:TriplesMap ;
        rr:logicalTable [ rr:tableName "buckets.events" ] ;
        rr:subjectMap [ rr:template "http://example.org/event/{id}" ] ;
        rr:predicateObjectMap [
            rr:predicate ex:bucket ;
            rr:objectMap [ rr:template "http://example.org/bucket/{bucket}" ; rr:termType rr:IRI ]
        ] .
"#;

/// `?b ex:bucket ?k` in the SQL source `buckets-sql`, joined to a `VALUES`
/// block of `misses` outer rows in a bucket no event is in, then `hits` in
/// the bucket all 101 events are in: each hit meets every event. The block's
/// filter keeps every event, but the statement cannot run it, so it stays in
/// the engine and keeps a `LIMIT` there too: each statement reads all 101.
fn bucket_join(misses: usize, hits: usize, limit: &str, pragma: &str) -> String {
    let rows: String = (0..misses + hits)
        .map(|i| {
            let bucket = if i < misses { 99 } else { 1 };
            format!("(<http://example.org/a/{i}> <http://example.org/bucket/{bucket}>) ")
        })
        .collect();
    format!(
        "{pragma}PREFIX ex: <http://example.org/>\n\
         SELECT ?a ?b FROM NAMED <buckets-sql:main> WHERE {{ \
         VALUES (?a ?k) {{ {rows}}} \
         GRAPH <buckets-sql:main> {{ ?b ex:bucket ?k FILTER(REGEX(STR(?b), \"[0-9]$\")) }} }} {limit}"
    )
}

/// A statement page whose rows share their key with many outer rows, and
/// an outer batch against a cached branch whose rows all share one key,
/// each join to far more rows than they hold. Both are emitted one output
/// batch at a time: a `LIMIT 1` over them is answered within a fuel limit
/// of 5,000 emitted rows, where emitting each join whole (10,100 rows from
/// the page, 101,000 from the cached rows) spent it before the first batch.
/// Past `LIMIT`, the joins cut into batches still emit every row once: 101
/// events do not divide a batch of 1,000 rows, so on the cached path, as on
/// the page path, a batch fills partway through a row's matches.
#[tokio::test]
async fn a_join_on_few_keys_is_emitted_a_batch_at_a_time() {
    let _lock = KILL_SWITCH.lock().await;
    let events = (1..=101).map(|id| vec![json!(id), json!(1)]).collect();
    let server = FakeSql::new()
        .table(Table::new(
            "buckets.events",
            &[("id", "bigint"), ("bucket", "bigint")],
            events,
        ))
        .mount()
        .await;
    let fluree = FlureeBuilder::memory().build_memory();
    fluree
        .create_sql_graph_source(SqlCreateConfig::new(
            "buckets-sql",
            server.uri(),
            BUCKETS_R2RML.to_string(),
        ))
        .await
        .expect("create sql source");
    let (store, _tracing_guard) = span_capture::init_test_tracing();

    // The dialect seeds up to 2,000 outer rows; past that the branch is
    // cached, so 2,000 misses put the hits after them on the cached rows.
    for (path, misses, hits) in [("seeded", 0, 100), ("cached", 2_000, 1_000)] {
        let before = store.find_events("fast-path outcome").len();
        let sparql = bucket_join(misses, hits, "LIMIT 1", "# PRAGMA max-fuel: 5\n");
        let rows = fluree
            .query_from()
            .sparql(&sparql)
            .execute_formatted()
            .await
            .unwrap_or_else(|e| panic!("{path}: {e}"));
        assert_eq!(rows_of(&rows).len(), 1, "{path}");
        assert!(
            proceeded_sites(&store, before).iter().any(|s| s == SITE),
            "{path}: the block ran on the SQL lane"
        );
    }

    for (path, misses, hits) in [("seeded", 0, 30), ("cached", 2_001, 30)] {
        let rows = rows_of(&query(&fluree, &bucket_join(misses, hits, "", "")).await);
        assert_eq!(rows.len(), hits * 101, "{path}: every joined row");
        let distinct: std::collections::BTreeSet<&String> = rows.iter().collect();
        assert_eq!(distinct.len(), rows.len(), "{path}: each row once");
    }
}

/// A cached block's rows and join index count against the query's memory
/// budget: a budget they outgrow ends the query with a typed error, in the
/// fetch, and the same budget is enough where nothing is cached. The charge
/// goes with the cache, so a finished query and a failed one each hold no
/// more than one that never cached.
#[tokio::test]
async fn a_cached_block_counts_against_the_memory_budget() {
    const EVENTS: i64 = 4_000;
    const BUDGET: usize = 500_000;
    let _lock = KILL_SWITCH.lock().await;
    // One event in the bucket the hit is in, the rest each in one of their
    // own that no outer row names.
    let events = (1..=EVENTS)
        .map(|id| vec![json!(id), json!(if id == 1 { 1 } else { id + 100 })])
        .collect();
    let server = FakeSql::new()
        .table(Table::new(
            "buckets.events",
            &[("id", "bigint"), ("bucket", "bigint")],
            events,
        ))
        .mount()
        .await;
    let fluree = FlureeBuilder::memory().build_memory();
    fluree
        .create_sql_graph_source(SqlCreateConfig::new(
            "buckets-sql",
            server.uri(),
            BUCKETS_R2RML.to_string(),
        ))
        .await
        .expect("create sql source");
    set_fast_paths_disabled(false);

    // 2,001 misses pass the key-set cap, so the block is cached for the hit.
    let sparql = bucket_join(2_001, 1, "", "");
    let run = |budget: Option<usize>| {
        let cancellation = fluree_db_api::QueryCancellation::new();
        if let Some(budget) = budget {
            cancellation.set_memory_limit(budget);
        }
        let query = fluree
            .query_from()
            .sparql(&sparql)
            .cancellation(cancellation.clone());
        async move { (query.execute_formatted().await, cancellation) }
    };

    // Nothing cached: the budget covers the rest of the query.
    std::env::set_var("FLUREE_SQL_PUSHDOWN_CACHE_ROWS", "0");
    let (seeded, seeded_memory) = run(Some(BUDGET)).await;
    std::env::remove_var("FLUREE_SQL_PUSHDOWN_CACHE_ROWS");
    assert_eq!(rows_of(&seeded.expect("seeded, under the budget")).len(), 1);
    let uncached = seeded_memory.allocated_bytes();

    let before = block_statements(&server).await.len();
    let (cached, cached_memory) = run(None).await;
    assert_eq!(rows_of(&cached.expect("cached, without a budget")).len(), 1);
    let sent = block_statements(&server).await[before..].to_vec();
    assert!(
        sent.iter().any(|s| s.starts_with("SELECT COUNT(*)"))
            && sent.last().is_some_and(|s| !s.contains("VALUES")),
        "the block was counted, then fetched whole"
    );
    assert_eq!(
        cached_memory.allocated_bytes(),
        uncached,
        "a finished query returns the cache's charge"
    );

    let (over, over_memory) = run(Some(BUDGET)).await;
    match over {
        Err(fluree_db_api::ApiError::Query(
            fluree_db_query::QueryError::MemoryBudgetExceeded { used_bytes, .. },
        )) => assert!(used_bytes > BUDGET, "{used_bytes}"),
        other => panic!("cached, under the budget: {other:?}"),
    }
    assert!(
        over_memory.allocated_bytes() <= uncached,
        "a failed query returns the cache's charge: {} > {uncached}",
        over_memory.allocated_bytes()
    );
}

// ---------------------------------------------------------------------------
// A block under OPTIONAL or in a UNION branch runs once per outer batch
// ---------------------------------------------------------------------------

const OPTIONAL_SITE: &str = "sql_optional_pushdown";

/// A block below an outer group that the ordinary operators run once per
/// outer row.
struct PerRowShape {
    name: &'static str,
    select: &'static str,
    body: &'static str,
    /// In outer-row order.
    rows: &'static [&'static str],
    /// How many block statements the lane sends.
    statements: usize,
}

/// `VALUES` rows over the shop's customers: 9 is in no table.
const ONE_TWO_THREE_NINE: &str = "VALUES ?c { <http://example.org/customer/3> <http://example.org/customer/9> <http://example.org/customer/1> <http://example.org/customer/2> }";

fn per_row_query(shape: &PerRowShape) -> String {
    let body = shape.body.replace("OUTER", ONE_TWO_THREE_NINE);
    format!(
        "{PREFIX}SELECT {} FROM <crm:main> FROM NAMED <shop-sql:main> WHERE {{ {body}",
        shape.select
    )
}

async fn crm_ledger(fluree: &Fluree) {
    let ledger = fluree.create_ledger("crm:main").await.expect("ledger");
    fluree
        .insert(
            ledger,
            &json!({"@context": {"ex": "http://example.org/"}, "@graph": [
                {"@id": "ex:customer/1", "ex:tier": "gold"},
                {"@id": "ex:customer/3", "ex:tier": "silver"},
                {"@id": "ex:customer/9", "ex:tier": "none"},
            ]}),
        )
        .await
        .expect("insert");
}

/// Run each shape in the lane, then per row with the lanes off, then over the
/// native twin. The per-row path is the oracle for the rows and their order;
/// the twin for the rows alone, since the two paths share the mapping.
async fn check_per_row_shapes(shapes: &[PerRowShape], site: &str) {
    let _lock = KILL_SWITCH.lock().await;
    let (server, fluree) = setup().await;
    crm_ledger(&fluree).await;
    let (store, _tracing_guard) = span_capture::init_test_tracing();
    set_fast_paths_disabled(false);
    let mut failures: Vec<String> = Vec::new();
    for shape in shapes {
        let sparql = per_row_query(shape);
        let name = shape.name;
        let before_events = store.find_events("fast-path outcome").len();
        let before_stmts = block_statements(&server).await.len();
        let lane = ordered_rows_of(&query(&fluree, &sparql).await);
        let sent = block_statements(&server).await[before_stmts..].to_vec();
        if lane != shape.rows {
            failures.push(format!(
                "{name}: rows {lane:#?}\nexpected {:#?}",
                shape.rows
            ));
        }
        let proceeded = proceeded_sites(&store, before_events);
        if !proceeded.iter().any(|s| s == site) {
            failures.push(format!("{name}: `{site}` did not proceed: {proceeded:?}"));
        }
        if sent.len() != shape.statements {
            failures.push(format!(
                "{name}: expected {} statements, sent {sent:#?}",
                shape.statements
            ));
        }
        // A match a LIMIT cut off would read as no match.
        if site == OPTIONAL_SITE && sent.iter().any(|s| s.contains(" LIMIT ")) {
            failures.push(format!("{name}: a LIMIT in a statement: {sent:#?}"));
        }
        set_fast_paths_disabled(true);
        let per_row = ordered_rows_of(&query(&fluree, &sparql).await);
        set_fast_paths_disabled(false);
        if per_row != lane {
            failures.push(format!(
                "{name}: per row {per_row:#?}\nin the lane {lane:#?}"
            ));
        }
        let native = native_rows(&fluree, &sparql).await;
        let mut sorted = lane.clone();
        sorted.sort();
        if native != by_value(&sorted) {
            failures.push(format!(
                "{name}: native twin {native:#?}\nin the lane {sorted:#?}"
            ));
        }
    }
    assert!(failures.is_empty(), "\n{}", failures.join("\n\n"));
}

#[tokio::test]
async fn an_optional_block_is_one_statement_per_outer_batch() {
    check_per_row_shapes(
        &[
            PerRowShape {
                name: "a row with no match comes out once, in its place",
                select: "?c ?n",
                body: "OUTER OPTIONAL { GRAPH <shop-sql:main> { ?c ex:name ?n } } }",
                rows: &[
                    "c=http://example.org/customer/3 n=Cy",
                    "c=http://example.org/customer/9 n=",
                    "c=http://example.org/customer/1 n=Ada",
                    "c=http://example.org/customer/2 n=Bo",
                ],
                statements: 1,
            },
            PerRowShape {
                name: "each of a row's matches",
                select: "?c ?o",
                body: "OUTER OPTIONAL { GRAPH <shop-sql:main> { ?o ex:customer ?c } } }",
                rows: &[
                    "c=http://example.org/customer/3 o=",
                    "c=http://example.org/customer/9 o=",
                    "c=http://example.org/customer/1 o=http://example.org/order/10",
                    "c=http://example.org/customer/1 o=http://example.org/order/11",
                    "c=http://example.org/customer/2 o=http://example.org/order/12",
                ],
                statements: 1,
            },
            PerRowShape {
                name: "equal outer rows each keep their matches",
                select: "?c ?o",
                body: "VALUES ?c { <http://example.org/customer/1> <http://example.org/customer/9> <http://example.org/customer/1> <http://example.org/customer/9> } \
                       OPTIONAL { GRAPH <shop-sql:main> { ?o ex:customer ?c } } }",
                rows: &[
                    "c=http://example.org/customer/1 o=http://example.org/order/10",
                    "c=http://example.org/customer/1 o=http://example.org/order/11",
                    "c=http://example.org/customer/9 o=",
                    "c=http://example.org/customer/1 o=http://example.org/order/10",
                    "c=http://example.org/customer/1 o=http://example.org/order/11",
                    "c=http://example.org/customer/9 o=",
                ],
                statements: 1,
            },
            PerRowShape {
                name: "a match the block's filter drops is no match",
                select: "?c ?t",
                body: "OUTER OPTIONAL { GRAPH <shop-sql:main> { ?o ex:customer ?c ; ex:total ?t FILTER(?t > 50) } } }",
                rows: &[
                    "c=http://example.org/customer/3 t=",
                    "c=http://example.org/customer/9 t=",
                    "c=http://example.org/customer/1 t=99.50",
                    "c=http://example.org/customer/2 t=",
                ],
                statements: 1,
            },
            PerRowShape {
                name: "a filter the engine runs, beside the block",
                select: "?c ?n",
                body: "OUTER OPTIONAL { GRAPH <shop-sql:main> { ?c ex:name ?n } FILTER(STRLEN(?n) = 2) } }",
                rows: &[
                    "c=http://example.org/customer/3 n=Cy",
                    "c=http://example.org/customer/9 n=",
                    "c=http://example.org/customer/1 n=",
                    "c=http://example.org/customer/2 n=Bo",
                ],
                statements: 1,
            },
            PerRowShape {
                name: "a filter comparing the block with the outer row",
                select: "?n ?not",
                body: "VALUES (?c ?not) { (<http://example.org/customer/1> \"Ada\") (<http://example.org/customer/2> \"Ada\") } \
                       OPTIONAL { GRAPH <shop-sql:main> { ?c ex:name ?n } FILTER(?n != ?not) } }",
                rows: &["n= not=Ada", "n=Bo not=Ada"],
                statements: 1,
            },
            PerRowShape {
                name: "an optional member and a BIND in the block",
                select: "?c ?k ?z",
                body: "OUTER OPTIONAL { GRAPH <shop-sql:main> { ?c ex:name ?n OPTIONAL { ?c ex:country ?k } BIND(CONCAT(?n, \"!\") AS ?z) } } }",
                rows: &[
                    "c=http://example.org/customer/3 k=US z=Cy!",
                    "c=http://example.org/customer/9 k= z=",
                    "c=http://example.org/customer/1 k=UK z=Ada!",
                    "c=http://example.org/customer/2 k= z=Bo!",
                ],
                statements: 1,
            },
            PerRowShape {
                name: "a second OPTIONAL reading the first's variable",
                select: "?c ?o ?t",
                body: "VALUES ?c { <http://example.org/customer/2> <http://example.org/customer/1> } \
                       OPTIONAL { GRAPH <shop-sql:main> { ?o ex:customer ?c } } \
                       OPTIONAL { GRAPH <shop-sql:main> { ?o ex:total ?t FILTER(?t < 90) } } }",
                rows: &[
                    "c=http://example.org/customer/2 o=http://example.org/order/12 t=42.00",
                    "c=http://example.org/customer/1 o=http://example.org/order/10 t=",
                    "c=http://example.org/customer/1 o=http://example.org/order/11 t=5.00",
                ],
                statements: 2,
            },
            PerRowShape {
                name: "a LIMIT above stays out of the statement",
                select: "?c ?o",
                body: "OUTER OPTIONAL { GRAPH <shop-sql:main> { ?o ex:customer ?c } } } LIMIT 4",
                rows: &[
                    "c=http://example.org/customer/3 o=",
                    "c=http://example.org/customer/9 o=",
                    "c=http://example.org/customer/1 o=http://example.org/order/10",
                    "c=http://example.org/customer/1 o=http://example.org/order/11",
                ],
                statements: 1,
            },
            PerRowShape {
                name: "an ordered sub-select stays in order",
                select: "?tier ?n",
                body: "{ SELECT ?c ?tier WHERE { ?c ex:tier ?tier } ORDER BY DESC(?tier) LIMIT 3 } \
                       OPTIONAL { GRAPH <shop-sql:main> { ?c ex:name ?n } } }",
                rows: &["n=Cy tier=silver", "n= tier=none", "n=Ada tier=gold"],
                statements: 1,
            },
            PerRowShape {
                name: "a block that shares no variable",
                select: "?x ?n",
                body: "VALUES ?x { 1 2 } OPTIONAL { GRAPH <shop-sql:main> { <http://example.org/customer/2> ex:name ?n } } }",
                rows: &["n=Bo x=1", "n=Bo x=2"],
                statements: 1,
            },
            PerRowShape {
                name: "no outer row the block could match sends nothing",
                select: "?c ?n",
                body: "VALUES ?c { <http://example.org/order/1> \"x\" } OPTIONAL { GRAPH <shop-sql:main> { ?c ex:name ?n } } }",
                rows: &["c=http://example.org/order/1 n=", "c=x n="],
                statements: 0,
            },
            PerRowShape {
                name: "a block the mapping cannot answer sends nothing",
                select: "?c ?n",
                body: "OUTER OPTIONAL { GRAPH <shop-sql:main> { ?c ex:unmapped ?n } } }",
                rows: &[
                    "c=http://example.org/customer/3 n=",
                    "c=http://example.org/customer/9 n=",
                    "c=http://example.org/customer/1 n=",
                    "c=http://example.org/customer/2 n=",
                ],
                statements: 0,
            },
            PerRowShape {
                name: "IRIs that spell one key two ways match only as the row writes it",
                select: "?c ?n",
                body: "VALUES ?c { <http://example.org/customer/1> <http://example.org/customer/01> <http://example.org/customer/%31> } \
                       OPTIONAL { GRAPH <shop-sql:main> { ?c ex:name ?n } } }",
                rows: &[
                    "c=http://example.org/customer/1 n=Ada",
                    "c=http://example.org/customer/01 n=",
                    "c=http://example.org/customer/%31 n=",
                ],
                statements: 1,
            },
            PerRowShape {
                name: "a UNION in the block",
                select: "?c ?v",
                body: "OUTER OPTIONAL { GRAPH <shop-sql:main> { { ?c ex:name ?v } UNION { ?c ex:country ?v } } } }",
                rows: &[
                    "c=http://example.org/customer/3 v=Cy",
                    "c=http://example.org/customer/3 v=US",
                    "c=http://example.org/customer/9 v=",
                    "c=http://example.org/customer/1 v=Ada",
                    "c=http://example.org/customer/1 v=UK",
                    "c=http://example.org/customer/2 v=Bo",
                ],
                statements: 1,
            },
            PerRowShape {
                name: "a count needs no column of either side",
                select: "(COUNT(*) AS ?rows)",
                body: "OUTER OPTIONAL { GRAPH <shop-sql:main> { ?o ex:customer ?c } } }",
                rows: &["rows=5"],
                statements: 1,
            },
        ],
        OPTIONAL_SITE,
    )
    .await;
}

#[tokio::test]
async fn a_union_branch_block_is_one_statement_per_outer_batch() {
    check_per_row_shapes(
        &[
            PerRowShape {
                name: "beside a branch over the ledger",
                select: "?c ?v",
                body: "?c ex:tier ?tier { GRAPH <shop-sql:main> { ?c ex:name ?v } } UNION { ?c ex:tier ?v } } ORDER BY ?c ?v",
                rows: &[
                    "c=http://example.org/customer/1 v=Ada",
                    "c=http://example.org/customer/1 v=gold",
                    "c=http://example.org/customer/3 v=Cy",
                    "c=http://example.org/customer/3 v=silver",
                    "c=http://example.org/customer/9 v=none",
                ],
                statements: 1,
            },
            PerRowShape {
                name: "IRIs that spell one key two ways match only as the row writes it",
                select: "?c ?v",
                body: "VALUES ?c { <http://example.org/customer/1> <http://example.org/customer/01> <http://example.org/customer/%31> } \
                       { GRAPH <shop-sql:main> { ?c ex:name ?v } } UNION { GRAPH <shop-sql:main> { ?c ex:country ?v } } } ORDER BY ?v",
                rows: &[
                    "c=http://example.org/customer/1 v=Ada",
                    "c=http://example.org/customer/1 v=UK",
                ],
                statements: 2,
            },
            PerRowShape {
                name: "two block branches, one filtered beside its block",
                select: "?c ?n ?t",
                body: "OUTER { GRAPH <shop-sql:main> { ?c ex:name ?n } FILTER(STRLEN(?n) = 2) } \
                       UNION { GRAPH <shop-sql:main> { ?o ex:customer ?c ; ex:total ?t } } } ORDER BY ?c ?n ?t",
                rows: &[
                    "c=http://example.org/customer/1 n= t=5.00",
                    "c=http://example.org/customer/1 n= t=99.50",
                    "c=http://example.org/customer/2 n= t=42.00",
                    "c=http://example.org/customer/2 n=Bo t=",
                    "c=http://example.org/customer/3 n=Cy t=",
                ],
                statements: 2,
            },
        ],
        SITE,
    )
    .await;
}

/// An outer row that leaves the join variable unbound is compatible with every
/// row of the block and takes its value, beside rows that bind it. Lane-only,
/// against the rows SPARQL's left join gives: a `GRAPH` run per row keeps the
/// outer row's unbound `?c`, over a source and over a ledger alike.
#[tokio::test]
async fn an_unbound_outer_variable_takes_the_optional_blocks_value() {
    let _lock = KILL_SWITCH.lock().await;
    let (server, fluree) = setup().await;
    crm_ledger(&fluree).await;
    set_fast_paths_disabled(false);
    let sparql = format!(
        "{PREFIX}SELECT ?c ?n ?tag FROM <crm:main> FROM NAMED <shop-sql:main> WHERE {{ \
         VALUES (?tag ?c) {{ (\"a\" <http://example.org/customer/9>) (\"b\" UNDEF) (\"c\" <http://example.org/customer/2>) }} \
         OPTIONAL {{ GRAPH <shop-sql:main> {{ ?c ex:name ?n }} }} }}"
    );
    assert_eq!(
        ordered_rows_of(&query(&fluree, &sparql).await),
        [
            "c=http://example.org/customer/9 n= tag=a",
            "c=http://example.org/customer/1 n=Ada tag=b",
            "c=http://example.org/customer/2 n=Bo tag=b",
            "c=http://example.org/customer/3 n=Cy tag=b",
            "c=http://example.org/customer/2 n=Bo tag=c",
        ]
    );
    assert_eq!(block_statements(&server).await.len(), 1);
}

/// A `FILTER` or `BIND` beside a block reads the joined row: a `?k` the block
/// leaves unbound is the outer row's there. Inside the block, which reads many
/// outer rows at once, it would be unbound. A filter written in a `UNION` branch
/// is that branch's own and does not read the outer row.
#[tokio::test]
async fn what_stands_beside_a_block_reads_the_joined_row() {
    let _lock = KILL_SWITCH.lock().await;
    let (_server, fluree) = setup().await;
    crm_ledger(&fluree).await;
    set_fast_paths_disabled(false);
    // The source has a country for customer 1 and none for customer 2.
    let outer = "VALUES (?c ?k) { (<http://example.org/customer/2> \"x\") (<http://example.org/customer/1> UNDEF) (<http://example.org/customer/2> UNDEF) }";
    let block = "GRAPH <shop-sql:main> { ?c ex:name ?n OPTIONAL { ?c ex:country ?k } }";
    let unbound = "FILTER(!BOUND(?k))";
    let mut failures: Vec<String> = Vec::new();
    for (body, select, expected) in [
        (
            format!("OPTIONAL {{ {block} {unbound} }}"),
            "?c ?k ?n",
            &[
                "c=http://example.org/customer/1 k= n=",
                "c=http://example.org/customer/2 k= n=Bo",
                "c=http://example.org/customer/2 k=x n=",
            ][..],
        ),
        (format!("{block} {unbound}"), "?k ?n", &["k= n=Bo"]),
        (
            format!("{block} BIND(BOUND(?k) AS ?b)"),
            "?b ?k ?n",
            &["b=false k= n=Bo", "b=true k=UK n=Ada", "b=true k=x n=Bo"],
        ),
        (
            format!("{{ {block} }} UNION {{ {block} }} {unbound}"),
            "?k ?n",
            &["k= n=Bo", "k= n=Bo"],
        ),
        (
            format!("{{ {block} {unbound} }} UNION {{ ?c ex:none ?n }}"),
            "?k ?n",
            &["k= n=Bo", "k=x n=Bo"],
        ),
    ] {
        let sparql = format!(
            "{PREFIX}SELECT {select} FROM <crm:main> FROM NAMED <shop-sql:main> WHERE {{ {outer} {body} }}"
        );
        let rows = rows_of(&query(&fluree, &sparql).await);
        if rows != expected {
            failures.push(format!("{body}\nrows {rows:#?}\nexpected {expected:#?}"));
        }
    }
    assert!(failures.is_empty(), "\n{}", failures.join("\n\n"));
}

/// Outer rows scanned from an index come through another scan than those of a
/// ledger with none. They join a block alike, in one statement.
#[tokio::test]
async fn an_indexed_outer_ledger_joins_as_an_unindexed_one() {
    let _lock = KILL_SWITCH.lock().await;
    let (server, fluree) = setup().await;
    crm_ledger(&fluree).await;
    set_fast_paths_disabled(false);
    let name = "GRAPH <shop-sql:main> { ?c ex:name ?n }";
    let shapes = [
        (
            format!("?c ex:tier ?tier . {name}"),
            &["n=Ada tier=gold", "n=Cy tier=silver"][..],
        ),
        (
            format!("?c ex:tier ?tier OPTIONAL {{ {name} }}"),
            &["n= tier=none", "n=Ada tier=gold", "n=Cy tier=silver"],
        ),
        (
            format!("?c ex:tier ?tier {{ {name} }} UNION {{ ?c ex:tier ?n }}"),
            &[
                "n=Ada tier=gold",
                "n=Cy tier=silver",
                "n=gold tier=gold",
                "n=none tier=none",
                "n=silver tier=silver",
            ],
        ),
    ];
    let mut failures: Vec<String> = Vec::new();
    for indexed in [false, true] {
        if indexed {
            fluree
                .reindex("crm:main", fluree_db_api::ReindexOptions::default())
                .await
                .expect("reindex");
        }
        let ledger = fluree.ledger("crm:main").await.expect("ledger");
        assert_eq!(ledger.snapshot.range_provider.is_some(), indexed);
        for (body, expected) in &shapes {
            let sparql = format!(
                "{PREFIX}SELECT ?n ?tier FROM <crm:main> FROM NAMED <shop-sql:main> WHERE {{ {body} }}"
            );
            let before = block_statements(&server).await.len();
            let rows = rows_of(&query(&fluree, &sparql).await);
            let sent = block_statements(&server).await.len() - before;
            if rows != *expected || sent != 1 {
                failures.push(format!(
                    "{body}\nindexed: {indexed}, {sent} statements\nrows {rows:#?}\nexpected {expected:#?}"
                ));
            }
        }
    }
    assert!(failures.is_empty(), "\n{}", failures.join("\n\n"));
}

/// The provenance a row takes in a dataset spanning ledgers is the source's
/// for what the block bound and nothing else: an outer IRI the block never
/// mentions, or one it leaves unbound, is read by its own ledger's namespaces.
#[tokio::test]
async fn an_outer_iri_keeps_its_own_provenance() {
    let _lock = KILL_SWITCH.lock().await;
    let (_server, fluree) = setup().await;
    crm_ledger(&fluree).await;
    set_fast_paths_disabled(false);
    let outer = "VALUES ?x { <http://example.org/customer/9> }";
    let named = "GRAPH <shop-sql:main> { <http://example.org/customer/1> ex:name ?n }";
    let ordered =
        "GRAPH <shop-sql:main> { ?o ex:total ?t OPTIONAL { ?o ex:customer ?x } FILTER(?t = 7) }";
    for (body, select, expected) in [
        (
            format!("{outer} {named}"),
            "?x ?n",
            "n=Ada x=http://example.org/customer/9",
        ),
        (
            format!("{outer} OPTIONAL {{ {named} }}"),
            "?x ?n",
            "n=Ada x=http://example.org/customer/9",
        ),
        (
            format!("{outer} {ordered}"),
            "?x ?o",
            "o=http://example.org/order/13 x=http://example.org/customer/9",
        ),
    ] {
        let sparql = format!(
            "{PREFIX}SELECT {select} FROM <crm:main> FROM NAMED <shop-sql:main> WHERE {{ {body} }}"
        );
        assert_eq!(
            rows_of(&query(&fluree, &sparql).await),
            vec![expected.to_string()],
            "{body}"
        );
    }
}

/// An IRI the query writes, in `VALUES`, a `BIND` or a sub-select of either, is
/// the same term after a block has joined on it: what follows the block still
/// matches it, and grouping does not split it. The dataset spans ledgers, where
/// the block's rows carry their ledger.
#[tokio::test]
async fn a_written_outer_iri_still_matches_after_a_block() {
    let _lock = KILL_SWITCH.lock().await;
    let (_server, fluree) = setup().await;
    crm_ledger(&fluree).await;
    let values = "VALUES ?c { <http://example.org/customer/1> <http://example.org/customer/3> }";
    let bound = "BIND(<http://example.org/customer/1> AS ?c)";
    let name = "GRAPH <shop-sql:main> { ?c ex:name ?n }";
    let mut failures: Vec<String> = Vec::new();
    for (select, body, expected) in [
        (
            "?n ?tier",
            format!("{values} OPTIONAL {{ {name} ?c ex:tier ?tier }}"),
            &["n=Ada tier=gold", "n=Cy tier=silver"][..],
        ),
        (
            "?n ?tier",
            format!("{values} OPTIONAL {{ ?c ex:tier ?tier OPTIONAL {{ {name} }} }}"),
            &["n=Ada tier=gold", "n=Cy tier=silver"],
        ),
        (
            "?n ?tier",
            format!("{{ SELECT ?c WHERE {{ {values} }} }} OPTIONAL {{ {name} ?c ex:tier ?tier }}"),
            &["n=Ada tier=gold", "n=Cy tier=silver"],
        ),
        (
            "?n ?tier",
            format!("{bound} OPTIONAL {{ {name} ?c ex:tier ?tier }}"),
            &["n=Ada tier=gold"],
        ),
        (
            "?n ?k",
            format!("{values} OPTIONAL {{ {name} GRAPH <shop-sql:main> {{ ?c ex:country ?k }} }}"),
            &["k=UK n=Ada", "k=US n=Cy"],
        ),
        (
            "?c (COUNT(*) AS ?rows)",
            format!("{values} {{ {name} }} UNION {{ ?c ex:tier ?n }}"),
            &[
                "c=http://example.org/customer/1 rows=2",
                "c=http://example.org/customer/3 rows=2",
            ],
        ),
        (
            "DISTINCT ?c",
            format!("{values} {{ {name} }} UNION {{ ?c ex:tier ?n }}"),
            &[
                "c=http://example.org/customer/1",
                "c=http://example.org/customer/3",
            ],
        ),
        (
            "?n",
            format!("{values} {name} FILTER EXISTS {{ ?c ex:tier \"gold\" }}"),
            &["n=Ada"],
        ),
        // No block: the mismatch is the ledger's own rows against the query's.
        (
            "?c",
            format!("{values} FILTER EXISTS {{ ?c ex:tier \"gold\" }}"),
            &["c=http://example.org/customer/1"],
        ),
    ] {
        let tail = if select.contains("COUNT") {
            "GROUP BY ?c"
        } else {
            ""
        };
        let sparql = format!(
            "{PREFIX}SELECT {select} FROM <crm:main> FROM NAMED <shop-sql:main> WHERE {{ {body} }} {tail}"
        );
        for disabled in [false, true] {
            set_fast_paths_disabled(disabled);
            let rows = rows_of(&query(&fluree, &sparql).await);
            set_fast_paths_disabled(false);
            if rows != expected {
                failures.push(format!(
                    "{sparql}\nfast paths disabled: {disabled}\nrows {rows:#?}\nexpected {expected:#?}"
                ));
            }
        }
    }
    assert!(failures.is_empty(), "\n{}", failures.join("\n\n"));
}

/// Literals that write one number three ways are one key: as three, the row
/// equal to all of them would come back three times. The join on terms then
/// keeps the outer row of the column's own datatype, as the per-row path does.
/// (A ledger matches a bound number by value, so it is no oracle here.)
#[tokio::test]
async fn one_number_written_three_ways_matches_a_row_once() {
    let _lock = KILL_SWITCH.lock().await;
    let (server, fluree) = setup().await;
    crm_ledger(&fluree).await;
    let sparql = format!(
        "{PREFIX}SELECT ?tag ?o FROM <crm:main> FROM NAMED <shop-sql:main> WHERE {{ \
         VALUES (?tag ?t) {{ (\"decimal\" 42.0) (\"integer\" 42) (\"double\" 4.2e1) }} \
         OPTIONAL {{ GRAPH <shop-sql:main> {{ ?o ex:total ?t }} }} }}"
    );
    let expected = [
        "o=http://example.org/order/12 tag=decimal",
        "o= tag=integer",
        "o= tag=double",
    ];
    set_fast_paths_disabled(false);
    assert_eq!(ordered_rows_of(&query(&fluree, &sparql).await), expected);
    assert_eq!(block_statements(&server).await.len(), 1);
    set_fast_paths_disabled(true);
    let per_row = ordered_rows_of(&query(&fluree, &sparql).await);
    set_fast_paths_disabled(false);
    assert_eq!(per_row, expected);
}

/// A `LIMIT` in a statement counts rows before the outer rows meet them, so it
/// may go only with the whole key set. An outer row that leaves one variable
/// unbound sends the block without its keys, and an IRI that spells a key its
/// row does not would fetch a row that joins nothing.
#[tokio::test]
async fn a_limit_counts_only_rows_that_join() {
    let _lock = KILL_SWITCH.lock().await;
    let (server, fluree) = setup().await;
    crm_ledger(&fluree).await;
    set_fast_paths_disabled(false);
    let partly_bound = "VALUES (?c ?n) { (<http://example.org/customer/2> UNDEF) (<http://example.org/customer/3> \"Cy\") }";
    let aliases = "VALUES ?c { <http://example.org/customer/01> <http://example.org/customer/%32> <http://example.org/customer/3> }";
    let block = "GRAPH <shop-sql:main> { ?c ex:name ?n }";
    let union = "{ GRAPH <shop-sql:main> { ?c ex:name ?n } } UNION { GRAPH <shop-sql:main> { ?c ex:absent ?n } }";
    for (outer, all) in [
        (
            partly_bound,
            vec![
                "c=http://example.org/customer/2 n=Bo",
                "c=http://example.org/customer/3 n=Cy",
            ],
        ),
        (aliases, vec!["c=http://example.org/customer/3 n=Cy"]),
    ] {
        for body in [block, union] {
            for order in ["", " ORDER BY ?n"] {
                let sparql = format!(
                    "{PREFIX}SELECT ?c ?n FROM <crm:main> FROM NAMED <shop-sql:main> WHERE {{ {outer} {body} }}{order}"
                );
                assert_eq!(rows_of(&query(&fluree, &sparql).await), all, "{sparql}");
                let limited = rows_of(&query(&fluree, &format!("{sparql} LIMIT 1")).await);
                assert_eq!(limited.len(), 1, "{sparql}");
                assert!(
                    if order.is_empty() {
                        all.contains(&limited[0].as_str())
                    } else {
                        limited[0] == all[0]
                    },
                    "{sparql}: {limited:?}"
                );
            }
        }
    }

    // Every outer row bound: the limit still goes with the keys.
    let before = block_statements(&server).await.len();
    let sparql = format!(
        "{PREFIX}SELECT ?c ?n FROM <crm:main> FROM NAMED <shop-sql:main> WHERE {{ \
         VALUES ?c {{ <http://example.org/customer/1> <http://example.org/customer/3> }} {block} }} LIMIT 1"
    );
    assert_eq!(rows_of(&query(&fluree, &sparql).await).len(), 1);
    let sent = block_statements(&server).await[before..].to_vec();
    assert!(
        sent.len() == 1 && sent[0].ends_with(" LIMIT 1"),
        "{sent:#?}"
    );
}

/// With no outer row there is nothing to ask: the source is not probed, so
/// one that is down does not fail the query.
#[tokio::test]
async fn an_optional_block_without_outer_rows_never_reaches_the_source() {
    let _lock = KILL_SWITCH.lock().await;
    let (server, fluree) = setup().await;
    crm_ledger(&fluree).await;
    set_fast_paths_disabled(false);
    // Answers nothing from here on, and forgets the requests of the setup.
    server.reset().await;
    let sparql = |outer: &str| {
        format!(
            "{PREFIX}SELECT ?c ?n FROM <crm:main> FROM NAMED <shop-sql:main> WHERE {{ \
             {outer} OPTIONAL {{ GRAPH <shop-sql:main> {{ ?c ex:name ?n }} }} }}"
        )
    };
    let empty = query(&fluree, &sparql("?c ex:tier \"absent\"")).await;
    assert!(rows_of(&empty).is_empty());
    assert!(server
        .received_requests()
        .await
        .unwrap_or_default()
        .is_empty());
    // One outer row does need it.
    fluree
        .query_from()
        .sparql(&sparql("?c ex:tier \"gold\""))
        .execute_formatted()
        .await
        .expect_err("the source is down");
}

/// Past the key-set cap the block is counted and held, and an outer side of
/// several batches is several settlements. Neither loses a row, repeats one,
/// or moves it.
#[tokio::test]
async fn an_optional_block_keeps_every_row_of_a_large_outer_side() {
    const MISSES: usize = 2_500;
    let _lock = KILL_SWITCH.lock().await;
    let (server, fluree) = setup().await;
    crm_ledger(&fluree).await;
    set_fast_paths_disabled(false);
    // A customer with a name at each end and in the middle of the misses.
    let ids: Vec<usize> = (0..MISSES)
        .map(|i| match i {
            0 => 1,
            1_250 => 2,
            2_499 => 3,
            _ => 10_000 + i,
        })
        .collect();
    let values: String = ids
        .iter()
        .map(|i| format!("<http://example.org/customer/{i}> "))
        .collect();
    let expected: Vec<String> = ids
        .iter()
        .map(|i| {
            let name = ["", "Ada", "Bo", "Cy"].get(*i).copied().unwrap_or("");
            format!("c=http://example.org/customer/{i} n={name}")
        })
        .collect();
    let sparql = format!(
        "{PREFIX}SELECT ?c ?n FROM <crm:main> FROM NAMED <shop-sql:main> WHERE {{ \
         VALUES ?c {{ {values}}} OPTIONAL {{ GRAPH <shop-sql:main> {{ ?c ex:name ?n }} }} }}"
    );
    let before = block_statements(&server).await.len();
    let rows = ordered_rows_of(&query(&fluree, &sparql).await);
    assert_eq!(rows.len(), expected.len());
    assert_eq!(rows, expected);
    let sent = block_statements(&server).await[before..].to_vec();
    assert!(
        sent.len() <= 4 && sent.iter().any(|s| s.starts_with("SELECT COUNT(*)")),
        "the block was counted once the outer side passed the cap: {} statements",
        sent.len()
    );
}

/// The matches a left join holds until its outer batch is settled count
/// against the query's memory budget, and are given back.
#[tokio::test]
async fn an_optional_blocks_matches_count_against_the_memory_budget() {
    const EVENTS: i64 = 4_000;
    const BUDGET: usize = 500_000;
    let _lock = KILL_SWITCH.lock().await;
    let events = (1..=EVENTS).map(|id| vec![json!(id), json!(1)]).collect();
    let server = FakeSql::new()
        .table(Table::new(
            "buckets.events",
            &[("id", "bigint"), ("bucket", "bigint")],
            events,
        ))
        .mount()
        .await;
    let fluree = FlureeBuilder::memory().build_memory();
    fluree
        .create_sql_graph_source(SqlCreateConfig::new(
            "buckets-sql",
            server.uri(),
            BUCKETS_R2RML.to_string(),
        ))
        .await
        .expect("create sql source");
    crm_ledger(&fluree).await;
    set_fast_paths_disabled(false);
    let sparql = format!(
        "{PREFIX}SELECT (COUNT(?e) AS ?n) FROM <crm:main> FROM NAMED <buckets-sql:main> WHERE {{ \
         VALUES ?k {{ <http://example.org/bucket/1> <http://example.org/bucket/2> }} \
         OPTIONAL {{ GRAPH <buckets-sql:main> {{ ?e ex:bucket ?k }} }} }}"
    );
    let run = |budget: Option<usize>| {
        let cancellation = fluree_db_api::QueryCancellation::new();
        if let Some(budget) = budget {
            cancellation.set_memory_limit(budget);
        }
        let query = fluree
            .query_from()
            .sparql(&sparql)
            .cancellation(cancellation.clone());
        async move { (query.execute_formatted().await, cancellation) }
    };

    let (free, free_memory) = run(None).await;
    assert_eq!(rows_of(&free.expect("without a budget")), ["n=4000"]);
    assert!(
        free_memory.allocated_bytes() < BUDGET,
        "a finished query returns the matches' charge: {}",
        free_memory.allocated_bytes()
    );
    let (over, _) = run(Some(BUDGET)).await;
    match over {
        Err(fluree_db_api::ApiError::Query(
            fluree_db_query::QueryError::MemoryBudgetExceeded { used_bytes, .. },
        )) => assert!(used_bytes > BUDGET, "{used_bytes}"),
        other => panic!("4,000 matches under the budget: {other:?}"),
    }
}

/// A join of local patterns hands its rows on a few at a time, and each hand-on
/// was an outer batch with a statement of its own. The rows are gathered first,
/// whichever way the block joins them and however many ledgers they come from.
#[tokio::test]
async fn an_outer_side_that_arrives_in_pieces_is_one_statement() {
    const CUSTOMERS: usize = 24;
    let _lock = KILL_SWITCH.lock().await;
    let (server, fluree) = setup().await;
    let customers: Vec<Value> = (1..=CUSTOMERS)
        .map(|i| {
            json!({
                "@id": format!("ex:customer/{i}"),
                "ex:tier": format!("t{i:02}"),
                "ex:region": {"@id": format!("ex:region/{}", i % 3)},
            })
        })
        .collect();
    let regions: Vec<Value> = (0..3)
        .map(|i| json!({"@id": format!("ex:region/{i}"), "ex:label": format!("r{i}")}))
        .collect();
    for (ledger, graph) in [("wide:main", customers), ("regions:main", regions)] {
        let created = fluree.create_ledger(ledger).await.expect("ledger");
        fluree
            .insert(
                created,
                &json!({"@context": {"ex": "http://example.org/"}, "@graph": graph}),
            )
            .await
            .expect("insert");
    }
    let one = ("FROM <wide:main>", "?c ex:tier ?tier ; ex:region ?r .");
    let two = (
        "FROM <wide:main> FROM <regions:main>",
        "?c ex:tier ?tier ; ex:region ?r . ?r ex:label ?l .",
    );
    let name = "GRAPH <shop-sql:main> { ?c ex:name ?n }";
    let mut failures: Vec<String> = Vec::new();
    for (from, outer) in [one, two] {
        for (body, rows) in [
            (format!("{outer} {name} }}"), 3),
            (format!("{outer} OPTIONAL {{ {name} }} }}"), CUSTOMERS),
            (
                format!("{outer} {{ {name} }} UNION {{ ?c ex:tier ?n }} }}"),
                CUSTOMERS + 3,
            ),
        ] {
            let sparql = format!(
                "{PREFIX}SELECT ?tier ?n {from} FROM NAMED <shop-sql:main> WHERE {{ {body}"
            );
            set_fast_paths_disabled(false);
            let before = block_statements(&server).await.len();
            let lane = rows_of(&query(&fluree, &sparql).await);
            let sent = block_statements(&server).await.len() - before;
            set_fast_paths_disabled(true);
            let per_row = rows_of(&query(&fluree, &sparql).await);
            set_fast_paths_disabled(false);
            if lane.len() != rows || lane != per_row {
                failures.push(format!("{body}: {lane:#?}\nper row {per_row:#?}"));
            }
            if sent != 1 {
                failures.push(format!("{body}\n{from}: {sent} statements"));
            }
        }
    }
    assert!(failures.is_empty(), "\n{}", failures.join("\n\n"));
}

/// Every outer row of a left join is at least one result row, so a `LIMIT`
/// above it needs no more of them than it keeps: no key past that is sent.
#[tokio::test]
async fn a_limit_above_an_optional_block_bounds_the_gathered_rows() {
    let _lock = KILL_SWITCH.lock().await;
    let (server, fluree) = setup().await;
    let ledger = fluree.create_ledger("wide:main").await.expect("ledger");
    let customers: Vec<Value> = (1..=24)
        .map(|i| {
            json!({
                "@id": format!("ex:customer/{i}"),
                "ex:tier": format!("t{i:02}"),
                "ex:region": format!("r{}", i % 3),
            })
        })
        .collect();
    fluree
        .insert(
            ledger,
            &json!({"@context": {"ex": "http://example.org/"}, "@graph": customers}),
        )
        .await
        .expect("insert");
    set_fast_paths_disabled(false);
    let sparql = format!(
        "{PREFIX}SELECT ?c ?n FROM <wide:main> FROM NAMED <shop-sql:main> WHERE {{ \
         ?c ex:tier ?tier ; ex:region ?r . \
         OPTIONAL {{ GRAPH <shop-sql:main> {{ ?c ex:name ?n }} }} }} LIMIT 4"
    );
    let before = block_statements(&server).await.len();
    assert_eq!(rows_of(&query(&fluree, &sparql).await).len(), 4);
    let sent = block_statements(&server).await[before..].to_vec();
    let [sent] = sent.as_slice() else {
        panic!("one statement: {sent:#?}");
    };
    let keys = sent.split("(VALUES ").nth(1).expect("a key set");
    let keys = keys.split(") AS ").next().unwrap_or_default();
    assert_eq!(keys.matches('(').count(), 4, "{sent}");
}

/// JSON-LD shares the IR, so its `optional` and `union` take the same paths.
#[tokio::test]
async fn jsonld_optional_and_union_blocks_are_batched_too() {
    let _lock = KILL_SWITCH.lock().await;
    let (server, fluree) = setup().await;
    crm_ledger(&fluree).await;
    let (store, _tracing_guard) = span_capture::init_test_tracing();
    set_fast_paths_disabled(false);
    let block = json!(["graph", "shop-sql:main", {"@id": "?c", "ex:name": "?v"}]);
    let tier = json!({"@id": "?c", "ex:tier": "?tier"});
    for (where_, site, expected) in [
        (
            json!([tier, ["optional", block]]),
            OPTIONAL_SITE,
            vec!["tier=gold v=Ada", "tier=none v=", "tier=silver v=Cy"],
        ),
        (
            json!([tier, ["union", [block], {"@id": "?c", "ex:tier": "?v"}]]),
            SITE,
            vec![
                "tier=gold v=Ada",
                "tier=gold v=gold",
                "tier=none v=none",
                "tier=silver v=Cy",
                "tier=silver v=silver",
            ],
        ),
    ] {
        let before_events = store.find_events("fast-path outcome").len();
        let before_stmts = block_statements(&server).await.len();
        let out = fluree
            .query_from()
            .jsonld(&json!({
                "@context": {"ex": "http://example.org/"},
                "from": "crm:main",
                "from-named": ["shop-sql:main"],
                "select": ["?tier", "?v"],
                "where": where_,
            }))
            .execute_formatted()
            .await
            .expect("json-ld query");
        assert_eq!(jsonld_rows_of(&out, &["?tier", "?v"]), expected);
        assert!(proceeded_sites(&store, before_events)
            .iter()
            .any(|s| s == site));
        assert_eq!(block_statements(&server).await.len(), before_stmts + 1);
    }
}

/// The JSON-LD twin of [`a_written_outer_iri_still_matches_after_a_block`].
#[tokio::test]
async fn a_written_outer_iri_still_matches_after_a_jsonld_block() {
    let _lock = KILL_SWITCH.lock().await;
    let (_server, fluree) = setup().await;
    crm_ledger(&fluree).await;
    set_fast_paths_disabled(false);
    let values = json!(["values", ["?c", [{"@id": "ex:customer/1"}, {"@id": "ex:customer/3"}]]]);
    let block = json!(["graph", "shop-sql:main", {"@id": "?c", "ex:name": "?v"}]);
    let tier = json!({"@id": "?c", "ex:tier": "?tier"});
    for (query, select, expected) in [
        (
            json!({"select": ["?v", "?tier"], "where": [values, ["optional", block, tier]]}),
            &["?v", "?tier"],
            ["tier=gold v=Ada", "tier=silver v=Cy"],
        ),
        (
            json!({
                "select": ["?c", "(as (count ?v) ?rows)"],
                "where": [values, ["union", [block], {"@id": "?c", "ex:tier": "?v"}]],
                "groupBy": ["?c"],
            }),
            &["?c", "?rows"],
            [
                "c=http://example.org/customer/1 rows=2",
                "c=http://example.org/customer/3 rows=2",
            ],
        ),
    ] {
        let mut query = query;
        query["@context"] = json!({"ex": "http://example.org/"});
        query["from"] = json!("crm:main");
        query["from-named"] = json!(["shop-sql:main"]);
        let out = fluree
            .query_from()
            .jsonld(&query)
            .execute_formatted()
            .await
            .expect("json-ld query");
        assert_eq!(jsonld_rows_of(&out, select), expected, "{query}");
    }
}

/// The JSON-LD twin of [`what_stands_beside_a_block_reads_the_joined_row`].
#[tokio::test]
async fn what_stands_beside_a_jsonld_block_reads_the_joined_row() {
    let _lock = KILL_SWITCH.lock().await;
    let (_server, fluree) = setup().await;
    crm_ledger(&fluree).await;
    set_fast_paths_disabled(false);
    let outer = json!(["values", [["?c", "?k"], [
        [{"@id": "ex:customer/2"}, "x"],
        [{"@id": "ex:customer/1"}, null],
        [{"@id": "ex:customer/2"}, null],
    ]]]);
    let block = json!(["graph", "shop-sql:main",
        {"@id": "?c", "ex:name": "?n"},
        ["optional", {"@id": "?c", "ex:country": "?k"}],
    ]);
    let unbound = json!(["filter", "(not (bound ?k))"]);
    for (where_, expected) in [
        (
            json!([outer, ["optional", block, unbound]]),
            &["k= n=", "k= n=Bo", "k=x n="][..],
        ),
        (json!([outer, block, unbound]), &["k= n=Bo"]),
        (
            json!([outer, ["union", [block], [block]], unbound]),
            &["k= n=Bo", "k= n=Bo"],
        ),
    ] {
        let out = fluree
            .query_from()
            .jsonld(&json!({
                "@context": {"ex": "http://example.org/"},
                "from": "crm:main",
                "from-named": ["shop-sql:main"],
                "select": ["?k", "?n"],
                "where": where_,
            }))
            .execute_formatted()
            .await
            .expect("json-ld query");
        assert_eq!(jsonld_rows_of(&out, &["?k", "?n"]), expected, "{where_}");
    }
}

/// A source's IRI and the same IRI read from another ledger are one term,
/// also when the outer ledger is indexed and holds it nowhere.
#[tokio::test]
async fn a_sources_iris_meet_another_ledgers_over_an_indexed_outer_ledger() {
    let _lock = KILL_SWITCH.lock().await;
    let block = "GRAPH <shop-sql:main> { ?c ex:name ?n }";
    let blocked = "GRAPH <flags:main> { ?c ex:blocked true }";
    let kept: &[&str] = &["n=Bo", "n=Cy"];
    let one: &[&str] = &["c=http://example.org/customer/1"];
    let shapes = [
        (
            "MINUS",
            "?n",
            format!("{block} MINUS {{ {blocked} }}"),
            kept,
        ),
        (
            "MINUS after an OPTIONAL block",
            "?n",
            format!("?x ex:is ?tier OPTIONAL {{ {block} }} MINUS {{ {blocked} }}"),
            kept,
        ),
        (
            "DISTINCT",
            "DISTINCT ?c",
            format!("{{ GRAPH <shop-sql:main> {{ ?c ex:name \"Ada\" }} }} UNION {{ {blocked} }}"),
            one,
        ),
        ("a join", "?c", format!("{block} {blocked}"), one),
    ];
    let mut failures: Vec<String> = Vec::new();
    for indexed in [false, true] {
        let (_server, fluree) = setup().await;
        for (id, turtle) in [
            ("crm:main", "<http://example.org/x> ex:is \"open\" ."),
            (
                "flags:main",
                "<http://example.org/customer/1> ex:blocked true .",
            ),
        ] {
            let ledger = fluree.create_ledger(id).await.expect("ledger");
            let turtle = format!("@prefix ex: <http://example.org/> .\n{turtle}");
            fluree.insert_turtle(ledger, &turtle).await.expect("insert");
            if indexed {
                fluree
                    .reindex(id, fluree_db_api::ReindexOptions::default())
                    .await
                    .expect("reindex");
                fluree.disconnect_ledger(id).await;
            }
        }
        for (what, select, body, expected) in &shapes {
            let sparql = format!(
                "{PREFIX}SELECT {select} FROM <crm:main> FROM NAMED <shop-sql:main> \
                 FROM NAMED <flags:main> WHERE {{ {body} }}"
            );
            let rows = rows_of(&query(&fluree, &sparql).await);
            if rows != *expected {
                failures.push(format!(
                    "{what}, indexed {indexed}: {rows:?}, expected {expected:?}"
                ));
            }
        }
    }
    assert!(failures.is_empty(), "\n{}", failures.join("\n"));
}
