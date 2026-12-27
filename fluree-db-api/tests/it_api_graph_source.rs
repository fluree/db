//! End to end over an API graph source: a fake HTTP API that records what it is
//! asked, and the same triples in an ordinary ledger as the oracle for every
//! answer.

#![cfg(all(feature = "http", feature = "native"))]

#[path = "support/span_capture.rs"]
mod span_capture;

use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use fluree_db_api::{
    ApiError, ApiSourceCreateConfig, Fluree, FlureeBuilder, QueryExecutionOptions,
};
use fluree_db_http::{ApiMapping, Json, Values};
use fluree_db_iceberg::auth::AuthConfig;
use serde_json::{json, Value};
use wiremock::matchers::any;
use wiremock::{Mock, MockServer, Request, Respond, ResponseTemplate};

const PAY: &str = "https://example.org/pay#";
const PAYEE: &str = "https://example.org/payee/";

const PAYEES_MAPPING: &str = r#"{
  "version": 1,
  "@context": {"ex": "https://example.org/pay#", "xsd": "http://www.w3.org/2001/XMLSchema#"},
  "subject": SUBJECT,
  "request": {"get": "/payees/{payeeId}", "headers": {"X-Request-Id": "{new.uuid}"}},
  "node": {
    "@from": "$.data",
    "@id": "https://example.org/payee/{payeeId}",
    "@type": "ex:Payee",
    "ex:status": "$.status.code",
    "ex:enrolledOn": {"@value": "$.enrolled", "@type": "xsd:date", "@format": "MM/dd/yyyy"},
    "ex:limit": {"@value": "$.limit", "@type": "xsd:decimal"},
    "ex:tag": "$.tags[*]",
    "ex:bank": {"@id": "https://example.org/bank/{$.bank}"}
  }
}"#;

/// A second request about the same subjects.
const BALANCES: &str = r#"{
  "version": 1,
  "@context": {"ex": "https://example.org/pay#", "xsd": "http://www.w3.org/2001/XMLSchema#"},
  "subject": SUBJECT,
  "request": {"get": "/balances/{payeeId}"},
  "node": {
    "@id": "https://example.org/payee/{payeeId}",
    "ex:balance": {"@value": "$.balance", "@type": "xsd:integer"}
  }
}"#;

const BANKS: &str = r#"{
  "version": 1,
  "@context": {"ex": "https://example.org/pay#"},
  "subject": "any",
  "request": {"get": "/banks/{bankId}"},
  "node": {"@id": "https://example.org/bank/{bankId}", "ex:bankName": "$.name"}
}"#;

/// What the API holds at `path`; `None` for a 404.
fn held(path: &str) -> Option<String> {
    let (kind, id) = path.trim_start_matches('/').split_once('/')?;
    let n: usize = id.parse().ok()?;
    match kind {
        "payees" if n % 12 != 5 => {
            let status = match n % 12 {
                7 => String::new(),
                _ => format!(
                    r#""status": {{"code": "{}"}},"#,
                    ["ACTIVE", "PENDING", "CLOSED"][n % 3]
                ),
            };
            let enrolled = match n % 4 {
                0 => "null".to_string(),
                _ => format!(r#""{:02}/{:02}/20{:02}""#, n % 12 + 1, n % 28 + 1, n % 24),
            };
            let limit = match n % 5 {
                0 => "null".to_string(),
                1 => "3000.10".to_string(),
                m => format!("{}", m * 100),
            };
            let tags: Vec<String> = (0..n % 3).map(|t| format!(r#""t{t}""#)).collect();
            Some(format!(
                r#"{{"data": {{{status} "enrolled": {enrolled}, "limit": {limit},
                    "tags": [{}], "bank": "{}", "unmapped": {{"secret": 1}}}}}}"#,
                tags.join(","),
                n % 3
            ))
        }
        "balances" if n % 6 != 1 => Some(format!(r#"{{"balance": {}}}"#, n * 7)),
        "banks" => Some(format!(r#"{{"name": "Bank {n}"}}"#)),
        _ => None,
    }
}

/// The path of each request, and when it began and ended.
type Calls = Arc<Mutex<Vec<(String, Instant)>>>;

struct Fake {
    calls: Calls,
    delay: Duration,
}

impl Respond for Fake {
    fn respond(&self, request: &Request) -> ResponseTemplate {
        let path = request.url.path().to_string();
        self.calls
            .lock()
            .unwrap()
            .push((path.clone(), Instant::now()));
        match held(&path) {
            Some(body) => ResponseTemplate::new(200).set_body_string(body),
            None => ResponseTemplate::new(404),
        }
        .set_delay(self.delay)
    }
}

/// A [`MockServer`], dropped on a thread of its own. Its drop waits for a lock
/// that a task can no longer take once it has used up its turn, and so would never
/// end in a test that has just run a long way without yielding.
struct Api(Option<MockServer>);

impl std::ops::Deref for Api {
    type Target = MockServer;

    fn deref(&self) -> &MockServer {
        self.0.as_ref().expect("held until it is dropped")
    }
}

impl Drop for Api {
    fn drop(&mut self) {
        let server = self.0.take();
        _ = std::thread::spawn(move || drop(server)).join();
    }
}

struct World {
    fluree: Fluree,
    calls: Calls,
    server: Api,
}

impl World {
    /// The paths asked for since the last look, sorted.
    fn asked(&self) -> Vec<String> {
        let mut asked: Vec<String> = std::mem::take(&mut *self.calls.lock().unwrap())
            .into_iter()
            .map(|(path, _)| path)
            .collect();
        asked.sort();
        asked
    }

    fn source(&self, name: &str, mappings: &[(&str, &str)]) -> ApiSourceCreateConfig {
        let mut config = ApiSourceCreateConfig::new(name, self.server.uri(), "");
        config.mappings = mappings
            .iter()
            .map(|(name, text)| (name.to_string(), text.to_string()))
            .collect();
        config.ledger = Some("payments:main".into());
        config
    }
}

fn with_subject(mapping: &str, subject: &str) -> String {
    mapping.replace("SUBJECT", subject)
}

async fn insert(fluree: &Fluree, ledger: &str, turtle: &str) {
    let created = fluree.create_ledger(ledger).await.expect("ledger");
    fluree.insert_turtle(created, turtle).await.expect("insert");
}

fn local(ids: impl Iterator<Item = usize>, label: &str) -> String {
    ids.map(|id| {
        let expects = ["ACTIVE", "PENDING", "ACTIVE"][id % 3];
        format!(
            "<{PAYEE}{id}> a <{PAY}Payee> ; <{PAY}displayName> \"{label}{id}\" ; \
             <{PAY}expects> \"{expects}\" ; <{PAY}floor> {}.0 .\n",
            id % 5 * 100
        )
    })
    .collect()
}

/// `payments:main` with this many payees, `more:main` with half of them again,
/// the source `payee-api`, and its triples in `payee-twin:main`.
async fn world(payees: usize) -> World {
    world_with(payees, Duration::ZERO).await
}

async fn world_with(payees: usize, delay: Duration) -> World {
    let calls = Calls::default();
    let server = MockServer::start().await;
    Mock::given(any())
        .respond_with(Fake {
            calls: Arc::clone(&calls),
            delay,
        })
        .mount(&server)
        .await;
    let fluree = FlureeBuilder::memory().build_memory();
    // One the API has never heard of, and one that is no payee.
    let extra = format!(
        "<{PAYEE}nobody> a <{PAY}Payee> ; <{PAY}displayName> \"ghost\" ; \
         <{PAY}expects> \"ACTIVE\" ; <{PAY}floor> 0.0 .\n\
         <urn:other> <{PAY}displayName> \"other\" .\n"
    );
    insert(&fluree, "payments:main", &(local(1..=payees, "n") + &extra)).await;
    // Namespaces met in another order, so the two ledgers' codes differ.
    let other = "<http://zzz.org/a> <http://yyy.org/b> <http://xxx.org/c> .\n";
    let more = local(1..=payees / 2, "more");
    insert(&fluree, "more:main", &format!("{other}{more}")).await;

    let mut twin = String::new();
    let mappings = [
        ("payees", PAYEES_MAPPING),
        ("balances", BALANCES),
        ("banks", BANKS),
    ];
    for (name, text) in mappings {
        let mapping = ApiMapping::compile(name, &with_subject(text, "\"any\"")).unwrap();
        let ids = if name == "banks" { 0..=2 } else { 1..=payees };
        for id in ids {
            let iri = mapping
                .subject_template()
                .replace("{payeeId}", &id.to_string())
                .replace("{bankId}", &id.to_string());
            let values = mapping.values_for(&iri).unwrap();
            if let Some(text) = held(&format!("/{name}/{id}")) {
                let response = Json::parse(&text).unwrap();
                let tables = mapping.read_response(&response, &values).unwrap();
                for triple in mapping.triples(&tables).unwrap() {
                    twin += &format!("{triple}\n");
                }
            }
        }
    }
    insert(&fluree, "payee-twin:main", &twin).await;
    let merged = twin + &local(1..=payees, "n");
    insert(&fluree, "merged:main", &merged).await;

    let world = World {
        fluree,
        calls,
        server: Api(Some(server)),
    };
    let shape = r#"{"@type": "ex:Payee"}"#;
    let texts = mappings.map(|(name, text)| (name, with_subject(text, shape)));
    let texts: Vec<(&str, &str)> = texts.iter().map(|(n, t)| (*n, t.as_str())).collect();
    world
        .fluree
        .create_api_graph_source(world.source("payee-api", &texts))
        .await
        .expect("register");
    world
}

fn sparql(from: &str, source: &str, query: &str) -> String {
    let (select, body) = query.split_once("WHERE").unwrap();
    format!(
        "PREFIX ex: <{PAY}> PREFIX xsd: <http://www.w3.org/2001/XMLSchema#>\n\
         {select} {from} FROM NAMED <{source}> WHERE{}",
        body.replace("G{", &format!("GRAPH <{source}> {{"))
    )
}

/// The rows of an answer, each as text. A ledger drops a decimal's trailing
/// zeros, which leaves its value the same, so both sides are read without.
fn rows_of(answer: &Value) -> Vec<String> {
    let rows = answer["results"]["bindings"].as_array();
    let rows = rows.unwrap_or_else(|| panic!("not SPARQL JSON: {answer}"));
    rows.iter()
        .map(|row| {
            let mut row = row.clone();
            for cell in row.as_object_mut().unwrap().values_mut() {
                let text = cell["value"].as_str().unwrap().to_owned();
                let number = text.parse::<f64>().is_ok() && text.contains('.');
                if number {
                    cell["value"] = json!(text.trim_end_matches('0').trim_end_matches('.'));
                }
            }
            row.to_string()
        })
        .collect()
}

async fn run(fluree: &Fluree, sparql: &str) -> Result<Vec<String>, ApiError> {
    let answer = fluree
        .query_from()
        .sparql(sparql)
        .execute_formatted()
        .await?;
    Ok(rows_of(&answer))
}

const LOCAL: &str = "?payee ex:displayName ?n .";

struct Shape {
    name: &'static str,
    query: String,
    ordered: bool,
    /// The paths each payee is asked at.
    kinds: &'static [&'static str],
}

fn shapes() -> Vec<Shape> {
    let of = |name, query: String, kinds| Shape {
        name,
        query,
        ordered: false,
        kinds,
    };
    let all =
        |name, body: &str, kinds| of(name, format!("SELECT * WHERE {{ {LOCAL} {body} }}"), kinds);
    let bare = |name, body: &str, kinds| of(name, format!("SELECT * WHERE {{ {body} }}"), kinds);
    const P: &[&str] = &["payees"];
    const B: &[&str] = &["balances"];
    const PB: &[&str] = &["balances", "payees"];
    let mut shapes =
        vec![
        all("join", "G{ ?payee ex:status ?s }", P),
        all("optional around", "OPTIONAL { G{ ?payee ex:status ?s } }", P),
        all(
            "optional around, two properties",
            "OPTIONAL { G{ ?payee ex:status ?s ; ex:enrolledOn ?d } }",
            P,
        ),
        all(
            "two mappings",
            "G{ ?payee ex:status ?s ; ex:balance ?b }",
            PB,
        ),
        all(
            "two mappings, optional",
            "OPTIONAL { G{ ?payee ex:status ?s ; ex:balance ?b } }",
            PB,
        ),
        all(
            "optional inside",
            "G{ ?payee ex:status ?s OPTIONAL { ?payee ex:balance ?b } }",
            PB,
        ),
        all(
            "optional in optional",
            "OPTIONAL { G{ ?payee ex:status ?s OPTIONAL { ?payee ex:limit ?l } } }",
            P,
        ),
        all(
            "two optionals inside",
            "OPTIONAL { G{ ?payee a ex:Payee OPTIONAL { ?payee ex:status ?s } \
             OPTIONAL { ?payee ex:enrolledOn ?d } } }",
            P,
        ),
        all("many values", "G{ ?payee ex:tag ?t }", P),
        all("many values, optional", "OPTIONAL { G{ ?payee ex:tag ?t } }", P),
        all("wildcard", "G{ ?payee ?p ?o }", PB),
        all("wildcard, optional", "OPTIONAL { G{ ?payee ?p ?o } }", PB),
        all("class", "G{ ?payee a ex:Payee }", P),
        all("class variable", "G{ ?payee a ?c }", P),
        all("constant object", "G{ ?payee ex:status \"ACTIVE\" }", P),
        all(
            "constant iri object",
            "G{ ?payee ex:bank <https://example.org/bank/1> }",
            P,
        ),
        all(
            "filter inside",
            "G{ ?payee ex:status ?s FILTER(?s != \"ACTIVE\") }",
            P,
        ),
        all(
            "filter on a decimal",
            "G{ ?payee ex:limit ?l FILTER(?l > 250.5) }",
            P,
        ),
        all(
            "filter on a date",
            "G{ ?payee ex:enrolledOn ?d FILTER(?d < \"2006-01-01\"^^xsd:date) }",
            P,
        ),
        all(
            "filter beside, in optional",
            "?payee ex:floor ?f OPTIONAL { G{ ?payee ex:limit ?l } FILTER(?l > ?f) }",
            P,
        ),
        all(
            "filter on an outer variable",
            "?payee ex:floor ?f . G{ ?payee ex:limit ?l } FILTER(?l > ?f)",
            P,
        ),
        all(
            "shared literal",
            "?payee ex:expects ?s . G{ ?payee ex:status ?s }",
            P,
        ),
        all(
            "shared literal, optional",
            "?payee ex:expects ?s OPTIONAL { G{ ?payee ex:status ?s ; ex:enrolledOn ?d } }",
            P,
        ),
        all(
            "union inside",
            "G{ { ?payee ex:status ?x } UNION { ?payee ex:balance ?x } }",
            PB,
        ),
        all(
            "union inside, optional",
            "OPTIONAL { G{ { ?payee ex:status ?x } UNION { ?payee ex:tag ?x } } }",
            P,
        ),
        all(
            "exists inside",
            "G{ ?payee ex:status ?s FILTER EXISTS { ?payee ex:tag ?t } }",
            P,
        ),
        all(
            "not exists inside",
            "G{ ?payee ex:status ?s FILTER NOT EXISTS { ?payee ex:balance ?b } }",
            PB,
        ),
        all(
            "minus inside",
            "G{ ?payee ex:status ?s MINUS { ?payee ex:enrolledOn ?d } }",
            P,
        ),
        all(
            "bind inside",
            "G{ ?payee ex:status ?s BIND(LCASE(?s) AS ?low) }",
            P,
        ),
        all(
            "values inside",
            "G{ VALUES ?s { \"ACTIVE\" \"CLOSED\" } ?payee ex:status ?s }",
            P,
        ),
        all(
            "bound inside",
            "G{ ?payee a ex:Payee OPTIONAL { ?payee ex:status ?s } FILTER(!BOUND(?s)) }",
            P,
        ),
        all(
            "two blocks",
            "G{ ?payee ex:status ?s } G{ ?payee ex:tag ?t }",
            P,
        ),
        all(
            "two optional blocks",
            "OPTIONAL { G{ ?payee ex:status ?s } } OPTIONAL { G{ ?payee ex:balance ?b } }",
            PB,
        ),
        all(
            "union around",
            "{ G{ ?payee ex:status ?x } } UNION { G{ ?payee ex:balance ?x } }",
            PB,
        ),
        all(
            "union around, one branch local",
            "{ G{ ?payee ex:status ?x } } UNION { ?payee ex:floor ?x }",
            P,
        ),
        all(
            "exists around",
            "FILTER EXISTS { G{ ?payee ex:status \"ACTIVE\" } }",
            P,
        ),
        all(
            "not exists around",
            "FILTER NOT EXISTS { G{ ?payee ex:status ?s } }",
            P,
        ),
        all(
            "exists reading an outer value",
            "?payee ex:expects ?e FILTER EXISTS { G{ ?payee ex:status ?s } FILTER(?s = ?e) }",
            P,
        ),
        all(
            "exists in an expression",
            "FILTER(?n = \"n1\" || EXISTS { G{ ?payee ex:balance ?b } })",
            B,
        ),
        all(
            "unmatched optional as a filter",
            "OPTIONAL { G{ ?payee ex:status ?s } } FILTER(!BOUND(?s))",
            P,
        ),
        all(
            "minus, bound inside",
            "MINUS { ?payee ex:displayName ?m . G{ ?payee ex:status \"ACTIVE\" } }",
            P,
        ),
        all(
            "sub-select, bound inside",
            "{ SELECT ?payee ?s WHERE { ?payee ex:displayName ?m . G{ ?payee ex:status ?s } } }",
            P,
        ),
        // Where a pattern waits for the block and the block for it, its place
        // is a choice, and what an OPTIONAL needs comes first.
        all(
            "a local pattern beside the block, in optional",
            "OPTIONAL { ?payee ex:floor ?f . G{ ?payee ex:tag ?t } }",
            P,
        ),
        all(
            "a value joined after one optional and before another",
            "OPTIONAL { G{ ?payee ex:status ?s } } ?payee ex:expects ?s . \
             ?payee ex:floor ?f OPTIONAL { ?payee ex:floor ?f . G{ ?payee ex:tag ?t } }",
            P,
        ),
        bare(
            "block written first",
            "G{ ?payee ex:status ?s } ?payee ex:displayName ?n",
            P,
        ),
        of(
            "aggregate",
            format!(
                "SELECT ?s (COUNT(*) AS ?c) (SUM(?l) AS ?t) WHERE {{ {LOCAL} \
                 G{{ ?payee ex:status ?s ; ex:limit ?l }} }} GROUP BY ?s"
            ),
            P,
        ),
        of(
            "count of an optional",
            format!(
                "SELECT (COUNT(?s) AS ?c) (COUNT(*) AS ?r) WHERE {{ {LOCAL} \
                 OPTIONAL {{ G{{ ?payee ex:status ?s }} }} }}"
            ),
            P,
        ),
        of(
            "distinct",
            format!("SELECT DISTINCT ?s ?t WHERE {{ {LOCAL} G{{ ?payee ex:status ?s ; a ?t }} }}"),
            P,
        ),
        of(
            "datatype",
            format!(
                "SELECT ?n (DATATYPE(?l) AS ?dt) (?l * 2 AS ?tw) WHERE {{ {LOCAL} \
                 G{{ ?payee ex:limit ?l }} }}"
            ),
            P,
        ),
    ];
    shapes.push(Shape {
        ordered: true,
        ..of(
            "ordered by the block",
            format!(
                "SELECT ?n ?l WHERE {{ {LOCAL} G{{ ?payee ex:limit ?l }} }} \
                 ORDER BY DESC(?l) ?n LIMIT 9 OFFSET 2"
            ),
            P,
        )
    });
    shapes
}

/// A query about one payee, run for a customer whose payee it is not. The ledger
/// says so, and the API is not asked.
#[tokio::test(flavor = "multi_thread")]
async fn nothing_is_asked_when_the_local_part_matches_nothing() {
    let world = world(4).await;
    let turtle: String = (1..=4)
        .map(|id| {
            format!(
                "<{PAYEE}{id}> <{PAY}customer> <urn:customer:{}> .\n",
                id % 2
            )
        })
        .collect();
    let ledger = world.fluree.ledger("payments:main").await.unwrap();
    world.fluree.insert_turtle(ledger, &turtle).await.unwrap();
    let mut failures = Vec::new();
    for body in [
        "PAYEE ex:customer CUSTOMER . G{ PAYEE ex:status ?s }",
        "G{ PAYEE ex:status ?s } PAYEE ex:customer CUSTOMER",
        "PAYEE ex:customer CUSTOMER ; ex:displayName ?n . G{ PAYEE ex:status ?s }",
        "PAYEE ex:displayName ?n ; ex:customer CUSTOMER OPTIONAL { G{ PAYEE ex:status ?s } }",
        "PAYEE ex:customer ?c FILTER(?c = CUSTOMER) G{ PAYEE ex:status ?s }",
        "G{ PAYEE ex:status ?s } PAYEE ex:customer ?c FILTER(?c = CUSTOMER)",
        "G{ PAYEE ex:status ?s } FILTER EXISTS { PAYEE ex:customer CUSTOMER }",
        "PAYEE ex:displayName ?n . G{ PAYEE ex:status ?s } FILTER EXISTS { PAYEE ex:customer CUSTOMER }",
        "G{ PAYEE ex:status ?s } FILTER EXISTS { PAYEE ex:customer ?c FILTER(?c = CUSTOMER) }",
        "G{ PAYEE ex:status ?s } FILTER NOT EXISTS { PAYEE ex:customer ?c FILTER(?c != CUSTOMER) }",
        "PAYEE ex:displayName ?n . G{ PAYEE ex:status ?s } MINUS { PAYEE ex:customer ?c ; ex:displayName ?n FILTER(?c != CUSTOMER) }",
        "PAYEE ex:displayName ?n . { G{ PAYEE ex:status ?s } } UNION { G{ PAYEE ex:limit ?s } } PAYEE ex:customer CUSTOMER",
        "VALUES ?p { PAYEE } ?p ex:customer CUSTOMER ; ex:displayName ?n OPTIONAL { G{ ?p ex:status ?s } }",
        "VALUES ?p { PAYEE } G{ ?p ex:status ?s } ?p ex:customer CUSTOMER",
        "BIND(PAYEE AS ?p) ?p ex:customer CUSTOMER . G{ ?p ex:status ?s }",
        "BIND(PAYEE AS ?p) G{ ?p ex:status ?s } ?p ex:customer CUSTOMER",
        "?p ex:customer CUSTOMER FILTER(?p = PAYEE) G{ ?p ex:status ?s }",
        "?p ex:displayName \"n1\" . G{ ?p ex:status ?s } FILTER EXISTS { ?p ex:customer CUSTOMER }",
        "?p ex:displayName \"n1\" . G{ ?p ex:status ?s } FILTER NOT EXISTS { ?p ex:customer ?c FILTER(?c != CUSTOMER) }",
        "?p ex:displayName \"n1\" . G{ ?p ex:status ?s } MINUS { ?p ex:customer ?c FILTER(?c != CUSTOMER) }",
        "?p ex:displayName \"n1\" . G{ ?p ex:status ?s } PAYEE ex:customer CUSTOMER",
        "?p ex:displayName \"n1\" . G{ ?p ex:status ?s } { SELECT ?p WHERE { ?p ex:customer CUSTOMER } }",
        "?p ex:displayName ?n OPTIONAL { ?p ex:customer ?c } G{ ?p ex:status ?s } FILTER(?n = \"n1\" && ?c = CUSTOMER)",
        "?p ex:displayName \"n1\" . G{ ?p ex:status ?s } CUSTOMER ex:active true",
    ] {
        for (customer, asks) in [("<urn:customer:1>", true), ("<urn:customer:0>", false)] {
            let body = body
                .replace("PAYEE", &format!("<{PAYEE}1>"))
                .replace("CUSTOMER", customer);
            // Nobody is active.
            let asks = asks && !body.contains("ex:active");
            let query = sparql(
                "FROM <payments:main>",
                "payee-api:main",
                &format!("SELECT * WHERE {{ {body} }}"),
            );
            let rows = match run(&world.fluree, &query).await {
                Ok(rows) => rows.len(),
                Err(e) => {
                    failures.push(format!("{body}: {e}"));
                    continue;
                }
            };
            let asked = world.asked().len();
            if (rows > 0) != asks || (asked > 0) != asks {
                failures.push(format!("{body}\n    {rows} rows, {asked} requests"));
            }
        }
    }
    assert!(failures.is_empty(), "\n{}", failures.join("\n"));
}

/// Shapes whose blocks ask about other subjects than every payee, so only their
/// rows are compared.
#[tokio::test(flavor = "multi_thread")]
async fn a_block_that_other_patterns_wait_for_answers_as_a_ledger_does() {
    let world = world(24).await;
    let banks: String = (1..=24)
        .map(|id| {
            format!(
                "<{PAYEE}{id}> <{PAY}myBank> <https://example.org/bank/{}> ; <{PAY}key> \"{id}\" .\n",
                id % 3
            )
        })
        .chain((0..3).map(|b| {
            format!("<https://example.org/bank/{b}> <{PAY}label> \"b{b}\" ; a <{PAY}Payee> .\n")
        }))
        .chain((1..=24).map(|id| format!("<urn:row:{id}> <{PAY}means> \"{id}\" .\n")))
        .collect();
    let ledger = world.fluree.ledger("payments:main").await.unwrap();
    world.fluree.insert_turtle(ledger, &banks).await.unwrap();
    let mut failures = Vec::new();
    for query in [
        "SELECT * WHERE { ?payee ex:displayName ?n . \
         OPTIONAL { G{ ?payee ex:status ?s } } \
         ?payee ex:expects ?s . ?payee ex:myBank ?b . \
         OPTIONAL { ?b ex:label ?l . G{ ?b ex:bankName ?x } } }",
        "SELECT * WHERE { ?payee ex:myBank ?b OPTIONAL { ?b ex:label ?l . G{ ?b ex:bankName ?x } } }",
        // Only the BIND leads to the block's subject, and only the pattern the
        // BIND reads holds its key.
        "SELECT * WHERE { ?row ex:key ?k ; ex:expects ?s . \
         BIND(IRI(CONCAT(\"https://example.org/payee/\", ?k)) AS ?payee) \
         G{ ?payee ex:status ?s } }",
        "SELECT * WHERE { ?k ex:expects ?s . \
         BIND(IRI(STR(?k)) AS ?payee) G{ ?payee ex:status ?s } }",
        "SELECT * WHERE { ?payee ex:displayName ?n OPTIONAL { ?payee ex:myBank ?b } \
         ?payee ex:myBank ?b . ?b ex:label ?l . G{ ?b ex:bankName ?x } }",
    ] {
        for from in [
            "FROM <payments:main>",
            "FROM <payments:main> FROM <more:main>",
        ] {
            let ask = |source: &str| {
                let text = sparql(from, source, query);
                let fluree = world.fluree.clone();
                tokio::spawn(async move { run(&fluree, &text).await })
            };
            let mut want = ask("payee-twin:main").await.unwrap().expect(query);
            want.sort();
            assert!(!want.is_empty(), "{query}");
            match ask("payee-api:main").await {
                Ok(Ok(mut got)) => {
                    got.sort();
                    if got != want {
                        failures.push(format!(
                            "{query}\n{from}: {} rows, a ledger gives {}",
                            got.len(),
                            want.len()
                        ));
                    }
                }
                Ok(Err(e)) => failures.push(format!("{query}\n{from}: {e}")),
                Err(panic) => failures.push(format!("{query}\n{from}: {panic}")),
            }
        }
    }
    assert!(failures.is_empty(), "\n{}", failures.join("\n\n"));
}

/// Whether `query` has the same rows over the two sources, the first of them the
/// API. Leaves the calls it made to be looked at.
async fn same(
    world: &World,
    from: &str,
    [api, twin]: [&str; 2],
    query: &str,
    ordered: bool,
) -> Result<usize, String> {
    let want = run(&world.fluree, &sparql(from, twin, query)).await;
    let mut want = want.map_err(|e| format!("over a ledger: {e}"))?;
    world.asked();
    let got = run(&world.fluree, &sparql(from, api, query)).await;
    let mut got = got.map_err(|e| e.to_string())?;
    if !ordered {
        want.sort();
        got.sort();
    }
    if want == got {
        return Ok(got.len());
    }
    let show = |rows: &[String]| rows[..rows.len().min(3)].join("\n    ");
    Err(format!(
        "{} rows, a ledger gives {}\n  got {}\n  want {}",
        got.len(),
        want.len(),
        show(&got),
        show(&want)
    ))
}

/// Every shape, over one ledger and over two, answers as the ledger holding the
/// API's triples does, and asks about each payee once at each path it needs.
#[tokio::test(flavor = "multi_thread")]
async fn every_shape_answers_as_a_ledger_does() {
    const PAYEES: usize = 24;
    let world = world(PAYEES).await;
    let mut failures = Vec::new();
    for from in [
        "FROM <payments:main>",
        "FROM <payments:main> FROM <more:main>",
    ] {
        for shape in shapes() {
            let sources = ["payee-api:main", "payee-twin:main"];
            if let Err(why) = same(&world, from, sources, &shape.query, shape.ordered).await {
                failures.push(format!("{} ({from}): {why}", shape.name));
                continue;
            }
            let asked = world.asked();
            let mut expected: Vec<String> = shape
                .kinds
                .iter()
                .flat_map(|kind| {
                    let ids = (1..=PAYEES).map(|id| id.to_string());
                    ids.chain(["nobody".into()])
                        .map(move |id| format!("/{kind}/{id}"))
                })
                .collect();
            expected.sort();
            if asked != expected {
                failures.push(format!(
                    "{} ({from}): {} calls, not {}",
                    shape.name,
                    asked.len(),
                    expected.len()
                ));
            }
        }
    }
    assert!(failures.is_empty(), "\n{}", failures.join("\n\n"));
}

/// One payee, or a few, by number.
fn payees(ids: &[usize]) -> String {
    let iris: Vec<String> = ids.iter().map(|id| format!("<{PAYEE}{id}>")).collect();
    format!("VALUES ?payee {{ {} }}", iris.join(" "))
}

async fn refused(world: &World, name: &str, query: &str) -> String {
    let error = run(&world.fluree, query).await.err();
    let error = error.unwrap_or_else(|| panic!("{name}: not refused"));
    assert_eq!(error.status_code(), 400, "{name}: {error}");
    assert_eq!(world.asked(), [""; 0], "{name}: made calls");
    error.to_string()
}

/// A query that could run a block without its subjects is refused before any
/// call, an earlier block of the query that could run included.
#[tokio::test(flavor = "multi_thread")]
async fn a_block_that_may_miss_its_subjects_is_refused_first() {
    let world = world(6).await;
    let one = format!("(<{PAYEE}1> 1)");
    let can_run = format!("{LOCAL} G{{ ?payee ex:status ?s }}");
    for (name, body, why) in [
        (
            "nothing binds it",
            format!("{LOCAL} G{{ ?x ex:status ?s }}"),
            "nothing binds ?x",
        ),
        (
            "undef",
            format!("VALUES (?payee ?k) {{ {one} (UNDEF 2) }} G{{ ?payee ex:status ?s }}"),
            "?payee is bound on some rows only",
        ),
        (
            "bound in an optional",
            format!("{LOCAL} OPTIONAL {{ ?payee ex:nothing ?x }} G{{ ?x ex:status ?s }}"),
            "Move the GRAPH block into the OPTIONAL",
        ),
        (
            "bound in one branch",
            format!("{{ {LOCAL} }} UNION {{ ?other ex:floor ?f }} G{{ ?payee ex:status ?s }}"),
            "one branch of a UNION",
        ),
        (
            "each waits for the other",
            "G{ ?a ex:status ?b } G{ ?b ex:status ?a }".into(),
            "only another GRAPH block binds ?a",
        ),
        (
            "bound after the optional that reads it",
            format!("OPTIONAL {{ G{{ ?payee ex:status ?s }} }} {LOCAL}"),
            "Write the pattern that binds it first",
        ),
        (
            "minus",
            format!("{LOCAL} MINUS {{ G{{ ?payee ex:status \"ACTIVE\" }} }}"),
            "SPARQL evaluates a MINUS on its own",
        ),
        (
            "sub-select",
            format!("{LOCAL} {{ SELECT ?payee ?s WHERE {{ G{{ ?payee ex:status ?s }} }} }}"),
            "SPARQL evaluates a sub-SELECT on its own",
        ),
        (
            "in a nested group, after a block that could run",
            format!("{can_run} OPTIONAL {{ G{{ ?y ex:balance ?b }} }}"),
            "nothing binds ?y",
        ),
        (
            "in an exists, after a block that could run",
            format!("{can_run} FILTER NOT EXISTS {{ G{{ ?y ex:balance ?b }} }}"),
            "nothing binds ?y",
        ),
        (
            "a subject the block itself would find",
            format!("{LOCAL} G{{ ?payee ex:bank ?bank . ?bank ex:bankName ?name }}"),
            "Use it in a second GRAPH block",
        ),
        (
            "a sub-select inside",
            format!("{LOCAL} G{{ {{ SELECT ?payee WHERE {{ ?payee ex:status ?s }} }} }}"),
            "a sub-SELECT cannot be used inside",
        ),
        (
            "a repeating path inside",
            format!("{LOCAL} G{{ ?payee ex:bank+ ?s }}"),
            "a property path that repeats",
        ),
    ] {
        let query = sparql(
            "FROM <payments:main>",
            "payee-api:main",
            &format!("SELECT * WHERE {{ {body} }}"),
        );
        let error = refused(&world, name, &query).await;
        assert!(error.contains(why), "{name}: {error}");
    }

    let having = format!(
        "SELECT ?payee (COUNT(*) AS ?c) WHERE {{ {LOCAL} }} GROUP BY ?payee \
         HAVING(EXISTS {{ G{{ ?payee ex:status ?s }} }})"
    );
    let query = sparql("FROM <payments:main>", "payee-api:main", &having);
    let error = refused(&world, "having", &query).await;
    assert!(error.contains("use it in the WHERE clause"), "{error}");

    let unnamed = sparql(
        "FROM <payments:main>",
        "payee-api:main",
        &format!("SELECT * WHERE {{ {can_run} }}"),
    )
    .replace("FROM NAMED <payee-api:main>", "FROM NAMED <more:main>");
    let error = refused(&world, "no from named", &unnamed).await;
    assert!(
        error.contains("Add it with FROM NAMED <payee-api:main>"),
        "{error}"
    );

    let pinned = sparql(
        "FROM <payments:main>",
        "payee-api:main",
        &format!("SELECT * WHERE {{ {can_run} }}"),
    )
    .replace(
        "FROM NAMED <payee-api:main>",
        "FROM NAMED <payee-api:main@time:2026-01-01T00:00:00Z>",
    );
    let error = refused(&world, "pinned", &pinned).await;
    assert!(error.contains("time-pinned"), "{error}");
}

/// The rows a second block asks about are those the first one kept, and a
/// chain of blocks follows an IRI from one API to the next.
#[tokio::test(flavor = "multi_thread")]
async fn a_block_asks_only_about_the_rows_that_reach_it() {
    let world = world(24).await;
    let ask = |body: &str| {
        let query = format!("SELECT * WHERE {{ {LOCAL} {body} }}");
        (
            sparql("FROM <payments:main>", "payee-api:main", &query),
            sparql("FROM <payments:main>", "payee-twin:main", &query),
        )
    };
    for (body, calls) in [
        // 24 and one the API does not know, then the 20 with a status.
        (
            "G{ ?payee ex:status ?s } OPTIONAL { G{ ?payee ex:balance ?b } }",
            25 + 20,
        ),
        // Three banks between them.
        (
            "G{ ?payee ex:bank ?bank } G{ ?bank ex:bankName ?name }",
            25 + 3,
        ),
        // A filter on the subject comes first.
        ("G{ ?payee ex:status ?s } FILTER(?n = \"n3\")", 1),
        // Nothing to ask about.
        ("G{ ?payee ex:status ?s } FILTER(?n = \"none\")", 0),
        // Something no solution can have.
        ("G{ ?payee ex:status ?s ; ex:unmapped ?u }", 0),
    ] {
        let (api, twin) = ask(body);
        let (mut got, mut want) = (
            run(&world.fluree, &api).await.expect(body),
            run(&world.fluree, &twin).await.expect(body),
        );
        got.sort();
        want.sort();
        assert_eq!(got, want, "{body}");
        assert_eq!(world.asked().len(), calls, "{body}");
    }
}

/// More payees than one window holds, each asked about once; and under a
/// `LIMIT`, only as many as it takes.
#[tokio::test(flavor = "multi_thread")]
async fn many_subjects_go_in_windows_and_a_limit_asks_about_few() {
    const PAYEES: usize = 1_200;
    let world = world(PAYEES).await;
    let mut config = world.source(
        "roomy",
        &[("payees", &with_subject(PAYEES_MAPPING, "\"any\""))],
    );
    config.limits.calls_per_query = 2 * PAYEES;
    world.fluree.create_api_graph_source(config).await.unwrap();
    let query =
        format!("SELECT ?n ?s WHERE {{ {LOCAL} OPTIONAL {{ G{{ ?payee ex:status ?s }} }} }}");
    let rows = |source: &'static str, query: String| {
        let text = sparql("FROM <payments:main>", source, &query);
        let fluree = world.fluree.clone();
        async move {
            let mut rows = run(&fluree, &text).await.expect("rows");
            rows.sort();
            rows
        }
    };
    let got = rows("roomy:main", query.clone()).await;
    let asked = world.asked();
    assert_eq!(asked.len(), PAYEES + 1);
    let mut once = asked.clone();
    once.dedup();
    assert_eq!(once.len(), asked.len(), "each payee once");
    assert_eq!(got, rows("payee-twin:main", query.clone()).await);

    assert_eq!(
        rows("roomy:main", format!("{query} LIMIT 5")).await.len(),
        5
    );
    assert_eq!(
        world.asked().len(),
        5,
        "an OPTIONAL needs no more rows than its LIMIT"
    );
    let join = format!("SELECT ?n ?s WHERE {{ {LOCAL} G{{ ?payee ex:status ?s }} }} LIMIT 5");
    assert_eq!(rows("roomy:main", join).await.len(), 5);
    let asked = world.asked().len();
    assert!(asked < 60, "a join asks a few more at a time: {asked}");

    // The source registered with the default limit refuses the second window
    // before it sends any of it.
    let text = sparql("FROM <payments:main>", "payee-api:main", &query);
    let error = run(&world.fluree, &text).await.unwrap_err();
    assert_eq!(error.status_code(), 400, "{error}");
    let message = error.to_string();
    assert!(
        message.contains("needs at least 1201 requests, over the `calls_per_query` limit of 1000"),
        "{message}"
    );
    assert_eq!(world.asked().len(), 1_000);
}

/// Calls overlap, up to the limit.
#[tokio::test(flavor = "multi_thread")]
async fn calls_overlap() {
    let delay = Duration::from_millis(150);
    let world = world_with(12, delay).await;
    for body in [
        "G{ ?payee ex:status ?s }",
        "OPTIONAL { G{ ?payee ex:status ?s } }",
        "FILTER EXISTS { G{ ?payee ex:status ?s } }",
        "{ G{ ?payee ex:status ?s } } UNION { ?payee ex:floor ?s }",
    ] {
        let query = format!("SELECT * WHERE {{ {LOCAL} {body} }}");
        let query = sparql("FROM <payments:main>", "payee-api:main", &query);
        world.calls.lock().unwrap().clear();
        run(&world.fluree, &query).await.expect(body);
        let calls = std::mem::take(&mut *world.calls.lock().unwrap());
        assert_eq!(calls.len(), 13, "{body}");
        let first = calls[0].1;
        let with_first = calls.iter().filter(|(_, at)| *at < first + delay / 2);
        assert_eq!(with_first.count(), 8, "{body}: in flight at once");
    }
}

/// `GRAPH ?g` ranges over the source as over any named graph, under the same
/// rule.
#[tokio::test(flavor = "multi_thread")]
async fn a_graph_variable_follows_the_same_rule() {
    let world = world(6).await;
    let names = "FROM <payments:main> FROM NAMED <more:main>";
    let run_over = |source: &'static str, body: &str| {
        let query = sparql(names, source, &format!("SELECT * WHERE {{ {body} }}"));
        let fluree = world.fluree.clone();
        async move {
            let mut rows = run(&fluree, &query).await?;
            for row in &mut rows {
                *row = row.replace(source, "SOURCE");
            }
            rows.sort();
            Ok::<_, ApiError>(rows)
        }
    };
    let payee = format!("{PAYEE}2");
    for (body, calls) in [
        (format!("{LOCAL} GRAPH ?g {{ ?payee ex:status ?s }}"), 7),
        (
            format!("{LOCAL} OPTIONAL {{ GRAPH ?g {{ ?payee ex:status ?s }} }}"),
            7,
        ),
        // Answered by the ledger too, which maps other things about the class.
        (format!("{LOCAL} GRAPH ?g {{ ?payee a ?c }}"), 7),
        (
            format!("VALUES ?g {{ <SOURCE> }} {LOCAL} GRAPH ?g {{ ?payee ex:status ?s }}"),
            7,
        ),
        (
            format!("VALUES ?g {{ <more:main> }} {LOCAL} GRAPH ?g {{ ?payee ?p ?o }}"),
            0,
        ),
        (format!("GRAPH ?g {{ <{payee}> ?p ?o }}"), 2),
        // The block's own `?g` has to be the graph, and a status is no graph.
        (format!("GRAPH ?g {{ <{payee}> ex:status ?g }}"), 1),
        (
            format!("VALUES ?g {{ <SOURCE> }} GRAPH ?g {{ <{payee}> ex:status ?g }}"),
            1,
        ),
        (
            format!("{LOCAL} OPTIONAL {{ GRAPH ?g {{ ?payee ex:status ?g }} }}"),
            7,
        ),
        // Nothing the source maps, so nothing to ask, whoever ?x is.
        ("GRAPH ?g { ?x ex:displayName ?m }".into(), 0),
        ("GRAPH ?g { }".into(), 0),
    ] {
        let api = body.replace("SOURCE", "payee-api:main");
        let twin = body.replace("SOURCE", "payee-twin:main");
        let got = run_over("payee-api:main", &api)
            .await
            .unwrap_or_else(|e| panic!("{body}: {e}"));
        assert_eq!(world.asked().len(), calls, "{body}");
        assert_eq!(
            got,
            run_over("payee-twin:main", &twin).await.unwrap(),
            "{body}"
        );
    }
    let query = sparql(
        names,
        "payee-api:main",
        "SELECT * WHERE { GRAPH ?g { ?x ex:status ?s } }",
    );
    let error = refused(&world, "unbound", &query).await;
    assert!(error.contains("nothing binds ?x"), "{error}");

    // One that is the graph's name is the same `?g`.
    let from = with_subject(PAYEES_MAPPING, "\"any\"")
        .replace(r#""@context": {"#, r#""@context": {"self": "named:main", "#)
        .replace(
            r#""ex:tag": "$.tags[*]","#,
            r#""ex:tag": "$.tags[*]", "ex:from": {"@id": "self"},"#,
        );
    let config = world.source("named", &[("payees", &from)]);
    world.fluree.create_api_graph_source(config).await.unwrap();
    for outer in ["", "VALUES ?g { <named:main> }"] {
        let query = format!("SELECT ?g WHERE {{ {outer} GRAPH ?g {{ <{payee}> ex:from ?g }} }}");
        let rows = run(&world.fluree, &sparql(names, "named:main", &query)).await;
        assert_eq!(
            rows.unwrap(),
            [r#"{"g":{"type":"uri","value":"named:main"}}"#],
            "{outer}"
        );
    }
}

/// A subject is asked about by the key its IRI holds, whatever its script, and
/// comes back under the same IRI.
#[tokio::test(flavor = "multi_thread")]
async fn a_key_keeps_its_letters() {
    let world = world(1).await;
    world.server.reset().await;
    Mock::given(any())
        .respond_with(|request: &Request| {
            let path = request.url.path();
            ResponseTemplate::new(200).set_body_string(format!(
                r#"{{"data": {{"status": {{"code": "{path}"}}, "bank": "Zürich (1)"}}}}"#
            ))
        })
        .mount(&world.server)
        .await;
    // The mapping would never spell a key as the two after these four are, so no
    // node is theirs. Nothing can be asked about the rest: a request would be for
    // all payees, or for another path. They leave the query's other rows alone.
    let keys = [
        "José",
        "東京",
        "ann@x.com",
        "A%2FB",
        "Jos%C3%A9",
        "a%40b",
        "",
        ".",
        "..",
        "a%2F..%2Fb",
    ];
    let turtle = keys.map(|key| format!("<{PAYEE}{key}> a <{PAY}Payee> .\n"));
    let bank = "<https://example.org/bank/Zürich%20(1)> <urn:in> \"CH\" .";
    insert(&world.fluree, "people:main", &(turtle.concat() + bank)).await;
    let mapping = with_subject(PAYEES_MAPPING, r#"{"@type": "ex:Payee"}"#);
    let mut config = world.source("people-api", &[("payees", &mapping)]);
    config.ledger = Some("people:main".into());
    world.fluree.create_api_graph_source(config).await.unwrap();

    let query = "SELECT ?payee ?s WHERE { ?payee a ex:Payee . \
                 G{ ?payee ex:status ?s ; ex:bank ?b } ?b <urn:in> \"CH\" }";
    let query = sparql("FROM <people:main>", "people-api:main", query);
    let mut rows = run(&world.fluree, &query).await.unwrap();
    rows.sort();
    let mut expected = [
        ("A%2FB", "A%2FB"),
        ("José", "Jos%C3%A9"),
        ("ann@x.com", "ann%40x.com"),
        ("東京", "%E6%9D%B1%E4%BA%AC"),
    ]
    .map(|(key, segment)| {
        json!({
            "payee": {"type": "uri", "value": format!("{PAYEE}{key}")},
            "s": {"type": "literal", "value": format!("/payees/{segment}")},
        })
        .to_string()
    });
    expected.sort();
    assert_eq!(rows, expected);
    assert_eq!(world.server.received_requests().await.unwrap().len(), 4);
}

/// A subject left out of a lookup looks like one the API knows nothing of. The
/// log tells them apart, by count.
#[tokio::test(flavor = "current_thread")]
async fn subjects_that_are_not_asked_about_are_counted_in_the_log() {
    let world = world(3).await;
    let turtle = format!(
        "<{PAYEE}Jos%C3%A9> <{PAY}displayName> \"a\" .\n<{PAYEE}> <{PAY}displayName> \"b\" .\n"
    );
    let ledger = world.fluree.ledger("payments:main").await.unwrap();
    world.fluree.insert_turtle(ledger, &turtle).await.unwrap();
    let (store, _guard) = span_capture::init_test_tracing();
    // Both mappings are asked, and a subject still counts once.
    let query = sparql(
        "FROM <payments:main>",
        "payee-api:main",
        &format!("SELECT * WHERE {{ {LOCAL} OPTIONAL {{ G{{ ?payee ex:status ?s ; ex:balance ?b }} }} }}"),
    );
    assert_eq!(run(&world.fluree, &query).await.unwrap().len(), 7);
    let events = store.find_events("api subjects");
    let [event] = events.as_slice() else {
        panic!("one lookup: {events:?}");
    };
    // The payees, `nobody`, `urn:other` and these two.
    let count = |name: &str| event.fields.get(name).map(String::as_str);
    assert_eq!(count("subjects"), Some("7"), "{event:?}");
    assert_eq!(count("not_made"), Some("3"), "{event:?}");
    assert_eq!(count("not_allowed"), Some("0"), "{event:?}");

    let unlisted = format!("<{PAYEE}99> <{PAY}displayName> \"c\" .");
    let ledger = world.fluree.ledger("payments:main").await.unwrap();
    world.fluree.insert_turtle(ledger, &unlisted).await.unwrap();
    run(&world.fluree, &query).await.unwrap();
    let events = store.find_events("api subjects");
    assert_eq!(events[1].fields["not_allowed"], "1", "{events:?}");
}

/// Whether a query that asks about `ids` through `source`, as `opts` says, got
/// a status for each; and which it asked the API about.
async fn statuses(
    world: &World,
    from: Value,
    source: &str,
    ids: &[usize],
    opts: Value,
) -> (usize, Vec<String>) {
    let iris: Vec<Value> = ids
        .iter()
        .map(|id| json!({"@id": format!("{PAYEE}{id}")}))
        .collect();
    let query = json!({
        "@context": {"ex": PAY},
        "from": from,
        "fromNamed": [source],
        "select": ["?payee", "?s"],
        "where": [
            ["values", ["?payee", iris]],
            ["optional", ["graph", source, {"@id": "?payee", "ex:status": "?s"}]]
        ],
        "opts": opts,
    });
    let rows = world
        .fluree
        .query_from()
        .jsonld(&query)
        .execute_formatted()
        .await
        .unwrap_or_else(|e| panic!("{e}\n{query}"));
    let rows = rows.as_array().unwrap();
    assert_eq!(rows.len(), ids.len(), "every row comes out");
    let found = rows.iter().filter(|row| !row[1].is_null()).count();
    (found, world.asked())
}

/// With a `subject` shape, no call is made for an IRI the caller cannot see
/// matching it in the source's own ledger, as it is now.
#[tokio::test(flavor = "multi_thread")]
async fn a_subject_is_asked_about_only_if_the_caller_sees_it_match() {
    let world = world(6).await;
    let api = "payee-api:main";
    let main = json!("payments:main");
    let deny = |policy: Value| json!({"policy": [policy], "default-allow": true});
    let policy = |target: &str, on: String| {
        json!({
            "@id": "ex:deny",
            "@type": "f:AccessPolicy",
            "f:action": {"@id": "https://ns.flur.ee/db#view"},
            target: [{"@id": on}],
            "f:allow": false,
        })
    };

    let (found, asked) = statuses(&world, main.clone(), api, &[1, 2], json!({})).await;
    assert_eq!((found, asked.len()), (2, 2));

    // Not in the ledger.
    let (found, asked) = statuses(&world, main.clone(), api, &[1, 90], json!({})).await;
    assert_eq!((found, asked), (1, vec!["/payees/1".to_string()]));

    // In another ledger the query lists, which its caller could have written.
    insert(
        &world.fluree,
        "mine:main",
        &format!("<{PAYEE}91> a <{PAY}Payee> ."),
    )
    .await;
    let both = json!(["payments:main", "mine:main"]);
    let (found, asked) = statuses(&world, both, api, &[91], json!({})).await;
    assert_eq!((found, asked), (0, vec![]));

    // Hidden from this caller, by subject and by the property the shape reads.
    let hidden = deny(policy("f:onSubject", format!("{PAYEE}1")));
    let (found, asked) = statuses(&world, main.clone(), api, &[1, 2], hidden).await;
    assert_eq!((found, asked), (1, vec!["/payees/2".to_string()]));
    let hidden = deny(policy("f:onClass", format!("{PAY}Payee")));
    let (found, asked) = statuses(&world, main.clone(), api, &[1, 2], hidden).await;
    assert_eq!((found, asked), (0, vec![]));

    // Withdrawn since the time the query reads the ledger at.
    let before = world.fluree.db("payments:main").await.unwrap().t;
    let ledger = world.fluree.ledger("payments:main").await.unwrap();
    let withdraw = json!({
        "@context": {"ex": PAY},
        "where": {"@id": format!("{PAYEE}2"), "@type": "ex:Payee"},
        "delete": {"@id": format!("{PAYEE}2"), "@type": "ex:Payee"},
    });
    world.fluree.update(ledger, &withdraw).await.unwrap();
    let then = json!(format!("payments:main@t:{before}"));
    let (found, asked) = statuses(&world, then, api, &[1, 2], json!({})).await;
    assert_eq!((found, asked), (1, vec!["/payees/1".to_string()]));

    // Whoever may ask about anything asks about anything.
    let open = with_subject(PAYEES_MAPPING, "\"any\"");
    world
        .fluree
        .create_api_graph_source(world.source("open", &[("payees", &open)]))
        .await
        .unwrap();
    let (found, asked) = statuses(&world, main, "open:main", &[2, 90], json!({})).await;
    assert_eq!((found, asked.len()), (2, 2));
}

/// A shape can ask for values and for a node the subject points at.
#[tokio::test(flavor = "multi_thread")]
async fn a_subject_shape_reads_values_and_nodes() {
    let world = world(3).await;
    let ledger = world.fluree.ledger("payments:main").await.unwrap();
    let turtle = format!(
        "<{PAYEE}1> <{PAY}account> <http://ex/a1> . <http://ex/a1> <{PAY}open> true .\n\
         <{PAYEE}2> <{PAY}account> <http://ex/a2> . <http://ex/a2> <{PAY}open> false .\n"
    );
    world.fluree.insert_turtle(ledger, &turtle).await.unwrap();
    for (name, shape, expected) in [
        (
            "value",
            r#"{"ex:expects": "ACTIVE"}"#,
            vec!["/payees/2", "/payees/3"],
        ),
        (
            "node",
            r#"{"@type": "ex:Payee", "ex:account": {"ex:open": {"@value": "true", "@type": "http://www.w3.org/2001/XMLSchema#boolean"}}}"#,
            vec!["/payees/1"],
        ),
        (
            "iri",
            r#"{"ex:account": {"@id": "http://ex/a2"}}"#,
            vec!["/payees/2"],
        ),
    ] {
        let mapping = with_subject(PAYEES_MAPPING, shape);
        world
            .fluree
            .create_api_graph_source(world.source(name, &[("payees", &mapping)]))
            .await
            .expect(name);
        let source = format!("{name}:main");
        let (_, asked) = statuses(
            &world,
            json!("payments:main"),
            &source,
            &[1, 2, 3],
            json!({}),
        )
        .await;
        assert_eq!(asked, expected, "{name}");
    }
}

/// A ledger dropped and created again under the name is another ledger, and
/// whoever created it could grant themselves any lookup.
#[tokio::test(flavor = "multi_thread")]
async fn a_replaced_subject_ledger_suspends_the_source() {
    let world = world(3).await;
    insert(
        &world.fluree,
        "people:main",
        &format!("<{PAYEE}1> a <{PAY}Payee> ."),
    )
    .await;
    let mut config = world.source(
        "people-api",
        &[(
            "payees",
            &with_subject(PAYEES_MAPPING, r#"{"@type": "ex:Payee"}"#),
        )],
    );
    config.ledger = Some("people:main".into());
    world.fluree.create_api_graph_source(config).await.unwrap();
    let main = json!("payments:main");
    let (found, _) = statuses(&world, main, "people-api:main", &[1], json!({})).await;
    assert_eq!(found, 1);

    world
        .fluree
        .drop_ledger("people", fluree_db_api::DropMode::Hard)
        .await
        .unwrap();
    insert(
        &world.fluree,
        "people:main",
        &format!("<{PAYEE}1> a <{PAY}Payee> ."),
    )
    .await;
    let query = sparql(
        "FROM <payments:main>",
        "people-api:main",
        &format!("SELECT * WHERE {{ {LOCAL} G{{ ?payee ex:status ?s }} }}"),
    );
    let error = run(&world.fluree, &query).await.unwrap_err();
    assert_eq!(error.status_code(), 409, "{error}");
    assert_eq!(world.asked(), [""; 0]);
}

/// The source's own view policy, from its model ledger: what is hidden is not
/// shown, and not asked for when nothing else could match.
#[tokio::test(flavor = "multi_thread")]
async fn the_sources_view_policy_applies() {
    let world = world(12).await;
    let created = world.fluree.create_ledger("governance:main").await.unwrap();
    let rules = json!({
        "@context": {"ex": PAY, "f": "https://ns.flur.ee/db#"},
        "@graph": [
            {"@id": "ex:noLimits", "@type": "f:AccessPolicy", "f:action": {"@id": "f:view"},
             "f:onProperty": [{"@id": "ex:limit"}], "f:allow": false},
            {"@id": "ex:rest", "@type": "f:AccessPolicy", "f:action": {"@id": "f:view"}, "f:allow": true}
        ]
    });
    world.fluree.insert(created, &rules).await.unwrap();
    let mut config = world.source(
        "governed",
        &[("payees", &with_subject(PAYEES_MAPPING, "\"any\""))],
    );
    world
        .fluree
        .create_api_graph_source(ApiSourceCreateConfig {
            name: "open".into(),
            ..config.clone()
        })
        .await
        .unwrap();
    config.model = Some("governance:main".into());
    world.fluree.create_api_graph_source(config).await.unwrap();
    let ask = |source: &str, body: &str| {
        let query = format!("SELECT * WHERE {{ {LOCAL} {body} }}");
        sparql("FROM <payments:main>", source, &query)
    };
    for (body, hidden, calls) in [
        ("G{ ?payee ?p ?o }", 10, 13),
        (
            "G{ ?payee ex:status ?s OPTIONAL { ?payee ex:limit ?l } }",
            0,
            13,
        ),
        ("OPTIONAL { G{ ?payee ex:limit ?l } }", 0, 0),
        ("G{ ?payee ex:status ?s ; ex:limit ?l }", 9, 0),
    ] {
        let open = run(&world.fluree, &ask("open:main", body)).await.unwrap();
        world.asked();
        let governed = run(&world.fluree, &ask("governed:main", body))
            .await
            .unwrap();
        assert_eq!(world.asked().len(), calls, "{body}");
        assert_eq!(open.len() - governed.len(), hidden, "{body}");
        for row in governed {
            assert!(
                !row.contains("3000.1") && !row.contains("pay#limit"),
                "{body}: {row}"
            );
        }
    }
}

const RULES: &str = "https://ns.flur.ee/db#";

/// A ledger with eight payees and `rules` over them, and `<name>-twin` with the same
/// and what the API says of the payees too. The source `<name>-api` is read under
/// the policy of the first. `config` is what follows `f:policyDefaults`, with the
/// ledger's own id for `LEDGER`.
async fn ruled(world: &World, name: &str, rules: Value, config: Option<&str>) {
    let mapping = with_subject(PAYEES_MAPPING, "\"any\"");
    let compiled = ApiMapping::compile("payees", &mapping).unwrap();
    let mut said = String::new();
    for id in 1..=8 {
        let Some(text) = held(&format!("/payees/{id}")) else {
            continue;
        };
        let values = compiled.values_for(&format!("{PAYEE}{id}")).unwrap();
        let response = Json::parse(&text).unwrap();
        let tables = compiled.read_response(&response, &values).unwrap();
        for triple in compiled.triples(&tables).unwrap() {
            said += &format!("{triple}\n");
        }
    }
    let owned: String = (1..=8)
        .map(|id| {
            let owner = ["urn:bob", "urn:alice"][id % 2];
            let vip = if id % 4 == 0 {
                format!("<{PAYEE}{id}> a <{PAY}Vip> .\n")
            } else {
                String::new()
            };
            format!("<{PAYEE}{id}> <{PAY}owner> <{owner}> .\n{vip}")
        })
        .collect();
    let known = format!(
        "{}{owned}<{PAY}Payee> <http://www.w3.org/2000/01/rdf-schema#subClassOf> <{PAY}Party> .\n",
        local(1..=8, "n")
    );
    for (ledger, turtle) in [
        (format!("{name}:main"), known.clone()),
        (format!("{name}-twin:main"), known + &said),
    ] {
        insert(&world.fluree, &ledger, &turtle).await;
        if !rules.is_null() {
            let state = world.fluree.ledger(&ledger).await.unwrap();
            let rules = json!({"@context": {"ex": PAY, "f": RULES}, "@graph": rules});
            world.fluree.insert(state, &rules).await.unwrap();
        }
        if let Some(config) = config {
            let trig = format!(
                "@prefix f: <{RULES}> . @prefix ex: <{PAY}> .
                 GRAPH <urn:fluree:{ledger}#config> {{
                     <urn:cfg> a f:LedgerConfig ; f:policyDefaults <urn:cfg:policy> .
                     <urn:cfg:policy> {config} .
                 }}"
            );
            let graph = world.fluree.graph(&ledger);
            let write = graph.transact().upsert_turtle(&trig);
            write.commit().await.expect("config");
        }
    }
    let mut source = world.source(&format!("{name}-api"), &[("payees", &mapping)]);
    source.ledger = Some(format!("{name}:main"));
    source.ledger_policy = true;
    world.fluree.create_api_graph_source(source).await.unwrap();
}

/// The values of `property` that a request with `opts` is shown for the payees when
/// it reads them from `ledger`, or why it is refused.
async fn shown(
    world: &World,
    ledger: &str,
    property: &str,
    opts: &Value,
) -> Result<Vec<String>, String> {
    ask_payees(world, json!(ledger), None, property, opts).await
}

/// [`shown`] by the source `<name>-api`, which has to be the same on every way to
/// it: beside the ledger it follows, beside another too, and alone.
async fn shown_by_source(
    world: &World,
    name: &str,
    property: &str,
    opts: &Value,
) -> Result<Vec<String>, String> {
    let source = format!("{name}-api:main");
    let ledger = json!(format!("{name}:main"));
    let both = json!(["payments:main", ledger]);
    let shown = ask_payees(world, ledger, Some(&source), property, opts).await;
    let calls = world.asked();
    for (from, named) in [(both, Some(source.as_str())), (json!(source), None)] {
        let again = ask_payees(world, from.clone(), named, property, opts).await;
        assert_eq!(again, shown, "{name}, {property}, {opts}, from {from}");
        assert_eq!(
            world.asked(),
            calls,
            "{name}, {property}, {opts}, from {from}"
        );
    }
    // For whoever counts them.
    let now = Instant::now();
    *world.calls.lock().unwrap() = calls.into_iter().map(|path| (path, now)).collect();
    shown
}

async fn ask_payees(
    world: &World,
    from: Value,
    source: Option<&str>,
    property: &str,
    opts: &Value,
) -> Result<Vec<String>, String> {
    let iris: Vec<Value> = (1..=8)
        .map(|id| json!({"@id": format!("{PAYEE}{id}")}))
        .collect();
    let mut read = json!({"@id": "?payee", (property): "?v"});
    if let Some(source) = source {
        read = json!(["graph", source, read]);
    }
    let mut query = json!({
        "@context": {"ex": PAY},
        "from": from,
        "select": ["?payee", "?v"],
        "where": [["values", ["?payee", iris]], read],
        "opts": opts,
    });
    if let Some(source) = source {
        query["fromNamed"] = json!([source]);
    }
    let answer = world.fluree.query_from().jsonld(&query);
    let answer = answer.execute_formatted().await;
    let mut rows: Vec<String> = match answer {
        // The API's own digits, which a ledger does not keep.
        Ok(rows) => rows
            .as_array()
            .unwrap()
            .iter()
            .map(|row| row.to_string().replace("3000.10", "3000.1"))
            .collect(),
        Err(e) => return Err(format!("{}: {e}", e.status_code())),
    };
    rows.sort();
    Ok(rows)
}

fn view_rule(id: &str, class: &str, rest: Value) -> Value {
    let mut rule = json!({"@id": id, "@type": class, "f:action": {"@id": "f:view"}});
    rule.as_object_mut()
        .unwrap()
        .extend(rest.as_object().unwrap().clone());
    rule
}

fn condition(query: Value) -> Value {
    json!({"@type": "@json", "@value": query})
}

/// Read under its ledger's policy, a source shows of the API's data what the ledger
/// would if it held it: to whoever asks, and wherever its rules come from.
#[tokio::test(flavor = "multi_thread")]
async fn a_source_shows_what_its_ledger_would() {
    let world = world(1).await;
    let model = json!({"@context": {"ex": PAY, "f": RULES}, "@graph": [
        view_rule("ex:noLimit", "ex:Rule", json!({"f:onProperty": {"@id": "ex:limit"}, "f:allow": false})),
    ]});
    let created = world.fluree.create_ledger("rules:main").await.unwrap();
    world.fluree.insert(created, &model).await.unwrap();

    let no_limit = || {
        let rule = json!({"f:onProperty": {"@id": "ex:limit"}, "f:allow": false});
        json!([view_rule("ex:noLimit", "ex:Rule", rule)])
    };
    // A rule that the request brings, on some of the payees' limits.
    let inline = |on: Value| {
        let mut rule = json!({
            "@id": "ex:inline", "@type": "f:AccessPolicy",
            "f:action": {"@id": format!("{RULES}view")},
            "f:onProperty": [{"@id": format!("{PAY}limit")}], "f:allow": false,
        });
        let more = on.as_object().unwrap().clone();
        rule.as_object_mut().unwrap().extend(more);
        json!({"default-allow": true, "policy": [rule]})
    };
    let owns = || {
        condition(
            json!({"@context": {"ex": PAY}, "where": {"@id": "?$this", "ex:owner": {"@id": "?$identity"}}}),
        )
    };
    let nobody = || json!({});
    let alice = || json!({"identity": "urn:alice"});
    let bob = || json!({"identity": "urn:bob"});
    let open = || json!({"default-allow": true});
    let locked_open = "f:defaultAllow true ; f:policyClass ex:Rule";
    let locked_shut = "f:defaultAllow false ; f:policyClass ex:Rule";
    // The API gives a status for six of the payees, and a limit for seven.
    let refused = None;
    // How many payees' status and limit are shown; `None` for a refusal.
    type Seen = Option<(usize, usize)>;
    type Case<'a> = (&'a str, Value, Option<&'a str>, Vec<(Value, Seen)>);
    let cases: Vec<Case<'_>> = vec![
        (
            "unruled",
            Value::Null,
            None,
            vec![
                (nobody(), Some((6, 7))),
                (alice(), Some((0, 0))),
                (open(), Some((6, 7))),
                (inline(json!({})), Some((6, 0))),
                (
                    inline(json!({"f:onClass": [{"@id": format!("{PAY}Vip")}]})),
                    Some((6, 5)),
                ),
            ],
        ),
        (
            "by-property",
            no_limit(),
            Some(locked_open),
            vec![
                (nobody(), Some((6, 0))),
                (alice(), Some((6, 0))),
                (json!({"default-allow": false}), Some((0, 0))),
                (json!({"policy-class": [format!("{PAY}Other")]}), refused),
            ],
        ),
        (
            "by-superclass",
            json!([view_rule(
                "ex:noParty",
                "ex:Rule",
                json!({"f:onClass": {"@id": "ex:Party"}, "f:allow": false})
            )]),
            Some(locked_open),
            vec![(nobody(), Some((0, 0)))],
        ),
        // A class that the ledger alone gives a payee.
        (
            "all-of-a-class",
            json!([view_rule(
                "ex:noVip",
                "ex:Rule",
                json!({"f:onClass": {"@id": "ex:Vip"}, "f:allow": false})
            )]),
            Some(locked_open),
            vec![(nobody(), Some((4, 5)))],
        ),
        (
            "by-subject",
            json!([view_rule(
                "ex:no2",
                "ex:Rule",
                json!({"f:onSubject": {"@id": format!("{PAYEE}2")}, "f:allow": false})
            )]),
            Some(locked_open),
            vec![(nobody(), Some((5, 6)))],
        ),
        // Each sees their own.
        (
            "by-owner",
            json!([view_rule(
                "ex:own",
                "ex:Rule",
                json!({"f:onClass": {"@id": "ex:Payee"}, "f:query": owns()})
            )]),
            Some(locked_shut),
            vec![
                (nobody(), Some((0, 0))),
                (alice(), Some((2, 3))),
                (bob(), Some((4, 4))),
                (open(), refused),
            ],
        ),
        (
            "required",
            json!([view_rule(
                "ex:own",
                "ex:Rule",
                json!({
                    "f:required": true, "f:onProperty": {"@id": "ex:status"}, "f:query": owns(),
                })
            )]),
            Some(locked_open),
            vec![(alice(), Some((2, 7))), (bob(), Some((4, 7)))],
        ),
        // The rules are those of the classes that the ledger gives the caller.
        (
            "by-identity",
            json!([
                view_rule("ex:status1", "ex:Clerk", json!({"f:onProperty": {"@id": "ex:status"}, "f:allow": true})),
                {"@id": "urn:alice", "f:policyClass": {"@id": "ex:Clerk"}},
            ]),
            Some("f:defaultAllow false"),
            vec![
                (nobody(), Some((0, 0))),
                (alice(), Some((6, 0))),
                (bob(), Some((0, 0))),
            ],
        ),
        (
            "overridable",
            no_limit(),
            Some("f:defaultAllow false ; f:policyClass ex:Rule ; f:overrideControl f:OverrideAll"),
            vec![(nobody(), Some((0, 0))), (open(), Some((6, 7)))],
        ),
        // The rules are in another ledger, which this one names.
        (
            "by-model",
            Value::Null,
            Some(
                "f:defaultAllow true ; f:policyClass ex:Rule ; f:policySource <urn:cfg:ref> .
                 <urn:cfg:ref> a f:GraphRef ; f:graphSource <urn:cfg:source> .
                 <urn:cfg:source> f:ledger <rules:main> ; f:graphSelector f:defaultGraph",
            ),
            vec![(nobody(), Some((6, 0))), (alice(), Some((6, 0)))],
        ),
    ];
    let mut failures = Vec::new();
    for (name, rules, config, requests) in cases {
        ruled(&world, name, rules, config).await;
        for (opts, expected) in requests {
            let mut counts = Vec::new();
            for property in ["ex:status", "ex:limit", "ex:tag", "ex:bank"] {
                let twin = shown(&world, &format!("{name}-twin:main"), property, &opts).await;
                world.asked();
                let source = shown_by_source(&world, name, property, &opts).await;
                let asked = world.asked().len();
                match (&source, &twin) {
                    (Ok(source), Ok(twin)) if source == twin => {}
                    (Err(source), Err(twin)) if source == twin => {}
                    _ => failures.push(format!(
                        "{name}, {property}, {opts}: the source shows {source:?} and the ledger {twin:?}"
                    )),
                }
                // Rules on what the ledger holds are decided when there is an answer,
                // and so is one on a class for a property of many values, which is
                // read apart from the class.
                let is_settled =
                    name != "by-owner" && !(name == "by-superclass" && property == "ex:tag");
                if is_settled && source.as_ref().is_ok_and(|rows| !rows.is_empty()) != (asked > 0) {
                    failures.push(format!("{name}, {property}, {opts}: {asked} calls"));
                }
                counts.push(source.ok().map(|rows| rows.len()));
            }
            let seen = counts[0].zip(counts[1]);
            if seen != expected {
                failures.push(format!("{name}, {opts}: {seen:?}, not {expected:?}"));
            }
        }
    }
    assert!(failures.is_empty(), "\n{}", failures.join("\n"));
}

/// The ledger is read as it is when a query runs, and its caller is the one whose
/// lookups are checked there.
#[tokio::test(flavor = "multi_thread")]
async fn a_change_of_the_ledgers_rules_applies_to_the_next_query() {
    let world = world(1).await;
    let owns = condition(
        json!({"@context": {"ex": PAY}, "where": {"@id": "?$this", "ex:owner": {"@id": "?$identity"}}}),
    );
    let rules = json!([view_rule(
        "ex:own",
        "ex:Rule",
        json!({"f:onClass": {"@id": "ex:Payee"}, "f:query": owns})
    )]);
    ruled(
        &world,
        "acme",
        rules,
        Some("f:defaultAllow false ; f:policyClass ex:Rule"),
    )
    .await;
    let mut source = world.source(
        "acme-shaped",
        &[(
            "payees",
            &with_subject(PAYEES_MAPPING, r#"{"@type": "ex:Payee"}"#),
        )],
    );
    source.ledger = Some("acme:main".into());
    source.ledger_policy = true;
    world.fluree.create_api_graph_source(source).await.unwrap();
    let main = || json!("acme:main");
    let alice = json!({"identity": "urn:alice"});
    let ids = [1, 2, 3, 4];

    let (found, asked) = statuses(&world, main(), "acme-shaped:main", &ids, alice.clone()).await;
    assert_eq!(
        (found, asked),
        (2, vec!["/payees/1".into(), "/payees/3".into()])
    );

    let given = json!({"@context": {"ex": PAY}, "@id": format!("{PAYEE}2"), "ex:owner": {"@id": "urn:alice"}});
    let ledger = world.fluree.ledger("acme:main").await.unwrap();
    world.fluree.insert(ledger, &given).await.unwrap();
    for source in ["acme-shaped:main", "acme-api:main"] {
        let (found, _) = statuses(&world, main(), source, &ids, alice.clone()).await;
        assert_eq!(found, 3, "{source}");
    }

    // Conditions on the value itself, which a source cannot run. They show nothing,
    // such as the limit of a payee who is not Alice's, and are reported.
    let ledger = world.fluree.ledger("acme:main").await.unwrap();
    let on = |id: &str, property: &str, query: Value| {
        let rest = json!({"f:onProperty": {"@id": property}, "f:query": query});
        view_rule(id, "ex:Rule", rest)
    };
    let active = condition(json!({"where": [["filter", "(= ?$value \"ACTIVE\")"]]}));
    let sparql_condition = |text: &str| json!({"@type": "f:sparql", "@value": text});
    let rules = json!({"@context": {"ex": PAY, "f": RULES}, "@graph": [
        on("ex:active", "ex:status", active),
        on("ex:known", "ex:limit", sparql_condition("ASK { FILTER(?value != 5) }")),
        on("ex:known2", "ex:limit", sparql_condition("ASK { FILTER($value != 5) }")),
    ]});
    world.fluree.insert(ledger, &rules).await.unwrap();
    let limits = shown_by_source(&world, "acme", "ex:limit", &alice).await;
    let of = |id: usize| format!("{PAYEE}{id}\"");
    let limits = limits.unwrap().join(" ");
    assert!(
        limits.contains(&of(1)) && !limits.contains(&of(4)),
        "{limits}"
    );
    let query = json!({
        "@context": {"ex": PAY},
        "from": "acme-api:main",
        "select": ["?s"],
        "where": [["values", ["?p", [{"@id": format!("{PAYEE}1")}]]], {"@id": "?p", "ex:status": "?s"}],
        "opts": {"identity": "urn:alice", "meta": {"policy": true}},
    });
    let answer = world.fluree.query_from().jsonld(&query);
    let answer = answer.execute_tracked().await.unwrap();
    let mut unrun = answer
        .policy_enforcement
        .expect("enforced")
        .unevaluable_policies;
    unrun.sort();
    assert_eq!(
        unrun,
        ["active", "known", "known2"].map(|id| format!("{PAY}{id}"))
    );

    // Another ledger under the name is not the one whose rules these are.
    world
        .fluree
        .drop_ledger("acme", fluree_db_api::DropMode::Hard)
        .await
        .unwrap();
    insert(&world.fluree, "acme:main", &local(1..=2, "n")).await;
    world.asked();
    let query = sparql(
        "FROM <payments:main>",
        "acme-api:main",
        &format!("SELECT * WHERE {{ {LOCAL} G{{ ?payee ex:status ?s }} }}"),
    );
    let error = run(&world.fluree, &query).await.unwrap_err();
    assert_eq!(error.status_code(), 409, "{error}");
    assert_eq!(world.asked(), [""; 0]);
}

/// A failed call fails the query wherever the block is: left out, it would add
/// rows or change a total.
#[tokio::test(flavor = "multi_thread")]
async fn a_failed_call_fails_the_query() {
    let world = world(3).await;
    let failing = MockServer::start().await;
    Mock::given(any())
        .respond_with(ResponseTemplate::new(500).set_body_string("stack trace of payee 2"))
        .mount(&failing)
        .await;
    let mut config = world.source(
        "failing",
        &[("payees", &with_subject(PAYEES_MAPPING, "\"any\""))],
    );
    config.base_url = failing.uri();
    config.headers.insert("X-Api-Key".into(), "k-secret".into());
    world.fluree.create_api_graph_source(config).await.unwrap();
    for query in [
        format!("SELECT * WHERE {{ {LOCAL} G{{ ?payee ex:status ?s }} }}"),
        format!("SELECT * WHERE {{ {LOCAL} OPTIONAL {{ G{{ ?payee ex:status ?s }} }} }}"),
        format!("SELECT * WHERE {{ {LOCAL} FILTER NOT EXISTS {{ G{{ ?payee ex:status ?s }} }} }}"),
        format!("SELECT * WHERE {{ {LOCAL} MINUS {{ {LOCAL} G{{ ?payee ex:status ?s }} }} }}"),
        format!("SELECT (COUNT(?s) AS ?c) WHERE {{ {LOCAL} OPTIONAL {{ G{{ ?payee ex:status ?s }} }} }}"),
        format!("SELECT * WHERE {{ {LOCAL} {{ G{{ ?payee ex:status ?s }} }} UNION {{ ?payee ex:floor ?s }} }}"),
    ] {
        let text = sparql("FROM <payments:main>", "failing:main", &query);
        let error = run(&world.fluree, &text).await.expect_err(&query);
        assert_eq!(error.status_code(), 502, "{query}: {error}");
        let message = error.to_string();
        assert!(message.contains("GET /payees/{payeeId}: the API answered 500"), "{message}");
        for hidden in ["k-secret", "stack trace", "/payees/1", "/payees/2", "127.0.0.1"] {
            assert!(!message.contains(hidden), "`{hidden}` in {message}");
        }
    }
}

/// Nor does one that the API reports in a 200, which would read as no answer.
#[tokio::test(flavor = "multi_thread")]
async fn a_failure_reported_in_a_200_fails_the_query() {
    let world = world(2).await;
    let server = MockServer::start().await;
    Mock::given(any())
        .respond_with(|request: &Request| {
            let faulty = request.url.path().ends_with("/2");
            ResponseTemplate::new(200).set_body_string(match faulty {
                true => r#"{"fault": {"text": "payee two is locked"}, "data": null}"#,
                false => r#"{"fault": null, "data": {"status": {"code": "ACTIVE"}, "bank": 1}}"#,
            })
        })
        .mount(&server)
        .await;
    let mapping = with_subject(PAYEES_MAPPING, "\"any\"")
        .replace("\"node\"", "\"failure\": \"$.fault\", \"node\"");
    let mut config = world.source("faulty", &[("payees", &mapping)]);
    config.base_url = server.uri();
    world.fluree.create_api_graph_source(config).await.unwrap();
    let ask = |ids: &[usize]| {
        let query = format!(
            "SELECT * WHERE {{ {} OPTIONAL {{ G{{ ?payee ex:status ?s }} }} }}",
            payees(ids)
        );
        sparql("FROM <payments:main>", "faulty:main", &query)
    };
    assert_eq!(run(&world.fluree, &ask(&[1])).await.unwrap().len(), 1);
    let error = run(&world.fluree, &ask(&[1, 2])).await.unwrap_err();
    assert_eq!(error.status_code(), 502, "{error}");
    let message = error.to_string();
    assert!(
        message.contains("at `$.fault`: the API reports a failure") && !message.contains("locked"),
        "{message}"
    );
}

/// Nor does a credential that cannot be obtained let a query go on. Whoever
/// issues it may quote what it was sent, so the error does not say why.
#[tokio::test(flavor = "multi_thread")]
async fn a_credential_that_is_refused_fails_the_query() {
    let world = world(1).await;
    let issuer = MockServer::start().await;
    Mock::given(any())
        .respond_with(ResponseTemplate::new(401).set_body_string("`t-secret` is not valid"))
        .mount(&issuer)
        .await;
    let mut config = world.source(
        "refused",
        &[("payees", &with_subject(PAYEES_MAPPING, "\"any\""))],
    );
    config.auth = AuthConfig::OAuth2ClientCredentials {
        token_url: format!("{}/token", issuer.uri()),
        client_id: "id".into(),
        client_secret: "t-secret".into(),
        scope: None,
        audience: None,
    };
    world.fluree.create_api_graph_source(config).await.unwrap();
    let query = format!("SELECT * WHERE {{ {LOCAL} OPTIONAL {{ G{{ ?payee ex:status ?s }} }} }}");
    let query = sparql("FROM <payments:main>", "refused:main", &query);
    let error = run(&world.fluree, &query).await.unwrap_err();
    assert_eq!(error.status_code(), 502, "{error}");
    let message = error.to_string();
    assert!(
        message.contains("graph source 'refused:main': the credential could not be obtained"),
        "{message}"
    );
    assert!(!message.contains("t-secret"), "{message}");
    assert_eq!(world.asked(), [""; 0]);
}

/// A response is checked where the query reads it, and a fault there names the
/// place and not the value.
#[tokio::test(flavor = "multi_thread")]
async fn a_response_that_does_not_fit_fails_only_who_reads_it() {
    let world = world(2).await;
    let server = MockServer::start().await;
    let body = r#"{"data": {"status": {"code": "ACTIVE"}, "limit": "a lot", "tags": "x"}}"#;
    Mock::given(any())
        .respond_with(ResponseTemplate::new(200).set_body_string(body))
        .mount(&server)
        .await;
    let mut config = world.source(
        "odd",
        &[("payees", &with_subject(PAYEES_MAPPING, "\"any\""))],
    );
    config.base_url = server.uri();
    world.fluree.create_api_graph_source(config).await.unwrap();
    let ask = |property: &str| {
        let query = format!("SELECT * WHERE {{ {LOCAL} G{{ ?payee ex:{property} ?v }} }}");
        sparql("FROM <payments:main>", "odd:main", &query)
    };
    assert_eq!(run(&world.fluree, &ask("status")).await.unwrap().len(), 3);
    for (property, place) in [("limit", "$.data.limit"), ("tag", "$.data.tags")] {
        let error = run(&world.fluree, &ask(property)).await.unwrap_err();
        assert_eq!(error.status_code(), 502, "{error}");
        let message = error.to_string();
        assert!(
            message.contains(place) && message.contains("mapping `payees`"),
            "{message}"
        );
        assert!(!message.contains("a lot"), "{message}");
    }

    let mut config = world.source(
        "small",
        &[("payees", &with_subject(PAYEES_MAPPING, "\"any\""))],
    );
    config.limits.kept_bytes = 200;
    world.fluree.create_api_graph_source(config).await.unwrap();
    let query = format!("SELECT * WHERE {{ {LOCAL} G{{ ?payee ex:status ?v }} }}");
    let error = run(
        &world.fluree,
        &sparql("FROM <payments:main>", "small:main", &query),
    )
    .await
    .unwrap_err();
    assert!(
        error.to_string().contains("`kept_bytes` limit of 200"),
        "{error}"
    );
}

/// The source as a query's only target, and in JSON-LD.
#[tokio::test(flavor = "multi_thread")]
async fn the_source_alone_answers_for_subjects_given_to_it() {
    let world = world(4).await;
    let query = format!(
        "PREFIX ex: <{PAY}> SELECT ?payee ?s FROM <payee-api:main> WHERE {{ {} ?payee ex:status ?s }}",
        payees(&[1, 2, 5, 90])
    );
    assert_eq!(run(&world.fluree, &query).await.unwrap().len(), 2);
    assert_eq!(
        world.asked(),
        ["/payees/1", "/payees/2"],
        "5 and 90 are not in the ledger"
    );

    let view = world.fluree.db("payee-api:main").await;
    let everything = "SELECT * FROM <payee-api:main> WHERE { ?s ?p ?o }";
    refused(&world, "everything", everything).await;
    drop(view);

    let json = json!({
        "@context": {"ex": PAY},
        "from": "payments:main",
        "fromNamed": ["payee-api:main"],
        "select": ["?n", "?s", "?b"],
        "where": [
            {"@id": "?payee", "ex:displayName": "?n"},
            ["union",
                [["graph", "payee-api:main", {"@id": "?payee", "ex:status": "?s"}]],
                [["graph", "payee-api:main", {"@id": "?payee", "ex:balance": "?b"}]]],
            ["not-exists", ["graph", "payee-api:main", {"@id": "?payee", "ex:tag": "t1"}]]
        ],
    });
    let rows = world
        .fluree
        .query_from()
        .jsonld(&json)
        .execute_formatted()
        .await
        .unwrap();
    // 1 and 4 have a status, 3 too, and 2 has the tag; 1 has no balance.
    assert_eq!(rows.as_array().unwrap().len(), 5, "{rows}");
    assert_eq!(world.asked().len(), 5 + 5);
}

/// Every other way to read a source reads it as a whole, which an API is not.
#[tokio::test(flavor = "multi_thread")]
async fn a_source_is_never_read_as_a_whole() {
    let world = world(3).await;
    let info = world.fluree.ledger_info("payee-api:main").execute().await;
    let info = info
        .map(|v| v.to_string())
        .unwrap_or_else(|e| e.to_string());
    assert!(!info.contains("k-secret"), "{info}");
    let materialized = world
        .fluree
        .materialize_r2rml_graph_source("payee-api:main", "copy:main", false)
        .await;
    assert!(materialized.is_err());
    // Matching nothing, it would look like the API having no answer.
    let service = |silent: &str| {
        format!(
            "PREFIX ex: <{PAY}> SELECT ?n ?s FROM <payments:main> FROM NAMED <payee-api:main> \
             WHERE {{ {LOCAL} OPTIONAL {{ SERVICE {silent} <fluree:ledger:payee-api:main> {{ \
             ?payee ex:status ?s }} }} }}"
        )
    };
    let refused = run(&world.fluree, &service("")).await.unwrap_err();
    assert_eq!(refused.status_code(), 400, "{refused}");
    assert!(
        refused.to_string().contains("Read it in a GRAPH block"),
        "{refused}"
    );
    assert_eq!(
        run(&world.fluree, &service("SILENT")).await.unwrap().len(),
        5
    );
    assert_eq!(world.asked(), [""; 0]);
}

/// What registration refuses, and what it stores.
#[tokio::test(flavor = "multi_thread")]
async fn registration_refuses_what_no_query_could_use() {
    let world = world(1).await;
    let any = with_subject(PAYEES_MAPPING, "\"any\"");
    let shaped = with_subject(PAYEES_MAPPING, r#"{"@type": "ex:Payee"}"#);
    let of = |mappings: &[(&str, &str)], change: &dyn Fn(&mut ApiSourceCreateConfig)| {
        let mut config = world.source("new", mappings);
        change(&mut config);
        let fluree = world.fluree.clone();
        async move { fluree.create_api_graph_source(config).await }
    };
    let keep = |_: &mut ApiSourceCreateConfig| {};
    for (mappings, change, why) in [
        (
            vec![("a", any.as_str()), ("b", any.as_str())],
            &keep as &dyn Fn(&mut ApiSourceCreateConfig),
            "each property of a node must come from one mapping",
        ),
        (
            vec![("a", any.as_str())],
            &|c| {
                c.headers.insert("x-request-id".into(), "1".into());
            },
            "is set by the connection and by mapping `a`",
        ),
        (
            vec![("a", any.as_str())],
            &|c| {
                c.session_headers
                    .insert("x-request-id".into(), "{session.id}".into());
            },
            "is set by the connection and by mapping `a`",
        ),
        (
            vec![("a", any.as_str())],
            &|c| {
                c.session_headers.insert("X-Key".into(), "fixed".into());
            },
            "takes nothing from the session",
        ),
        (vec![("a", "{}")], &keep, "version"),
        (vec![], &keep, "at least one mapping"),
        (
            vec![("a", shaped.as_str())],
            &|c| c.ledger = None,
            "must name the ledger",
        ),
        (
            vec![("a", shaped.as_str())],
            &|c| c.ledger = Some("none:main".into()),
            "does not exist",
        ),
        (
            vec![("a", shaped.as_str())],
            &|c| c.ledger = Some("payee-api:main".into()),
            "is a graph source",
        ),
        (
            vec![("a", any.as_str())],
            &|c| c.base_url = "http://169.254.169.254".into(),
            "metadata",
        ),
        (
            vec![("a", any.as_str())],
            &|c| c.model = Some("none:main".into()),
            "not found",
        ),
        (
            vec![("a", any.as_str())],
            &|c| {
                c.ledger = None;
                c.ledger_policy = true;
            },
            "must name the ledger",
        ),
        (
            vec![("a", any.as_str())],
            &|c| {
                c.ledger_policy = true;
                c.default_allow = Some(true);
            },
            "neither a model nor a default-allow",
        ),
        (
            vec![("a", any.as_str())],
            &|c| c.name = "a:b".into(),
            "may not contain ':'",
        ),
    ] {
        let error = of(&mappings, change).await.expect_err(why).to_string();
        assert!(error.contains(why), "{why}: {error}");
    }
    assert_eq!(world.asked(), [""; 0], "registration asks the API nothing");

    let created = of(&[("payees", &any)], &|c| {
        c.headers.insert("X-Api-Key".into(), "k-secret".into());
    })
    .await
    .unwrap();
    assert_eq!(created.graph_source_id, "new:main");
    assert_eq!(created.mappings.len(), 1);
    let record = world
        .fluree
        .nameservice()
        .lookup_graph_source("new:main")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(record.source_type.to_type_string(), "f:ApiMapping");
}

/// A `BIND` binds its variable as far as planning can tell. A row it fails on
/// is an error when the block runs, before any request.
#[tokio::test(flavor = "multi_thread")]
async fn a_bind_that_fails_is_an_error_before_any_call() {
    let world = world(3).await;
    let ask = |bind: &str| {
        let query =
            format!("SELECT * WHERE {{ {LOCAL} BIND({bind} AS ?x) G{{ ?x ex:status ?s }} }}");
        sparql("FROM <payments:main>", "payee-api:main", &query)
    };
    let error = refused(&world, "bind", &ask("IRI(?n + 1)")).await;
    assert!(error.contains("?x is unbound on some row"), "{error}");
    let bound = ask(&format!("IRI(CONCAT(\"{PAYEE}\", SUBSTR(?n, 2)))"));
    // "ghost" and "other" give IRIs of no payee.
    assert_eq!(run(&world.fluree, &bound).await.unwrap().len(), 3);
    assert_eq!(world.asked().len(), 3);
}

/// A decimal is the number the API wrote, digit for digit.
#[tokio::test(flavor = "multi_thread")]
async fn a_decimal_keeps_its_digits() {
    let world = world(1).await;
    let query = format!(
        "SELECT ?l WHERE {{ {} G{{ ?payee ex:limit ?l }} }}",
        payees(&[1])
    );
    let query = sparql("FROM <payments:main>", "payee-api:main", &query);
    let answer = world
        .fluree
        .query_from()
        .sparql(&query)
        .execute_formatted()
        .await
        .unwrap();
    assert_eq!(answer["results"]["bindings"][0]["l"]["value"], "3000.10");
}

/// A graph crawl from the source reads the subject it is given.
#[tokio::test(flavor = "multi_thread")]
async fn a_subject_can_be_expanded_from_the_source() {
    let world = world(3).await;
    let query = json!({
        "@context": {"ex": PAY},
        "from": "payee-api:main",
        "select": {format!("{PAYEE}1"): ["*"]},
    });
    let answer = world
        .fluree
        .query_from()
        .jsonld(&query)
        .execute_formatted()
        .await
        .unwrap();
    assert_eq!(answer[0]["ex:status"], "PENDING", "{answer}");
    assert_eq!(answer[0]["ex:bank"]["@id"], "https://example.org/bank/1");
    assert_eq!(world.asked(), ["/balances/1", "/payees/1"]);
}

/// Like [`run`], for a caller whose session holds these values.
async fn run_as(
    fluree: &Fluree,
    sparql: &str,
    session: &[(&str, &str)],
) -> Result<Vec<String>, ApiError> {
    let options = QueryExecutionOptions::new().with_session_values(session.iter().copied());
    let answer = fluree
        .query_from()
        .sparql(sparql)
        .execution_options(options)
        .execute_formatted()
        .await?;
    Ok(rows_of(&answer))
}

/// An API that wants its own customer's token, and the customer's id beside it.
/// Each caller sends theirs, over one connection.
#[tokio::test(flavor = "multi_thread")]
async fn each_caller_sends_their_own_session() {
    let world = world(3).await;
    let server = MockServer::start().await;
    Mock::given(any())
        .respond_with(|request: &Request| {
            let header = |name: &str| request.headers[name].to_str().unwrap().to_owned();
            let seen = format!("{} {}", header("authorization"), header("x-customer"));
            let body = json!({"data": {"status": {"code": seen}, "bank": 1}});
            ResponseTemplate::new(200).set_body_string(body.to_string())
        })
        .mount(&server)
        .await;
    let mapping = with_subject(PAYEES_MAPPING, r#"{"@type": "ex:Payee"}"#).replace(
        r#""X-Request-Id": "{new.uuid}""#,
        r#""X-Customer": "{session.customerId}""#,
    );
    let mut config = world.source("own", &[("payees", &mapping)]);
    config.base_url = server.uri();
    config.session_headers.insert(
        "Authorization".into(),
        "Bearer {session.accessToken}".into(),
    );
    world.fluree.create_api_graph_source(config).await.unwrap();
    let own = |body: &str| {
        let query = format!("SELECT ?s WHERE {{ {LOCAL} {body} }}");
        sparql("FROM <payments:main>", "own:main", &query)
    };
    let query = own("?payee ex:displayName \"n1\" . G{ ?payee ex:status ?s }");
    for (token, customer) in [("ada-token", "42"), ("bo-token", "43")] {
        let session = [("accessToken", token), ("customerId", customer)];
        let rows = run_as(&world.fluree, &query, &session).await.unwrap();
        let [row] = rows.as_slice() else {
            panic!("one row: {rows:?}");
        };
        assert!(row.contains(&format!("Bearer {token} {customer}")), "{row}");
    }
    assert_eq!(server.received_requests().await.unwrap().len(), 2);
    let options = QueryExecutionOptions::new().with_session_values([("accessToken", "ada-token")]);
    let shown = format!("{options:?}");
    assert!(
        shown.contains("accessToken") && !shown.contains("ada-token"),
        "{shown}"
    );

    // Refused before any request, also one that an earlier block could make.
    let both = format!(
        "SELECT * WHERE {{ {LOCAL} G{{ ?payee ex:status ?s }} \
         GRAPH <own:main> {{ ?payee ex:limit ?l }} }}"
    );
    let both = sparql("FROM <payments:main>", "payee-api:main", &both).replacen(
        "FROM NAMED",
        "FROM NAMED <own:main> FROM NAMED",
        1,
    );
    let any_graph = both
        .replace("GRAPH <own:main>", "GRAPH ?g")
        .replace("GRAPH <payee-api:main>", "GRAPH ?h");
    let some: &[(&str, &str)] = &[("accessToken", "t")];
    for (query, session, missing) in [
        (&query, &[][..], "session.accessToken"),
        (&query, &[("customerId", "42")], "session.accessToken"),
        (&query, some, "session.customerId"),
        (
            &query,
            &[("accessToken", ""), ("customerId", "42")],
            "session.accessToken",
        ),
        (&both, some, "session.customerId"),
        (&any_graph, some, "session.customerId"),
    ] {
        let error = run_as(&world.fluree, query, session).await.unwrap_err();
        assert_eq!(error.status_code(), 400, "{error}");
        let error = error.to_string();
        assert!(
            error.contains("graph source 'own:main' needs") && error.contains(missing),
            "{missing}: {error}"
        );
    }
    // A query that asks nothing of the source needs nothing for it.
    let names = "SELECT ?n FROM <payments:main> FROM NAMED <own:main> WHERE { \
                 ?payee <https://example.org/pay#displayName> ?n }";
    assert_eq!(run(&world.fluree, names).await.unwrap().len(), 5);
    assert_eq!(server.received_requests().await.unwrap().len(), 2);
    assert_eq!(world.asked(), [""; 0]);
}

const TRANSFER: &str = "https://example.org/transfer/";

/// For an API with no way to fetch one transfer: it lists an account's.
const TRANSFERS: &str = r#"{
  "version": 1,
  "@context": {"ex": "https://example.org/pay#", "xsd": "http://www.w3.org/2001/XMLSchema#"},
  "subject": {
    "@type": "ex:Transfer",
    "ex:account": {"ex:branchCode": "{branch}", "ex:accountNumber": "{account}"}
  },
  "request": {
    "post": "/transfers/search",
    "headers": {"X-Request-Id": "{new.uuid}"},
    "body": {"account": {"branch": "{branch}", "number": "{account}"}}
  },
  "node": {
    "@from": "$.transfers[*]",
    "@id": "https://example.org/transfer/{$.transferId}",
    "@type": "ex:Transfer",
    "ex:status": "$.state",
    "ex:amount": {"@value": "$.amount", "@type": "xsd:decimal"},
    "ex:note": "$.notes[*]"
  }
}"#;

/// What the bank lists for an account: on `0042/7` the transfers 1 to 13, the
/// last of them on `0042/8` too, and on each one that no ledger knows of.
fn listed(branch: &str, number: &str) -> Vec<usize> {
    match (branch, number) {
        ("0042", "7") => (1..=13).chain([97]).collect(),
        ("0042", "8") => vec![13, 14, 98],
        _ => vec![],
    }
}

fn transfer(id: usize) -> String {
    let state = ["SENT", "HELD"][id % 2];
    let notes: Vec<String> = (0..id % 3).map(|n| format!("\"n{n}\"")).collect();
    // A fault in one that nobody asks about fails nobody.
    let amount = if id > 90 {
        "\"much\"".into()
    } else {
        format!("{id}.50")
    };
    format!(
        r#"{{"transferId": "{id}", "state": "{state}", "amount": {amount}, "notes": [{}]}}"#,
        notes.join(",")
    )
}

/// `bank:main` with transfers on accounts, the source `transfers`, and what its
/// answers say of them in `transfers-twin:main`. 15 names no account, and the
/// branch of 16's is empty.
async fn bank() -> World {
    let calls = Calls::default();
    let server = MockServer::start().await;
    let seen = Arc::clone(&calls);
    Mock::given(any())
        .respond_with(move |request: &Request| {
            let body: Value = request.body_json().expect("a JSON body");
            let text = |key: &str| body["account"][key].as_str().expect("text").to_owned();
            let (branch, number) = (text("branch"), text("number"));
            let made = format!("{} {branch}/{number}", request.url.path());
            seen.lock().unwrap().push((made, Instant::now()));
            let list: Vec<String> = listed(&branch, &number).into_iter().map(transfer).collect();
            ResponseTemplate::new(200)
                .set_body_string(format!(r#"{{"transfers": [{}]}}"#, list.join(",")))
        })
        .mount(&server)
        .await;
    let fluree = FlureeBuilder::memory().build_memory();
    let mut ledger = format!(
        "<urn:a7> <{PAY}branchCode> \"0042\" ; <{PAY}accountNumber> 7 .\n\
         <urn:a8> <{PAY}branchCode> \"0042\" ; <{PAY}accountNumber> 8 .\n\
         <urn:a9> <{PAY}branchCode> \"\" ; <{PAY}accountNumber> 7 .\n"
    );
    for id in 1..=16 {
        let accounts = match id {
            13 => format!("<{PAY}account> <urn:a7>, <urn:a8> ;"),
            14 => format!("<{PAY}account> <urn:a8> ;"),
            15 => String::new(),
            16 => format!("<{PAY}account> <urn:a9> ;"),
            _ => format!("<{PAY}account> <urn:a7> ;"),
        };
        ledger +=
            &format!("<{TRANSFER}{id}> a <{PAY}Transfer> ; {accounts} <{PAY}ref> \"r{id}\" .\n");
    }
    insert(&fluree, "bank:main", &ledger).await;
    let mapping = ApiMapping::compile("transfers", TRANSFERS).unwrap();
    let mut twin = String::new();
    for id in 1..=14 {
        let response = Json::parse(&format!(r#"{{"transfers": [{}]}}"#, transfer(id))).unwrap();
        let tables = mapping
            .read_response(&response, &Values::default())
            .unwrap();
        for triple in mapping.triples(&tables).unwrap() {
            twin += &format!("{triple}\n");
        }
    }
    insert(&fluree, "transfers-twin:main", &twin).await;
    let world = World {
        fluree,
        calls,
        server: Api(Some(server)),
    };
    let mut config = world.source("transfers", &[("transfers", TRANSFERS)]);
    config.ledger = Some("bank:main".into());
    world.fluree.create_api_graph_source(config).await.unwrap();
    world
}

/// One request for each account, however many of its transfers are asked about,
/// and each transfer has what the API says of it once.
#[tokio::test(flavor = "multi_thread")]
async fn a_list_answers_for_every_subject_that_shares_its_request() {
    let world = bank().await;
    const EACH: &[&str] = &["/transfers/search 0042/7", "/transfers/search 0042/8"];
    for (select, body, calls) in [
        (
            "*",
            "?t ex:ref ?r . G{ ?t ex:status ?s ; ex:amount ?a }",
            EACH,
        ),
        ("*", "?t ex:ref ?r OPTIONAL { G{ ?t ex:status ?s } }", EACH),
        ("*", "?t ex:ref ?r . G{ ?t ex:note ?n }", EACH),
        ("*", "?t ex:ref ?r . G{ ?t ?p ?o }", EACH),
        (
            "*",
            "?t ex:ref ?r . G{ ?t ex:status ?s } G{ ?t ex:amount ?a }",
            EACH,
        ),
        (
            "*",
            "?t ex:ref ?r FILTER NOT EXISTS { G{ ?t ex:status \"HELD\" } }",
            EACH,
        ),
        (
            "(COUNT(*) AS ?c)",
            "?t ex:ref ?r . G{ ?t ex:status ?s }",
            EACH,
        ),
        // A transfer that names two accounts is asked about in each.
        (
            "*",
            "?t ex:ref \"r13\" . G{ ?t ex:status ?s ; ex:amount ?a }",
            EACH,
        ),
        ("*", "?t ex:ref \"r2\" . G{ ?t ex:status ?s }", &EACH[..1]),
        // The first names no account, and the second an account with no branch.
        (
            "*",
            "?t ex:ref \"r15\" OPTIONAL { G{ ?t ex:status ?s } }",
            &[],
        ),
        (
            "*",
            "?t ex:ref \"r16\" OPTIONAL { G{ ?t ex:status ?s } }",
            &[],
        ),
    ] {
        let query = format!("SELECT {select} WHERE {{ {body} }}");
        let ask = |source: &str| sparql("FROM <bank:main>", source, &query);
        let mut want = run(&world.fluree, &ask("transfers-twin:main"))
            .await
            .unwrap();
        assert!(!want.is_empty(), "{body}");
        let mut got = run(&world.fluree, &ask("transfers:main"))
            .await
            .unwrap_or_else(|e| panic!("{body}: {e}"));
        want.sort();
        got.sort();
        assert_eq!(got, want, "{body}");
        assert_eq!(world.asked(), calls, "{body}");
    }
}

/// A list brings transfers that were not asked about. One the caller may not see
/// is not shown because it shares an account with one they may.
#[tokio::test(flavor = "multi_thread")]
async fn a_list_shows_only_the_subjects_the_caller_may_ask_about() {
    let world = bank().await;
    let ask = |ids: &[usize], hidden: Option<usize>| {
        let iris = ids
            .iter()
            .map(|id| json!({"@id": format!("{TRANSFER}{id}")}));
        let policy = hidden.map(|id| {
            json!({"policy": [{
                "@id": "ex:deny",
                "@type": "f:AccessPolicy",
                "f:action": {"@id": "https://ns.flur.ee/db#view"},
                "f:onSubject": [{"@id": format!("{TRANSFER}{id}")}],
                "f:allow": false,
            }], "default-allow": true})
        });
        let query = json!({
            "@context": {"ex": PAY},
            "from": "bank:main",
            "fromNamed": ["transfers:main"],
            "select": "?s",
            "where": [
                ["values", ["?t", iris.collect::<Vec<_>>()]],
                ["graph", "transfers:main", {"@id": "?t", "ex:status": "?s"}]
            ],
            "opts": policy.unwrap_or_else(|| json!({})),
        });
        let fluree = world.fluree.clone();
        async move {
            let rows = fluree
                .query_from()
                .jsonld(&query)
                .execute_formatted()
                .await
                .unwrap_or_else(|e| panic!("{e}\n{query}"));
            rows.as_array().unwrap().len()
        }
    };
    assert_eq!(ask(&[1, 2], None).await, 2);
    assert_eq!(ask(&[1, 2], Some(2)).await, 1);
    // The API lists it, and the ledger does not.
    assert_eq!(ask(&[1, 97], None).await, 1);
    assert_eq!(world.asked().len(), 3, "one request a query");
    assert_eq!(ask(&[2], Some(2)).await, 0);
    assert_eq!(world.asked(), [""; 0]);
}

/// Payees with their payment methods, and each method with its bank. A method's
/// IRI names its payee, and a bank's does not. The partner is a payee itself. One
/// method, and one bank, is named again by its IRI alone, and a method names its
/// payee.
const PEOPLE: &str = r#"{
  "version": 1,
  "@context": {"ex": "https://example.org/pay#", "xsd": "http://www.w3.org/2001/XMLSchema#"},
  "subject": SUBJECT,
  "request": {"get": "/people/{payeeId}"},
  "node": {
    "@id": "https://example.org/payee/{payeeId}",
    "@type": "ex:Payee",
    "ex:status": "$.status",
    "ex:agent": {"@id": "https://example.org/payee/{$.agent}"},
    "ex:main": {"@id": "https://example.org/payee/{payeeId}/method/{$.main}"},
    "ex:homeBank": {"@id": "https://example.org/bank/{$.homeBank}", "@sameAnswer": true},
    "ex:oldBank": {"@id": "https://example.org/bank/{$.homeBank}"},
    "ex:method": {
      "@from": "$.methods[*]",
      "@id": "https://example.org/payee/{payeeId}/method/{$.no}",
      "@type": "ex:Method",
      "ex:kind": "$.kind",
      "ex:holder": {"@id": "https://example.org/payee/{payeeId}"},
      "ex:cap": {"@value": "$.cap", "@type": "xsd:integer"},
      "ex:via": {
        "@from": "$.bank",
        "@id": "https://example.org/bank/{$.code}",
        "ex:bankName": "$.name",
        "ex:rank": {"@value": "$.rank", "@type": "xsd:integer"}
      }
    },
    "ex:partner": {
      "@from": "$.partner",
      "@id": "https://example.org/payee/{$.id}",
      "ex:nick": "$.nick"
    }
  }
}"#;

const BANK: &str = "https://example.org/bank/";

/// How many payees the ledger knows. The API has nothing on the fifth.
const PEOPLE_COUNT: usize = 9;

fn methods(id: usize) -> usize {
    id % 4
}

fn person(id: usize) -> Option<String> {
    if !(1..=PEOPLE_COUNT).contains(&id) || id == 5 {
        return None;
    }
    let methods = (0..methods(id)).map(|no| {
        let cap = if no == 2 {
            Value::Null
        } else {
            json!(id * 100 + no)
        };
        let code = (id + no) % 3;
        // Whoever is asked about names the bank alike, and ranks it their own way.
        let bank = json!({"code": code, "name": format!("Bank {code}"), "rank": id});
        json!({"no": no, "kind": (["ACH", "WIRE"][no % 2]), "cap": cap, "bank": bank})
    });
    let partner = id % PEOPLE_COUNT + 1;
    let body = json!({
        "status": (["ACTIVE", "CLOSED"][id % 2]),
        "agent": id % 4 + 1,
        // Some have no second method for this to name.
        "main": 1,
        "homeBank": (methods.len() > 0).then_some(id % 3),
        "methods": methods.collect::<Vec<_>>(),
        "partner": (!id.is_multiple_of(3)).then(|| json!({"id": partner, "nick": format!("nick{partner}")})),
    });
    Some(body.to_string())
}

/// `payments:main` as in [`world`], in which a payee also names a method, a bank
/// and a payee; the source `people`; and what it says in `people-twin:main`.
async fn people() -> World {
    let calls = Calls::default();
    let server = MockServer::start().await;
    let seen = Arc::clone(&calls);
    Mock::given(any())
        .respond_with(move |request: &Request| {
            let path = request.url.path().to_owned();
            let id = path.strip_prefix("/people/").and_then(|id| id.parse().ok());
            seen.lock().unwrap().push((path, Instant::now()));
            match id.and_then(person) {
                Some(body) => ResponseTemplate::new(200).set_body_string(body),
                None => ResponseTemplate::new(404),
            }
        })
        .mount(&server)
        .await;
    let fluree = FlureeBuilder::memory().build_memory();
    let ids = 1..=PEOPLE_COUNT;
    let links: String = ids
        .clone()
        .map(|id| {
            format!(
                "<{PAYEE}{id}> <{PAY}prefers> <{PAYEE}{id}/method/1> ; \
                 <{PAY}banksAt> <{BANK}{}> ; <{PAY}knows> <{PAYEE}{}> .\n",
                id % 3,
                (id * 2) % PEOPLE_COUNT + 1
            )
        })
        .collect();
    let known = local(ids.clone(), "n") + &links;
    insert(&fluree, "payments:main", &known).await;
    let other = "<http://zzz.org/a> <http://yyy.org/b> <http://xxx.org/c> .\n";
    let more = format!("{other}{}{links}", local(1..=4, "more"));
    insert(&fluree, "more:main", &more).await;

    let mapping = ApiMapping::compile("people", &with_subject(PEOPLE, "\"any\"")).unwrap();
    let mut twin = String::new();
    for id in ids {
        let Some(text) = person(id) else { continue };
        let values = mapping.values_for(&format!("{PAYEE}{id}")).unwrap();
        let response = Json::parse(&text).unwrap();
        let tables = mapping.read_response(&response, &values).unwrap();
        for triple in mapping.triples(&tables).unwrap() {
            twin += &format!("{triple}\n");
        }
    }
    insert(&fluree, "people-twin:main", &twin).await;
    let world = World {
        fluree,
        calls,
        server: Api(Some(server)),
    };
    let mapping = with_subject(PEOPLE, r#"{"@type": "ex:Payee"}"#);
    let config = world.source("people", &[("people", &mapping)]);
    world.fluree.create_api_graph_source(config).await.unwrap();
    world
}

/// The calls that ask once about each payee of `ids`.
fn people_asked(ids: impl IntoIterator<Item = usize>) -> Vec<String> {
    ids.into_iter().map(|id| format!("/people/{id}")).collect()
}

/// What an answer holds inside the subject asked about is read with it, wherever
/// the block follows the way there, and costs no request of its own.
#[tokio::test(flavor = "multi_thread")]
async fn nested_nodes_answer_as_a_ledger_does() {
    let world = people().await;
    let mut failures = Vec::new();
    for body in [
        "G{ ?payee ex:method ?m . ?m ex:cap ?c }",
        "G{ ?m ex:cap ?c . ?payee ex:method ?m }",
        "G{ ?payee ex:status ?s ; ex:method ?m . ?m ex:kind ?k ; ex:cap ?c }",
        "OPTIONAL { G{ ?payee ex:method ?m . ?m ex:cap ?c } }",
        "G{ ?payee ex:status ?s OPTIONAL { ?payee ex:method ?m . ?m ex:cap ?c } }",
        "G{ ?payee ex:method ?m OPTIONAL { ?m ex:cap ?c } }",
        "OPTIONAL { G{ ?payee ex:method ?m OPTIONAL { ?m ex:cap ?c } } FILTER(BOUND(?m)) }",
        "G{ ?payee ex:method ?m . ?m ex:via ?b . ?b ex:bankName ?bn }",
        "G{ ?payee ex:method/ex:via/ex:bankName ?bn }",
        "G{ ?payee ex:method ?m OPTIONAL { ?m ex:via ?b OPTIONAL { ?b ex:bankName ?bn } } }",
        "G{ ?m ^ex:method ?payee ; ex:cap ?c }",
        "G{ ?payee ex:method ?m . ?m ?p ?o }",
        "G{ ?payee ?e ?m . ?m ex:cap ?c }",
        "G{ ?payee ex:method ?m . ?m a ex:Method }",
        "G{ ?payee ex:method ?m . ?m ex:kind \"WIRE\" }",
        "G{ ?payee ex:method ?m . ?m ex:cap ?c FILTER(?c > 300) }",
        "G{ ?payee ex:status ?s FILTER EXISTS { ?payee ex:method ?m . ?m ex:kind \"WIRE\" } }",
        "G{ ?payee ex:method ?m FILTER NOT EXISTS { ?m ex:cap ?c } }",
        "G{ ?payee ex:method ?m MINUS { ?m ex:kind \"WIRE\" } }",
        "G{ ?payee ex:method ?m { ?m ex:kind ?x } UNION { ?m ex:cap ?x } }",
        "G{ { ?payee ex:method ?m . ?m ex:kind ?x } UNION { ?payee ex:status ?x } }",
        "G{ ?payee ex:method ?m . ?m ex:kind \"ACH\" . ?payee ex:method ?w . ?w ex:kind \"WIRE\" }",
        "G{ ?payee ex:partner ?q . ?q ex:nick ?k }",
        "G{ ?payee ex:partner ?q OPTIONAL { ?q ex:nick ?k } }",
        "G{ ?payee ex:method ?m . ?m ex:via <BANK/1> . <BANK/1> ex:bankName ?bn }",
        // Named by its IRI alone, and described elsewhere in the answer.
        "G{ ?payee ex:main ?m . ?m ex:cap ?c }",
        "G{ ?payee ex:main ?m OPTIONAL { ?m ex:cap ?c } }",
        "G{ ?payee ex:main ?m . ?m ex:via ?b . ?b ex:bankName ?bn }",
        "G{ ?payee ex:main ?m ; ex:method ?m . ?m ex:kind ?k }",
        "G{ ?payee ex:homeBank ?b . ?b ex:bankName ?bn }",
        "G{ ?payee ex:method ?m . ?m ex:holder ?h . ?h ex:status ?s }",
        "OPTIONAL { G{ ?payee ex:main ?m . ?m ex:kind ?k } }",
        "FILTER NOT EXISTS { G{ ?payee ex:main ?m . ?m ex:cap ?c } }",
        "FILTER NOT EXISTS { G{ ?payee ex:method ?m . ?m ex:kind \"WIRE\" } }",
        "FILTER EXISTS { G{ ?payee ex:method ?m . ?m ex:via ?b . ?b ex:bankName \"Bank 1\" } }",
        "?payee ex:banksAt ?b . G{ ?payee ex:method ?m . ?m ex:via ?b . ?b ex:bankName ?bn }",
        "?payee ex:prefers ?m . G{ ?payee ex:method ?m . ?m ex:cap ?c }",
        "?payee ex:floor ?f . G{ ?payee ex:method ?m . ?m ex:cap ?c } FILTER(?c > ?f)",
        // Asked about by its own IRI, which names the payee it is in.
        "?payee ex:prefers ?m . G{ ?m ex:cap ?c }",
        "?payee ex:prefers ?m OPTIONAL { G{ ?m ex:kind ?k ; ex:via ?b . ?b ex:bankName ?bn } }",
        "?payee ex:prefers ?m . G{ ?m ex:holder ?h . ?h ex:status ?s }",
        // A second block, for what another answer describes.
        "G{ ?payee ex:method ?m } G{ ?m ex:cap ?c }",
        // More than the subject is asked about, and each once.
        "?payee ex:knows ?o . G{ ?payee ex:status ?s . ?o ex:method ?m . ?m ex:cap ?c }",
        "G{ ?payee ex:agent ?a } G{ ?a ex:method ?m . ?m ex:cap ?c }",
        "G{ ?payee ex:partner ?q } G{ ?q ex:status ?s }",
    ] {
        let body = body.replace("<BANK/", &format!("<{BANK}"));
        for (from, select) in [
            ("FROM <payments:main>", "*"),
            ("FROM <payments:main> FROM <more:main>", "*"),
            ("FROM <payments:main>", "(COUNT(*) AS ?count)"),
        ] {
            let query = format!("SELECT {select} WHERE {{ {LOCAL} {body} }}");
            let sources = ["people:main", "people-twin:main"];
            match same(&world, from, sources, &query, false).await {
                Err(why) => failures.push(format!("{body} ({from}): {why}")),
                Ok(0) => failures.push(format!("{body}: no rows, which shows nothing")),
                Ok(_) => {}
            }
            let asked = world.asked();
            if asked != people_asked(1..=PEOPLE_COUNT) {
                failures.push(format!("{body} ({from}): asked {asked:?}"));
            }
        }
    }
    assert!(failures.is_empty(), "\n{}", failures.join("\n\n"));
}

/// Which mapping of a source it is that holds the link does not matter.
#[tokio::test(flavor = "multi_thread")]
async fn a_link_is_followed_in_a_source_with_other_mappings() {
    let world = people().await;
    let any = |mapping| with_subject(mapping, "\"any\"");
    let mappings = [("balances", any(BALANCES)), ("people", any(PEOPLE))];
    let mappings: Vec<(&str, &str)> = mappings.iter().map(|(n, t)| (*n, t.as_str())).collect();
    let config = world.source("both", &mappings);
    world.fluree.create_api_graph_source(config).await.unwrap();
    for body in [
        "G{ ?payee ex:main ?m . ?m ex:cap ?c }",
        "G{ ?payee ex:homeBank ?b . ?b ex:bankName ?bn }",
        "G{ ?payee ex:method ?m . ?m ex:cap ?c }",
    ] {
        let query = format!("SELECT * WHERE {{ {LOCAL} {body} }}");
        let sources = ["both:main", "people-twin:main"];
        let rows = same(&world, "FROM <payments:main>", sources, &query, false).await;
        assert!(
            rows.as_ref().is_ok_and(|rows| *rows > 0),
            "{body}: {rows:?}"
        );
        assert_eq!(world.asked(), people_asked(1..=PEOPLE_COUNT), "{body}");
    }
}

/// Two answers can hold one node and not agree on it. What a query reads of it is
/// what the answer about its own subject says, whichever others it asks about.
#[tokio::test(flavor = "multi_thread")]
async fn a_node_in_two_answers_is_read_from_the_one_that_leads_to_it() {
    let world = people().await;
    let ask = |first: &str, rest: &str| {
        let query = format!(
            "SELECT ?payee ?m ?b ?r WHERE {{ {first} {LOCAL} \
             G{{ ?payee ex:method ?m . ?m ex:via ?b . ?b ex:rank ?r }} {rest} }}"
        );
        sparql("FROM <payments:main>", "people:main", &query)
    };
    let mut together = run(&world.fluree, &ask("", "")).await.unwrap();
    assert_eq!(world.asked(), people_asked(1..=PEOPLE_COUNT));
    let mut alone = Vec::new();
    for id in 1..=PEOPLE_COUNT {
        let rows = run(&world.fluree, &ask(&payees(&[id]), "")).await.unwrap();
        let expected = if id == 5 { 0 } else { methods(id) };
        assert_eq!(rows.len(), expected, "one rank for each method of {id}");
        for row in &rows {
            let row: Value = serde_json::from_str(row).unwrap();
            assert_eq!(row["r"]["value"], id.to_string(), "{row}");
        }
        alone.extend(rows);
    }
    together.sort();
    alone.sort();
    assert_eq!(together, alone);
    world.asked();
    let limited = run(&world.fluree, &ask("", "FILTER(?r < 4)"))
        .await
        .unwrap();
    assert_eq!(limited.len(), (1..4).map(methods).sum::<usize>());
}

/// The check of a payee covers what its answer holds, but for another payee: the
/// caller sees that one only if they could have asked about it.
#[tokio::test(flavor = "multi_thread")]
async fn a_nested_subject_is_checked_as_one_asked_about() {
    let world = people().await;
    let ask = |ids: &[usize], hidden: Option<usize>, pattern: Value| {
        let iris = ids.iter().map(|id| json!({"@id": format!("{PAYEE}{id}")}));
        let policy = hidden.map(|id| {
            json!({"policy": [{
                "@id": "ex:deny",
                "@type": "f:AccessPolicy",
                "f:action": {"@id": "https://ns.flur.ee/db#view"},
                "f:onSubject": [{"@id": format!("{PAYEE}{id}")}],
                "f:allow": false,
            }], "default-allow": true})
        });
        let query = json!({
            "@context": {"ex": PAY},
            "from": "payments:main",
            "fromNamed": ["people:main"],
            "select": ["?payee", "?x"],
            "where": [
                ["values", ["?payee", iris.collect::<Vec<_>>()]],
                ["graph", "people:main", pattern]
            ],
            "opts": policy.unwrap_or_else(|| json!({})),
        });
        let fluree = world.fluree.clone();
        async move {
            let rows = fluree.query_from().jsonld(&query).execute_formatted().await;
            let rows = rows.unwrap_or_else(|e| panic!("{e}\n{query}"));
            let rows = rows.as_array().unwrap().iter();
            let mut rows: Vec<String> = rows.map(ToString::to_string).collect();
            rows.sort();
            rows
        }
    };
    let nick = || json!({"@id": "?payee", "ex:partner": {"@id": "?q", "ex:nick": "?x"}});
    let edge = || json!({"@id": "?payee", "ex:partner": "?x"});
    let row = |id: usize, x: &str| json!([format!("{PAYEE}{id}"), x]).to_string();
    let both = [row(1, "nick2"), row(2, "nick3")];
    assert_eq!(ask(&[1, 2], None, nick()).await, both);
    // The payee is left out, and that the other has it for a partner.
    assert_eq!(ask(&[1, 2], Some(3), nick()).await, both[..1]);
    let edges = ask(&[1, 2], Some(3), edge()).await;
    assert_eq!(edges, [row(1, &format!("{PAYEE}2"))]);
    assert_eq!(world.asked().len(), 6, "a payee a query");
    // An IRI that the answer says no more of is a value like any other, and so is
    // a method, which is no payee.
    let agent = json!({"@id": "?payee", "ex:agent": "?x"});
    let agents = ask(&[2], Some(3), agent).await;
    assert_eq!(agents, [row(2, &format!("{PAYEE}3"))]);
    let kind = json!({"@id": "?payee", "ex:method": {"@id": "?m", "ex:kind": "?x"}});
    assert_eq!(ask(&[1], Some(3), kind).await, [row(1, "ACH")]);
    // Asked about by its method's IRI, a payee is checked all the same.
    let cap = |id: usize| json!({"@id": format!("{PAYEE}{id}/method/0"), "ex:cap": "?x"});
    world.asked();
    assert_eq!(ask(&[1], Some(2), cap(3)).await.len(), 1);
    assert_eq!(world.asked(), people_asked([3]));
    assert_eq!(ask(&[1], Some(3), cap(3)).await, [""; 0]);
    assert_eq!(world.asked(), [""; 0]);
}

/// A nested node that nothing leads to is refused before any request, with what
/// to write instead.
#[tokio::test(flavor = "multi_thread")]
async fn a_nested_node_that_nothing_leads_to_is_refused() {
    let world = people().await;
    for (body, why) in [
        (
            "G{ ?payee ex:status ?s OPTIONAL { ?payee ex:method ?m } OPTIONAL { ?m ex:cap ?c } }",
            "?m is bound in this block on some rows only. Read it in the same OPTIONAL",
        ),
        (
            "G{ OPTIONAL { ?m ex:cap ?c } ?payee ex:method ?m }",
            "?m is bound in this block on some rows only",
        ),
        (
            "G{ ?payee ex:agent ?a . ?a ex:status ?s }",
            "?a is a value of this block that another request describes. Use it in a second",
        ),
        (
            "G{ ?payee ex:partner ?q . ?q ex:status ?s }",
            "?q is a value of this block that another request describes",
        ),
        // The mapping does not say that this answer describes it.
        (
            "G{ ?payee ex:oldBank ?b . ?b ex:bankName ?bn }",
            "gives <https://example.org/pay#bankName> only of a node inside its answer",
        ),
        (
            "G{ ?payee ex:agent ?a . ?a ex:nick ?n }",
            "gives <https://example.org/pay#nick> only of a node inside its answer",
        ),
        ("G{ ?m ex:cap ?c }", "nothing binds ?m"),
        (
            "?payee ex:banksAt ?b . G{ ?b ex:bankName ?bn }",
            "gives <https://example.org/pay#bankName> only of a node inside its answer about \
             another. Lead to it from that one in the same GRAPH block",
        ),
        (
            "G{ ?payee ex:method ?m OPTIONAL { ?m ex:via ?b } OPTIONAL { ?b ex:bankName ?bn } }",
            "Read both in one group",
        ),
    ] {
        let query = format!("SELECT * WHERE {{ {LOCAL} {body} }}");
        let query = sparql("FROM <payments:main>", "people:main", &query);
        let error = refused(&world, body, &query).await;
        assert!(error.contains(why), "{body}: {error}");
    }
    // Known only when it runs: a bank's IRI, where a payee's would do.
    let query = "SELECT * WHERE { ?payee ex:banksAt ?b . G{ ?b ?p ?o } }";
    let query = sparql("FROM <payments:main>", "people:main", query);
    let error = refused(&world, "a bank's IRI", &query).await;
    assert!(error.contains("only inside its answer"), "{error}");
}

/// A payee can be read whole, though another's answer says something of it too.
#[tokio::test(flavor = "multi_thread")]
async fn a_subject_that_others_hold_is_read_from_its_own_answer() {
    let world = people().await;
    let body = "G{ ?payee ?p ?o } FILTER(?p != ex:nick)";
    let query = format!("SELECT * WHERE {{ {LOCAL} {body} }}");
    let sources = ["people:main", "people-twin:main"];
    let rows = same(&world, "FROM <payments:main>", sources, &query, false).await;
    assert!(rows.as_ref().is_ok_and(|rows| *rows > 0), "{rows:?}");
    assert_eq!(world.asked(), people_asked(1..=PEOPLE_COUNT));

    let expand = |iri: String| json!({"@context": {"ex": PAY}, "from": "people:main", "select": {iri: ["*"]}});
    let query = expand(format!("{PAYEE}3"));
    let answer = world.fluree.query_from().jsonld(&query);
    let answer = answer.execute_formatted().await.unwrap();
    assert_eq!(answer[0]["ex:status"], "CLOSED", "{answer}");
    assert_eq!(answer[0]["ex:method"].as_array().unwrap().len(), 3);
    let query = expand(format!("{PAYEE}3/method/1"));
    let answer = world.fluree.query_from().jsonld(&query);
    let answer = answer.execute_formatted().await.unwrap();
    assert_eq!(answer[0]["ex:cap"], 301, "{answer}");
    assert_eq!(world.asked(), people_asked([3, 3]));
}
