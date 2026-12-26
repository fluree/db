//! API sources attached to a graph (`f:liveDefaults`): a query of the graph reads
//! what they supply with no `GRAPH` block. The oracle is an ordinary ledger that
//! holds what the graph should look like: the API's triples in place of the stored
//! values they hide.

#![cfg(all(feature = "http", feature = "native"))]

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use fluree_db_api::{ApiError, ApiSourceCreateConfig, Fluree, FlureeBuilder};
use fluree_db_http::{ApiMapping, Json};
use serde_json::{json, Value};
use wiremock::matchers::any;
use wiremock::{Mock, MockServer, Request, ResponseTemplate};

const PAY: &str = "https://example.org/pay#";
const PAYEE: &str = "https://example.org/payee/";
const BANK: &str = "https://example.org/bank/";
const PAYMENT: &str = "https://example.org/payment/";

/// Payees with their methods, whose IRIs name the payee, and each method's bank,
/// whose IRI does not. One method and one bank are named again by IRI alone. The
/// partner is a payee itself, and the agent is one that this answer says no more
/// about.
const PAYEES: &str = r#"{
  "version": 1,
  "@context": {"ex": "https://example.org/pay#", "xsd": "http://www.w3.org/2001/XMLSchema#"},
  "subject": {"@type": "ex:Payee"},
  "request": {"get": "/payees/{payeeId}"},
  "node": {
    "@id": "https://example.org/payee/{payeeId}",
    "@type": "ex:Payee",
    "ex:status": "$.status",
    "ex:limit": {"@value": "$.limit", "@type": "xsd:integer"},
    "ex:tag": "$.tags[*]",
    "ex:agent": {"@id": "https://example.org/payee/{$.agent}"},
    "ex:main": {"@id": "https://example.org/payee/{payeeId}/method/{$.main}"},
    "ex:homeBank": {"@id": "https://example.org/bank/{$.homeBank}", "@sameAnswer": true},
    "ex:method": {
      "@from": "$.methods[*]",
      "@id": "https://example.org/payee/{payeeId}/method/{$.no}",
      "@type": "ex:Method",
      "ex:kind": "$.kind",
      "ex:cap": {"@value": "$.cap", "@type": "xsd:integer"},
      "ex:via": {
        "@from": "$.bank",
        "@id": "https://example.org/bank/{$.code}",
        "@type": "ex:Bank",
        "ex:bankName": "$.name"
      }
    },
    "ex:partner": {
      "@from": "$.partner",
      "@id": "https://example.org/payee/{$.id}",
      "@type": "ex:Partner",
      "ex:nick": "$.nick"
    }
  }
}"#;

/// How many payees the ledger knows. The API has nothing on the fifth.
const COUNT: usize = 9;

fn payee(id: usize) -> Option<String> {
    if !(1..=COUNT).contains(&id) || id == 5 {
        return None;
    }
    let methods: Vec<Value> = (0..id % 4)
        .map(|no| {
            let code = (id + no) % 3;
            let cap = (no != 2).then_some(id * 100 + no);
            let bank = json!({"code": code, "name": format!("Bank {code}")});
            json!({"no": no, "kind": (["ACH", "WIRE"][no % 2]), "cap": cap, "bank": bank})
        })
        .collect();
    let partner = id % COUNT + 1;
    let tags: Vec<String> = (0..id % 3).rev().map(|t| format!("t{t}")).collect();
    let body = json!({
        "status": (["ACTIVE", "CLOSED"][id % 2]),
        "limit": (id != 3).then_some(id * 10),
        "tags": tags,
        "agent": id % 4 + 1,
        "main": 1,
        "homeBank": (!methods.is_empty()).then_some(id % 3),
        "methods": methods,
        "partner": (!id.is_multiple_of(3)).then(|| json!({"id": partner, "nick": format!("nick{partner}")})),
    });
    Some(body.to_string())
}

/// A [`MockServer`], dropped on a thread of its own: its drop waits for a lock that
/// a task which has used up its turn never gets.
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
    /// How long it takes to answer, in milliseconds.
    delay: Arc<AtomicUsize>,
    calls: Arc<Mutex<Vec<String>>>,
    server: Api,
}

impl World {
    /// The paths asked for since the last look, sorted.
    fn asked(&self) -> Vec<String> {
        let mut asked = std::mem::take(&mut *self.calls.lock().unwrap());
        asked.sort();
        asked
    }

    fn source(&self, name: &str, ledger: &str, mapping: &str) -> ApiSourceCreateConfig {
        let mut config = ApiSourceCreateConfig::new(name, self.server.uri(), mapping);
        config.ledger = Some(ledger.into());
        config
    }

    async fn write(&self, ledger: &str, turtle: &str) {
        let graph = self.fluree.graph(ledger);
        let write = graph.transact().upsert_turtle(turtle);
        write
            .commit()
            .await
            .unwrap_or_else(|e| panic!("{e}\n{turtle}"));
    }

    /// Set the `f:liveDefaults` of `ledger` to a node that says `live`.
    async fn attach(&self, ledger: &str, live: &str) {
        self.write(
            ledger,
            &format!(
                "@prefix f: <https://ns.flur.ee/db#> . @prefix ex: <{PAY}> .
                 GRAPH <urn:fluree:{ledger}#config> {{
                     <urn:cfg> a f:LedgerConfig ; f:liveDefaults <urn:cfg:live> .
                     <urn:cfg:live> {live} .
                 }}"
            ),
        )
        .await;
    }

    async fn run(&self, sparql: &str) -> Result<Vec<String>, ApiError> {
        let query = self.fluree.query_from().sparql(sparql);
        Ok(rows_of(&query.execute_formatted().await?))
    }
}

fn rows_of(answer: &Value) -> Vec<String> {
    let rows = answer["results"]["bindings"].as_array();
    let rows = rows.unwrap_or_else(|| panic!("not SPARQL JSON: {answer}"));
    let mut rows: Vec<String> = rows.iter().map(Value::to_string).collect();
    rows.sort();
    rows
}

const ATTACHED: &str =
    "f:liveSource <urn:cfg:payees> . <urn:cfg:payees> f:apiSource <payees-api:main>";

/// What both ledgers store: the payees, by name, and payments, which share
/// `ex:status` and `ex:limit` with them.
fn stored() -> String {
    let mut turtle = String::new();
    for id in 1..=COUNT {
        turtle += &format!(
            "<{PAYEE}{id}> a <{PAY}Payee> ; <{PAY}displayName> \"n{id}\" ; <{PAY}floor> {} ;
                 <{PAY}prefers> <{PAYEE}{id}/method/1> ; <{PAY}banksAt> <{BANK}{}> ;
                 <{PAY}knows> <{PAYEE}{}> .\n",
            id * 50,
            id % 3,
            id * 2 % COUNT + 1,
        );
    }
    for id in 1..=6 {
        turtle += &format!(
            "<{PAYMENT}{id}> a <{PAY}Payment> ; <{PAY}status> \"{}\" ; <{PAY}limit> {} ;
                 <{PAY}to> <{PAYEE}{id}> .\n",
            ["ACTIVE", "SETTLED"][id % 2],
            id * 7,
        );
    }
    turtle + &format!("<urn:other> <{PAY}status> \"ACTIVE\" ; <{PAY}displayName> \"other\" .\n")
}

/// What `shop:main` stores besides, from before the source was attached.
fn stale() -> String {
    let payees = (1..=COUNT).map(|id| {
        format!(
            "<{PAYEE}{id}> <{PAY}status> \"STALE\" ; <{PAY}limit> 1 ; <{PAY}tag> \"t0\", \"old\" ;
                 <{PAY}method> <{PAYEE}{id}/method/0>, <{PAYEE}{id}/method/7> .
             <{PAYEE}{id}/method/0> a <{PAY}Method> ; <{PAY}cap> 1 ; <{PAY}kind> \"OLD\" .
             <{PAYEE}{id}/method/7> a <{PAY}Method> ; <{PAY}cap> 1 ; <{PAY}kind> \"OLD\" .\n"
        )
    });
    payees.collect()
}

/// `shop:main` with the source `payees-api` attached, and `twin:main`, which holds
/// the same but what the API says in place of the stale values.
async fn world() -> World {
    let calls = Arc::<Mutex<Vec<String>>>::default();
    let server = MockServer::start().await;
    let seen = Arc::clone(&calls);
    let delay = Arc::<AtomicUsize>::default();
    let delayed = Arc::clone(&delay);
    Mock::given(any())
        .respond_with(move |request: &Request| {
            let path = request.url.path().to_owned();
            let id = |of| path.strip_prefix(of).and_then(|id| id.parse().ok());
            let body = id("/payees/").and_then(payee);
            seen.lock().unwrap().push(path);
            let answer = match body {
                Some(body) => ResponseTemplate::new(200).set_body_string(body),
                None => ResponseTemplate::new(404),
            };
            let delay = delayed.load(Ordering::Relaxed);
            answer.set_delay(std::time::Duration::from_millis(delay as u64))
        })
        .mount(&server)
        .await;
    let world = World {
        fluree: FlureeBuilder::memory().build_memory(),
        delay,
        calls,
        server: Api(Some(server)),
    };
    let mapping = ApiMapping::compile("payees", PAYEES).unwrap();
    let mut said = String::new();
    for id in 1..=COUNT {
        let Some(text) = payee(id) else { continue };
        let values = mapping.values_for(&format!("{PAYEE}{id}")).unwrap();
        let response = Json::parse(&text).unwrap();
        let tables = mapping.read_response(&response, &values).unwrap();
        for triple in mapping.triples(&tables).unwrap() {
            said += &format!("{triple}\n");
        }
    }
    for (ledger, turtle) in [("shop:main", stale()), ("twin:main", said)] {
        world.fluree.create_ledger(ledger).await.unwrap();
        world.write(ledger, &(stored() + &turtle)).await;
    }
    let source = world.source("payees-api", "shop:main", PAYEES);
    world.fluree.create_api_graph_source(source).await.unwrap();
    world.attach("shop:main", ATTACHED).await;
    world
}

fn sparql(from: &str, body: &str) -> String {
    let (select, body) = match body.strip_prefix("SELECT ") {
        Some(rest) => rest.split_once(" WHERE ").unwrap(),
        None => ("*", body),
    };
    let body = body
        .replace("<PAYEE/", &format!("<{PAYEE}"))
        .replace("<BANK/", &format!("<{BANK}"));
    format!("PREFIX ex: <{PAY}>\nSELECT {select} {from} WHERE {{ {body} }}")
}

/// Compare the answer over `ledger` with the one over the twin.
async fn compare(world: &World, ledger: &str, body: &str) -> Result<usize, String> {
    let want = world.run(&sparql("FROM <twin:main>", body)).await;
    let want = want.map_err(|e| format!("over the twin: {e}"))?;
    assert_eq!(world.asked(), [""; 0]);
    let got = world.run(&sparql(&format!("FROM <{ledger}>"), body)).await;
    let got = got.map_err(|e| e.to_string())?;
    if got == want {
        return Ok(got.len());
    }
    let only = |these: &[String], those: &[String]| {
        let only = these.iter().filter(|row| !those.contains(row));
        only.take(3).cloned().collect::<Vec<_>>().join("\n      ")
    };
    Err(format!(
        "{} rows, not {}\n  extra\n      {}\n  missing\n      {}",
        got.len(),
        want.len(),
        only(&got, &want),
        only(&want, &got)
    ))
}

fn all_payees() -> Vec<String> {
    (1..=COUNT).map(|id| format!("/payees/{id}")).collect()
}

/// Queries that read live properties of every payee.
const READS: &[&str] = &[
    // The subject comes from what is stored.
    "?payee a ex:Payee ; ex:status ?s",
    "?payee ex:displayName ?n ; ex:status ?s",
    "?payee ex:status ?s . ?payee ex:displayName ?n",
    "?payee a ex:Payee ; ex:status ?s ; ex:limit ?l ; ex:tag ?t",
    "?payee a ex:Payee ; ex:status \"ACTIVE\"",
    "?payee a ex:Payee ; ex:limit ?l FILTER(?l > 30)",
    "?payee a ex:Payee OPTIONAL { ?payee ex:status ?s }",
    "?payee a ex:Payee OPTIONAL { ?payee ex:status ?s ; ex:limit ?l }",
    "?payee a ex:Payee OPTIONAL { ?payee ex:status ?s } OPTIONAL { ?payee ex:limit ?l }",
    "?payee a ex:Payee OPTIONAL { ?payee ex:limit ?l FILTER(?l > 30) }",
    "?payee ex:floor ?f ; ex:limit ?l FILTER(?l < ?f)",
    "?payee a ex:Payee FILTER EXISTS { ?payee ex:status \"ACTIVE\" }",
    "?payee a ex:Payee FILTER NOT EXISTS { ?payee ex:limit ?l }",
    "?payee a ex:Payee MINUS { ?payee a ex:Payee ; ex:status \"ACTIVE\" }",
    "?payee a ex:Payee { ?payee ex:status ?x } UNION { ?payee ex:tag ?x }",
    "?payee a ex:Payee { SELECT ?payee ?s WHERE { ?payee a ex:Payee ; ex:status ?s } }",
    "?payee a ex:Payee BIND(<PAYEE/2> AS ?two) ?two ex:status ?s2 . ?payee ex:status ?s",
    "{ SELECT ?s (COUNT(*) AS ?n) WHERE { ?payee a ex:Payee ; ex:status ?s } GROUP BY ?s }",
    "SELECT (COUNT(*) AS ?n) WHERE ?payee a ex:Payee ; ex:status ?s",
    "SELECT DISTINCT ?s WHERE ?payee a ex:Payee ; ex:status ?s",
    // What comes with the answer.
    "?payee a ex:Payee ; ex:method ?m",
    "?payee a ex:Payee ; ex:method ?m . ?m ex:cap ?c",
    "?payee a ex:Payee ; ex:method ?m . ?m ex:cap ?c ; ex:kind ?k",
    "?payee a ex:Payee ; ex:method ?m . ?m a ex:Method ; ex:kind ?k",
    "?payee a ex:Payee ; ex:method ?m . ?m a ?type",
    "?payee a ex:Payee ; ex:method/ex:cap ?c",
    "?payee a ex:Payee ; ex:method/ex:via/ex:bankName ?bn",
    "?payee a ex:Payee ; ex:method ?m . ?m ex:via ?b . ?b a ex:Bank ; ex:bankName ?bn",
    "?payee a ex:Payee ; ex:main ?m . ?m ex:cap ?c",
    "?payee a ex:Payee ; ex:homeBank ?b . ?b ex:bankName ?bn",
    "?payee a ex:Payee ; ex:partner ?q . ?q ex:nick ?k",
    "?payee a ex:Payee ; ex:partner ?q . ?q a ex:Partner ; ex:nick ?k",
    "?payee a ex:Payee OPTIONAL { ?payee ex:method ?m . ?m ex:cap ?c }",
    "?payee a ex:Payee ; ex:method ?m OPTIONAL { ?m ex:cap ?c }",
    "?payee a ex:Payee ; ex:method ?m OPTIONAL { ?m ex:via ?b . ?b ex:bankName ?bn }",
    "?payee a ex:Payee ; ex:method ?m . ?m ex:via ?b OPTIONAL { ?b ex:bankName ?bn }",
    "?payee a ex:Payee ; ex:method ?m FILTER NOT EXISTS { ?m ex:cap ?c }",
    "?payee a ex:Payee ; ex:method ?m . ?m ex:kind \"WIRE\"",
    "SELECT ?bn WHERE ?payee a ex:Payee ; ex:method ?m . ?m ex:via ?b OPTIONAL { ?b ex:bankName ?bn }",
    // Beside other patterns in an OPTIONAL, a branch or a test.
    "?payee ex:knows ?o OPTIONAL { ?payee ex:status ?s . ?o ex:limit ?l }",
    "?payee ex:floor ?f OPTIONAL { ?payee ex:knows ?o . ?o ex:limit ?l FILTER(?l < ?f) }",
    "?payee ex:floor ?f OPTIONAL { ?payee ex:knows ?o OPTIONAL { ?o ex:limit ?l } }",
    "?payee ex:floor ?f OPTIONAL { ?payee ex:agent ?a . ?a ex:limit ?l . ?a ex:displayName ?n }",
    "?payee ex:floor ?f { ?payee ex:knows ?o . ?o ex:limit ?l } UNION { ?payee ex:status ?l }",
    "?payee ex:floor ?f FILTER EXISTS { ?payee ex:knows ?o . ?o ex:limit ?l }",
    "?payee a ex:Payee ; ex:method ?m . ?m ex:via ?b OPTIONAL { ?b ex:bankName ?bn . ?payee ex:floor ?f }",
    // Joined to what is stored.
    "?payee ex:prefers ?m ; ex:method ?m . ?m ex:cap ?c",
    "?payee ex:banksAt ?b ; ex:homeBank ?b",
    "?payee ex:prefers ?m . ?m ex:cap ?c",
    "?payee ex:prefers ?m OPTIONAL { ?m ex:kind ?k }",
    // Another answer describes these.
    "?payee a ex:Payee ; ex:agent ?a . ?a ex:status ?s",
    "?payee a ex:Payee ; ex:agent ?a . ?a ex:method ?m . ?m ex:cap ?c",
    "?payee a ex:Payee ; ex:partner ?q . ?q ex:status ?s",
    "?payee ex:knows ?o . ?o ex:status ?s . ?payee ex:status ?own",
];

/// Each query over the graph gives what it would if the graph held the live values,
/// and asks once about each payee it needs.
#[tokio::test(flavor = "multi_thread")]
async fn a_live_property_reads_as_if_it_were_stored() {
    let world = world().await;
    all_read(&world, READS, &all_payees()).await;
}

/// Compare the answers to `queries`, each of which asks for `paths`.
async fn all_read(world: &World, queries: &[&str], paths: &[String]) {
    all_read_of(world, "shop:main", queries, paths).await;
}

async fn all_read_of(world: &World, ledger: &str, queries: &[&str], paths: &[String]) {
    let mut failures = Vec::new();
    for body in queries {
        match compare(world, ledger, body).await {
            Err(why) => failures.push(format!("{body}: {why}")),
            Ok(0) => failures.push(format!("{body}: no rows, which shows nothing")),
            Ok(_) => {}
        }
        let asked = world.asked();
        if asked != paths {
            failures.push(format!("{body}: asked {asked:?}"));
        }
    }
    assert!(failures.is_empty(), "\n{}", failures.join("\n\n"));
}

/// The same where the graph has never stored one: no name of theirs is known to it.
#[tokio::test(flavor = "multi_thread")]
async fn a_live_property_need_not_have_been_stored() {
    let world = world().await;
    let fluree = &world.fluree;
    fluree.create_ledger("clean:main").await.unwrap();
    world.write("clean:main", &stored()).await;
    let source = world.source("clean-api", "clean:main", PAYEES);
    fluree.create_api_graph_source(source).await.unwrap();
    let live = "f:liveSource <urn:cfg:payees> . <urn:cfg:payees> f:apiSource <clean-api:main>";
    world.attach("clean:main", live).await;
    all_read_of(&world, "clean:main", READS, &all_payees()).await;
    let options = fluree_db_api::ReindexOptions::default();
    fluree.reindex("clean:main", options).await.unwrap();
    all_read_of(&world, "clean:main", READS, &all_payees()).await;
}

/// The same over an index, whose rows carry its ids in place of terms.
#[tokio::test(flavor = "multi_thread")]
async fn a_live_property_reads_the_same_over_an_index() {
    let world = world().await;
    for ledger in ["shop:main", "twin:main"] {
        let options = fluree_db_api::ReindexOptions::default();
        world.fluree.reindex(ledger, options).await.unwrap();
    }
    all_read(&world, READS, &all_payees()).await;
    all_read(&world, OF_PAYMENTS, &[]).await;
}

/// The requests that a batch of rows needs are made side by side, also where an
/// `OPTIONAL` or a branch reaches the property through other patterns.
#[tokio::test(flavor = "multi_thread")]
async fn requests_of_a_batch_overlap() {
    let world = world().await;
    world.delay.store(100, Ordering::Relaxed);
    let one_by_one = std::time::Duration::from_millis(100 * COUNT as u64);
    for body in [
        "?payee ex:floor ?f OPTIONAL { ?payee ex:knows ?o . ?o ex:limit ?l }",
        "?payee ex:floor ?f OPTIONAL { ?payee ex:knows ?o OPTIONAL { ?o ex:limit ?l } }",
        "?payee ex:floor ?f { ?payee ex:knows ?o . ?o ex:limit ?l } UNION { ?payee ex:status ?l }",
        "?payee ex:floor ?f FILTER EXISTS { ?payee ex:knows ?o . ?o ex:limit ?l }",
    ] {
        let start = std::time::Instant::now();
        let query = sparql("FROM <shop:main>", body);
        world.run(&query).await.unwrap();
        let took = start.elapsed();
        assert_eq!(world.asked(), all_payees(), "{body}");
        assert!(took < one_by_one / 2, "{body}: {took:?}");
    }
}

/// A `LIMIT` asks about the subjects it needs, not about all there are.
#[tokio::test(flavor = "multi_thread")]
async fn a_limit_asks_no_more_than_it_needs() {
    let world = world().await;
    for body in [
        "?payee a ex:Payee ; ex:status ?s",
        "?payee ex:floor ?f OPTIONAL { ?payee ex:status ?s }",
        "?payee ex:floor ?f OPTIONAL { ?payee ex:agent ?a . ?a ex:limit ?l }",
    ] {
        let query = sparql("FROM <shop:main>", body) + " LIMIT 2";
        assert_eq!(world.run(&query).await.unwrap().len(), 2, "{body}");
        let asked = world.asked().len();
        assert!((2..=4).contains(&asked), "{body}: asked {asked}");
    }
}

/// Queries that read the same properties of payments, whose values are stored.
const OF_PAYMENTS: &[&str] = &[
    "?p a ex:Payment ; ex:status ?s",
    "?p a ex:Payment ; ex:status \"ACTIVE\"",
    "?p a ex:Payment ; ex:status ?s ; ex:limit ?l FILTER(?l > 10)",
    "?p ex:to ?payee ; ex:status ?s",
    "?p ex:to ?payee OPTIONAL { ?p ex:limit ?l }",
    "{ SELECT ?s (COUNT(*) AS ?n) WHERE { ?p a ex:Payment ; ex:status ?s } GROUP BY ?s }",
    "VALUES ?p { <https://example.org/payment/1> <urn:other> } ?p ex:status ?s",
];

/// A property that is live for one class is as stored for any other.
#[tokio::test(flavor = "multi_thread")]
async fn a_class_that_shares_the_property_keeps_what_is_stored() {
    let world = world().await;
    all_read(&world, OF_PAYMENTS, &[]).await;
    let of =
        |ids: &[usize]| -> Vec<String> { ids.iter().map(|id| format!("/payees/{id}")).collect() };
    let first_six = of(&[1, 2, 3, 4, 5, 6]);
    all_read(
        &world,
        &[
            "?p a ex:Payment ; ex:status ?s ; ex:to ?payee . ?payee ex:status ?ps",
            "?p a ex:Payment ; ex:to ?payee . ?payee ex:status ?s . ?p ex:status ?s",
            "?p ex:to ?payee . { ?p ex:limit ?l } UNION { ?payee ex:limit ?l }",
        ],
        &first_six,
    )
    .await;
    all_read(
        &world,
        &[
            "VALUES ?x { <PAYEE/2> <https://example.org/payment/1> <urn:other> } ?x ex:status ?s",
            "VALUES ?x { <PAYEE/2> <https://example.org/payment/1> } ?x ex:status ?s ; ex:limit ?l",
            "VALUES ?x { <PAYEE/2> <https://example.org/payment/1> } ?x ex:status ?s OPTIONAL { ?x ex:tag ?t }",
        ],
        &of(&[2]),
    )
    .await;
    // The twin holds the class each partner has in the answer about another payee.
    let classes = "?x a ?class ; ex:status ?s FILTER(?class != ex:Partner)";
    all_read(&world, &[classes], &all_payees()).await;
    all_read(
        &world,
        &["<PAYEE/2> ex:status ?s ; ex:method ?m . ?m ex:cap ?c"],
        &of(&[2]),
    )
    .await;

    // One that is both is live.
    for ledger in ["shop:main", "twin:main"] {
        world
            .write(ledger, &format!("<{PAYMENT}1> a <{PAY}Payee> ."))
            .await;
    }
    let rows = world
        .run(&sparql(
            "FROM <shop:main>",
            "?p a ex:Payment ; ex:status ?s",
        ))
        .await;
    // Its IRI is none the API could be asked about.
    assert_eq!((rows.unwrap().len(), world.asked()), (5, vec![]));
}

/// What does not name a live property makes no request, and does not show the
/// values that are hidden.
#[tokio::test(flavor = "multi_thread")]
async fn a_hidden_value_is_shown_nowhere() {
    let world = world().await;
    // What is left of the stored data.
    let methods: String = (1..=COUNT)
        .map(|id| format!("<{PAYEE}{id}/method/0>, <{PAYEE}{id}/method/7> "))
        .collect::<Vec<_>>()
        .join(",");
    world.fluree.create_ledger("bare:main").await.unwrap();
    world.write("bare:main", &stored()).await;
    let typed = methods
        .split(',')
        .map(|iri| format!("{} a <{PAY}Method> .\n", iri.trim()));
    world.write("bare:main", &typed.collect::<String>()).await;
    let mut failures = Vec::new();
    for round in ["novelty", "index"] {
        for body in [
            "?s ?p ?o",
            "?payee a ex:Payee ; ?p ?o",
            "<PAYEE/1> ?p ?o",
            "?s ?p \"STALE\"",
            "?s ?p \"ACTIVE\"",
            "?s ?p 1",
            "?s ?p <PAYEE/1/method/0>",
            "SELECT (COUNT(*) AS ?n) WHERE ?s ?p ?o",
            "{ SELECT ?p (COUNT(*) AS ?n) WHERE { ?s ?p ?o } GROUP BY ?p }",
            "SELECT DISTINCT ?p WHERE ?s ?p ?o",
            "SELECT (COUNT(DISTINCT ?s) AS ?n) WHERE ?s ?p ?o",
            "?payee a ex:Payee ; !ex:displayName ?o",
            "?s (ex:to|ex:knows)+ ?o",
            "?m a ex:Method OPTIONAL { ?m ?p ?o }",
        ] {
            let want = world.run(&sparql("FROM <bare:main>", body)).await;
            let got = world.run(&sparql("FROM <shop:main>", body)).await;
            match (want, got) {
                (Ok(want), Ok(got)) if want == got => {}
                (want, got) => failures.push(format!(
                    "{round}, {body}: {:?}, not {:?}",
                    got.map(|rows| (
                        rows.len(),
                        rows.into_iter()
                            .find(|r| r.contains("STALE") || r.contains("OLD"))
                    )),
                    want.map(|rows| rows.len()),
                )),
            }
        }
        for ledger in ["shop:main", "bare:main"] {
            let options = fluree_db_api::ReindexOptions::default();
            world.fluree.reindex(ledger, options).await.unwrap();
        }
    }
    assert!(failures.is_empty(), "\n{}", failures.join("\n"));
    assert_eq!(world.asked(), [""; 0]);
}

/// A query that has not narrowed to subjects it knows is refused, and so is one that
/// reads a live property in a way no API can answer. No request is made.
#[tokio::test(flavor = "multi_thread")]
async fn a_read_that_cannot_be_live_is_refused_by_name() {
    let world = world().await;
    let mut failures = Vec::new();
    for (body, why) in [
        ("?x ex:status ?s", "<https://example.org/pay#status> is live: its values come from the graph source 'payees-api:main'"),
        ("?x ex:status \"ACTIVE\"", "nothing else binds ?x. Narrow it down"),
        ("?x ex:status ?s ; ex:limit ?l", "nothing else binds ?x"),
        ("SELECT (COUNT(*) AS ?n) WHERE ?x ex:status ?s", "nothing else binds ?x"),
        ("?x ex:method ?m . ?m ex:cap ?c", "nothing else binds ?x"),
        ("OPTIONAL { ?x ex:displayName ?n } ?x ex:status ?s", "bound on some rows only"),
        ("?payee a ex:Payee MINUS { ?payee ex:status \"ACTIVE\" }", "SPARQL evaluates a MINUS on its own"),
        ("?payee a ex:Payee { SELECT ?payee ?s WHERE { ?payee ex:status ?s } }", "a sub-SELECT on its own"),
        ("?payee a ex:Payee ; ex:agent+ ?a", "a property path that repeats"),
        ("?payee a ex:Payee ; (ex:knows|ex:agent)* ?a", "a property path that repeats"),
        ("?b ex:bankName ?n", "nothing else binds ?b"),
        ("GRAPH ?g { ?payee a ex:Payee ; ex:status ?s }", ""),
    ] {
        let error = world.run(&sparql("FROM <shop:main>", body)).await;
        match error {
            Ok(rows) if why.is_empty() && rows.is_empty() => {}
            Ok(rows) => failures.push(format!("{body}: {} rows", rows.len())),
            Err(e) if e.status_code() == 400 && e.to_string().contains(why) => {}
            Err(e) => failures.push(format!("{body}: {} {e}", e.status_code())),
        }
    }
    assert!(failures.is_empty(), "\n{}", failures.join("\n"));
    assert_eq!(world.asked(), [""; 0]);

    // A bank is only in the answers about payees. Other nodes may have the name too.
    world
        .write(
            "shop:main",
            &format!("<{BANK}1> a <{PAY}Bank> . <urn:branch> <{PAY}bankName> \"B\" ."),
        )
        .await;
    let error = world
        .run(&sparql(
            "FROM <shop:main>",
            "?p ex:banksAt ?b . ?b ex:bankName ?n",
        ))
        .await;
    let error = error.unwrap_err().to_string();
    assert!(
        error.contains("only in the answers about the nodes that lead to it"),
        "{error}"
    );
    let rows = world
        .run(&sparql(
            "FROM <shop:main>",
            "VALUES ?b { <urn:branch> } ?b ex:bankName ?n",
        ))
        .await;
    assert_eq!(rows.unwrap().len(), 1);
    assert_eq!(world.asked(), [""; 0]);
}

/// The values stored before an API took over are read as they were then, and again
/// once it is turned off.
#[tokio::test(flavor = "multi_thread")]
async fn a_source_can_be_turned_off_and_has_no_past() {
    let world = world().await;
    let statuses = |ledger: &str| {
        let query = sparql(
            &format!("FROM <{ledger}>"),
            "?payee a ex:Payee ; ex:status ?s",
        );
        let world = &world;
        async move {
            let rows = world
                .run(&query)
                .await
                .unwrap_or_else(|e| panic!("{query}: {e}"));
            let stale = rows.iter().filter(|row| row.contains("STALE")).count();
            (rows.len(), stale, world.asked().len())
        }
    };
    let live = (COUNT - 1, 0, COUNT);
    let as_stored = (COUNT, COUNT, 0);
    assert_eq!(statuses("shop:main").await, live);
    // Before the config that attached it, and before the last write since.
    let t = world.fluree.ledger("shop:main").await.unwrap().t();
    world.write("shop:main", "<urn:new> <urn:p> 1 .").await;
    assert_eq!(statuses("shop:main").await, live);
    assert_eq!(statuses(&format!("shop:main@t:{t}")).await, as_stored);
    assert_eq!(statuses("shop:main@t:1").await, as_stored);
    let range = json!({
        "@context": {"ex": PAY},
        "from": "shop:main@t:1", "to": "shop:main@t:latest",
        "select": ["?s", "?t"],
        "where": {"@id": format!("{PAYEE}1"), "ex:status": {"@value": "?s", "@t": "?t"}},
    });
    let history = world.fluree.query_from().jsonld(&range).execute_formatted();
    let history = history.await.unwrap().to_string();
    assert!(
        history.contains("STALE") && world.asked().is_empty(),
        "{history}"
    );

    world.attach("shop:main", "f:liveEnabled false").await;
    assert_eq!(statuses("shop:main").await, as_stored);
    world.attach("shop:main", "f:liveEnabled true").await;
    assert_eq!(statuses("shop:main").await, live);

    // A property whose stored value is kept is not asked for.
    world
        .attach("shop:main", &format!("{ATTACHED} ; f:keepStored ex:status"))
        .await;
    assert_eq!(statuses("shop:main").await, as_stored);
    let limits = sparql(
        "FROM <shop:main>",
        "?payee a ex:Payee ; ex:limit ?l ; ex:status ?s",
    );
    let limits = world.run(&limits).await.unwrap();
    assert_eq!((limits.len(), world.asked().len()), (COUNT - 2, COUNT));
}

/// A graph whose config cannot be followed is not read as if it had none.
#[tokio::test(flavor = "multi_thread")]
async fn an_attachment_that_cannot_work_is_an_error() {
    let world = world().await;
    let fluree = &world.fluree;
    fluree.create_ledger("other:main").await.unwrap();
    let register =
        |name: &str, ledger: &str, change: &dyn Fn(&mut ApiSourceCreateConfig), mapping: String| {
            let mut config = world.source(name, ledger, &mapping);
            change(&mut config);
            async move { fluree.create_api_graph_source(config).await.unwrap() }
        };
    let keep = |_: &mut ApiSourceCreateConfig| {};
    let any = PAYEES.replace(r#"{"@type": "ex:Payee"}"#, r#""any""#);
    register("of-other", "other:main", &keep, PAYEES.into()).await;
    register("of-none", "shop:main", &|c| c.ledger = None, any).await;
    register(
        "governed",
        "shop:main",
        &|c| c.model = Some("other:main".into()),
        PAYEES.into(),
    )
    .await;
    register(
        "closed",
        "shop:main",
        &|c| c.default_allow = Some(false),
        PAYEES.into(),
    )
    .await;
    register("again", "shop:main", &keep, PAYEES.into()).await;
    register(
        "untyped",
        "shop:main",
        &keep,
        PAYEES.replace(r#""@type": "ex:Partner","#, ""),
    )
    .await;
    // Each a node of its own: a write replaces the values it names and no others.
    let nodes = AtomicUsize::new(0);
    let one = |rest: &str| {
        let node = nodes.fetch_add(1, Ordering::Relaxed);
        format!("f:liveSource <urn:cfg:n{node}> . <urn:cfg:n{node}> {rest}")
    };
    for (live, why) in [
        (one("f:apiSource <nothing:main>"), "there is no such graph source"),
        (one("f:apiSource \"payees-api:main\""), "is the IRI of an API graph source"),
        (one("f:keepStored ex:status"), "is the IRI of an API graph source"),
        (one("f:apiSource <of-other:main>"), "belongs to ledger 'other:main'"),
        (one("f:apiSource <of-none:main>"), "names no ledger"),
        (one("f:apiSource <governed:main>"), "has access rules of its own"),
        (one("f:apiSource <closed:main>"), "has access rules of its own"),
        (one("f:apiSource <untyped:main>"), "gives <https://example.org/pay#nick> to a node without an @type"),
        (one("f:apiSource <payees-api:main> ; f:keepStored ex:colour"), "which 'payees-api:main' does not supply"),
        (
            "f:liveSource <urn:cfg:one>, <urn:cfg:two> . <urn:cfg:one> f:apiSource <payees-api:main> .
             <urn:cfg:two> f:apiSource <again:main>".to_string(),
            "List it in the f:keepStored of one of them",
        ),
    ] {
        let query = sparql("FROM <shop:main>", "?payee ex:displayName ?n");
        world.attach("shop:main", &live).await;
        let error = world.run(&query).await.err().unwrap_or_else(|| panic!("{live}: not refused"));
        assert!(error.to_string().contains(why), "{live}: {error}");
    }
    assert_eq!(world.asked(), [""; 0]);
}

/// A source can be attached to one graph of a ledger and not to the others.
#[tokio::test(flavor = "multi_thread")]
async fn a_source_can_be_attached_to_one_graph() {
    let world = world().await;
    world.attach("shop:main", "f:liveEnabled false").await;
    let payees = "<urn:g:payees>";
    for ledger in ["shop:main", "twin:main"] {
        world
            .write(
                ledger,
                &format!(
                    "GRAPH {payees} {{ <{PAYEE}1> a <{PAY}Payee> ; <{PAY}badge> \"b1\" .
                     <{PAYEE}2> a <{PAY}Payee> ; <{PAY}badge> \"b2\" . }}"
                ),
            )
            .await;
    }
    world
        .write(
            "shop:main",
            &format!(
                "@prefix f: <https://ns.flur.ee/db#> .
                 GRAPH <urn:fluree:shop:main#config> {{
                     <urn:cfg> f:graphOverrides <urn:cfg:g> .
                     <urn:cfg:g> a f:GraphConfig ; f:targetGraph {payees} ; f:liveDefaults <urn:cfg:g:live> .
                     <urn:cfg:g:live> f:liveEnabled true ; f:liveSource <urn:cfg:payees> .
                     <urn:cfg:payees> f:apiSource <payees-api:main> .
                 }}"
            ),
        )
        .await;
    let one = |body: &str| sparql("FROM <shop:main>", body);
    let rows = world
        .run(&one("?p a ex:Payee ; ex:status ?s"))
        .await
        .unwrap();
    let stale = rows.iter().filter(|row| row.contains("STALE")).count();
    assert_eq!((rows.len(), stale, world.asked().len()), (COUNT, COUNT, 0));

    let two = &all_payees()[..2];
    let graph = world.fluree.graph("shop:main");
    for query in [
        format!("WHERE {{ GRAPH {payees} {{ ?p ex:badge ?b ; ex:status ?s }} }}"),
        format!("WHERE {{ ?p ex:floor ?f GRAPH {payees} {{ ?p ex:status ?s }} }}"),
        "FROM <shop:main#urn:g:payees> WHERE { ?p ex:badge ?b ; ex:status ?s }".to_string(),
        "FROM NAMED <shop:main#urn:g:payees>
         WHERE { GRAPH <shop:main#urn:g:payees> { ?p ex:badge ?b ; ex:status ?s } }"
            .to_string(),
    ] {
        let query = format!("PREFIX ex: <{PAY}>\nSELECT ?p ?s {query}");
        let answer = match query.contains("FROM") {
            true => {
                world
                    .fluree
                    .query_from()
                    .sparql(&query)
                    .execute_formatted()
                    .await
            }
            false => graph.query().sparql(&query).execute_formatted().await,
        };
        let answer = answer.unwrap_or_else(|e| panic!("{query}: {e}"));
        let rows = rows_of(&answer);
        assert!(
            rows.len() == 2 && rows[1].contains("ACTIVE"),
            "{query}: {rows:?}"
        );
        // In one of them every payee of the other graph is on the way.
        let asked = world.asked();
        assert!(
            asked == two || query.contains("ex:floor"),
            "{query}: {asked:?}"
        );
    }
}

/// An explain names what is read from a source.
#[tokio::test(flavor = "multi_thread")]
async fn an_explain_names_what_is_live() {
    let world = world().await;
    let query = sparql("", "?p a ex:Payee ; ex:status ?s");
    let db = world.fluree.db("shop:main").await.unwrap();
    let plan = world.fluree.explain_sparql(&db, &query).await.unwrap();
    let live = &plan["live"][0];
    assert_eq!(live["source"], "payees-api:main", "{plan}");
    let properties = live["properties"].as_array().unwrap();
    assert!(
        properties.contains(&json!(format!("{PAY}status"))),
        "{live}"
    );
    assert_eq!(world.asked(), [""; 0]);

    let analyzed = world
        .fluree
        .explain_analyze(&db, query.as_str(), Default::default());
    let analyzed = analyzed.await.unwrap().to_string();
    for part in [
        "LookupOperator",
        "GET /payees/{payeeId}",
        "\"attached\":\"payees-api:main\"",
    ] {
        assert!(analyzed.contains(part), "{part} is not in {analyzed}");
    }
    let twin = world.fluree.db("twin:main").await.unwrap();
    let plan = world
        .fluree
        .explain_sparql(&twin, &sparql("", "?p a ex:Payee"))
        .await;
    assert!(plan.unwrap().get("live").is_none());
}
