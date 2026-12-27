//! API sources attached to a graph (`f:liveDefaults`): a query of the graph reads
//! what they supply with no `GRAPH` block. The oracle is an ordinary ledger that
//! holds what the graph should look like: the API's triples in place of the stored
//! values they hide.

#![cfg(all(feature = "http", feature = "native"))]

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use fluree_db_api::{
    ApiError, ApiSourceCreateConfig, Fluree, FlureeBuilder, GraphPayload, GraphSel,
};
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

fn payment(id: usize) -> String {
    json!({"status": format!("PAID {id}"), "fee": id}).to_string()
}

/// Payments, which share `ex:status` with payees.
const PAYMENTS: &str = r#"{
  "version": 1,
  "@context": {"ex": "https://example.org/pay#", "xsd": "http://www.w3.org/2001/XMLSchema#"},
  "subject": {"@type": "ex:Payment"},
  "request": {"get": "/payments/{id}"},
  "node": {
    "@id": "https://example.org/payment/{id}",
    "@type": "ex:Payment",
    "ex:status": "$.status",
    "ex:fee": {"@value": "$.fee", "@type": "xsd:integer"}
  }
}"#;

/// Payees of two kinds, each with an API of its own. All are payees, and both APIs give
/// an address of the class that any address has: one by the payee's key, and one by a
/// key of its own, that no request can be about.
const DOMESTIC: &str = r#"{
  "version": 1,
  "@context": {"ex": "https://example.org/pay#"},
  "subject": {"@type": "ex:Domestic"},
  "request": {"get": "/domestic/{id}"},
  "node": {
    "@id": "https://example.org/payee/{id}",
    "@type": ["ex:Payee", "ex:Domestic"],
    "ex:since": "$.since",
    "ex:address": {
      "@from": "$.address",
      "@id": "https://example.org/payee/{id}/address",
      "@type": "ex:Address",
      "ex:city": "$.city",
      "ex:zip": "$.zip"
    }
  }
}"#;

fn foreign() -> String {
    let own = r#""@id": "https://example.org/address/{$.no}""#;
    let id = r#""@id": "https://example.org/payee/{id}/address""#;
    let mapping = DOMESTIC.replace("ex:Domestic", "ex:Foreign");
    mapping.replace("/domestic/", "/foreign/").replace(id, own)
}

/// What either API says. One address has no zip.
fn of_kind(kind: &str, id: usize) -> String {
    let zip = (!id.is_multiple_of(3)).then(|| format!("z{id}"));
    let address = json!({"no": id * 10, "city": format!("{kind} city {id}"), "zip": zip});
    json!({"since": format!("{kind} {id}"), "address": address}).to_string()
}

/// The mappings of one source, by name. A payee's answer names its own bank and those of
/// its methods. A trader's says where its bank is and does not name it. A note is given of
/// a payee's banks alone.
fn banking() -> [(&'static str, String); 2] {
    let mapping = |class: &str, path: &str, properties: &str| {
        let bank = r#"{"@from": "$.bank", "@id": "https://example.org/bank/{$.code}",
            "@type": "ex:Bank", "ex:bankName": "$.name", "ex:note": "$.note"}"#;
        format!(
            r#"{{"version": 1, "@context": {{"ex": "{PAY}"}}, "subject": {{"@type": "ex:{class}"}},
              "request": {{"get": "/{path}/{{id}}"}},
              "node": {{"@id": "https://example.org/{path}/{{id}}", {properties}}}}}"#
        )
        .replace("BANK", bank)
    };
    let method = r#""ex:bank": BANK, "ex:method": {"@from": "$.methods[*]",
        "@id": "https://example.org/banked/{id}/method/{$.no}", "@type": "ex:Method",
        "ex:via": BANK}"#;
    let trader = r#""ex:bank": {"@id": "https://example.org/bank/{$.code}", "@from": "$.bank",
        "ex:branch": "$.branch"}"#;
    [
        ("payee", mapping("Payee", "banked", method)),
        ("trader", mapping("Trader", "traders", trader)),
    ]
}

/// What the source says of any of them. The last two name one bank, each its own way.
fn banked(id: usize) -> String {
    if id > 90 {
        return json!({"bank": {"code": 90, "name": format!("Bank of {id}")}}).to_string();
    }
    let bank = |code: usize| json!({"code": code, "name": format!("Bank {code}"), "note": format!("note {code}"), "branch": format!("branch {code}")});
    let methods = (0..id % 3).map(|no| json!({"no": no, "bank": bank(id + no + 10)}));
    json!({"bank": bank(id), "methods": methods.collect::<Vec<_>>()}).to_string()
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
    /// Whether the API answers every request with a 500.
    fails: Arc<AtomicBool>,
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

/// What it stores of the methods themselves.
fn stale_methods() -> String {
    let of = |id| [0, 7].map(|no| format!("<{PAYEE}{id}/method/{no}>"));
    let methods = (1..=COUNT).flat_map(of);
    let methods = methods
        .map(|method| format!("{method} a <{PAY}Method> ; <{PAY}cap> 1 ; <{PAY}kind> \"OLD\" .\n"));
    methods.collect()
}

/// What `shop:main` stores besides, from before the source was attached.
fn stale() -> String {
    let payees = (1..=COUNT).map(|id| {
        format!(
            "<{PAYEE}{id}> <{PAY}status> \"STALE\" ; <{PAY}limit> 1 ; <{PAY}tag> \"t0\", \"old\" ;
                 <{PAY}method> <{PAYEE}{id}/method/0>, <{PAYEE}{id}/method/7> .\n"
        )
    });
    payees.collect::<String>() + &stale_methods()
}

/// `shop:main` with the source `payees-api` attached, and `twin:main`, which holds
/// the same but what the API says in place of the stale values.
async fn world() -> World {
    let calls = Arc::<Mutex<Vec<String>>>::default();
    let server = MockServer::start().await;
    let seen = Arc::clone(&calls);
    let fails = Arc::<AtomicBool>::default();
    let failing = Arc::clone(&fails);
    let delay = Arc::<AtomicUsize>::default();
    let delayed = Arc::clone(&delay);
    Mock::given(any())
        .respond_with(move |request: &Request| {
            let path = request.url.path().to_owned();
            let id = |of| path.strip_prefix(of).and_then(|id| id.parse().ok());
            let body = id("/payees/").and_then(payee);
            let body = body.or_else(|| id("/payments/").map(payment));
            let body = body.or_else(|| Some(of_kind("domestic", id("/domestic/")?)));
            let body = body.or_else(|| Some(of_kind("foreign", id("/foreign/")?)));
            let banked_id = id("/banked/").or_else(|| id("/traders/"));
            let body = body.or_else(|| banked_id.map(banked));
            let body = body.or_else(|| id("/pool/").map(pooled));
            seen.lock().unwrap().push(path);
            if failing.load(Ordering::Relaxed) {
                return ResponseTemplate::new(500).set_body_string("secret");
            }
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
        fails,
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

/// The ledger that holds what `ledger` should look like.
fn twin_of(ledger: &str) -> &'static str {
    match ledger {
        "mixed:main" => "mixed-twin:main",
        "banks:main" => "banks-twin:main",
        "pool:main" => "pool-twin:main",
        "part:main" => "part-twin:main",
        _ => "twin:main",
    }
}

/// Compare the answer over `ledger` with the one over the twin.
async fn compare(world: &World, ledger: &str, body: &str) -> Result<usize, String> {
    compare_from(world, "FROM <L>", ledger, body).await
}

/// The same, where `from` names `ledger` as `L`.
async fn compare_from(
    world: &World,
    from: &str,
    ledger: &str,
    body: &str,
) -> Result<usize, String> {
    let of = |ledger: &str| sparql(&from.replace("<L>", &format!("<{ledger}>")), body);
    let want = world.run(&of(twin_of(ledger))).await;
    let want = want.map_err(|e| format!("over the twin: {e}"))?;
    assert_eq!(world.asked(), [""; 0]);
    let got = world.run(&of(ledger)).await;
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
    let method = json!({"@id": "?m", "ex:via": "?b"});
    for (select, body) in [
        (
            json!({"?p": ["ex:tag", {"ex:method": ["@id", {"ex:via": ["ex:bankName"]}]}]}),
            json!({"@id": "?p", "@type": "ex:Payee"}),
        ),
        (
            json!(["?p", {"?b": ["@id", "ex:bankName"]}, {"?m": ["@id", "ex:cap"]}]),
            json!({"@id": "?p", "@type": "ex:Payee", "ex:method": method}),
        ),
    ] {
        let mut nodes = Vec::new();
        for ledger in ["twin:main", "clean:main"] {
            let query = selecting(ledger, &select, &body, 0);
            nodes.push(world.nodes(&query).await.unwrap());
        }
        assert_ne!(nodes[0], json!([]));
        assert_eq!(nodes[0], nodes[1]);
    }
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

/// Sort the lists and the members of `value`: a set has no order.
fn in_order(value: &mut Value) {
    match value {
        Value::Array(items) => {
            items.iter_mut().for_each(in_order);
            items.sort_by_key(Value::to_string);
        }
        Value::Object(members) => {
            members.values_mut().for_each(in_order);
            let sorted: std::collections::BTreeMap<_, _> =
                std::mem::take(members).into_iter().collect();
            members.extend(sorted);
        }
        _ => {}
    }
}

/// A JSON-LD query that selects `select` over `from`.
fn selecting(from: &str, select: &Value, body: &Value, depth: usize) -> Value {
    json!({
        "@context": {
            "ex": PAY, "payee": PAYEE, "pay": PAYMENT,
            "paidBy": {"@reverse": "ex:to"},
        },
        "from": from, "select": select, "where": body, "depth": depth,
    })
}

impl World {
    /// The nodes selected over `from`, in order.
    async fn nodes(&self, query: &Value) -> Result<Value, ApiError> {
        let query = self.fluree.query_from().jsonld(query);
        let mut nodes = query.execute_formatted().await?;
        in_order(&mut nodes);
        Ok(nodes)
    }

    /// Compare what is selected over `shop:main` with what is over its twin, and
    /// what it asked with `paths`.
    async fn same_nodes(
        &self,
        select: Value,
        body: Value,
        depth: usize,
        paths: &[String],
    ) -> Result<(), String> {
        self.same_nodes_of("shop:main", select, body, depth, paths)
            .await
    }

    /// The same of `ledger` and its twin.
    async fn same_nodes_of(
        &self,
        ledger: &str,
        select: Value,
        body: Value,
        depth: usize,
        paths: &[String],
    ) -> Result<(), String> {
        let twin = twin_of(ledger);
        let name = format!("{select} where {body}, depth {depth}");
        let want = self.nodes(&selecting(twin, &select, &body, depth)).await;
        let want = want.map_err(|e| format!("{name} over the twin: {e}"))?;
        assert_eq!(self.asked(), [""; 0]);
        let got = self.nodes(&selecting(ledger, &select, &body, depth)).await;
        let got = got.map_err(|e| format!("{name}: {e}"))?;
        let asked = self.asked();
        if want.as_array().is_none_or(Vec::is_empty) {
            return Err(format!("{name}: no nodes, which shows nothing"));
        }
        if got != want {
            let only = |these: &Value, those: &Value| {
                let (these, those) = (these.as_array().unwrap(), those.as_array().unwrap());
                let only = these.iter().filter(|node| !those.contains(node));
                only.take(2)
                    .map(Value::to_string)
                    .collect::<Vec<_>>()
                    .join("\n      ")
            };
            return Err(format!(
                "{name}:\n  extra\n      {}\n  missing\n      {}",
                only(&got, &want),
                only(&want, &got)
            ));
        }
        match asked == paths {
            true => Ok(()),
            false => Err(format!("{name}: asked {asked:?}")),
        }
    }
}

/// A selection of nodes has the live values of the properties it names, wherever it
/// names them.
#[tokio::test(flavor = "multi_thread")]
async fn a_selected_node_has_the_live_properties_that_are_named() {
    let world = world().await;
    let all = all_payees();
    let first_six = &all[..6];
    let mut failures = Vec::new();
    for round in ["novelty", "index"] {
        for (select, body, depth, asked) in [
            (
                json!({"?p": ["@id", "ex:status"]}),
                json!({"@id": "?p", "@type": "ex:Payee"}),
                0,
                &*all,
            ),
            (
                json!({"?p": ["@id", "ex:displayName", "ex:status", "ex:limit", "ex:tag"]}),
                json!({"@id": "?p", "@type": "ex:Payee"}),
                0,
                &*all,
            ),
            (
                json!({"?p": ["ex:status"]}),
                json!({"@id": "?p", "ex:displayName": "?n"}),
                0,
                &*all,
            ),
            // What the rows needed is not asked for again.
            (
                json!({"?p": ["@id", "ex:limit"]}),
                json!({"@id": "?p", "@type": "ex:Payee", "ex:status": "ACTIVE"}),
                0,
                &*all,
            ),
            // Nodes that come with the answer, and one that another answer is about.
            (
                json!({"?p": ["@id", {"ex:method": ["@id", "ex:cap", "ex:kind"]}]}),
                json!({"@id": "?p", "@type": "ex:Payee"}),
                0,
                &*all,
            ),
            (
                json!({"?p": ["@id", {"ex:method": ["@id", "@type", {"ex:via": ["@id", "@type", "ex:bankName"]}]}]}),
                json!({"@id": "?p", "@type": "ex:Payee"}),
                0,
                &*all,
            ),
            (
                json!({"?p": ["@id", {"ex:homeBank": ["ex:bankName"]}, {"ex:partner": ["@id", "ex:nick"]}]}),
                json!({"@id": "?p", "@type": "ex:Payee"}),
                0,
                &*all,
            ),
            (
                json!({"?p": ["@id", {"ex:agent": ["@id", "ex:displayName", "ex:status"]}]}),
                json!({"@id": "?p", "@type": "ex:Payee"}),
                0,
                &*all,
            ),
            (
                json!({"?p": ["@id", {"ex:method": {"select": ["@id", "ex:cap"], "orderBy": ["ex:cap"], "limit": 1}}]}),
                json!({"@id": "?p", "@type": "ex:Payee"}),
                0,
                &*all,
            ),
            // Stored links to nodes with live properties, and back.
            (
                json!({"?p": ["@id", {"ex:knows": ["@id", "ex:displayName", "ex:status"]}]}),
                json!({"@id": "?p", "@type": "ex:Payee"}),
                0,
                &*all,
            ),
            (
                json!({"?p": ["@id", "ex:status", "ex:knows"]}),
                json!({"@id": "?p", "@type": "ex:Payee"}),
                2,
                &*all,
            ),
            (
                json!({"?m": ["@id", "ex:cap", "ex:kind", {"ex:via": ["ex:bankName"]}]}),
                json!({"@id": "?p", "@type": "ex:Payee", "ex:method": "?m"}),
                0,
                &*all,
            ),
            (
                json!({"?p": ["@id", "ex:status", {"paidBy": ["@id", "ex:status"]}]}),
                json!({"@id": "?p", "@type": "ex:Payee"}),
                0,
                &*all,
            ),
            (
                json!({"?x": ["@id", "ex:status", "ex:limit", {"ex:to": ["@id", "ex:status"]}]}),
                json!({"@id": "?x", "@type": "ex:Payment"}),
                0,
                first_six,
            ),
            (
                json!({"payee:2": ["@id", "ex:status", {"ex:method": ["ex:kind"]}]}),
                json!({"@id": "?p", "@type": "ex:Payee"}),
                0,
                &all[1..2],
            ),
            // A page of rows is all that is asked about.
            (
                json!(["?n", {"?p": ["ex:status"]}]),
                json!([{"@id": "?p", "ex:displayName": "?n"}, ["filter", "(= ?n \"n4\")"]]),
                0,
                &all[3..4],
            ),
        ] {
            let same = world.same_nodes(select, body, depth, asked).await;
            failures.extend(same.err().map(|why| format!("{round}, {why}")));
        }
        for ledger in ["shop:main", "twin:main"] {
            let options = fluree_db_api::ReindexOptions::default();
            world.fluree.reindex(ledger, options).await.unwrap();
        }
    }
    assert!(failures.is_empty(), "\n{}", failures.join("\n\n"));
}

/// A `*` names no property: it leaves the live ones out and asks for none, but for
/// those named beside it.
#[tokio::test(flavor = "multi_thread")]
async fn a_wildcard_leaves_out_what_is_live() {
    let world = world().await;
    let payees = json!({"@id": "?p", "@type": "ex:Payee"});
    world.fluree.create_ledger("bare:main").await.unwrap();
    world.write("bare:main", &stored()).await;
    let get = |from: &'static str, select: Value, depth: usize| {
        let query = selecting(from, &select, &payees, depth);
        let world = &world;
        async move { world.nodes(&query).await.unwrap() }
    };
    for depth in [0, 1] {
        let bare = get("bare:main", json!({"?p": ["*"]}), depth).await;
        assert_eq!(get("shop:main", json!({"?p": ["*"]}), depth).await, bare);
        assert_eq!(world.asked(), [""; 0]);
    }
    let named = json!({"?p": ["*", "ex:status", {"ex:method": ["ex:kind"]}]});
    let listed = json!({"?p": [
        "@id", "ex:displayName", "ex:floor", "ex:prefers", "ex:banksAt", "ex:knows",
        "ex:status", {"ex:method": ["ex:kind"]},
    ]});
    let want = get("twin:main", listed, 0).await;
    let mut got = get("shop:main", named, 0).await;
    for node in got.as_array_mut().unwrap() {
        let class = node.as_object_mut().unwrap().remove("@type");
        assert_eq!(class, Some(json!("ex:Payee")));
    }
    assert_eq!(got, want);
    assert_eq!(world.asked(), all_payees());
    // One that is expanded by itself is read as the first is.
    let first = json!({"@id": "?p", "ex:displayName": "n1"});
    let deep = selecting("shop:main", &json!({"?p": ["*", "ex:status"]}), &first, 1);
    let deep = world.nodes(&deep).await.unwrap();
    assert_eq!(deep[0]["ex:knows"]["ex:status"], "CLOSED", "{deep}");
    assert_eq!(world.asked(), ["/payees/1", "/payees/3"]);

    // Several values are in the order an index has them, not in the API's.
    let tags = selecting("shop:main", &json!({"payee:2": ["ex:tag"]}), &payees, 0);
    let tags = world.fluree.query_from().jsonld(&tags);
    let tags = tags.execute_formatted().await.unwrap();
    assert_eq!(tags, json!([{"ex:tag": ["t0", "t1"]}]));
}

/// What cannot be read of a node is an error that says so, not a node without it.
#[tokio::test(flavor = "multi_thread")]
async fn a_selection_that_cannot_be_live_is_refused_by_name() {
    let world = world().await;
    let payees = json!({"@id": "?p", "@type": "ex:Payee"});
    let select = json!({"?p": [{"@reverse:ex:agent": ["@id"]}]});
    let query = selecting("shop:main", &select, &payees, 0);
    let error = world.nodes(&query).await.unwrap_err();
    assert_eq!(error.status_code(), 400, "{error}");
    let error = error.to_string();
    let why = "nothing else binds";
    assert!(
        error.contains(why) && error.contains("is selected of the nodes"),
        "{error}"
    );
    assert_eq!(world.asked(), [""; 0]);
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
    // Those of a nested node are its own.
    world.fluree.create_ledger("bare:main").await.unwrap();
    world
        .write("bare:main", &(stored() + &stale_methods()))
        .await;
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
        ("?x ex:status ?s MINUS { ?o a ex:Payee } ?x ex:knows ?o", "or after a MINUS in between"),
        ("?payee a ex:Payee MINUS { ?payee ex:status \"ACTIVE\" }", "SPARQL evaluates a MINUS on its own"),
        ("?payee a ex:Payee { SELECT ?payee ?s WHERE { ?payee ex:status ?s } }", "a sub-SELECT on its own"),
        ("?payee a ex:Payee ; ex:agent+ ?a", "a property path that repeats"),
        ("?payee a ex:Payee ; (ex:knows|ex:agent)* ?a", "a property path that repeats"),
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
    // A time that is named is read the same whether or not it is over.
    assert_eq!(statuses(&format!("shop:main@t:{}", t + 1)).await, as_stored);
    assert_eq!(statuses("shop:main@t:latest").await, live);
    let now = fluree_db_api::TimeSpec::AtT(t + 1);
    let (now, query) = (
        world.fluree.graph_at("shop:main", now),
        sparql("", READS[0]),
    );
    let rows = now.query().sparql(&query).execute_formatted().await;
    let rows = rows_of(&rows.unwrap());
    assert!(rows.len() == COUNT && rows[0].contains("STALE"), "{rows:?}");
    assert_eq!(world.asked(), [""; 0]);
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
    let of_node = r#""@type": "ex:Payee",
    "ex:status""#;
    let subject = r#""subject": {"@type": "ex:Payee"}"#;
    for (name, mapping) in [
        (
            "untyped",
            PAYEES
                .replace(subject, r#""subject": "any""#)
                .replace(of_node, r#""ex:status""#),
        ),
        (
            "several",
            PAYEES.replace(
                subject,
                r#""subject": {"@type": ["ex:Payee", "ex:Domestic"]}"#,
            ),
        ),
        (
            "some",
            PAYEES.replace(
                subject,
                r#""subject": {"@type": "ex:Payee", "ex:knows": {"ex:displayName": "n1"}}"#,
            ),
        ),
    ] {
        assert_ne!(mapping, PAYEES, "{name}");
        register(name, "shop:main", &keep, mapping).await;
    }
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
        (one("f:apiSource <untyped:main>"), "to a node of no class"),
        (one("f:apiSource <several:main>"), "names several classes in its `subject`"),
        (one("f:apiSource <some:main>"), "asks in its `subject` for one value of <https://example.org/pay#knows>"),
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

/// An update reads what the graph stores. One that reads the live property of a
/// subject whose values are live is refused, and changes nothing.
#[tokio::test(flavor = "multi_thread")]
async fn an_update_that_reads_a_live_property_is_refused() {
    let world = world().await;
    let update = |body: String| {
        let fluree = &world.fluree;
        async move {
            let update = format!("PREFIX ex: <{PAY}> PREFIX f: <https://ns.flur.ee/db#>\n{body}");
            let graph = fluree.graph("shop:main");
            let done = graph.transact().sparql_update(&update).commit().await;
            done.map(|_| ())
        }
    };
    let one = format!("<{PAYEE}1>");
    let set = "DELETE { ?p ex:status ?s } INSERT { ?p ex:status \"NEW\" } WHERE";
    let before = world.fluree.ledger("shop:main").await.unwrap().t();
    for body in [
        // The old value is tested, ...
        format!("{set} {{ ?p a ex:Payee ; ex:status ?s FILTER(?s = \"STALE\") }}"),
        format!("{set} {{ ?p a ex:Payee OPTIONAL {{ ?p ex:status ?s }} FILTER(BOUND(?s)) }}"),
        "DELETE { ?p ex:status \"STALE\" } INSERT { ?p ex:status \"NEW\" }
         WHERE { ?p a ex:Payee ; ex:status \"STALE\" }"
            .to_string(),
        // ... joined, ...
        format!("{set} {{ ?p a ex:Payee ; ex:status ?s . ?x a ex:Payment ; ex:status ?s }}"),
        // ... copied, ...
        "DELETE { ?p ex:status ?s } INSERT { ?p ex:was ?s }
         WHERE { ?p a ex:Payee ; ex:status ?s }"
            .to_string(),
        // ... or read without being deleted, of any subject at all too.
        "INSERT { ?p ex:flag 1 } WHERE { ?p a ex:Payee ; ex:status ?s }".to_string(),
        "INSERT { ?p ex:flag 1 } WHERE { ?p ex:status ?s }".to_string(),
        "INSERT { ?p ex:flag 1 } WHERE { ?p a ex:Payee ; ex:status \"ACTIVE\" }".to_string(),
        "INSERT { ?m ex:flag 1 } WHERE { ?p a ex:Payee ; ex:method ?m . ?m ex:cap ?c }".to_string(),
        "INSERT { ?p ex:flag 1 } WHERE { ?p a ex:Payee FILTER NOT EXISTS { ?p ex:status ?s } }"
            .to_string(),
    ] {
        let error = update(body.clone()).await.err();
        let error = error.unwrap_or_else(|| panic!("{body}: not refused"));
        let text = error.to_string();
        assert!(
            text.contains("is live") && text.contains("An update reads only what the graph stores"),
            "{body}: {text}"
        );
        assert_eq!(error.status_code(), 400, "{body}: {text}");
    }
    let where_ = json!({
        "@context": {"ex": PAY},
        "where": {"@id": "?p", "@type": "ex:Payee", "ex:limit": "?l"},
        "delete": {"@id": "?p", "ex:limit": "?l"},
        "insert": {"@id": "?p", "ex:was": "?l"},
    });
    let graph = world.fluree.graph("shop:main");
    let error = graph.transact().update(&where_).commit().await.err();
    let error = error.expect("not refused").to_string();
    assert!(error.contains("An update reads only"), "{error}");
    let after = world.fluree.ledger("shop:main").await.unwrap().t();
    assert_eq!((after, world.asked()), (before, vec![]));

    // Those that read what is stored, and those that read nothing, are as ever.
    let count = |body: String| {
        let world = &world;
        async move {
            let query = sparql("FROM <shop:main>", &body);
            world.run(&query).await.unwrap().len()
        }
    };
    update(format!("{set} {{ ?p a ex:Payment ; ex:status ?s }}"))
        .await
        .unwrap();
    assert_eq!(count("?p a ex:Payment ; ex:status \"NEW\"".into()).await, 6);
    update("INSERT { ?p ex:flag 1 } WHERE { ?p a ex:Payee ; ex:floor ?f }".into())
        .await
        .unwrap();
    assert_eq!(count("?p ex:flag 1".into()).await, COUNT);
    update(format!("INSERT DATA {{ {one} ex:status \"NEW\" }}"))
        .await
        .unwrap();
    // Every triple of a node takes those along that no query shows.
    update(format!(
        "DELETE {{ ?p ?q ?o }} WHERE {{ VALUES ?p {{ <{PAYEE}2> }} ?p ?q ?o }}"
    ))
    .await
    .unwrap();
    assert_eq!(world.asked(), [""; 0]);
    assert_eq!(
        count("?p a ex:Payee ; ex:status \"NEW\"".into()).await,
        0,
        "a live value is shown in place of a new one"
    );
    world.asked();
    world.attach("shop:main", "f:liveEnabled false").await;
    let left = count(format!("VALUES ?p {{ <{PAYEE}2> }} ?p ?q ?o")).await;
    let new = count(format!("{one} ex:status \"NEW\"")).await;
    assert_eq!((left, new), (0, 1));

    // A config that cannot be followed stops the updates that read, but not the one
    // that mends it.
    world.attach("shop:main", "f:liveEnabled true").await;
    let bad = "f:liveSource <urn:cfg:bad> . <urn:cfg:bad> f:apiSource <nothing:main>";
    world.attach("shop:main", bad).await;
    let flag = || "INSERT { ?p ex:flag 2 } WHERE { ?p a ex:Payee ; ex:floor ?f }".to_string();
    let error = update(flag()).await.unwrap_err().to_string();
    assert!(error.contains("there is no such graph source"), "{error}");
    let config = "<urn:fluree:shop:main#config>";
    update(format!(
        "DELETE {{ GRAPH {config} {{ ?n f:apiSource ?s }} }}
         INSERT {{ GRAPH {config} {{ ?n f:apiSource <payees-api:main> }} }}
         WHERE {{ GRAPH {config} {{ ?n f:apiSource ?s }} }}"
    ))
    .await
    .unwrap();
    update(flag()).await.unwrap();
}

/// An update that matches the old value only to delete it replaces what the graph
/// stores, however it is written. Nobody sees it until the source is turned off.
#[tokio::test(flavor = "multi_thread")]
async fn an_update_can_replace_the_value_of_a_live_property() {
    let world = world().await;
    let fluree = &world.fluree;
    let context = json!({"@vocab": PAY});
    fluree
        .set_default_context("shop:main", &context)
        .await
        .unwrap();
    // A query that names a time reads what is stored.
    let stored = |body: String| {
        let world = &world;
        async move {
            let t = world.fluree.ledger("shop:main").await.unwrap().t();
            let query = sparql(&format!("FROM <shop:main@t:{t}>"), &body);
            let rows = world.run(&query).await.unwrap();
            let values = rows.iter().map(|row| {
                let row: Value = serde_json::from_str(row).unwrap();
                row["v"]["value"].as_str().unwrap().to_string()
            });
            values.collect::<Vec<_>>()
        }
    };
    let of = |id: usize, property: &str| format!("SELECT ?v WHERE <{PAYEE}{id}> ex:{property} ?v");
    let before = compare(&world, "shop:main", READS[3]).await.unwrap();
    world.asked();

    let one = |id: usize| format!("VALUES ?p {{ <{PAYEE}{id}> }}");
    let set = "DELETE { ?p ex:status ?s } INSERT { ?p ex:status \"NEW\" } WHERE";
    let both = "DELETE { ?p ex:status ?s ; ex:limit ?l } INSERT { ?p ex:status \"NEW\" ; ex:limit 5 } WHERE";
    for (id, update, status, limit) in [
        (
            1,
            format!("{set} {{ {} OPTIONAL {{ ?p ex:status ?s }} }}", one(1)),
            "NEW",
            "1",
        ),
        (
            2,
            format!("{set} {{ {} ?p ex:status ?s }}", one(2)),
            "NEW",
            "1",
        ),
        (
            3,
            format!(
                "{both} {{ {} OPTIONAL {{ ?p ex:status ?s }} OPTIONAL {{ ?p ex:limit ?l }} }}",
                one(3)
            ),
            "NEW",
            "5",
        ),
        (
            4,
            format!(
                "{both} {{ {} OPTIONAL {{ ?p ex:status ?s ; ex:limit ?l }} }}",
                one(4)
            ),
            "NEW",
            "5",
        ),
        (
            6,
            format!(
                "{both} {{ {} OPTIONAL {{ {{ ?p ex:status ?s }} UNION {{ ?p ex:limit ?l }} }} }}",
                one(6)
            ),
            "NEW",
            "5",
        ),
    ] {
        let update = format!("PREFIX ex: <{PAY}>\n{update}");
        let graph = fluree.graph("shop:main");
        let done = graph.transact().sparql_update(&update).commit().await;
        done.unwrap_or_else(|e| panic!("{update}: {e}"));
        let now = (
            stored(of(id, "status")).await,
            stored(of(id, "limit")).await,
        );
        assert_eq!(now, (vec![status.into()], vec![limit.into()]), "{update}");
    }
    // As an import writes it: a column that is live beside one that is not.
    let import = json!({
        "@context": {"ex": PAY},
        "values": ["?s", [{"@id": format!("{PAYEE}7")}, {"@id": format!("{PAYEE}8")}]],
        "where": [["optional", {"@id": "?s", "ex:status": "?v0"}], ["optional", {"@id": "?s", "ex:displayName": "?v1"}]],
        "delete": [{"@id": "?s", "ex:status": "?v0"}, {"@id": "?s", "ex:displayName": "?v1"}],
        "insert": [
            {"@id": format!("{PAYEE}7"), "ex:status": "NEW", "ex:displayName": "seven"},
            {"@id": format!("{PAYEE}8"), "ex:displayName": "eight"},
        ],
    });
    fluree
        .graph("shop:main")
        .transact()
        .update(&import)
        .commit()
        .await
        .unwrap();
    assert_eq!(stored(of(7, "status")).await, ["NEW"]);
    assert_eq!(stored(of(7, "displayName")).await, ["seven"]);
    assert_eq!(stored(of(8, "status")).await, [""; 0]);
    // Cypher, which looks the old value up for itself.
    for write in [
        "MATCH (p:Payee {displayName: 'n9'}) SET p.status = 'NEW', p.limit = 9",
        "MATCH (p:Payee {displayName: 'n1'}) REMOVE p.tag",
    ] {
        let ledger = fluree.ledger("shop:main").await.unwrap();
        let done = fluree.transact_cypher(ledger, write).await;
        done.unwrap_or_else(|e| panic!("{write}: {e}"));
    }
    assert_eq!(stored(of(9, "status")).await, ["NEW"]);
    assert_eq!(stored(of(9, "limit")).await, ["9"]);
    assert_eq!(stored(of(1, "tag")).await, [""; 0]);
    // Every value of the property, whoever's.
    let all = format!("PREFIX ex: <{PAY}> DELETE WHERE {{ ?x ex:tag ?t }}");
    fluree
        .graph("shop:main")
        .transact()
        .sparql_update(&all)
        .commit()
        .await
        .unwrap();
    assert_eq!(stored("SELECT ?v WHERE ?x ex:tag ?v".into()).await, [""; 0]);
    assert_eq!(world.asked(), [""; 0]);

    // What a query shows has not changed.
    let live = sparql("FROM <shop:main>", READS[3]);
    assert_eq!(world.run(&live).await.unwrap().len(), before);
    let rows = world
        .run(&sparql("FROM <shop:main>", READS[0]))
        .await
        .unwrap();
    assert!(rows.iter().all(|row| !row.contains("NEW")), "{rows:?}");
}

/// A writer under a policy replaces what is stored as anyone does.
#[tokio::test(flavor = "multi_thread")]
async fn a_governed_update_replaces_what_is_stored() {
    let world = world().await;
    let graph = world.fluree.graph("shop:main");
    let update = json!({
        "@context": {"ex": PAY, "f": "https://ns.flur.ee/db#"},
        "where": {"@id": "?p", "ex:displayName": "n1", "ex:status": "?s"},
        "delete": {"@id": "?p", "ex:status": "?s"},
        "insert": {"@id": "?p", "ex:status": "NEW"},
    });
    let rule = |id: &str, action: &str| {
        json!({
            "@id": format!("{PAY}{id}"), "@type": "https://ns.flur.ee/db#AccessPolicy",
            "f:action": {"@id": format!("https://ns.flur.ee/db#{action}")}, "f:allow": true,
        })
    };
    let governance = fluree_db_api::GovernanceOptions {
        policy: Some(json!([rule("see", "view"), rule("change", "modify")])),
        default_allow: Some(false),
        ..Default::default()
    };
    let state = world.fluree.ledger("shop:main").await.unwrap();
    let policy = fluree_db_api::build_policy_context(
        &state.snapshot,
        &*state.novelty,
        Some(&state.novelty),
        state.t(),
        &governance,
    );
    let policy = policy.await.unwrap();
    let write = graph.transact().update(&update).policy(policy);
    write.commit().await.unwrap();
    let t = world.fluree.ledger("shop:main").await.unwrap().t();
    let query = format!("VALUES ?p {{ <{PAYEE}1> }} ?p ex:status ?s");
    let rows = world
        .run(&sparql(&format!("FROM <shop:main@t:{t}>"), &query))
        .await;
    let rows = rows.unwrap();
    assert!(rows.len() == 1 && rows[0].contains("NEW"), "{rows:?}");
}

/// A write in Cypher reads as an update does.
#[tokio::test(flavor = "multi_thread")]
async fn a_cypher_write_that_reads_a_live_property_is_refused() {
    let world = world().await;
    let context = json!({"@vocab": PAY});
    let fluree = &world.fluree;
    fluree
        .set_default_context("shop:main", &context)
        .await
        .unwrap();
    for (write, refused) in [
        (
            "MATCH (p:Payee) WHERE p.status = 'ACTIVE' SET p.flag = 1",
            true,
        ),
        ("MATCH (p:Payee {status: 'ACTIVE'}) SET p.flag = 1", true),
        (
            "MERGE (p:Payee {status: 'ACTIVE'}) ON MATCH SET p.flag = 1 ON CREATE SET p.flag = 2",
            true,
        ),
        (
            "MATCH (p:Payee {displayName: 'n1'}) WITH p, p.status AS s SET p.flag = s",
            true,
        ),
        ("MATCH (p:Payee {displayName: 'n1'}) WITH p, p.status AS s MERGE (t:Tag {name: s}) SET t.flag = 1", true),
        ("MATCH (p:Payee {displayName: 'n1'}) SET p.flag = 1", false),
        ("MATCH (p:Payment {limit: 7}) SET p.limit = 8", false),
        (
            "MERGE (p:Payee {displayName: 'n1'}) ON MATCH SET p.flag = 3",
            false,
        ),
    ] {
        let ledger = world.fluree.ledger("shop:main").await.unwrap();
        let done = world.fluree.transact_cypher(ledger, write).await;
        match done {
            Ok(_) => assert!(!refused, "{write}: not refused"),
            Err(e) => assert!(
                refused && e.to_string().contains("An update reads only"),
                "{write}: {e}"
            ),
        }
    }
    assert_eq!(world.asked(), [""; 0]);
}

/// The answer to one query on each route that runs somebody's query.
async fn by_every_route(world: &World, ledger: &str, body: &str) -> Vec<(String, Vec<String>)> {
    let fluree = &world.fluree;
    let of = |route: &str, answer: Value| (route.to_string(), rows_of(&answer));
    let plain = sparql("", body);
    let from = sparql(&format!("FROM <{ledger}>"), body);
    let mut answers = Vec::new();
    let query = fluree.query_from().sparql(&from);
    answers.push(of("query_from", query.execute_formatted().await.unwrap()));
    let query = fluree.query_from().sparql(&from);
    answers.push(of(
        "query_from, tracked",
        query.execute_tracked().await.unwrap().result,
    ));
    let graph = fluree.graph(ledger);
    let query = graph.query().sparql(&plain);
    answers.push(of("graph", query.execute_formatted().await.unwrap()));
    let query = graph.query().sparql(&plain);
    answers.push(of(
        "graph, tracked",
        query.execute_tracked().await.unwrap().result,
    ));
    let query = graph.query().sparql(&plain);
    let text = query.execute_formatted_json_bytes().await.unwrap();
    answers.push(of("graph, bytes", serde_json::from_slice(&text).unwrap()));

    let view = fluree.db(ledger).await.unwrap();
    let view = fluree.wrap_policy_defaults(view).await.unwrap();
    let query = view.query(fluree).sparql(&plain);
    answers.push(of("view", query.execute_formatted().await.unwrap()));
    for _ in 0..2 {
        let outcome = fluree_db_api::ResultCacheOutcome::default();
        let query = view.query(fluree).sparql(&plain).result_cache(&outcome);
        answers.push(of(
            "view, result cache",
            query.execute_formatted().await.unwrap(),
        ));
        let status = outcome.status().unwrap().header_value();
        assert_eq!(
            status.contains("live values"),
            ledger == "shop:main",
            "{status}"
        );
    }

    let plan = fluree
        .plan_stream_query(&view, &fluree_db_api::OwnedStreamQuery::Sparql(plain))
        .await
        .unwrap();
    let (tx, mut rx) = tokio::sync::mpsc::channel(1024);
    let (tracker, options) = (fluree_db_api::Tracker::disabled(), Default::default());
    fluree.run_stream_query(plan, tracker, options, tx).await;
    let mut text = String::new();
    while let Some(chunk) = rx.recv().await {
        text.push_str(std::str::from_utf8(&chunk).unwrap());
    }
    let lines = text
        .lines()
        .map(|line| serde_json::from_str::<Value>(line).unwrap());
    let rows = lines.filter(|record| record["type"] == "row");
    let mut rows: Vec<String> = rows.map(|record| record.to_string()).collect();
    rows.sort();
    answers.push(("stream".into(), rows));
    answers
}

/// Every route that runs somebody's query reads live values.
#[tokio::test(flavor = "multi_thread")]
async fn every_route_reads_live() {
    let world = world().await;
    for body in [
        "?payee a ex:Payee ; ex:status ?s ; ex:limit ?l",
        "?payee ex:displayName ?n OPTIONAL { ?payee ex:method ?m . ?m ex:cap ?c }",
    ] {
        let want = by_every_route(&world, "twin:main", body).await;
        assert_eq!(world.asked(), [""; 0]);
        let got = by_every_route(&world, "shop:main", body).await;
        for ((route, got), (_, want)) in got.iter().zip(&want) {
            assert!(!want.is_empty(), "{route}");
            assert_eq!(got, want, "{route}, {body}");
        }
        // Each is a query of its own, with what it asks itself.
        assert_eq!(world.asked().len(), want.len() * COUNT);
    }
    // Nodes, over one view.
    let select = json!({"?p": ["@id", "ex:status", {"ex:method": ["ex:cap"]}]});
    let body = json!({"@id": "?p", "@type": "ex:Payee"});
    let mut nodes = Vec::new();
    for ledger in ["twin:main", "shop:main"] {
        let mut query = selecting(ledger, &select, &body, 0);
        query.as_object_mut().unwrap().remove("from");
        let graph = world.fluree.graph(ledger);
        let plain = graph.query().jsonld(&query).execute_formatted().await;
        let tracked = graph.query().jsonld(&query).execute_tracked().await;
        let mut of_ledger = [plain.unwrap(), tracked.unwrap().result];
        of_ledger.iter_mut().for_each(in_order);
        assert_eq!(of_ledger[0], of_ledger[1]);
        nodes.push(of_ledger);
    }
    assert_eq!(nodes[0], nodes[1]);
    assert_eq!(world.asked().len(), 2 * COUNT);
}

/// Cypher and GraphQL read them too.
#[tokio::test(flavor = "multi_thread")]
async fn cypher_and_graphql_read_live() {
    let world = world().await;
    let fluree = &world.fluree;
    let view = |ledger: &'static str| async move {
        let view = fluree.db(ledger).await.unwrap();
        let view = fluree.wrap_policy_defaults(view).await.unwrap();
        view.with_default_context(Some(json!({"@vocab": PAY})))
    };
    let (shop, twin) = (view("shop:main").await, view("twin:main").await);
    let mut failures = Vec::new();
    for query in [
        "MATCH (p:Payee) RETURN p.displayName, p.status",
        "MATCH (p:Payee {status: 'ACTIVE'}) RETURN p.displayName",
        "MATCH (p:Payee) WHERE p.limit > 30 RETURN p.displayName, p.limit",
        "MATCH (p:Payee)-[:method]->(m) RETURN p.displayName, m.cap",
        "MATCH (p:Payee) OPTIONAL MATCH (p)-[:method]->(m) RETURN p.displayName, m.kind",
        "MATCH (p:Payee) WITH p, p.status AS s RETURN s, count(p)",
        "MATCH (x:Payment)-[:to]->(p) RETURN x.status, p.displayName, p.status",
        "MATCH (p:Payee) WHERE p.limit IS NULL RETURN p.displayName",
        // No one else has the method, so `q` is null.
        "MATCH (p:Payee)-[:method]->(m) OPTIONAL MATCH (q:Payment)-[:method]->(m)
         OPTIONAL MATCH (p)-[:knows]->(o) WHERE m.cap > 0 AND o.limit > 0
         RETURN p.displayName, m.cap, o.displayName, q",
    ] {
        let mut answers = Vec::new();
        for view in [&twin, &shop] {
            let answer = match fluree.query_cypher(view, query).await {
                Ok(result) => result.to_cypher_json_async(view.as_graph_db_ref()).await,
                Err(e) => {
                    failures.push(format!("{query}: {e}"));
                    break;
                }
            };
            let mut answer = answer.unwrap();
            in_order(&mut answer);
            answers.push(answer);
        }
        let asked = world.asked().len();
        if let [want, got] = &answers[..] {
            if want != got {
                failures.push(format!("{query}\n    {got}\n    not\n    {want}"));
            }
            if asked == 0 || asked > COUNT {
                failures.push(format!("{query}: asked {asked}"));
            }
        }
    }
    let request = |fields: &str| {
        let document = format!("{{ payees {{ {fields} }} }}");
        fluree_db_api::graphql::GraphQlRequest::new(document)
    };
    for fields in ["displayName status limit", "displayName method { cap }"] {
        let mut answers = Vec::new();
        for view in [&twin, &shop] {
            let mut answer = fluree.graphql(view, &request(fields)).await.unwrap();
            in_order(&mut answer);
            answers.push(answer);
        }
        if answers[0] != answers[1] || answers[0].get("errors").is_some() {
            failures.push(format!(
                "{fields}\n    {}\n    not\n    {}",
                answers[1], answers[0]
            ));
        }
    }
    assert!(failures.is_empty(), "\n{}", failures.join("\n"));
}

/// Live values are shown under the rules of the graph, as stored ones are.
#[tokio::test(flavor = "multi_thread")]
async fn live_values_are_under_the_rules_of_the_graph() {
    let world = world().await;
    let rules = "https://ns.flur.ee/db#";
    let of = |iri: &str| json!([{"@id": format!("{PAY}{iri}")}]);
    let rule = |id: &str, rest: Value| {
        let mut rule = json!({
            "@id": format!("{PAY}{id}"), "@type": format!("{rules}AccessPolicy"),
            "f:action": {"@id": format!("{rules}view")},
        });
        let more = rest.as_object().unwrap().clone();
        rule.as_object_mut().unwrap().extend(more);
        rule
    };
    let only = |pattern: Value| {
        let mut query = json!({"@context": {"ex": PAY}});
        query["where"] = pattern;
        json!({"@type": "@json", "@value": query})
    };
    let deny = |on: Value| {
        let mut on = on;
        on["f:allow"] = json!(false);
        json!({"default-allow": true, "policy": [rule("deny", on)]})
    };
    let type_iri = json!([{"@id": "http://www.w3.org/1999/02/22-rdf-syntax-ns#type"}]);
    let n2 = || only(json!({"@id": "?$this", "ex:displayName": "n2"}));
    let all = || {
        vec![
            ("no rule", json!({})),
            (
                "a property denied",
                deny(json!({"f:onProperty": of("limit")})),
            ),
            ("a class denied", deny(json!({"f:onClass": of("Payee")}))),
            (
                "a property of a class denied",
                deny(json!({"f:onProperty": of("limit"), "f:onClass": of("Payee")})),
            ),
            (
                "the same of the other class",
                deny(json!({"f:onProperty": of("limit"), "f:onClass": of("Payment")})),
            ),
            (
                "what is allowed",
                json!({"default-allow": false, "policy": [
                    rule("name", json!({"f:onProperty": of("displayName"), "f:allow": true})),
                    rule("status", json!({"f:onProperty": of("status"), "f:allow": true})),
                    rule("type", json!({"f:onProperty": type_iri, "f:allow": true})),
                ]}),
            ),
            ("nothing allowed", json!({"default-allow": false})),
            (
                "a condition on the subject",
                json!({"default-allow": true, "policy": [
                    rule("one", json!({"f:required": true, "f:onProperty": of("status"), "f:query": n2()})),
                ]}),
            ),
            (
                "rules of the ledger",
                json!({"policy-class": [format!("{PAY}Rule")], "default-allow": true}),
            ),
            (
                "a condition of the ledger",
                json!({"policy-class": [format!("{PAY}Some")], "default-allow": true}),
            ),
        ]
    };
    let stored = json!({"@context": {"ex": PAY, "f": rules}, "@graph": [
        {"@id": "ex:r1", "@type": ["f:AccessPolicy", "ex:Rule"], "f:action": {"@id": "f:view"},
         "f:onProperty": {"@id": "ex:limit"}, "f:allow": false},
        {"@id": "ex:r2", "@type": ["f:AccessPolicy", "ex:Some"], "f:action": {"@id": "f:view"},
         "f:required": true, "f:onProperty": {"@id": "ex:limit"}, "f:query": n2()},
    ]});
    for ledger in ["shop:main", "twin:main"] {
        let state = world.fluree.ledger(ledger).await.unwrap();
        world.fluree.insert(state, &stored).await.unwrap();
    }
    let payee = json!({"@id": "?p", "ex:displayName": "?n"});
    let mut failures = Vec::new();
    let mut counts = Vec::new();
    for (name, opts) in all() {
        for (select, body) in [
            (
                json!(["?n", "?s"]),
                json!([payee, {"@id": "?p", "ex:status": "?s"}]),
            ),
            (
                json!(["?n", "?s", "?l"]),
                json!([payee, ["optional", {"@id": "?p", "ex:status": "?s"}], ["optional", {"@id": "?p", "ex:limit": "?l"}]]),
            ),
            (
                json!(["?n", "?c"]),
                json!([payee, {"@id": "?p", "ex:method": {"ex:cap": "?c"}}]),
            ),
            (
                json!(["?x", "?l"]),
                json!({"@id": "?x", "@type": "ex:Payment", "ex:limit": "?l"}),
            ),
            (
                json!({"?p": ["@id", "ex:status", "ex:limit", {"ex:method": ["ex:cap"]}]}),
                payee.clone(),
            ),
        ] {
            let mut answers = Vec::new();
            for ledger in ["twin:main", "shop:main"] {
                let mut query = selecting(ledger, &select, &body, 0);
                query["opts"] = opts.clone();
                let answer = world.nodes(&query).await;
                answers.push(answer.map_err(|e| e.to_string()));
            }
            let rows = answers[0]
                .as_ref()
                .ok()
                .and_then(Value::as_array)
                .map_or(0, Vec::len);
            counts.push(rows);
            if answers[0] != answers[1] || answers[0].is_err() {
                failures.push(format!(
                    "{name}, {select}:\n    {:?}\n    not\n    {:?}",
                    answers[1], answers[0]
                ));
            }
        }
    }
    assert!(failures.is_empty(), "\n{}", failures.join("\n"));
    // The rules differ in what they show, or none of this shows anything.
    counts.sort_unstable();
    counts.dedup();
    assert!(counts.len() > 4, "{counts:?}");
}

/// A query of several graphs reads the live values of those that have a source
/// attached, beside what the others store.
#[tokio::test(flavor = "multi_thread")]
async fn several_graphs_are_read_as_one() {
    let world = world().await;
    world.fluree.create_ledger("notes:main").await.unwrap();
    let mut notes = String::new();
    for id in 1..=4 {
        let status = ["ACTIVE", "NOTED"][id % 2];
        notes += &format!(
            "<urn:note:n{id}> <{PAY}about> <{PAYEE}{id}> ; <{PAY}status> \"OPEN\" .
             <{PAYEE}{id}> <{PAY}status> \"{status}\" ; <{PAY}rating> {id} .\n"
        );
    }
    world.write("notes:main", &notes).await;
    let four = &all_payees()[..4];
    let mut failures = Vec::new();
    for (from, body, asked) in [
        ("FROM <L> FROM <notes:main>", "?n ex:about ?p . ?p ex:status ?s", four),
        ("FROM <notes:main> FROM <L>", "?n ex:about ?p . ?p ex:status ?s", four),
        ("FROM <L> FROM <notes:main>", "?p a ex:Payee ; ex:status ?s", &*all_payees()),
        ("FROM <L> FROM <notes:main>", "?p ex:rating ?r ; ex:status ?s ; ex:limit ?l", four),
        ("FROM <L> FROM <notes:main>", "?p ex:rating ?r ; ex:method ?m . ?m ex:cap ?c", four),
        ("FROM <L> FROM <notes:main>", "?n ex:about ?p ; ex:status ?s OPTIONAL { ?p ex:tag ?t }", four),
        ("FROM <notes:main> FROM NAMED <L>", "?n ex:about ?p GRAPH <L> { ?p ex:status ?s }", four),
        ("FROM <notes:main> FROM NAMED <L>", "?n ex:about ?p . ?p ex:status ?s", &[]),
        ("FROM <L> FROM NAMED <notes:main>", "GRAPH <notes:main> { ?n ex:about ?p } ?p ex:status ?s", four),
        ("FROM NAMED <L> FROM NAMED <notes:main>", "GRAPH <notes:main> { ?p ex:rating ?r } GRAPH <L> { ?p ex:status ?s ; ex:method ?m . ?m ex:kind ?k }", four),
    ] {
        let of = |ledger: &str| sparql(&from.replace("<L>", &format!("<{ledger}>")), &body.replace("<L>", &format!("<{ledger}>")));
        let want = world.run(&of("twin:main")).await.unwrap();
        let got = world.run(&of("shop:main")).await;
        let paths = world.asked();
        match got {
            Ok(got) if got == want && !want.is_empty() && paths == asked => {}
            Ok(got) => failures.push(format!("{from}, {body}: {} rows, not {}, asked {paths:?}", got.len(), want.len())),
            Err(e) => failures.push(format!("{from}, {body}: {e}")),
        }
    }
    let note = json!({"@id": "?n", "ex:about": {"@id": "?p"}});
    for (select, body, asked) in [
        (
            json!({"?p": ["@id", "ex:status", "ex:rating", "ex:limit"]}),
            note.clone(),
            four,
        ),
        (
            json!({"?n": ["@id", "ex:status", {"ex:about": ["@id", "ex:status", "ex:displayName", {"ex:method": ["@id", "ex:cap", {"ex:via": ["ex:bankName"]}]}]}]}),
            note.clone(),
            four,
        ),
        (
            json!({"?p": ["@id", {"ex:knows": ["@id", "ex:status"]}]}),
            json!({"@id": "?p", "@type": "ex:Payee"}),
            &*all_payees(),
        ),
    ] {
        let mut answers = Vec::new();
        for ledger in ["twin:main", "shop:main"] {
            for from in [[ledger, "notes:main"], ["notes:main", ledger]] {
                let mut query = selecting(ledger, &select, &body, 0);
                query["from"] = json!(from);
                answers.push(world.nodes(&query).await.map_err(|e| e.to_string()));
                let paths = world.asked();
                if ledger == "shop:main" && paths != asked {
                    failures.push(format!("{select} from {from:?}: asked {paths:?}"));
                }
            }
        }
        if answers
            .iter()
            .any(|answer| *answer != answers[0] || answer.is_err())
        {
            let one = answers.iter().map(|answer| match answer {
                Ok(nodes) => nodes[0].to_string(),
                Err(e) => e.clone(),
            });
            let one: Vec<String> = one.collect();
            failures.push(format!("{select}:\n    {}", one.join("\n    ")));
        }
    }
    assert!(failures.is_empty(), "\n{}", failures.join("\n"));
    // Nodes found in a graph that is named are read there.
    let mut nodes = Vec::new();
    for ledger in ["twin:main", "shop:main"] {
        let body = json!([["graph", ledger, {"@id": "?p", "ex:displayName": "n2"}]]);
        let select = json!({"?p": ["@id", "ex:status", {"ex:method": ["ex:cap"]}]});
        let mut query = selecting(ledger, &select, &body, 0);
        query["from"] = json!("notes:main");
        query["fromNamed"] = json!([ledger]);
        nodes.push(world.nodes(&query).await.unwrap());
    }
    assert_eq!(nodes[1], nodes[0]);
    assert!(nodes[1][0].get("ex:method").is_some(), "{}", nodes[1]);
    assert_eq!(world.asked(), ["/payees/2"]);
    // Which of the graphs a variable is, is known too late.
    let any = sparql(
        "FROM NAMED <shop:main>",
        "GRAPH ?g { ?p a ex:Payee ; ex:status ?s }",
    );
    let error = world.run(&any).await.unwrap_err().to_string();
    assert!(
        error.contains("GRAPH with a variable; name the graph"),
        "{error}"
    );
}

/// Two sources attached to a graph, and one of them named beside it.
#[tokio::test(flavor = "multi_thread")]
async fn sources_are_read_side_by_side() {
    let world = world().await;
    let mut payments = world.source("payments-api", "shop:main", PAYMENTS);
    payments.ledger_policy = true;
    world
        .fluree
        .create_api_graph_source(payments)
        .await
        .unwrap();
    let both =
        "f:liveSource [ f:apiSource <payees-api:main> ], [ f:apiSource <payments-api:main> ]";
    world.attach("shop:main", both).await;
    let of = |of: &str, ids: std::ops::RangeInclusive<usize>| {
        ids.map(|id| format!("/{of}/{id}")).collect::<Vec<_>>()
    };
    let six = [of("payees", 1..=6), of("payments", 1..=6)].concat();
    for (from, body, rows, asked) in [
        (
            "",
            "?x a ex:Payment ; ex:status ?s ; ex:fee ?f",
            6,
            of("payments", 1..=6),
        ),
        // The one property, of either class.
        (
            "",
            "?x ex:to ?p ; ex:status ?s . ?p ex:status ?t",
            5,
            six.clone(),
        ),
        (
            "",
            "{ ?x a ex:Payment } UNION { ?x a ex:Payee } ?x ex:status ?s",
            14,
            [all_payees(), of("payments", 1..=6)].concat(),
        ),
        (
            "",
            "VALUES ?x { <https://example.org/payment/1> <PAYEE/2> <urn:other> } ?x ex:status ?s",
            3,
            vec!["/payees/2".into(), "/payments/1".into()],
        ),
        // A node selected and a source named ask once between them.
        (
            "FROM NAMED <payments-api:main>",
            "?x a ex:Payment ; ex:fee ?f GRAPH <payments-api:main> { ?x ex:status ?s }",
            6,
            of("payments", 1..=6),
        ),
    ] {
        let query = sparql(&format!("FROM <shop:main> {from}"), body);
        let got = world
            .run(&query)
            .await
            .unwrap_or_else(|e| panic!("{body}: {e}"));
        let paths = world.asked();
        assert_eq!((got.len(), paths), (rows, asked), "{body}: {got:?}");
        assert!(
            got.iter()
                .all(|row| !row.contains("STALE") && !row.contains("SETTLED")),
            "{got:?}"
        );
    }
    let select = json!({"?x": ["@id", "ex:status", "ex:fee", {"ex:to": ["ex:status"]}]});
    let body = json!({"@id": "?x", "@type": "ex:Payment"});
    let nodes = world
        .nodes(&selecting("shop:main", &select, &body, 0))
        .await
        .unwrap();
    assert_eq!(
        nodes[1],
        json!({"@id": "pay:2", "ex:status": "PAID 2", "ex:fee": 2, "ex:to": {"@id": "payee:2", "ex:status": "ACTIVE"}})
    );
    assert_eq!(world.asked(), six);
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

/// `GRAPH ?g` goes over the named graphs, and what is attached to the default graph alone
/// is not live in them.
#[tokio::test(flavor = "multi_thread")]
async fn a_graph_variable_is_refused_only_where_it_can_be_a_live_graph() {
    let world = world().await;
    world.attach("shop:main", "f:liveEnabled false").await;
    let named =
        format!("GRAPH <urn:g:payees> {{ <{PAYEE}1> a <{PAY}Payee> ; <{PAY}status> \"NAMED\" }}");
    world.write("shop:main", &named).await;
    let attach = |target: &str| {
        let live = format!(
            "@prefix f: <https://ns.flur.ee/db#> .
             GRAPH <urn:fluree:shop:main#config> {{
                 <urn:cfg> f:graphOverrides <urn:cfg:g> .
                 <urn:cfg:g> a f:GraphConfig ; f:targetGraph {target} ; f:liveDefaults <urn:cfg:g:live> .
                 <urn:cfg:g:live> f:liveEnabled true ; f:liveSource <urn:cfg:payees> .
                 <urn:cfg:payees> f:apiSource <payees-api:main> .
             }}"
        );
        let world = &world;
        async move { world.write("shop:main", &live).await }
    };
    let graph = world.fluree.graph("shop:main");
    let select = |body: &str| {
        let query = sparql("", body);
        let graph = &graph;
        async move {
            let answer = graph.query().sparql(&query).execute_formatted().await;
            answer.map(|answer| rows_of(&answer))
        }
    };
    let insert = |body: &str| {
        let update = format!("PREFIX ex: <{PAY}>\nINSERT {{ ?p ex:was ?s }} WHERE {{ {body} }}");
        let graph = &graph;
        async move {
            graph
                .transact()
                .sparql_update(&update)
                .commit()
                .await
                .map(|_| ())
        }
    };
    const REFUSED: &str = "GRAPH with a variable; name the graph";
    let free = [
        "GRAPH ?g { ?p ex:status ?s }",
        "{ SELECT ?g WHERE { GRAPH ?g { ?x a ex:Payee } } } GRAPH ?g { ?p ex:status ?s }",
    ];
    let bound = [
        "VALUES ?g { <shop:main> } GRAPH ?g { ?p ex:status ?s }",
        "BIND(<shop:main> AS ?g) GRAPH ?g { ?p ex:status ?s }",
        "{ SELECT (MIN(?x) AS ?g) WHERE { ?x a ex:Payee } } GRAPH ?g { ?p ex:status ?s }",
    ];

    attach("f:defaultGraph").await;
    for body in free {
        let rows = select(body).await.unwrap_or_else(|e| panic!("{body}: {e}"));
        assert!(
            rows.len() == 1 && rows[0].contains("NAMED"),
            "{body}: {rows:?}"
        );
        insert(body).await.unwrap_or_else(|e| panic!("{body}: {e}"));
    }
    for body in bound {
        for error in [select(body).await.err(), insert(body).await.err()] {
            let error = error.unwrap_or_else(|| panic!("{body}: not refused"));
            assert!(error.to_string().contains(REFUSED), "{body}: {error}");
        }
    }
    attach("<urn:g:payees>").await;
    // Read as the graph itself, the ledger's name is that graph. This one is a payee there
    // alone.
    let only = format!("GRAPH <urn:g:payees> {{ <{PAYEE}77> a <{PAY}Payee> }}");
    world.write("shop:main", &only).await;
    let own = sparql("", "GRAPH <shop:main> { <PAYEE/77> ex:status ?s }");
    let of_graph = world.fluree.graph("shop:main#urn:g:payees");
    let rows = of_graph.query().sparql(&own).execute_formatted().await;
    assert_eq!(rows_of(&rows.unwrap()), [""; 0]);
    assert_eq!(world.asked(), ["/payees/77"]);
    for body in free {
        for error in [select(body).await.err(), insert(body).await.err()] {
            let error = error.unwrap_or_else(|| panic!("{body}: not refused"));
            assert!(error.to_string().contains(REFUSED), "{body}: {error}");
        }
    }
    assert_eq!(world.asked(), [""; 0]);
}

/// A branch has the config of the one it is made from. Its queries do not ask a source
/// of that one, and are refused where they read what it supplies. All others are as ever.
#[tokio::test(flavor = "multi_thread")]
async fn a_source_is_asked_only_by_the_branch_it_is_registered_with() {
    let world = world().await;
    let fluree = &world.fluree;
    fluree
        .create_branch("shop", "fixes", None, None)
        .await
        .unwrap();
    let on = |ledger: &str, body: &str| {
        let query = sparql(&format!("FROM <{ledger}>"), body);
        let world = &world;
        async move { world.run(&query).await }
    };
    // What it holds of its own is no reason to ask about it.
    let added = format!("<{PAYEE}8> <{PAY}floor> 1 . <urn:added> a <{PAY}Payee> .");
    world.write("shop:fixes", &added).await;

    for (body, rows) in [
        ("SELECT (COUNT(*) AS ?n) WHERE ?payee a ex:Payee", 1),
        ("?payee a ex:Payee", COUNT + 1),
        ("?payee a ex:Payee ; ex:displayName ?n ; ex:knows ?k", COUNT),
        // It is not live for a payment.
        ("?payment a ex:Payment ; ex:status ?s", 6),
        ("?m a ex:Method ; ex:cap ?c", 2 * COUNT),
    ] {
        let got = on("shop:fixes", body).await;
        let got = got.unwrap_or_else(|e| panic!("{body}: {e}"));
        assert_eq!(got.len(), rows, "{body}: {got:?}");
    }
    let all = on("shop:fixes", "?payee a ex:Payee ; ?p ?o").await.unwrap();
    assert!(!all.is_empty() && !all.iter().any(|row| row.contains("STALE")));
    let body = json!({"@id": "?p", "@type": "ex:Payee"});
    let nodes = selecting("shop:fixes", &json!({"?p": ["*"]}), &body, 0);
    let nodes = world.nodes(&nodes).await.unwrap().to_string();
    assert!(nodes.contains("n1") && !nodes.contains("STALE"), "{nodes}");

    let refused = |error: ApiError, what: &str| {
        let text = error.to_string();
        let why = "It is registered with ledger 'shop:main', and a query of another branch does \
                   not ask it. Read the property from 'shop:main'.";
        assert!(
            text.contains("is live for") && text.contains(why),
            "{what}: {text}"
        );
        assert_eq!(error.status_code(), 400, "{what}: {text}");
    };
    for body in [
        "?payee a ex:Payee ; ex:status ?s",
        "?x ex:status ?s",
        "?payee a ex:Payee OPTIONAL { ?payee ex:status ?s }",
        "?payee a ex:Payee FILTER NOT EXISTS { ?payee ex:limit ?l }",
        "?payee a ex:Payee ; ex:method ?m . ?m ex:cap ?c",
        "<PAYEE/1> ex:status ?s",
        "<urn:added> ex:status ?s",
    ] {
        let error = on("shop:fixes", body).await.err();
        refused(error.unwrap_or_else(|| panic!("{body}: not refused")), body);
    }
    let read = json!({"@id": "?p", "@type": "ex:Payee", "ex:status": "?s"});
    for query in [
        selecting("shop:fixes", &json!(["?p", "?s"]), &read, 0),
        selecting("shop:fixes", &json!({"?p": ["@id", "ex:status"]}), &body, 0),
    ] {
        let error = fluree.query_from().jsonld(&query).execute_formatted().await;
        let error = error
            .err()
            .unwrap_or_else(|| panic!("{query}: not refused"));
        refused(error, &query.to_string());
    }
    assert_eq!(world.asked(), [""; 0]);

    // Beside it, the other branch asks as it does alone.
    let joined = sparql(
        "FROM <shop:fixes> FROM NAMED <shop:main>",
        "?p ex:floor 1 GRAPH <shop:main> { ?p ex:status ?s }",
    );
    let rows = world.run(&joined).await.unwrap();
    assert!(rows.len() == 1 && rows[0].contains("ACTIVE"), "{rows:?}");
    assert_eq!(world.asked(), ["/payees/8"]);
    for from in [
        "FROM <shop:main> FROM <shop:fixes>",
        "FROM <shop:fixes> FROM <shop:main>",
    ] {
        let both = sparql(from, "?p a ex:Payee ; ex:status ?s");
        refused(world.run(&both).await.expect_err(from), from);
    }
    world.asked();

    // A write reads what the branch stores.
    let update = |ledger: &'static str, body: &str| {
        let update = format!("PREFIX ex: <{PAY}>\n{body}");
        async move {
            let graph = fluree.graph(ledger);
            graph
                .transact()
                .sparql_update(&update)
                .commit()
                .await
                .map(|_| ())
        }
    };
    for body in [
        "DELETE { ?p ex:displayName ?n } INSERT { ?p ex:displayName \"renamed\" }
         WHERE { ?p a ex:Payee ; ex:displayName ?n FILTER(?n = \"n2\") }",
        "DELETE { ?p ex:status ?s } INSERT { ?p ex:status \"NEW\" }
         WHERE { ?p ex:displayName \"renamed\" OPTIONAL { ?p ex:status ?s } }",
    ] {
        update("shop:fixes", body)
            .await
            .unwrap_or_else(|e| panic!("{body}: {e}"));
    }
    let copies = "INSERT { ?p ex:was ?s } WHERE { ?p a ex:Payee ; ex:status ?s }";
    let error = update("shop:fixes", copies).await.unwrap_err().to_string();
    assert!(
        error.contains("An update reads only what the graph stores"),
        "{error}"
    );
    // Who may be asked about is up to the ledger the source is registered with.
    let gone = format!("DELETE DATA {{ <{PAYEE}7> a ex:Payee }}");
    update("shop:fixes", &gone).await.unwrap();
    let beside = sparql(
        "FROM <shop:main> FROM NAMED <shop:fixes>",
        "?p a ex:Payee ; ex:status ?s GRAPH <shop:fixes> { ?p ex:floor ?f }",
    );
    assert_eq!(world.run(&beside).await.unwrap().len(), COUNT - 1);
    assert_eq!(world.asked(), all_payees());
    let t = fluree.ledger("shop:fixes").await.unwrap().t();
    let stored = "?p ex:displayName \"renamed\" ; ex:status ?s";
    let stored = on(&format!("shop:fixes@t:{t}"), stored).await.unwrap();
    assert!(stored.len() == 1 && stored[0].contains("NEW"), "{stored:?}");

    // What it changed is live again where it is merged to.
    let strategy = fluree_db_api::ConflictStrategy::default();
    let merged = fluree.merge_branch("shop", "fixes", None, strategy).await;
    merged.unwrap();
    let renamed = "?p ex:displayName \"renamed\" ; ex:status ?s";
    let renamed = on("shop:main", renamed).await.unwrap();
    assert!(
        renamed.len() == 1 && renamed[0].contains("ACTIVE"),
        "{renamed:?}"
    );
    assert_eq!(world.asked(), ["/payees/2"]);

    // A source of the branch's own is asked there, beside one that is not, and not by a
    // branch of the branch.
    let own = world.source("payments-api", "shop:fixes", PAYMENTS);
    fluree.create_api_graph_source(own).await.unwrap();
    world
        .write(
            "shop:fixes",
            "@prefix f: <https://ns.flur.ee/db#> .
             GRAPH <urn:fluree:shop:fixes#config> {
                 <urn:cfg:live> f:liveSource <urn:cfg:payees>, <urn:cfg:payments> .
                 <urn:cfg:payments> f:apiSource <payments-api:main> .
             }",
        )
        .await;
    let paid = "?payment a ex:Payment ; ex:status ?s ; ex:fee ?fee";
    let rows = on("shop:fixes", paid).await.unwrap();
    assert!(
        rows.len() == 6 && rows.iter().all(|row| row.contains("PAID")),
        "{rows:?}"
    );
    assert_eq!(world.asked().len(), 6);
    let error = on("shop:fixes", "?payee a ex:Payee ; ex:status ?s").await;
    refused(error.unwrap_err(), "beside a source of its own");
    fluree
        .create_branch("shop", "more", Some("fixes"), None)
        .await
        .unwrap();
    let error = on("shop:more", "?payee a ex:Payee ; ex:status ?s").await;
    refused(error.unwrap_err(), "on a branch of the branch");
    let error = on("shop:more", paid).await.unwrap_err().to_string();
    assert!(
        error.contains("registered with ledger 'shop:fixes'"),
        "{error}"
    );
    assert_eq!(on("shop:more", "?p a ex:Payment").await.unwrap().len(), 6);
    assert_eq!(world.asked(), [""; 0]);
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

/// An API that fails fails the query: a value left out would read as the API saying
/// there is none, and a stored one as what it says.
#[tokio::test(flavor = "multi_thread")]
async fn an_api_that_fails_fails_the_query() {
    let world = world().await;
    world.fails.store(true, Ordering::Relaxed);
    let mut errors = Vec::new();
    for body in [
        "?p a ex:Payee ; ex:status ?s",
        "?p a ex:Payee OPTIONAL { ?p ex:status ?s }",
        "?p a ex:Payee FILTER NOT EXISTS { ?p ex:status ?s }",
        "?p a ex:Payee OPTIONAL { ?p ex:knows ?o . ?o ex:status ?s }",
    ] {
        let error = world.run(&sparql("FROM <shop:main>", body)).await;
        errors.push(error.map(|rows| panic!("{body}: {rows:?}")).unwrap_err());
    }
    let select = json!({"?p": ["ex:displayName", "ex:status"]});
    let body = json!({"@id": "?p", "@type": "ex:Payee"});
    let error = world
        .nodes(&selecting("shop:main", &select, &body, 0))
        .await;
    errors.push(error.map(|nodes| panic!("{nodes}")).unwrap_err());
    for error in errors {
        assert_eq!(error.status_code(), 502, "{error}");
        let error = error.to_string();
        assert!(
            error.contains("GET /payees/{payeeId}") && !error.contains("secret"),
            "{error}"
        );
    }
    // What does not read them does not depend on it.
    let names = sparql("FROM <shop:main>", "?p a ex:Payee ; ex:displayName ?n");
    assert_eq!(world.run(&names).await.unwrap().len(), COUNT);
}

/// A request can carry what the caller's session holds, and no request is made about
/// a payee that the caller cannot see.
#[tokio::test(flavor = "multi_thread")]
async fn a_live_property_is_read_as_the_caller() {
    let world = world().await;
    let of_session = PAYEES.replace(
        r#""request": {"get": "/payees/{payeeId}"}"#,
        r#""request": {"get": "/payees/{payeeId}", "headers": {"X-Tenant": "{session.tenant}"}}"#,
    );
    let source = world.source("session-api", "shop:main", &of_session);
    world.fluree.create_api_graph_source(source).await.unwrap();
    let live = "f:liveSource <urn:cfg:session> . <urn:cfg:session> f:apiSource <session-api:main>";
    world.attach("shop:main", live).await;

    let query = sparql("FROM <shop:main>", "?p a ex:Payee ; ex:status ?s");
    let error = world.run(&query).await.unwrap_err();
    assert!(error.to_string().contains("session.tenant"), "{error}");
    assert_eq!((error.status_code(), world.asked().len()), (400, 0));
    let options =
        fluree_db_api::QueryExecutionOptions::new().with_session_values([("tenant", "north")]);
    let answer = world
        .fluree
        .query_from()
        .sparql(&query)
        .execution_options(options);
    let rows = rows_of(&answer.execute_formatted().await.unwrap());
    assert_eq!((rows.len(), world.asked().len()), (COUNT - 1, COUNT));
    let requests = world.server.received_requests().await.unwrap();
    let last = &requests.last().unwrap().headers;
    assert_eq!(last["X-Tenant"], "north");

    world.attach("shop:main", ATTACHED).await;
    let sees_one = json!({"default-allow": true, "policy": [{
        "@id": format!("{PAY}one"), "@type": "https://ns.flur.ee/db#AccessPolicy",
        "f:action": {"@id": "https://ns.flur.ee/db#view"}, "f:required": true,
        "f:onClass": [{"@id": format!("{PAY}Payee")}],
        "f:query": {"@type": "@json", "@value": {
            "@context": {"ex": PAY}, "where": {"@id": "?$this", "ex:displayName": "n2"},
        }},
    }]});
    let some = json!([{"@id": "payee:1"}, {"@id": "payee:2"}, {"@id": "payee:3"}]);
    for (select, body) in [
        (
            json!(["?p", "?s"]),
            json!([["values", ["?p", some]], {"@id": "?p", "ex:status": "?s"}]),
        ),
        (
            json!({"?p": ["ex:status"]}),
            json!([["values", ["?p", some]], {"@id": "?p", "@type": "ex:Payee"}]),
        ),
    ] {
        let mut query = selecting("shop:main", &select, &body, 0);
        query["opts"] = sees_one.clone();
        let rows = world.nodes(&query).await.unwrap();
        assert_eq!(rows.as_array().unwrap().len(), 1, "{rows}");
        assert_eq!(world.asked(), ["/payees/2"]);
    }
}

/// The union of a ledger's graphs, read as its default graph.
#[tokio::test(flavor = "multi_thread")]
async fn a_union_default_graph_reads_live() {
    let world = world().await;
    let more = format!(
        "GRAPH <urn:g:more> {{ <{PAYEE}1> <{PAY}status> \"NAMED\" ; <{PAY}badge> \"b1\" .
         <{PAYEE}2> <{PAY}status> \"ACTIVE\" ; <{PAY}badge> \"b2\" . }}"
    );
    for ledger in ["shop:main", "twin:main"] {
        world.write(ledger, &more).await;
    }
    let payee = json!({"@id": "?p", "@type": "ex:Payee"});
    for (select, body, asked) in [
        (
            json!(["?p", "?s"]),
            json!([payee, {"@id": "?p", "ex:status": "?s"}]),
            &all_payees()[..],
        ),
        (
            json!(["?p", "?s"]),
            json!({"@id": "?p", "ex:badge": "?b", "ex:status": "?s"}),
            &all_payees()[..2],
        ),
        (
            json!({"?p": ["@id", "ex:status"]}),
            payee.clone(),
            &all_payees()[..],
        ),
    ] {
        let mut answers = Vec::new();
        for ledger in ["twin:main", "shop:main"] {
            let mut query = selecting(ledger, &select, &body, 0);
            query["opts"] = json!({"unionDefaultGraph": true});
            answers.push(world.nodes(&query).await.unwrap());
        }
        assert_eq!(answers[1], answers[0], "{select}");
        assert_eq!(world.asked(), asked, "{select}");
    }
}

/// A ledger that has stored none of the names the API uses is read beside another,
/// whose names a query is written in.
#[tokio::test(flavor = "multi_thread")]
async fn names_unknown_to_the_ledger_are_read_beside_another() {
    let world = world().await;
    let fluree = &world.fluree;
    let mapping = PAYEES.replace(r#""ex:kind""#, r#""det:kind""#).replace(
        r#""@context": {"#,
        r#""@context": {"det": "https://example.org/detail#", "#,
    );
    for (ledger, turtle) in [
        ("few:main", format!("<{PAYEE}1> a <{PAY}Payee> .")),
        (
            "links:main",
            format!("<urn:link:one> <{PAY}about> <{PAYEE}1> ."),
        ),
    ] {
        fluree.create_ledger(ledger).await.unwrap();
        world.write(ledger, &turtle).await;
    }
    let source = world.source("few-api", "few:main", &mapping);
    fluree.create_api_graph_source(source).await.unwrap();
    let live = "f:liveSource <urn:cfg:few> . <urn:cfg:few> f:apiSource <few-api:main>";
    world.attach("few:main", live).await;
    let method = json!(["@id", "https://example.org/detail#kind", {"ex:via": ["ex:bankName"]}]);
    let select = json!({"?l": [{"ex:about": ["ex:status", {"ex:method": method}]}]});
    let body = json!({"@id": "?l", "ex:about": {"@id": "?p"}});
    for from in [["links:main", "few:main"], ["few:main", "links:main"]] {
        let mut query = selecting("few:main", &select, &body, 0);
        query["from"] = json!(from);
        let nodes = world.nodes(&query).await.unwrap();
        let bank = json!({"@id": "https://example.org/bank/1", "ex:bankName": "Bank 1"});
        let method = json!({
            "@id": "payee:1/method/0", "https://example.org/detail#kind": "ACH", "ex:via": bank,
        });
        let payee = json!({"@id": "payee:1", "ex:status": "CLOSED", "ex:method": method});
        assert_eq!(nodes, json!([{"ex:about": payee}]), "{from:?}");
        assert_eq!(world.asked(), ["/payees/1"]);
    }
}

/// Rules that the graph's config takes from another ledger hold for live values, with
/// and without an index.
#[tokio::test(flavor = "multi_thread")]
async fn rules_of_another_ledger_hold_for_live_values() {
    let world = world().await;
    let fluree = &world.fluree;
    fluree.create_ledger("rules:main").await.unwrap();
    world
        .write(
            "rules:main",
            &format!(
                "@prefix f: <https://ns.flur.ee/db#> . @prefix ex: <{PAY}> .
                 <urn:r1> a f:AccessPolicy, ex:Rule ; f:action f:view ;
                     f:onProperty ex:limit ; f:allow false ."
            ),
        )
        .await;
    for ledger in ["shop:main", "twin:main"] {
        let config = format!(
            "@prefix f: <https://ns.flur.ee/db#> . @prefix ex: <{PAY}> .
             GRAPH <urn:fluree:{ledger}#config> {{
                 <urn:cfg> a f:LedgerConfig ; f:policyDefaults <urn:cfg:policy> .
                 <urn:cfg:policy> f:defaultAllow true ; f:policyClass ex:Rule ;
                     f:policySource <urn:cfg:ref> .
                 <urn:cfg:ref> a f:GraphRef ; f:graphSource <urn:cfg:source> .
                 <urn:cfg:source> f:ledger <rules:main> ; f:graphSelector f:defaultGraph .
             }}"
        );
        world.write(ledger, &config).await;
    }
    for _ in ["novelty", "index"] {
        let one = "?p a ex:Payee ; ex:status ?s";
        let both = "?p a ex:Payee ; ex:status ?s OPTIONAL { ?p ex:limit ?l }";
        all_read(&world, &[one, both], &all_payees()).await;
        for ledger in ["shop:main", "twin:main"] {
            let denied = sparql(&format!("FROM <{ledger}>"), "?p a ex:Payee ; ex:limit ?l");
            assert_eq!(world.run(&denied).await.unwrap(), [""; 0], "{ledger}");
            let options = fluree_db_api::ReindexOptions::default();
            fluree.reindex(ledger, options).await.unwrap();
        }
        // The rules alone show that nothing would come of it.
        assert_eq!(world.asked(), [""; 0]);
    }
}

/// What the graph stores of a live property survives an export of it, and a sync back
/// from that export finds nothing to change.
#[tokio::test(flavor = "multi_thread")]
async fn an_export_holds_what_is_stored_and_syncs_back_unchanged() {
    let world = world().await;
    let fluree = &world.fluree;
    let mut file = Vec::new();
    let export = fluree.export("shop:main");
    export.write_to(&mut file).await.unwrap();
    let file = String::from_utf8(file).unwrap();
    assert!(file.contains("STALE") && !file.contains("CLOSED"), "{file}");
    let t = fluree.ledger("shop:main").await.unwrap().t();
    let handle = fluree.ledger_cached("shop:main").await.unwrap();
    let (graph, payload) = (GraphSel::Default, GraphPayload::Rdf(&file));
    let sync = fluree
        .stage(&handle)
        .sync_graph_payload(graph, payload, false);
    sync.execute().await.unwrap();
    assert_eq!(fluree.ledger("shop:main").await.unwrap().t(), t);
    assert_eq!(world.asked(), [""; 0]);
}

/// A node nested in an answer is live where a query comes to it from the record. On its
/// own it is as stored, whether or not the graph has it, and nothing is asked.
#[tokio::test(flavor = "multi_thread")]
async fn a_nested_node_on_its_own_is_as_stored() {
    let world = world().await;
    world.fluree.create_ledger("bare:main").await.unwrap();
    world
        .write("bare:main", &(stored() + &stale_methods()))
        .await;
    let branch = format!(
        "<urn:branch> a <{PAY}Bank> ; <{PAY}bankName> \"B\" .
         <{PAYEE}1/method/0> <{PAY}via> <urn:branch> ."
    );
    for ledger in ["shop:main", "bare:main"] {
        world.write(ledger, &branch).await;
    }
    let mut failures = Vec::new();
    for (body, some) in [
        ("?m a ex:Method ; ex:cap ?c", true),
        ("?m ex:cap ?c", true),
        ("?m ex:kind \"OLD\"", true),
        ("<PAYEE/1/method/0> ex:kind ?k ; ex:cap ?c", true),
        ("?payee ex:prefers ?m . ?m ex:cap ?c", false),
        (
            "?payee a ex:Payee ; ex:banksAt ?b . ?b ex:bankName ?n",
            false,
        ),
        ("?b ex:bankName ?n", true),
        ("?m a ex:Method FILTER NOT EXISTS { ?m ex:via ?b }", true),
        ("?m (ex:via|ex:kind)+ ?x", true),
    ] {
        let want = world.run(&sparql("FROM <bare:main>", body)).await.unwrap();
        assert_eq!(!want.is_empty(), some, "{body}");
        match world.run(&sparql("FROM <shop:main>", body)).await {
            Ok(got) if got == want => {}
            Ok(got) => failures.push(format!("{body}: {got:?}, not {want:?}")),
            Err(e) => failures.push(format!("{body}: {e}")),
        }
    }
    let select = json!({"?m": ["@id", "ex:cap", "ex:kind"]});
    let body = json!({"@id": "?m", "@type": "ex:Method"});
    let mut nodes = Vec::new();
    for ledger in ["bare:main", "shop:main"] {
        nodes.push(
            world
                .nodes(&selecting(ledger, &select, &body, 0))
                .await
                .unwrap(),
        );
    }
    assert_eq!(nodes[1], nodes[0]);
    assert!(failures.is_empty(), "\n{}", failures.join("\n"));
    assert_eq!(world.asked(), [""; 0]);

    // The payee is live, and its link is on no row.
    let body = "?p a ex:Payee ; ex:displayName ?n FILTER(?n = \"n1\")
         OPTIONAL { ?p ex:method ?m FILTER(?n = \"none\") } ?m ex:kind ?k";
    let want = world.run(&sparql("FROM <bare:main>", body)).await.unwrap();
    assert!(!want.is_empty());
    let got = world.run(&sparql("FROM <shop:main>", body)).await.unwrap();
    assert_eq!(got, want);
}

/// `mixed:main`, where payees of two kinds have an API each and a third kind has none,
/// and customers have addresses of the class that both APIs return; and its twin.
async fn mixed() -> World {
    let world = world().await;
    let mut both = String::new();
    for id in 1..=9 {
        let kind = ["Domestic", "Foreign", "Internal"][(id - 1) / 3];
        both += &format!(
            "<{PAYEE}{id}> a <{PAY}Payee>, <{PAY}{kind}> ; <{PAY}displayName> \"n{id}\" .\n"
        );
    }
    for id in 7..=9 {
        both += &format!(
            "<{PAYEE}{id}> <{PAY}since> \"internal {id}\" ; <{PAY}address> <urn:address:{id}> .
             <urn:address:{id}> a <{PAY}Address> ; <{PAY}city> \"internal city {id}\" ; <{PAY}zip> \"i\" .\n"
        );
    }
    for id in 1..=3 {
        both += &format!(
            "<urn:customer:{id}> a <{PAY}Customer> ; <{PAY}address> <urn:address:c{id}> ;
                 <{PAY}visits> <urn:address:c{id}> .
             <urn:address:c{id}> a <{PAY}Address> ; <{PAY}city> \"home {id}\" ; <{PAY}zip> \"c\" .\n"
        );
    }
    let (mut stale, mut said) = (String::new(), String::new());
    for (kind, mapping, ids) in [
        ("domestic", DOMESTIC.to_string(), 1..=3),
        ("foreign", foreign(), 4..=6),
    ] {
        let source = world.source(&format!("{kind}-api"), "mixed:main", &mapping);
        world.fluree.create_ledger("mixed:main").await.ok();
        world.fluree.create_api_graph_source(source).await.unwrap();
        let mapping = ApiMapping::compile(kind, &mapping).unwrap();
        for id in ids {
            let payee = format!("{PAYEE}{id}");
            let values = mapping.values_for(&payee).unwrap();
            let response = Json::parse(&of_kind(kind, id)).unwrap();
            let tables = mapping.read_response(&response, &values).unwrap();
            for triple in mapping.triples(&tables).unwrap() {
                said += &format!("{triple}\n");
            }
            let address = match kind {
                "domestic" => format!("{payee}/address"),
                _ => format!("https://example.org/address/{}", id * 10),
            };
            stale += &format!(
                "<{payee}> <{PAY}since> \"STALE\" ; <{PAY}address> <{address}> .
                 <{address}> a <{PAY}Address> ; <{PAY}city> \"STALE\" ; <{PAY}zip> \"STALE\" .\n"
            );
        }
    }
    world.write("mixed:main", &(both.clone() + &stale)).await;
    world.fluree.create_ledger("mixed-twin:main").await.unwrap();
    world.write("mixed-twin:main", &(both + &said)).await;
    let live =
        "f:liveSource [ f:apiSource <domestic-api:main> ], [ f:apiSource <foreign-api:main> ]";
    world.attach("mixed:main", live).await;
    world
}

/// Sources whose records share a class, and whose nested nodes are of one that other
/// data has too, are live for their own records and nothing else.
#[tokio::test(flavor = "multi_thread")]
async fn sources_that_share_a_class_are_each_live_for_their_own() {
    let world = mixed().await;
    let of = |kind: &str, ids: std::ops::RangeInclusive<usize>| {
        ids.map(|id| format!("/{kind}/{id}")).collect::<Vec<_>>()
    };
    let six = [of("domestic", 1..=3), of("foreign", 4..=6)].concat();
    let one = json!(["@id", "ex:city", "ex:zip"]);
    let payees = json!({"@id": "?p", "@type": "ex:Payee"});
    let customers = json!({"@id": "?p", "@type": "ex:Customer"});
    let addressed = |of: &Value| json!([of, {"@id": "?p", "ex:address": "?a"}]);
    let mut failures = Vec::new();
    for round in ["novelty", "index"] {
        for (bodies, paths) in [
            (
                &[
                    "?p a ex:Payee ; ex:since ?s",
                    "?p ex:displayName ?n ; ex:since ?s",
                    "?p a ex:Payee ; ex:address ?a",
                    "?p a ex:Payee ; ex:address ?a . ?a ex:city ?c",
                    "?p a ex:Payee ; ex:since ?s ; ex:address ?a . ?a ex:city ?c ; ex:zip ?z",
                    "?p a ex:Payee ; ex:address ?a OPTIONAL { ?a ex:zip ?z }",
                    "?p a ex:Payee OPTIONAL { ?p ex:address ?a . ?a ex:zip ?z }",
                    "?p a ex:Payee ; ex:address/ex:city ?c",
                    "?p a ex:Payee ; ex:address ?a FILTER NOT EXISTS { ?a ex:zip ?z }",
                    "{ ?p a ex:Customer } UNION { ?p a ex:Payee } ?p ex:address ?a . ?a ex:city ?c",
                    "?p ex:address ?a . ?a ex:city ?c . ?p a ?t FILTER(?t IN (ex:Payee, ex:Customer))",
                    // The link is in a group of its own, and holds on some rows.
                    "?p a ex:Payee OPTIONAL { ?p ex:address ?a } OPTIONAL { ?a ex:zip ?z }",
                    "?p a ex:Payee OPTIONAL { ?p ex:address ?a } ?a ex:city ?c",
                    "?p a ex:Payee OPTIONAL { ?p ex:address ?a } FILTER EXISTS { ?a ex:zip ?z }",
                    "?p a ex:Payee FILTER NOT EXISTS { ?a ex:zip ?z } ?p ex:address ?a",
                    "{ ?x a ex:Customer ; ex:address ?a } UNION { ?p a ex:Payee ; ex:address ?a }
                     ?a ex:city ?c",
                    "?a ex:city ?c { ?x a ex:Customer ; ex:address ?a }
                     UNION { ?p a ex:Payee ; ex:address ?a }",
                    "{ SELECT ?p ?a WHERE { ?p a ex:Payee ; ex:address ?a } } ?a ex:city ?c",
                ][..],
                &six[..],
            ),
            (
                &[
                    "?p a ex:Internal ; ex:since ?s",
                    "?p a ex:Internal ; ex:address ?a . ?a ex:city ?c",
                    "?p a ex:Customer ; ex:address ?a . ?a ex:city ?c",
                    "?p a ex:Customer ; ex:address ?a . ?a ?q ?o",
                    "?p a ex:Customer ; ex:address ?a OPTIONAL { ?a ex:zip ?z }",
                ][..],
                &[][..],
            ),
            (
                &[
                    "?p a ex:Domestic ; ex:address ?a . ?a ex:city ?c",
                    // On some rows the payee is live and the address is not one of its own.
                    "?p a ex:Domestic { ?p ex:address ?a } UNION { ?x a ex:Customer ; ex:address ?a }
                     ?a ex:city ?c",
                    // Two links lead to one address.
                    "?p a ex:Domestic ; ex:address ?a . ?q a ex:Domestic ; ex:address ?a
                     OPTIONAL { ?a ex:city ?c }",
                ][..],
                &six[..3],
            ),
        ] {
            for body in bodies {
                match compare(&world, "mixed:main", body).await {
                    Err(why) => failures.push(format!("{round}, {body}: {why}")),
                    Ok(0) => failures.push(format!("{round}, {body}: no rows")),
                    Ok(_) => {}
                }
                let asked = world.asked();
                if asked != paths {
                    failures.push(format!("{round}, {body}: asked {asked:?}"));
                }
            }
        }
        let either = json!([
            ["union", customers, payees], {"@id": "?p", "ex:address": "?a"},
        ]);
        for (select, body, paths) in [
            (
                json!({"?p": ["@id", "ex:since", {"ex:address": one}]}),
                payees.clone(),
                &six[..],
            ),
            (
                json!({"?p": ["@id", {"ex:address": one}]}),
                customers.clone(),
                &[][..],
            ),
            (
                json!({"?p": ["@id", {"ex:address": ["*"]}]}),
                customers.clone(),
                &[][..],
            ),
            (json!({"?a": one}), addressed(&payees), &six[..]),
            (json!({"?a": one}), addressed(&customers), &[][..]),
            (
                json!({"?a": one}),
                json!([["query", {
                    "@context": {"ex": PAY},
                    "select": ["?p", "?a"],
                    "where": addressed(&payees),
                }]]),
                &six[..],
            ),
            (json!({"?a": one}), either, &six[..]),
            // No live link leads to the nodes of one branch.
            (
                json!({"?a": one}),
                json!([[
                    "union",
                    {"@id": "?p", "@type": "ex:Payee", "ex:address": "?a"},
                    {"@id": "?p", "ex:visits": "?a"},
                ]]),
                &six[..],
            ),
            (
                json!(["?p", {"?a": one}]),
                json!([payees, ["optional", {"@id": "?p", "ex:address": "?a"}]]),
                &six[..],
            ),
        ] {
            let same = world
                .same_nodes_of("mixed:main", select, body, 0, paths)
                .await;
            failures.extend(same.err().map(|why| format!("{round}, {why}")));
        }
        for ledger in ["mixed:main", "mixed-twin:main"] {
            let options = fluree_db_api::ReindexOptions::default();
            world.fluree.reindex(ledger, options).await.unwrap();
        }
    }
    assert!(failures.is_empty(), "\n{}", failures.join("\n\n"));
}

/// Beside another ledger that tells more of a nested node, what that one holds is
/// shown, and what the graph with the source stores of it is not. A node that only the
/// other ledger links to a record is as stored.
#[tokio::test(flavor = "multi_thread")]
async fn a_nested_node_is_read_over_several_graphs() {
    let world = mixed().await;
    let more = format!(
        "<{PAYEE}1> <{PAY}rating> 1 ; <{PAY}address> <urn:address:c1> .
         <{PAYEE}1/address> <{PAY}city> \"noted\" .
         <{PAYEE}4> <{PAY}rating> 4 . <https://example.org/address/40> <{PAY}city> \"noted\" .
         <{PAYEE}7> <{PAY}rating> 7 . <urn:address:7> <{PAY}city> \"noted\" ."
    );
    world.fluree.create_ledger("more:main").await.unwrap();
    world.write("more:main", &more).await;
    let asked = ["/domestic/1", "/foreign/4"];
    let mut failures = Vec::new();
    for body in [
        "?p ex:rating ?r ; ex:address ?a . ?a ex:city ?c",
        "?p ex:rating ?r ; ex:address ?a OPTIONAL { ?a ex:zip ?z }",
        "?p ex:rating ?r ; ex:address ?a . ?a ex:city ?c ; ex:zip ?z",
        "?a ex:city ?c . ?p ex:address ?a ; ex:rating ?r",
    ] {
        for order in ["FROM <L> FROM <more:main>", "FROM <more:main> FROM <L>"] {
            let of = |ledger: &str| sparql(&order.replace('L', ledger), body);
            let want = world.run(&of("mixed-twin:main")).await.unwrap();
            let got = world
                .run(&of("mixed:main"))
                .await
                .map_err(|e| e.to_string());
            let paths = world.asked();
            if got.as_ref() != Ok(&want) || want.is_empty() || paths != asked {
                failures.push(format!(
                    "{order}, {body}: {got:?}\n  not {want:?}\n  asked {paths:?}"
                ));
            }
        }
    }
    let rated = json!({"@id": "?p", "ex:rating": "?r"});
    let one = json!(["@id", "ex:city", "ex:zip"]);
    for (select, body) in [
        (json!({"?p": ["@id", {"ex:address": one}]}), rated.clone()),
        (
            json!({"?a": one}),
            json!([rated, {"@id": "?p", "ex:address": "?a"}]),
        ),
    ] {
        let mut answers = Vec::new();
        for ledger in ["mixed-twin:main", "mixed:main"] {
            for from in [[ledger, "more:main"], ["more:main", ledger]] {
                let mut query = selecting(ledger, &select, &body, 0);
                query["from"] = json!(from);
                answers.push(world.nodes(&query).await.map_err(|e| e.to_string()));
            }
        }
        if answers
            .iter()
            .any(|answer| *answer != answers[0] || answer.is_err())
        {
            failures.push(format!("{select}:\n  {answers:?}"));
        }
    }
    assert!(failures.is_empty(), "\n{}", failures.join("\n\n"));
}

/// One kind of node can be in several places of a source's answers. What is read of one
/// is what the answer that led to it says, wherever else such nodes are described. What
/// that answer never says of it is as stored.
#[tokio::test(flavor = "multi_thread")]
async fn a_nested_node_of_a_kind_that_is_in_several_places() {
    let world = world().await;
    let mut config = world.source("banks-api", "banks:main", "");
    let mappings = banking();
    let named = mappings
        .iter()
        .map(|(name, text)| (name.to_string(), text.clone()));
    config.mappings = named.collect();
    let (mut both, mut stale, mut said) = (String::new(), String::new(), String::new());
    for (name, mapping, class, path) in [
        ("payee", &mappings[0].1, "Payee", "banked"),
        ("trader", &mappings[1].1, "Trader", "traders"),
    ] {
        let mapping = ApiMapping::compile(name, mapping).unwrap();
        for id in if name == "trader" { 21..=22 } else { 1..=4 } {
            let subject = format!("https://example.org/{path}/{id}");
            both += &format!("<{subject}> a <{PAY}{class}> .\n");
            let values = mapping.values_for(&subject).unwrap();
            let response = Json::parse(&banked(id)).unwrap();
            let tables = mapping.read_response(&response, &values).unwrap();
            for triple in mapping.triples(&tables).unwrap() {
                said += &format!("{triple}\n");
            }
            stale += &format!("<{subject}> <{PAY}bank> <{BANK}{id}>, <{BANK}99> .\n");
        }
    }
    for code in (1..=4).chain(11..=15).chain([99]) {
        stale += &format!(
            "<{BANK}{code}> a <{PAY}Bank> ; <{PAY}bankName> \"STALE\" ; <{PAY}note> \"STALE\" .\n"
        );
    }
    // No answer says these.
    for code in 21..=22 {
        both += &format!("<{BANK}{code}> a <{PAY}Bank> ; <{PAY}bankName> \"kept {code}\" .\n");
    }
    for (id, no) in [(1, 0), (2, 0), (2, 1), (4, 0)] {
        let method = format!("https://example.org/banked/{id}/method/{no}");
        both += &format!("<{method}> <{PAY}note> \"kept {id} {no}\" .\n");
    }
    for (ledger, turtle) in [("banks:main", &stale), ("banks-twin:main", &said)] {
        world.fluree.create_ledger(ledger).await.unwrap();
        world.write(ledger, &(both.clone() + turtle)).await;
    }
    world.fluree.create_api_graph_source(config).await.unwrap();
    let live = "f:liveSource [ f:apiSource <banks-api:main> ]";
    world.attach("banks:main", live).await;

    let of = |path: &str, ids: std::ops::RangeInclusive<usize>| {
        ids.map(|id| format!("/{path}/{id}")).collect::<Vec<_>>()
    };
    let (payees, traders) = (of("banked", 1..=4), of("traders", 21..=22));
    let all = [payees.clone(), traders.clone()].concat();
    let mut failures = Vec::new();
    for round in ["novelty", "index"] {
        for (paths, bodies) in [
            (
                &payees,
                &[
                    "?p a ex:Payee ; ex:bank ?b . ?b ex:bankName ?n",
                    "?p a ex:Payee ; ex:bank/ex:bankName ?n",
                    "?p a ex:Payee ; ex:bank ?b . ?b a ex:Bank ; ex:bankName ?n ; ex:note ?t",
                    "?p a ex:Payee ; ex:bank ?b OPTIONAL { ?b ex:bankName ?n }",
                    "?p a ex:Payee OPTIONAL { ?p ex:bank ?b } ?b ex:bankName ?n",
                    "?p a ex:Payee ; ex:method ?m . ?m ex:via ?b . ?b ex:bankName ?n",
                    "?p a ex:Payee ; ex:method ?m OPTIONAL { ?m ex:via/ex:bankName ?n }",
                    "?p a ex:Payee ; ex:bank ?b ; ex:method ?m . ?m ex:via ?c .
                     ?b ex:bankName ?n . ?c ex:bankName ?o",
                    // A bank has a note there, and a method has none.
                    "?p a ex:Payee ; ex:method ?m . ?m ex:note ?n",
                    "?p a ex:Payee ; ex:method ?m OPTIONAL { ?m ex:note ?n }",
                    "?p a ex:Payee ; ex:method ?m . ?m ex:note ?n ; ex:via ?b . ?b ex:note ?o",
                ][..],
            ),
            (
                &traders,
                &[
                    "?t a ex:Trader ; ex:bank ?b . ?b ex:bankName ?n",
                    "?t a ex:Trader ; ex:bank ?b . ?b ex:bankName ?n ; ex:branch ?c",
                    "?t a ex:Trader ; ex:bank ?b OPTIONAL { ?b ex:bankName ?n }",
                ][..],
            ),
            (
                &all,
                &[
                    "?x a ?t FILTER(?t IN (ex:Payee, ex:Trader)) ?x ex:bank ?b . ?b ex:bankName ?n",
                    "?x a ?t FILTER(?t IN (ex:Payee, ex:Trader))
                     ?x ex:bank ?b OPTIONAL { ?b ex:bankName ?n }",
                ][..],
            ),
        ] {
            for body in bodies {
                match compare(&world, "banks:main", body).await {
                    Err(why) => failures.push(format!("{round}, {body}: {why}")),
                    Ok(0) => failures.push(format!("{round}, {body}: no rows")),
                    Ok(_) => {}
                }
                let asked = world.asked();
                if asked != *paths {
                    failures.push(format!("{round}, {body}: asked {asked:?}"));
                }
            }
        }
        let bank = json!({"ex:bank": ["@id", "ex:bankName", "ex:note", "ex:branch"]});
        let method = json!({"ex:method": ["@id", "ex:note", {"ex:via": ["ex:bankName"]}]});
        for (select, class, paths) in [
            (json!({"?x": ["@id", bank, method]}), "ex:Payee", &payees),
            (json!({"?x": ["@id", bank]}), "ex:Trader", &traders),
        ] {
            let body = json!({"@id": "?x", "@type": class});
            let same = world
                .same_nodes_of("banks:main", select, body, 0, paths)
                .await;
            failures.extend(same.err().map(|why| format!("{round}, {why}")));
        }
        for ledger in ["banks:main", "banks-twin:main"] {
            let options = fluree_db_api::ReindexOptions::default();
            world.fluree.reindex(ledger, options).await.unwrap();
        }
    }
    // Named in a block, the source is read by the same rule.
    let payees_only = world.source("payee-banks-api", "banks:main", &mappings[0].1);
    world
        .fluree
        .create_api_graph_source(payees_only)
        .await
        .unwrap();
    for link in ["?p ex:bank ?b", "?p ex:method ?m . ?m ex:via ?b"] {
        let body = format!("?p a ex:Payee . {link} . ?b ex:bankName ?n");
        let want = world
            .run(&sparql("FROM <banks-twin:main>", &body))
            .await
            .unwrap();
        let body =
            format!("?p a ex:Payee GRAPH <payee-banks-api:main> {{ {link} . ?b ex:bankName ?n }}");
        let from = "FROM <banks:main> FROM NAMED <payee-banks-api:main>";
        let got = world
            .run(&sparql(from, &body))
            .await
            .map_err(|e| e.to_string());
        if got.as_ref() != Ok(&want) || want.is_empty() {
            failures.push(format!("{body}: {got:?}\n  not {want:?}"));
        }
    }
    assert!(failures.is_empty(), "\n{}", failures.join("\n\n"));

    // A row has the name that its own payee's answer gives. A selected node is the same
    // wherever it is shown.
    let rivals = [91, 92].map(|id| {
        format!("<https://example.org/banked/{id}> a <{PAY}Payee> ; <{PAY}rival> true .")
    });
    world.write("banks:main", &rivals.concat()).await;
    let body = "SELECT ?p ?n WHERE ?p a ex:Payee ; ex:rival true ; ex:bank ?b . ?b ex:bankName ?n";
    let got = world.run(&sparql("FROM <banks:main>", body)).await.unwrap();
    assert_eq!(got.len(), 2, "{got:?}");
    for (row, id) in got.iter().zip([91, 92]) {
        assert!(row.contains(&format!("/banked/{id}\"")), "{row}");
        assert!(row.contains(&format!("Bank of {id}\"")), "{row}");
    }
    let select = json!({"?p": ["@id", {"ex:bank": ["ex:bankName"]}]});
    let body = json!({"@id": "?p", "@type": "ex:Payee", "ex:rival": true});
    let nodes = world
        .nodes(&selecting("banks:main", &select, &body, 0))
        .await
        .unwrap();
    assert_eq!(nodes.as_array().map(Vec::len), Some(2), "{nodes}");
    for node in nodes.as_array().unwrap() {
        assert_eq!(
            node["ex:bank"]["ex:bankName"],
            json!(["Bank of 91", "Bank of 92"]),
            "{node}"
        );
    }
}

/// A variable of a live read can be bound on some rows and not on others. Those that
/// have it unbound get every value of it, from a source and from each graph.
#[tokio::test(flavor = "multi_thread")]
async fn a_variable_bound_on_some_rows_is_given_every_value_on_the_others() {
    let world = world().await;
    let more = format!(
        "<{PAYEE}1> <{PAY}status> \"B1\", \"CLOSED\" . <{PAYEE}2> <{PAY}status> \"B2\" .
         <urn:other> <{PAY}status> \"B3\" ."
    );
    world.fluree.create_ledger("more:main").await.unwrap();
    world.write("more:main", &more).await;
    let mut failures = Vec::new();
    for (body, rows) in [
        (
            "VALUES (?p ?s) { (<PAYEE/1> UNDEF) (<urn:other> \"ACTIVE\") } ?p ex:status ?s",
            3,
        ),
        (
            "VALUES (?p ?s) { (<urn:other> UNDEF) (<urn:other> \"ACTIVE\") } ?p ex:status ?s",
            3,
        ),
        (
            "VALUES (?p ?s) { (<PAYEE/1> UNDEF) (<PAYEE/1> \"CLOSED\") } ?p ex:status ?s",
            3,
        ),
        (
            "VALUES (?p ?s) { (<PAYEE/1> UNDEF) (<PAYEE/2> UNDEF) } ?p ex:status ?s",
            4,
        ),
        (
            "?p a ex:Payee OPTIONAL { ?p ex:status ?s ; ex:displayName \"n2\" } ?p ex:status ?s",
            10,
        ),
        (
            "?p a ex:Payee { ?p ex:displayName \"n1\" } UNION
             { ?p ex:displayName \"n2\" BIND(\"B2\" AS ?s) } ?p ex:status ?s",
            3,
        ),
    ] {
        for order in ["FROM <L> FROM <more:main>", "FROM <more:main> FROM <L>"] {
            let of = |ledger: &str| sparql(&order.replace('L', ledger), body);
            let want = world.run(&of("twin:main")).await.unwrap();
            assert_eq!(want.len(), rows, "{body}: {want:?}");
            let got = world.run(&of("shop:main")).await.map_err(|e| e.to_string());
            if got.as_ref() != Ok(&want) {
                failures.push(format!("{order}, {body}: {got:?}\n  not {want:?}"));
            }
        }
    }
    let live = json!({"@id": "?p", "ex:status": "?s"});
    let named = json!({"@id": "?p", "ex:status": "?s", "ex:displayName": "n2"});
    let body = json!([{"@id": "?p", "@type": "ex:Payee"}, ["optional", named], live]);
    let mut answers = Vec::new();
    for ledger in ["twin:main", "shop:main"] {
        let mut query = selecting(ledger, &json!(["?p", "?s"]), &body, 0);
        query["from"] = json!([ledger, "more:main"]);
        answers.push(world.nodes(&query).await.unwrap());
    }
    assert_eq!(
        answers[0].as_array().map(Vec::len),
        Some(10),
        "{}",
        answers[0]
    );
    if answers[0] != answers[1] {
        failures.push(format!("JSON-LD: {}\n  not {}", answers[1], answers[0]));
    }
    assert!(failures.is_empty(), "\n{}", failures.join("\n\n"));
}

/// Payees of `class`. They have a bank as their methods do, by the same property.
fn pool_mapping(class: &str) -> String {
    let bank = r#"{"@from": "$.bank", "@id": "https://example.org/bank/{$.code}",
        "@type": "ex:Bank", "ex:bankName": "$.name", "ex:note": "$.name"}"#;
    let mapping = r#"{
      "version": 1,
      "@context": {"ex": "https://example.org/pay#", "xsd": "http://www.w3.org/2001/XMLSchema#"},
      "subject": {"@type": "ex:CLASS"},
      "request": {"get": "/pool/{id}"},
      "node": {
        "@id": "https://example.org/pool/{id}",
        "@type": ["ex:Payee", "ex:CLASS"],
        "ex:status": "$.status",
        "ex:limit": {"@value": "$.limit", "@type": "xsd:integer"},
        "ex:address": {
          "@from": "$.address", "@id": "https://example.org/pool/{id}/address",
          "@type": "ex:Address", "ex:city": "$.city", "ex:zip": "$.zip"
        },
        "ex:bank": BANK,
        "ex:method": {
          "@from": "$.methods[*]", "@id": "https://example.org/pool/{id}/method/{$.no}",
          "@type": "ex:Method", "ex:cap": {"@value": "$.cap", "@type": "xsd:integer"},
          "ex:bank": BANK
        }
      }
    }"#;
    mapping.replace("CLASS", class).replace("BANK", bank)
}

/// What the API says of a payee of the pool. Those from 20 on have a bank of their own.
fn pooled(id: usize) -> String {
    let bank = |n: usize| {
        let code = if id < 20 { n % 3 } else { 9 };
        json!({"code": code, "name": format!("Bank {code}")})
    };
    let methods = (0..id % 3).map(|no| json!({"no": no, "cap": id * 10 + no, "bank": bank(no)}));
    json!({
        "status": (["OPEN", "CLOSED", "HELD"][id % 3]),
        "limit": id * 20,
        "address": {"city": format!("City {}", id % 3), "zip": format!("z{id}")},
        "bank": (id % 5 != 3).then(|| bank(id)),
        "methods": methods.collect::<Vec<_>>(),
    })
    .to_string()
}

impl World {
    /// Make `<name>:main` and its twin, which hold the payees of the pool. Each of
    /// `live` is a class of them with an API; the others are only stored.
    async fn pool(&self, name: &str, live: &[&str]) {
        let node = "https://example.org/pool";
        let (mut both, mut stale, mut said) = (String::new(), String::new(), String::new());
        for (class, ids) in [
            ("Domestic", 1..=5),
            ("Foreign", 11..=14),
            ("Internal", 21..=23),
        ] {
            let is_live = live.contains(&class);
            if class == "Foreign" && !is_live {
                continue;
            }
            let mapping = ApiMapping::compile("pool", &pool_mapping(class)).unwrap();
            for id in ids {
                both += &format!(
                    "<{node}/{id}> a <{PAY}Payee>, <{PAY}{class}> ; <{PAY}rank> {} ;
                         <{PAY}displayName> \"n{id}\" .
                     <{node}/{id}/address> <{PAY}note> \"address of {id}\" .
                     <{node}/{id}/method/0> <{PAY}note> \"method of {id}\" .\n",
                    id % 10
                );
                let values = mapping.values_for(&format!("{node}/{id}")).unwrap();
                let response = Json::parse(&pooled(id)).unwrap();
                let tables = mapping.read_response(&response, &values).unwrap();
                for triple in mapping.triples(&tables).unwrap() {
                    *(if is_live { &mut said } else { &mut both }) += &format!("{triple}\n");
                }
                if is_live {
                    stale += &format!(
                        "<{node}/{id}> <{PAY}status> \"STALE\" ; <{PAY}limit> 999 ;
                             <{PAY}address> <{node}/{id}/address> ; <{PAY}bank> <{BANK}1> ;
                             <{PAY}method> <{node}/{id}/method/0> .
                         <{node}/{id}/address> a <{PAY}Address> ; <{PAY}city> \"STALE\" .
                         <{node}/{id}/method/0> a <{PAY}Method> ; <{PAY}cap> 888 ;
                             <{PAY}bank> <{BANK}7> .\n"
                    );
                }
            }
        }
        for code in [0, 1, 2, 9] {
            both += &format!("<{BANK}{code}> <{PAY}branch> \"branch {code}\" .\n");
        }
        for code in [1, 7] {
            stale += &format!("<{BANK}{code}> a <{PAY}Bank> ; <{PAY}bankName> \"STALE\" .\n");
        }
        for id in 1..=3 {
            both += &format!(
                "<urn:customer:{id}> a <{PAY}Customer> ; <{PAY}address> <urn:address:{id}> ;
                     <{PAY}owns> <{node}/{id}>, <{node}/{}>, <{node}/2{id}> .
                 <urn:address:{id}> a <{PAY}Address> ; <{PAY}city> \"City {id}\" .\n",
                id + 1
            );
        }
        for (ledger, turtle) in [
            (format!("{name}:main"), stale),
            (format!("{name}-twin:main"), said),
        ] {
            self.fluree.create_ledger(&ledger).await.unwrap();
            self.write(&ledger, &(both.clone() + &turtle)).await;
        }
        let ledger = format!("{name}:main");
        let mut attached = Vec::new();
        for class in live {
            let source = format!("{name}-{}", class.to_lowercase());
            let config = self.source(&source, &ledger, &pool_mapping(class));
            self.fluree.create_api_graph_source(config).await.unwrap();
            attached.push(format!("[ f:apiSource <{source}:main> ]"));
        }
        let live = format!("f:liveSource {}", attached.join(", "));
        self.attach(&ledger, &live).await;
    }
}

/// Reads that need each other, or that a record and its method could both answer, are
/// put in an order that works, and one inside another keeps its rows apart.
#[tokio::test(flavor = "multi_thread")]
async fn live_reads_that_need_each_other_are_put_in_order() {
    let world = world().await;
    world.pool("pool", &["Domestic", "Foreign"]).await;
    world.pool("part", &["Domestic"]).await;
    let banks = "?q a ex:Payee . ?q ex:method ?m . ?m ex:bank ?b";
    let mut failures = Vec::new();
    for body in [
        banks.to_string(),
        format!("OPTIONAL {{ {banks} }} FILTER(BOUND(?m))"),
        format!("FILTER(BOUND(?m)) OPTIONAL {{ {banks} }}"),
        format!("FILTER(BOUND(?m)) {{ {banks} }} UNION {{ ?q a ex:Nothing }}"),
        format!("FILTER EXISTS {{ ?q ex:rank ?r }} OPTIONAL {{ {banks} }}"),
        format!("FILTER NOT EXISTS {{ ?q ex:rank 1 }} OPTIONAL {{ {banks} }}"),
        // Each of two reads binds what the other needs, and the rows only one of them.
        "?p a ex:Payee FILTER(BOUND(?m)) OPTIONAL { ?p ex:method ?m . ?m ex:cap ?cap
         { ?p a ex:Payee . ?m ex:bank ?mb } UNION { ?p a ex:Payee . ?p ex:bank ?b } }"
            .into(),
        // One branch only binds another node that leads to the bank.
        "FILTER(BOUND(?p)) OPTIONAL { ?p a ex:Payee . ?p ex:bank ?b . ?b ex:note ?bo
         { ?c ex:owns ?p } UNION { ?q a ex:Payee . ?p ex:bank ?b . ?q ex:bank ?b } }"
            .into(),
        // What is taken away is of a node that a branch binds on some rows.
        "?p a ex:Payee ; ex:bank ?b
         { ?c ex:owns ?p } UNION { OPTIONAL { ?q a ex:Payee ; ex:bank ?b } ?b ex:note ?bo }
         MINUS { ?q ex:rank 2 }"
            .into(),
        // A row where the other node is unbound still has its own bank.
        "?p a ex:Payee ; ex:bank ?b OPTIONAL { ?q a ex:Payee ; ex:method ?m . ?m ex:bank ?b }
         OPTIONAL { ?b ex:note ?bo . ?p ex:limit ?l }"
            .into(),
        "?p a ex:Payee ; ex:bank ?b OPTIONAL { ?q a ex:Payee ; ex:method ?m . ?m ex:bank ?b }
         FILTER EXISTS { ?b ex:note ?bo . ?p ex:limit ?l FILTER(?l > 40) }"
            .into(),
        "?p a ex:Payee OPTIONAL { { } UNION { } ?p ex:bank/ex:branch ?br }
         { SELECT ?b ?br ?p WHERE { ?p a ex:Payee . ?b ex:branch ?br } }
         OPTIONAL { ?c ex:owns ?p . ?c ex:address ?ca }"
            .into(),
    ] {
        for ledger in ["pool:main", "part:main"] {
            match compare(&world, ledger, &body).await {
                Err(why) => failures.push(format!("{ledger}, {body}: {why}")),
                Ok(0) => failures.push(format!("{ledger}, {body}: no rows")),
                Ok(_) => {}
            }
            world.asked();
        }
    }
    assert!(failures.is_empty(), "\n{}", failures.join("\n\n"));
}

/// A MINUS takes from what is written before it, also where a live read is there that
/// waits for a pattern after it. And a row matches an OPTIONAL whatever a FILTER in an
/// OPTIONAL inside it says.
#[tokio::test(flavor = "multi_thread")]
async fn a_minus_or_a_filter_beside_a_live_read_is_applied_where_it_is_written() {
    let world = world().await;
    world.pool("pool", &["Domestic", "Foreign"]).await;
    world.pool("part", &["Domestic"]).await;
    let first = "?p a ex:Payee OPTIONAL { ?p ex:rank ?b FILTER(?b = 1) }";
    let mut failures = Vec::new();
    for body in [
        "?p ex:status ?x MINUS { ?q a ex:Payee } ?p a ex:Payee . ?q a ex:Payee".to_string(),
        "?p ex:status ?x . ?q a ex:Domestic MINUS { ?p ex:rank 1 } ?p a ex:Payee".into(),
        "?p a ex:Payee ; ex:status ?x MINUS { ?p ex:rank 1 . ?p ex:rank ?r } VALUES ?r { 1 2 }".into(),
        "?p a ex:Payee ; ex:status ?x MINUS { ?p ex:rank 1 . ?p ex:rank ?r }
         { SELECT ?q ?r WHERE { ?q ex:rank ?r } }"
            .into(),
        "?p a ex:Payee MINUS { ?z ex:owns ?p . ?z ex:label ?x } ?p ex:status ?x".into(),
        // The live read, the MINUS and the first pattern do not wait for each other.
        "?p a ex:Payee MINUS { ?c ex:owns ?q . ?q ex:rank ?r } { SELECT ?r ?p WHERE { ?p a ex:Payee } }
         { ?p a ex:Payee } UNION { ?p a ex:Payee . ?c ex:owns ?z ; ex:status ?s }"
            .into(),
        format!("{first} OPTIONAL {{ ?p ex:displayName ?r OPTIONAL {{ ?p ex:status ?z FILTER(!BOUND(?b)) }} }}"),
        format!("{first} OPTIONAL {{ OPTIONAL {{ ?p ex:status ?z FILTER(COALESCE(?b, 1) = 1) }} }}"),
        format!("{first} OPTIONAL {{ ?p ex:displayName ?r OPTIONAL {{ ?p ex:status ?z FILTER(?b = 1) }} }}"),
        format!("{first} OPTIONAL {{ ?p ex:displayName ?r OPTIONAL {{ ?p ex:rank ?b ; ex:status ?z }} }}"),
        // A match that leaves `?l` unbound is kept, and so is every row after an OPTIONAL
        // that runs first.
        "?p a ex:Payee OPTIONAL { ?p ex:bank ?b OPTIONAL { ?p ex:limit ?l FILTER(?l > 40) } }
         FILTER(!BOUND(?l))"
            .into(),
        "OPTIONAL { FILTER(BOUND(?p)) } ?p a ex:Payee . ?p ex:status ?s".into(),
    ] {
        for ledger in ["pool:main", "part:main"] {
            match compare(&world, ledger, &body).await {
                Err(why) => failures.push(format!("{ledger}, {body}: {why}")),
                Ok(0) => failures.push(format!("{ledger}, {body}: no rows")),
                Ok(_) => {}
            }
            world.asked();
        }
    }
    assert!(failures.is_empty(), "\n{}", failures.join("\n\n"));
}

/// Makes queries of the pool. What it reads of a nested node it reads where a link of
/// the query leads there, as only that is live.
struct Queries(u64);

type Vars = std::collections::BTreeSet<String>;

impl Queries {
    fn below(&mut self, limit: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 % limit as u64) as usize
    }

    fn one_of<'t>(&mut self, of: &[&'t str]) -> &'t str {
        of[self.below(of.len())]
    }

    fn vars(text: &str) -> Vars {
        let words = text.split(|c: char| !(c.is_alphanumeric() || c == '?'));
        let vars = words.filter(|word| word.starts_with('?') && word.len() > 1);
        vars.map(str::to_owned).collect()
    }

    fn piece(&mut self, have: &Vars) -> &'static str {
        let mut pieces = vec![
            "?p ex:status ?s",
            "?p ex:limit ?l",
            "?p ex:status \"OPEN\"",
            "?p ex:address ?a . ?a ex:city ?city",
            "?p ex:address/ex:city ?pc",
            "?p ex:address ?a",
            "?p ex:address ?a . ?a ex:city ?city ; ex:zip ?z",
            "?p ex:address ?a . ?a ex:note ?an ; ex:city ?city",
            "?p a ex:Payee ; ex:address ?a . ?a a ?at",
            "?p ex:bank ?b . ?b ex:bankName ?bn",
            "?p ex:bank/ex:bankName ?bn",
            "?p ex:bank ?b . ?b ex:note ?bo ; ex:branch ?br",
            "?p ex:bank/ex:branch ?br",
            "?p ex:bank ?b . ?q ex:bank ?b . ?q a ex:Payee",
            "?p ex:method ?m . ?m ex:cap ?cap",
            "?p ex:method ?m . ?m ex:cap ?cap ; ex:note ?mn",
            "?p ex:method ?m . ?m ex:bank ?mb . ?mb ex:bankName ?mbn",
            "?p ex:method/ex:bank/ex:bankName ?mbn",
            "?p ex:bank ?b . ?q ex:method ?m . ?q a ex:Payee . ?m ex:bank ?b . ?b ex:bankName ?bn",
            "?p ex:rank ?r",
            "?p ex:displayName ?n",
            "?c ex:owns ?p . ?c ex:address ?ca . ?ca ex:city ?cc",
            "?q ex:rank ?r . ?q a ex:Payee . ?q ex:status ?s",
        ];
        for (var, reads) in [
            (
                "?a",
                [
                    "?a ex:city ?city",
                    "?a ex:zip ?z",
                    "?a ex:city ?city ; ex:zip ?z",
                ],
            ),
            (
                "?m",
                [
                    "?m ex:cap ?cap",
                    "?m ex:bank ?mb . ?mb ex:bankName ?mbn",
                    "?m ex:bank ?mb",
                ],
            ),
            (
                "?b",
                [
                    "?b ex:bankName ?bn",
                    "?b ex:note ?bo",
                    "?b ex:bankName ?bn ; ex:branch ?br",
                ],
            ),
        ] {
            if have.contains(var) {
                pieces.extend([reads, reads].concat());
            }
        }
        self.one_of(&pieces)
    }

    /// A group for rows that have `have` for certain, which it adds to.
    fn group(&mut self, have: &mut Vars, depth: usize) -> String {
        let mut group = Vec::new();
        for _ in 0..=self.below(3) {
            let part = match self.below(100) {
                n if n < 45 || depth > 1 => {
                    let piece = self.piece(have);
                    have.extend(Self::vars(piece));
                    format!("{piece} .")
                }
                0..65 => format!(
                    "OPTIONAL {{ {} }}",
                    self.group(&mut have.clone(), depth + 1)
                ),
                65..78 => {
                    let (one, other) = (self.piece(have), self.piece(have));
                    let other_has = Self::vars(other);
                    have.extend(
                        Self::vars(one)
                            .into_iter()
                            .filter(|v| other_has.contains(v)),
                    );
                    format!("{{ ?p a ex:Payee . {one} }} UNION {{ ?p a ex:Payee . {other} }}")
                }
                78..86 => {
                    let not = self.one_of(&["", "NOT "]);
                    format!("FILTER {not}EXISTS {{ {} }}", self.piece(have))
                }
                86..91 => {
                    let var = self.one_of(&["?s", "?m", "?b", "?bn", "?c", "?r", "?s"]);
                    let test = self.one_of(&[
                        "BOUND(?v)",
                        "!BOUND(?v)",
                        "?v = \"OPEN\"",
                        "COALESCE(?v, 1) = 1",
                    ]);
                    format!("FILTER({})", test.replace("?v", var))
                }
                _ => {
                    // Evaluated on its own: no link outside leads into it.
                    let piece = self.piece(&Vars::new());
                    let mut vars = Self::vars(piece);
                    vars.insert("?p".into());
                    let mut select: Vec<&str> = vars.iter().map(String::as_str).collect();
                    // One can be selected that is never bound.
                    let unbound = self.one_of(&["", "", "?r", "?s", "?c", "?city"]);
                    if !unbound.is_empty() && !vars.contains(unbound) {
                        select.push(unbound);
                    }
                    let select = select.join(" ");
                    have.extend(vars);
                    format!("{{ SELECT {select} WHERE {{ ?p a ex:Payee . {piece} }} }}")
                }
            };
            group.push(part);
        }
        // It needs something before it to take from.
        if self.below(6) == 0 {
            let piece = self.piece(&Vars::new());
            let of_payee = format!("?p a ex:Payee . {piece}");
            let of = [
                "?q ex:rank 2",
                "?b ex:branch \"branch 1\"",
                "?m ex:note ?x",
                "?c ex:owns ?q . ?q ex:rank ?r",
            ];
            let taken = self.one_of(&[&of_payee, &of_payee, of[0], of[1], of[2], of[3]]);
            match group.iter().position(|part| !part.starts_with("FILTER")) {
                Some(first) => {
                    let at = first + 1 + self.below(group.len() - first);
                    group.insert(at, format!("MINUS {{ {taken} }}"));
                }
                None if depth == 0 => group.push(format!("MINUS {{ {taken} }}")),
                None => {}
            }
        }
        // Where a FILTER is written makes no difference.
        if self.below(3) == 0 {
            group.sort_by_key(|part| !part.starts_with("FILTER"));
        }
        group.join(" ")
    }

    fn query(&mut self) -> String {
        let start = self.one_of(&[
            "?p a ex:Payee .",
            "?p a ex:Payee .",
            "?p a ex:Domestic .",
            "?c ex:owns ?p .",
            "?p ex:displayName ?n . ?p a ex:Payee .",
            "VALUES (?p ?s) { (<POOL/1> UNDEF) (<POOL/3> \"OPEN\") (<POOL/21> UNDEF) } ?p a ex:Payee .",
            "?p a ex:Payee OPTIONAL { ?p ex:status ?s ; ex:rank 1 }",
            "?p a ex:Payee OPTIONAL { ?p ex:address ?a ; ex:rank ?r FILTER(?r > 2) }",
            "?p a ex:Payee OPTIONAL { ?p ex:bank ?b ; ex:rank 2 }",
        ]);
        // What an OPTIONAL binds is not certain.
        let certain = start.split("OPTIONAL").next().unwrap_or_default();
        let mut have = Self::vars(certain);
        let group = self.group(&mut have, 0);
        let body = format!("{start} {group}").replace("<POOL/", "<https://example.org/pool/");
        let body = match self.below(10) {
            0 => format!("FILTER(BOUND(?p)) OPTIONAL {{ {body} }}"),
            _ => body,
        };
        let vars: Vec<String> = Self::vars(&body).into_iter().collect();
        match self.below(8) {
            0 => format!("SELECT DISTINCT {} WHERE {body}", vars.join(" ")),
            1 => format!(
                "SELECT ?p ?k WHERE {{ SELECT ?p (COUNT(*) AS ?k) WHERE {{ {body} }} GROUP BY ?p }}"
            ),
            _ => format!("SELECT {} WHERE {body}", vars.join(" ")),
        }
    }
}

/// Queries of every shape that the ones above are not. Each run makes the same ones.
#[tokio::test(flavor = "multi_thread")]
async fn queries_put_together_at_random_read_the_same() {
    let number = |name: &str, or: usize| {
        let value = std::env::var(name).ok();
        value.and_then(|value| value.parse().ok()).unwrap_or(or)
    };
    let world = world().await;
    world.pool("pool", &["Domestic", "Foreign"]).await;
    world.pool("part", &["Domestic"]).await;
    // It tells more of some payees, and has a customer of its own.
    let node = "https://example.org/pool";
    let more = [1, 3, 5, 12, 21].map(|id| {
        format!(
            "<{node}/{id}> <{PAY}rating> {id} ; <{PAY}status> \"B{}\" .\n",
            id % 2
        )
    });
    let more = more.concat()
        + &format!(
            "<{node}/1> a <{PAY}Payee>, <{PAY}Domestic> .
             <urn:customer:9> <{PAY}owns> <{node}/2> ; <{PAY}address> <urn:address:9> .
             <urn:address:9> a <{PAY}Address> ; <{PAY}city> \"City 1\" ."
        );
    world.fluree.create_ledger("more:main").await.unwrap();
    world.write("more:main", &more).await;
    let mut queries = Queries(0x9E37_79B9_7F4A_7C15 ^ number("SEED", 1) as u64);
    let (mut failures, mut some, mut refused) = (Vec::new(), 0, Vec::new());
    for _ in 0..number("QUERIES", 60) {
        let query = queries.query();
        let from = queries.one_of(&["FROM <L>", "FROM <L>", "FROM <L> FROM <more:main>"]);
        for ledger in ["pool:main", "part:main"] {
            match compare_from(&world, from, ledger, &query).await {
                Err(why) if why.contains("is live: its values come from") => refused.push(why),
                Err(why) => failures.push(format!("{ledger}, {from}, {query}: {why}")),
                Ok(rows) => some += usize::from(rows > 0),
            }
            world.asked();
        }
    }
    println!(
        "{some} with rows, {} refused, {} differ",
        refused.len(),
        failures.len()
    );
    for why in refused.iter().take(3) {
        println!("refused: {why}");
    }
    failures.sort_by_key(String::len);
    let shown = failures.iter().take(12).cloned().collect::<Vec<_>>();
    assert!(failures.is_empty(), "\n{}", shown.join("\n\n"));
}
