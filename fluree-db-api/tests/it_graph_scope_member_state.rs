//! A read inside a `GRAPH` scope reads the dataset member the scope names: at
//! the member's own `t`, through its own snapshot, novelty and index, whatever
//! the default graph or an enclosing scope is read at.
//!
//! The oracle is the member queried alone. Each shape below runs inside the
//! scope with the fast paths on and with them off, and both must answer as the
//! member alone does. Every shape answers differently at the two times
//! (`every_shape_tells_the_two_times_apart`), so a scope read at the wrong one
//! cannot pass. A shape that a lane reading the scope's own index answers names
//! the lane, and the routing stamps must show it taken, or declined where the
//! index is past the member's `t` and the lane reads current rows only.
//!
//! Own binary: it toggles the process-global fast-path kill switch and asserts
//! routing.

mod support;

use fluree_db_api::{
    set_fast_paths_disabled, CommitOpts, FlureeBuilder, IndexConfig, ReindexOptions, TxnOpts,
};
use serde_json::{json, Value as JsonValue};
use support::span_capture::{init_test_tracing, SpanStore};
use support::{genesis_ledger, MemoryFluree};

const LEDGER: &str = "scope/state:main";
const OTHER: &str = "scope/other:main";

/// Where the ledger's index stands against its two commits.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Layout {
    /// Both commits are in the index.
    Indexed,
    /// The first is in the index, the second in novelty over it.
    NoveltyOverIndex,
    /// No index.
    NoveltyOnly,
}

const LAYOUTS: [Layout; 3] = [
    Layout::Indexed,
    Layout::NoveltyOverIndex,
    Layout::NoveltyOnly,
];

/// Restores the fast paths when the test ends, panicking or not.
struct FastPathsGuard;

impl Drop for FastPathsGuard {
    fn drop(&mut self) {
        set_fast_paths_disabled(false);
    }
}

fn no_auto_index() -> IndexConfig {
    IndexConfig {
        reindex_min_bytes: 1_000_000_000,
        reindex_max_bytes: 1_000_000_000,
    }
}

fn context() -> JsonValue {
    json!({
        "ex": "http://example.org/ns/",
        "later": "http://later.example/ns/",
        "geo": "http://www.opengis.net/ont/geosparql#",
        "f": "https://ns.flur.ee/db#",
        "ex:tasks": {"@container": "@list"},
        "friends": {"@path": "ex:friend+"}
    })
}

/// Two commits. At `t=1`: Alice (30), Bob (25) and Carol (41). At `t=2` Alice
/// is 31, on another team, with another friend, place, task list and note, and
/// Dave (50) and Erin (22) join; Erin is named in a namespace no earlier commit
/// used. Beside them 40 `ex:Node`s in a ring, each knowing the next two and
/// trusting the next; at `t=2` the first 10 are rescored and 10 more join.
async fn seed(fluree: &MemoryFluree, ledger_id: &str, layout: Layout) {
    let place = |lng: f64, lat: f64| json!({"@value": format!("POINT({lng} {lat})"), "@type": "geo:wktLiteral"});
    let note = |text: &str| json!({"@value": text, "@type": "@fulltext"});
    let node = |i: usize, score: usize, ring: usize| {
        json!({
            "@id": format!("ex:n{i}"), "@type": "ex:Node", "ex:label": format!("node {i}"),
            "ex:score": score,
            "ex:knows": [{"@id": format!("ex:n{}", (i + 1) % ring)},
                         {"@id": format!("ex:n{}", (i + 2) % ring)}],
            "ex:trusts": {"@id": format!("ex:n{}", (i + 1) % ring)}
        })
    };
    let mut first = json!({
        "@context": context(),
        "@graph": [
            {"@id": "ex:alice", "@type": "ex:Person", "ex:name": "Alice", "ex:age": 30,
             "ex:team": "red", "ex:friend": {"@id": "ex:bob"}, "ex:tasks": ["plan", "build"],
             "ex:place": place(2.3522, 48.8566), "ex:note": note("rust engine notes")},
            {"@id": "ex:bob", "@type": "ex:Person", "ex:name": "Bob", "ex:age": 25,
             "ex:team": "red", "ex:friend": {"@id": "ex:carol"},
             "ex:place": place(2.1301, 48.8049), "ex:note": note("garden notes")},
            {"@id": "ex:carol", "@type": "ex:Person", "ex:name": "Carol", "ex:age": 41,
             "ex:team": "blue"}
        ]
    });
    let mut second = json!({
        "@context": context(),
        "@graph": [
            {"@id": "ex:alice", "ex:age": 31, "ex:team": "blue", "ex:friend": {"@id": "ex:dave"},
             "ex:place": place(-0.1276, 51.5074), "ex:note": note("garden plan")},
            {"@id": "ex:dave", "@type": "ex:Person", "ex:name": "Dave", "ex:age": 50,
             "ex:team": "blue", "ex:friend": {"@id": "later:erin"}, "ex:tasks": ["review"],
             "ex:place": place(2.35, 48.85), "ex:note": note("rust rust engine")},
            {"@id": "later:erin", "@type": "ex:Person", "ex:name": "Daisy", "ex:age": 22,
             "ex:team": "green", "later:nick": "Dee"}
        ]
    });
    let push = |txn: &mut JsonValue, node: JsonValue| {
        txn["@graph"].as_array_mut().expect("@graph").push(node);
    };
    for i in 0..40 {
        push(&mut first, node(i, i, 40));
    }
    for i in 0..10 {
        push(
            &mut second,
            json!({"@id": format!("ex:n{i}"), "ex:score": 1000 + i}),
        );
    }
    for i in 40..50 {
        push(&mut second, node(i, i, 50));
    }
    let reindex = || async {
        fluree
            .reindex(ledger_id, ReindexOptions::default())
            .await
            .expect("reindex");
    };
    let ledger = genesis_ledger(fluree, ledger_id).await;
    fluree
        .insert_with_opts(
            ledger,
            &first,
            TxnOpts::default(),
            CommitOpts::default(),
            &no_auto_index(),
        )
        .await
        .expect("t=1");
    if layout == Layout::NoveltyOverIndex {
        reindex().await;
    }
    let ledger = fluree.ledger(ledger_id).await.expect("ledger at t=1");
    fluree
        .upsert_with_opts(
            ledger,
            &second,
            TxnOpts::default(),
            CommitOpts::default(),
            &no_auto_index(),
        )
        .await
        .expect("t=2");
    if layout == Layout::Indexed {
        reindex().await;
    }
}

/// One query body on both surfaces, with the variables it selects.
struct Shape {
    name: &'static str,
    vars: &'static [&'static str],
    sparql: &'static str,
    jsonld: JsonValue,
    /// The lane that reads the scope's own index for it, if one does.
    lane: Option<Lane>,
}

/// A routing-stamp site, and the members it reads.
#[derive(Clone, Copy)]
enum Lane {
    /// Any member whose `t` the index covers.
    Covered(&'static str),
    /// Only a member at the index's own `t`: the lane reads current rows.
    Current(&'static str),
    /// Any member whose `t` the index covers, beside a default graph of one,
    /// the only one the lane is planned for.
    Planned(&'static str),
}

fn shapes() -> Vec<Shape> {
    let shape = |name, vars, sparql, jsonld, lane| Shape {
        name,
        vars,
        sparql,
        jsonld,
        lane,
    };
    vec![
        shape(
            "join",
            &["?n", "?a"],
            "?s ex:name ?n . ?s ex:age ?a",
            json!([{"@id": "?s", "ex:name": "?n", "ex:age": "?a"}]),
            Some(Lane::Covered("nested-loop-batched")),
        ),
        shape(
            "join through a reference",
            &["?n", "?m"],
            "?s ex:name ?n . ?s ex:friend ?f . ?f ex:name ?m",
            json!([{"@id": "?s", "ex:name": "?n", "ex:friend": {"@id": "?f", "ex:name": "?m"}}]),
            Some(Lane::Covered("nested-loop-batched")),
        ),
        shape(
            "one subject",
            &["?a"],
            "ex:alice ex:age ?a",
            json!([{"@id": "ex:alice", "ex:age": "?a"}]),
            None,
        ),
        shape(
            "every predicate of a class",
            &["?s", "?p"],
            "?s a ex:Person . ?s ?p ?o",
            json!([{"@id": "?s", "@type": "ex:Person", "?p": "?o"}]),
            Some(Lane::Covered("correlated store ids")),
        ),
        shape(
            "count one predicate",
            &["?c"],
            "{ SELECT (COUNT(*) AS ?c) WHERE { ?s ex:age ?a } }",
            json!([["query", {"@context": context(), "select": ["(as (count ?a) ?c)"],
                              "where": {"@id": "?s", "ex:age": "?a"}}]]),
            None,
        ),
        shape(
            "count a join",
            &["?c"],
            "{ SELECT (COUNT(*) AS ?c) WHERE { ?s ex:age ?a . ?s ex:team ?t } }",
            json!([["query", {"@context": context(), "select": ["(as (count ?a) ?c)"],
                              "where": {"@id": "?s", "ex:age": "?a", "ex:team": "?t"}}]]),
            Some(Lane::Covered("nested-loop-batched")),
        ),
        shape(
            "count every triple",
            &["?c"],
            "{ SELECT (COUNT(*) AS ?c) WHERE { ?s ?p ?o } }",
            json!([["query", {"@context": context(), "select": ["(as (count ?s) ?c)"],
                              "where": {"@id": "?s", "?p": "?o"}}]]),
            None,
        ),
        shape(
            "count distinct subjects",
            &["?c"],
            "{ SELECT (COUNT(DISTINCT ?s) AS ?c) WHERE { ?s ?p ?o } }",
            json!([["query", {"@context": context(), "select": ["(as (count-distinct ?s) ?c)"],
                              "where": {"@id": "?s", "?p": "?o"}}]]),
            None,
        ),
        shape(
            "sum",
            &["?c"],
            "{ SELECT (SUM(?a) AS ?c) WHERE { ?s ex:age ?a } }",
            json!([["query", {"@context": context(), "select": ["(as (sum ?a) ?c)"],
                              "where": {"@id": "?s", "ex:age": "?a"}}]]),
            None,
        ),
        shape(
            "max",
            &["?c"],
            "{ SELECT (MAX(?a) AS ?c) WHERE { ?s ex:age ?a } }",
            json!([["query", {"@context": context(), "select": ["(as (max ?a) ?c)"],
                              "where": {"@id": "?s", "ex:age": "?a"}}]]),
            None,
        ),
        shape(
            "group by value",
            &["?t", "?c"],
            "{ SELECT ?t (COUNT(?s) AS ?c) WHERE { ?s ex:team ?t } GROUP BY ?t }",
            json!([["query", {"@context": context(), "select": ["?t", "(as (count ?s) ?c)"],
                              "where": {"@id": "?s", "ex:team": "?t"}, "groupBy": ["?t"]}]]),
            None,
        ),
        shape(
            "group by predicate",
            &["?p", "?c"],
            "{ SELECT ?p (COUNT(?s) AS ?c) WHERE { ?s ?p ?o } GROUP BY ?p }",
            json!([["query", {"@context": context(), "select": ["?p", "(as (count ?s) ?c)"],
                              "where": {"@id": "?s", "?p": "?o"}, "groupBy": ["?p"]}]]),
            None,
        ),
        shape(
            "count a string prefix",
            &["?c"],
            "{ SELECT (COUNT(*) AS ?c) WHERE { ?s ex:name ?n FILTER(STRSTARTS(?n, \"Da\")) } }",
            json!([["query", {"@context": context(), "select": ["(as (count ?n) ?c)"],
                              "where": [{"@id": "?s", "ex:name": "?n"},
                                        ["filter", "(strStarts ?n \"Da\")"]]}]]),
            None,
        ),
        shape(
            "numeric range",
            &["?s", "?a"],
            "?s ex:age ?a FILTER(?a > 30)",
            json!([{"@id": "?s", "ex:age": "?a"}, ["filter", "(> ?a 30)"]]),
            Some(Lane::Current("numeric_range_seek")),
        ),
        shape(
            "range semi-join",
            &["?n"],
            "?s ex:name ?n FILTER EXISTS { ?s ex:age ?a FILTER(?a > 30) }",
            json!([{"@id": "?s", "ex:name": "?n"},
                   ["exists", {"@id": "?s", "ex:age": "?a"}, ["filter", "(> ?a 30)"]]]),
            Some(Lane::Current("numeric_range_seek")),
        ),
        shape(
            "semi-join",
            &["?n"],
            "?s ex:name ?n FILTER EXISTS { ?s ex:friend ?f }",
            json!([{"@id": "?s", "ex:name": "?n"}, ["exists", {"@id": "?s", "ex:friend": "?f"}]]),
            Some(Lane::Covered("nested-loop-batched")),
        ),
        shape(
            "optional",
            &["?n", "?f"],
            "?s ex:name ?n OPTIONAL { ?s ex:friend ?f }",
            json!([{"@id": "?s", "ex:name": "?n"}, ["optional", {"@id": "?s", "ex:friend": "?f"}]]),
            None,
        ),
        shape(
            "minus",
            &["?n"],
            "?s ex:name ?n MINUS { ?s ex:friend ?f }",
            json!([{"@id": "?s", "ex:name": "?n"}, ["minus", {"@id": "?s", "ex:friend": "?f"}]]),
            None,
        ),
        shape(
            "union",
            &["?x"],
            "{ ex:alice ex:age ?x } UNION { ex:alice ex:team ?x }",
            json!([["union", {"@id": "ex:alice", "ex:age": "?x"},
                             {"@id": "ex:alice", "ex:team": "?x"}]]),
            None,
        ),
        shape(
            "top-k",
            &["?s", "?a"],
            "{ SELECT ?s ?a WHERE { ?s a ex:Person . ?s ex:age ?a } ORDER BY DESC(?a) LIMIT 2 }",
            json!([["query", {"@context": context(), "select": ["?s", "?a"],
                              "where": {"@id": "?s", "@type": "ex:Person", "ex:age": "?a"},
                              "orderBy": [["desc", "?a"]], "limit": 2}]]),
            Some(Lane::Covered("nested-loop-batched")),
        ),
        shape(
            "property path",
            &["?f"],
            "ex:alice ex:friend+ ?f",
            json!([{"@id": "ex:alice", "friends": "?f"}]),
            None,
        ),
        shape(
            "a predicate in a later namespace",
            &["?s", "?k"],
            "?s later:nick ?k",
            json!([{"@id": "?s", "later:nick": "?k"}]),
            None,
        ),
        shape(
            "a join in a later namespace",
            &["?n", "?k"],
            "?s ex:name ?n . ?s later:nick ?k",
            json!([{"@id": "?s", "ex:name": "?n", "later:nick": "?k"}]),
            Some(Lane::Covered("nested-loop-batched")),
        ),
        shape(
            "count a predicate in a later namespace",
            &["?c"],
            "{ SELECT (COUNT(*) AS ?c) WHERE { ?s later:nick ?k } }",
            json!([["query", {"@context": context(), "select": ["(as (count ?k) ?c)"],
                              "where": {"@id": "?s", "later:nick": "?k"}}]]),
            None,
        ),
        shape(
            "the string of an IRI",
            &["?i"],
            "?s ex:age ?a BIND(STR(?s) AS ?i) FILTER(?a < 30)",
            json!([{"@id": "?s", "ex:age": "?a"}, ["bind", "?i", "(str ?s)"],
                   ["filter", "(< ?a 30)"]]),
            Some(Lane::Current("numeric_range_seek")),
        ),
        shape(
            "every pair of two predicates",
            &["?x", "?y"],
            "?x ex:knows ?y . ?x ex:trusts ?y",
            json!([{"@id": "?x", "ex:knows": "?y"}, {"@id": "?x", "ex:trusts": "?y"}]),
            Some(Lane::Covered("correlated store ids")),
        ),
        shape(
            "triangle",
            &["?x", "?y", "?z"],
            "?x ex:knows ?y . ?y ex:knows ?z . ?x ex:knows ?z",
            json!([{"@id": "?x", "ex:knows": "?y"}, {"@id": "?y", "ex:knows": "?z"},
                   {"@id": "?x", "ex:knows": "?z"}]),
            Some(Lane::Covered("nested-loop-batched")),
        ),
        shape(
            "distinct over a range",
            &["?l"],
            "{ SELECT DISTINCT ?l WHERE { ?x a ex:Node . ?x ex:label ?l . ?x ex:score ?v \
             FILTER(?v > 35) } }",
            json!([["query", {"@context": context(), "selectDistinct": ["?l"],
                              "where": [{"@id": "?x", "@type": "ex:Node", "ex:label": "?l",
                                         "ex:score": "?v"},
                                        ["filter", "(> ?v 35)"]]}]]),
            Some(Lane::Covered("nested-loop-batched")),
        ),
        shape(
            "optional into a reference",
            &["?x", "?y"],
            "?x ex:label ?l OPTIONAL { ?y ex:trusts ?x }",
            json!([{"@id": "?x", "ex:label": "?l"}, ["optional", {"@id": "?y", "ex:trusts": "?x"}]]),
            Some(Lane::Covered("optional_object_probe")),
        ),
        shape(
            "an EXISTS inside an expression",
            &["?n"],
            "?s ex:name ?n . ?s ex:age ?a FILTER(?a > 45 || EXISTS { ?s ex:friend ?f })",
            json!([{"@id": "?s", "ex:name": "?n", "ex:age": "?a"},
                   ["filter", ["or", [">", "?a", 45], ["exists", {"@id": "?s", "ex:friend": "?f"}]]]]),
            Some(Lane::Current("exists_semijoin")),
        ),
        shape(
            "geo search",
            &["?s"],
            "?s ex:place ?loc BIND(geof:distance(?loc, \"POINT(2.3522 48.8566)\"^^geo:wktLiteral) \
             AS ?d) FILTER(?d < 5000)",
            json!([{"@id": "?s", "ex:place": "?loc"},
                   ["bind", "?d", "(geof:distance ?loc \"POINT(2.3522 48.8566)\")"],
                   ["filter", "(< ?d 5000)"]]),
            Some(Lane::Planned("geo_search")),
        ),
        shape(
            "full-text score",
            &["?s", "?score"],
            "?s ex:note ?note BIND(<https://ns.flur.ee/db#fulltext>(?note, \"rust engine\") AS ?score)",
            json!([{"@id": "?s", "ex:note": "?note"},
                   ["bind", "?score", "(fulltext ?note \"rust engine\")"]]),
            None,
        ),
    ]
}

const PREFIXES: &str = "PREFIX ex: <http://example.org/ns/> \
     PREFIX later: <http://later.example/ns/> \
     PREFIX geo: <http://www.opengis.net/ont/geosparql#> \
     PREFIX geof: <http://www.opengis.net/def/function/geosparql/> ";

#[derive(Clone, Copy, Debug, PartialEq)]
enum Surface {
    Sparql,
    JsonLd,
}

const SURFACES: [Surface; 2] = [Surface::Sparql, Surface::JsonLd];

/// A dataset and the `GRAPH` scopes, outermost first, the shape runs inside.
/// No scope reads the default graph.
struct Scope<'a> {
    from: &'a [&'a str],
    named: &'a [&'a str],
    graphs: &'a [&'a str],
}

impl Scope<'_> {
    fn query(&self, surface: Surface, shape: &Shape) -> JsonValue {
        match surface {
            Surface::Sparql => {
                let mut body = shape.sparql.to_string();
                for graph in self.graphs.iter().rev() {
                    body = format!("GRAPH <{graph}> {{ {body} }}");
                }
                let from: String = self.from.iter().map(|g| format!("FROM <{g}> ")).collect();
                let named: String = self
                    .named
                    .iter()
                    .map(|g| format!("FROM NAMED <{g}> "))
                    .collect();
                json!(format!(
                    "{PREFIXES} SELECT {} {from}{named}WHERE {{ {body} }}",
                    shape.vars.join(" ")
                ))
            }
            Surface::JsonLd => {
                let mut patterns = shape.jsonld.as_array().expect("patterns").clone();
                for graph in self.graphs.iter().rev() {
                    let mut scoped = vec![json!("graph"), json!(graph)];
                    scoped.extend(patterns);
                    patterns = vec![JsonValue::Array(scoped)];
                }
                let mut query = json!({
                    "@context": context(),
                    "select": shape.vars,
                    "where": patterns
                });
                if !self.from.is_empty() {
                    query["from"] = json!(self.from);
                }
                if !self.named.is_empty() {
                    query["fromNamed"] = json!(self.named);
                }
                query
            }
        }
    }
}

/// The rows of `query`, each as text, sorted.
async fn rows(fluree: &MemoryFluree, query: &JsonValue) -> Result<Vec<String>, String> {
    let result = match query.as_str() {
        Some(sparql) => fluree.query_from().sparql(sparql).execute_formatted().await,
        None => fluree.query_from().jsonld(query).execute_formatted().await,
    }
    .map_err(|e| format!("error: {e}"))?;
    let rows = result
        .pointer("/results/bindings")
        .unwrap_or(&result)
        .as_array()
        .ok_or_else(|| format!("no rows: {result}"))?;
    let mut rows: Vec<String> = rows.iter().map(JsonValue::to_string).collect();
    rows.sort();
    Ok(rows)
}

/// `rows` with the fast paths off.
async fn generic_rows(fluree: &MemoryFluree, query: &JsonValue) -> Result<Vec<String>, String> {
    let _guard = FastPathsGuard;
    set_fast_paths_disabled(true);
    rows(fluree, query).await
}

/// The sites of the fast paths that proceeded since event `before`.
fn proceeded(store: &SpanStore, before: usize) -> Vec<String> {
    store.find_events("fast-path outcome")[before..]
        .iter()
        .filter(|e| e.fields.get("outcome").is_some_and(|o| o == "proceed"))
        .filter_map(|e| e.fields.get("site").cloned())
        .collect()
}

/// The member a comparison reads: the ledger at `t`, under `layout`.
struct Member<'a> {
    name: &'a str,
    t: i64,
    layout: Layout,
    /// Beside graphs of other ledgers, where no scope reads an index.
    spanning: bool,
}

impl Member<'_> {
    /// Whether `lane` must answer for this member (`None`: no claim).
    fn takes(&self, lane: Lane, scope: &Scope<'_>) -> Option<bool> {
        let index_t = match self.layout {
            Layout::Indexed => 2,
            Layout::NoveltyOverIndex => 1,
            Layout::NoveltyOnly => return None,
        };
        if self.spanning || self.t > index_t {
            return None;
        }
        Some(match lane {
            Lane::Covered(_) => true,
            Lane::Planned(_) => scope.from.len() == 1,
            Lane::Current(_) => self.t == index_t,
        })
    }
}

/// Run every shape in `scope` on both surfaces, with the fast paths on and
/// off, and list what differs from `member` queried alone.
async fn compare(
    fluree: &MemoryFluree,
    label: &str,
    member: &Member<'_>,
    scope: &Scope<'_>,
    wrong: &mut Vec<String>,
) {
    let alone = Scope {
        from: &[member.name],
        named: &[],
        graphs: &[],
    };
    let (store, _tracing) = init_test_tracing();
    let mut note = |shape: &Shape, surface: Surface, what: String| {
        wrong.push(format!(
            "{:?}, {label}, {} ({surface:?}): {what}",
            member.layout, shape.name
        ));
    };
    for shape in shapes() {
        // A dataset spanning ledgers reads no index, so its full-text scores
        // have no corpus statistics, at any `t`.
        if member.spanning && shape.name == "full-text score" {
            continue;
        }
        for surface in SURFACES {
            let want = rows(fluree, &alone.query(surface, &shape)).await;
            let query = scope.query(surface, &shape);
            let before = store.find_events("fast-path outcome").len();
            let got = rows(fluree, &query).await;
            let lanes = proceeded(&store, before);
            if got != want {
                note(
                    &shape,
                    surface,
                    format!("\n   scope {got:?}\n   alone {want:?}\n   lanes {lanes:?}"),
                );
            }
            if let Some(lane) = shape.lane {
                let (Lane::Covered(site) | Lane::Current(site) | Lane::Planned(site)) = lane;
                let taken = lanes.iter().any(|l| l == site);
                if member.takes(lane, scope).is_some_and(|must| must != taken) {
                    note(&shape, surface, format!("{site} taken: {taken}; {lanes:?}"));
                }
            }
            let generic = generic_rows(fluree, &query).await;
            if generic != want {
                note(
                    &shape,
                    surface,
                    format!("fast paths off\n   scope {generic:?}\n   alone {want:?}"),
                );
            }
        }
    }
}

/// Every shape answers differently at the two times, on both surfaces, so a
/// scope that reads the wrong one is seen.
#[tokio::test(flavor = "current_thread")]
async fn every_shape_tells_the_two_times_apart() {
    for layout in LAYOUTS {
        let fluree = FlureeBuilder::memory().build_memory();
        seed(&fluree, LEDGER, layout).await;
        for shape in shapes() {
            for surface in SURFACES {
                let at = |ledger: String| {
                    let (fluree, shape) = (&fluree, &shape);
                    async move {
                        let alone = Scope {
                            from: &[&ledger],
                            named: &[],
                            graphs: &[],
                        };
                        rows(fluree, &alone.query(surface, shape)).await
                    }
                };
                let first = at(format!("{LEDGER}@t:1")).await.unwrap_or_else(|e| {
                    panic!("{layout:?}, {} ({surface:?}) at t=1: {e}", shape.name)
                });
                let second = at(LEDGER.to_string()).await.unwrap_or_else(|e| {
                    panic!("{layout:?}, {} ({surface:?}) at t=2: {e}", shape.name)
                });
                assert_ne!(
                    first, second,
                    "{layout:?}, {} ({surface:?}) reads the same at both times",
                    shape.name
                );
            }
        }
    }
}

/// A member at another `t` than the default graph's, older and newer, with the
/// ledger indexed, indexed behind its head, and not indexed at all.
#[tokio::test(flavor = "current_thread")]
async fn a_scope_reads_a_member_at_its_own_t() {
    let pinned = format!("{LEDGER}@t:1");
    let mut wrong = Vec::new();
    for layout in LAYOUTS {
        let fluree = FlureeBuilder::memory().build_memory();
        seed(&fluree, LEDGER, layout).await;
        for (label, default, name, t) in [
            ("older member", LEDGER, pinned.as_str(), 1),
            ("newer member", pinned.as_str(), LEDGER, 2),
        ] {
            let member = Member {
                name,
                t,
                layout,
                spanning: false,
            };
            let scope = Scope {
                from: &[default],
                named: &[name],
                graphs: &[name],
            };
            compare(&fluree, label, &member, &scope, &mut wrong).await;
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// Two entries of one ledger at different times: each scope reads its own
/// entry, with no default graph (the query's own state is then the first
/// entry's) and nested either way round.
#[tokio::test(flavor = "current_thread")]
async fn each_entry_of_one_ledger_is_read_at_its_own_t() {
    let pinned = format!("{LEDGER}@t:1");
    let pinned = pinned.as_str();
    let mut wrong = Vec::new();
    for layout in [Layout::Indexed, Layout::NoveltyOverIndex] {
        let fluree = FlureeBuilder::memory().build_memory();
        seed(&fluree, LEDGER, layout).await;
        for (label, name, t, graphs) in [
            ("first entry", LEDGER, 2, vec![LEDGER]),
            ("second entry", pinned, 1, vec![pinned]),
            ("older inside newer", pinned, 1, vec![LEDGER, pinned]),
            ("newer inside older", LEDGER, 2, vec![pinned, LEDGER]),
        ] {
            let member = Member {
                name,
                t,
                layout,
                spanning: false,
            };
            let scope = Scope {
                from: &[],
                named: &[LEDGER, pinned],
                graphs: &graphs,
            };
            compare(&fluree, label, &member, &scope, &mut wrong).await;
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// A member of another ledger, at its head and pinned, and a pinned entry of
/// the default graph's own ledger in the same dataset.
#[tokio::test(flavor = "current_thread")]
async fn a_member_of_another_ledger_is_read_at_its_own_t() {
    let pinned = format!("{LEDGER}@t:1");
    let other_pinned = format!("{OTHER}@t:1");
    let mut wrong = Vec::new();
    for layout in [Layout::Indexed, Layout::NoveltyOnly] {
        let fluree = FlureeBuilder::memory().build_memory();
        seed(&fluree, LEDGER, layout).await;
        seed(&fluree, OTHER, layout).await;
        for (label, name, t) in [
            ("another ledger pinned", other_pinned.as_str(), 1),
            ("another ledger at head", OTHER, 2),
            ("this ledger pinned beside another", pinned.as_str(), 1),
        ] {
            let member = Member {
                name,
                t,
                layout,
                spanning: true,
            };
            let scope = Scope {
                from: &[LEDGER],
                named: &[OTHER, &other_pinned, &pinned],
                graphs: &[name],
            };
            compare(&fluree, label, &member, &scope, &mut wrong).await;
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// A member pinned below the default graph's `t` is still read under its own
/// view policy there: a join answers at the member's `t` when the policy does
/// not cover it, and answers nothing when the policy hides one of its
/// predicates, whichever lane is asked.
#[tokio::test(flavor = "current_thread")]
async fn a_member_at_another_t_is_read_under_its_own_policy() {
    let pinned = format!("{LEDGER}@t:1");
    let hide = |predicate: &str| {
        json!({
            "policy": [{
                "@id": "http://example.org/ns/hide", "f:action": "f:view", "f:required": true,
                "f:onProperty": [{"@id": format!("http://example.org/ns/{predicate}")}],
                "f:allow": false
            }],
            "default-allow": true
        })
    };
    for layout in LAYOUTS {
        let fluree = FlureeBuilder::memory().build_memory();
        seed(&fluree, LEDGER, layout).await;
        for (hidden, want) in [
            (
                "team",
                vec![["Alice", "30"], ["Bob", "25"], ["Carol", "41"]],
            ),
            ("age", vec![]),
        ] {
            let query = json!({
                "@context": context(),
                "from": LEDGER,
                "fromNamed": {"m": {"@id": pinned, "policy": hide(hidden)}},
                "select": ["?n", "?a"],
                "where": [["graph", "m", {"@id": "?s", "ex:name": "?n", "ex:age": "?a"}]]
            });
            let want: Vec<Vec<String>> = want
                .iter()
                .map(|row| row.iter().map(ToString::to_string).collect())
                .collect();
            let got = cells(&fluree, &query, &["?n", "?a"]).await;
            assert_eq!(got, Ok(want), "{layout:?}, hiding {hidden}");
        }
    }
}

/// Rows that cross a scope's boundary keep their terms: an id names another
/// term in a member's own index, so one that enters or leaves the scope is
/// read as what it names. The expected rows join what each graph answers
/// alone.
#[tokio::test(flavor = "current_thread")]
async fn rows_cross_into_a_member_at_another_t_as_the_terms_they_name() {
    let pinned = format!("{LEDGER}@t:1");
    let pinned = pinned.as_str();
    // (name, vars, SPARQL WHERE, JSON-LD where); `M` is the member.
    type Crossing = (
        &'static str,
        &'static [&'static str],
        &'static str,
        JsonValue,
    );
    let crossings: Vec<Crossing> = vec![
        (
            "into a join in the scope, and out of it",
            &["?n", "?now", "?then"],
            "?s ex:name ?n . ?s ex:age ?now . GRAPH <M> { ?s ex:age ?then . ?s ex:team ?t }",
            json!([{"@id": "?s", "ex:name": "?n", "ex:age": "?now"},
                   ["graph", "M", {"@id": "?s", "ex:age": "?then", "ex:team": "?t"}]]),
        ),
        (
            "out of the scope into a join",
            &["?n", "?m"],
            "GRAPH <M> { ?s ex:name ?n . ?s ex:friend ?f } ?f ex:name ?m",
            json!([["graph", "M", {"@id": "?s", "ex:name": "?n", "ex:friend": "?f"}],
                   {"@id": "?f", "ex:name": "?m"}]),
        ),
        (
            "a value compared across the two times",
            &["?n"],
            "?s ex:name ?n . ?s ex:team ?now . GRAPH <M> { ?s ex:team ?then } FILTER(?now != ?then)",
            json!([{"@id": "?s", "ex:name": "?n", "ex:team": "?now"},
                   ["graph", "M", {"@id": "?s", "ex:team": "?then"}],
                   ["filter", "(!= ?now ?then)"]]),
        ),
        (
            "from one scope into another",
            &["?n", "?then", "?now"],
            "GRAPH <M> { ?s ex:name ?n . ?s ex:age ?then } GRAPH <D> { ?s ex:age ?now }",
            json!([["graph", "M", {"@id": "?s", "ex:name": "?n", "ex:age": "?then"}],
                   ["graph", "D", {"@id": "?s", "ex:age": "?now"}]]),
        ),
    ];
    // What each crossing answers, with the default graph at one time and the
    // member at the other.
    let expected = |name: &str, member_t: i64| -> Vec<Vec<&str>> {
        match (name, member_t) {
            ("into a join in the scope, and out of it", 1) => vec![
                vec!["Alice", "31", "30"],
                vec!["Bob", "25", "25"],
                vec!["Carol", "41", "41"],
            ],
            ("into a join in the scope, and out of it", _) => vec![
                vec!["Alice", "30", "31"],
                vec!["Bob", "25", "25"],
                vec!["Carol", "41", "41"],
            ],
            ("out of the scope into a join", 1) => vec![vec!["Alice", "Bob"], vec!["Bob", "Carol"]],
            // Dave, whom Alice now befriends, is not there at t=1.
            ("out of the scope into a join", _) => vec![vec!["Bob", "Carol"]],
            ("a value compared across the two times", _) => vec![vec!["Alice"]],
            ("from one scope into another", 1) => vec![
                vec!["Alice", "30", "31"],
                vec!["Bob", "25", "25"],
                vec!["Carol", "41", "41"],
            ],
            ("from one scope into another", _) => vec![
                vec!["Alice", "31", "30"],
                vec!["Bob", "25", "25"],
                vec!["Carol", "41", "41"],
            ],
            (other, _) => panic!("no expectation for {other}"),
        }
    };
    let mut wrong = Vec::new();
    for layout in LAYOUTS {
        let fluree = FlureeBuilder::memory().build_memory();
        seed(&fluree, LEDGER, layout).await;
        for (default, member, member_t) in [(LEDGER, pinned, 1), (pinned, LEDGER, 2)] {
            for (name, vars, sparql, jsonld) in &crossings {
                let want = expected(name, member_t);
                let spell = |text: &str| {
                    text.replace("<M>", &format!("<{member}>"))
                        .replace("<D>", &format!("<{default}>"))
                        .replace("\"M\"", &format!("\"{member}\""))
                        .replace("\"D\"", &format!("\"{default}\""))
                };
                let sparql = json!(format!(
                    "{PREFIXES} SELECT {} FROM <{default}> FROM NAMED <{member}> \
                     FROM NAMED <{default}> WHERE {{ {} }}",
                    vars.join(" "),
                    spell(sparql)
                ));
                let patterns: JsonValue =
                    serde_json::from_str(&spell(&jsonld.to_string())).expect("patterns");
                let jsonld = json!({
                    "@context": context(), "select": vars, "from": default,
                    "fromNamed": [member, default], "where": patterns
                });
                for (surface, query) in [(Surface::Sparql, &sparql), (Surface::JsonLd, &jsonld)] {
                    for (lane, got) in [
                        ("fast", cells(&fluree, query, vars).await),
                        ("generic", {
                            let _guard = FastPathsGuard;
                            set_fast_paths_disabled(true);
                            cells(&fluree, query, vars).await
                        }),
                    ] {
                        if got.as_ref().ok().map(Vec::as_slice) != Some(&owned(&want)[..]) {
                            wrong.push(format!(
                                "{layout:?}, member at t={member_t}, {name} ({surface:?}, {lane}):\n   \
                                 got {got:?}\n   want {want:?}"
                            ));
                        }
                    }
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

fn owned(rows: &[Vec<&str>]) -> Vec<Vec<String>> {
    rows.iter()
        .map(|row| row.iter().map(ToString::to_string).collect())
        .collect()
}

/// The rows of `query` as the plain values of `vars`, sorted.
async fn cells(
    fluree: &MemoryFluree,
    query: &JsonValue,
    vars: &[&str],
) -> Result<Vec<Vec<String>>, String> {
    let plain = |value: &JsonValue| match value {
        JsonValue::String(s) => s.clone(),
        other => other.to_string(),
    };
    let mut out: Vec<Vec<String>> = rows(fluree, query)
        .await?
        .iter()
        .map(|row| {
            let row: JsonValue = serde_json::from_str(row).expect("a row");
            match &row {
                JsonValue::Array(cells) => cells.iter().map(plain).collect(),
                // One selected variable is not wrapped in a row.
                JsonValue::String(_) | JsonValue::Number(_) => vec![plain(&row)],
                binding => vars
                    .iter()
                    .map(|v| plain(&binding[v.trim_start_matches('?')]["value"]))
                    .collect(),
            }
        })
        .collect();
    out.sort();
    Ok(out)
}
