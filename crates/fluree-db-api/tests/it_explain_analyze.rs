//! `EXPLAIN ANALYZE` measures the query that runs and does not change it.
//!
//! Over query shapes that take fast paths, count drains, joins, a subquery,
//! OPTIONAL, UNION, MINUS and EXISTS: the analyzed run returns the same rows
//! and stamps the same fast-path outcomes as the ordinary run, its root
//! reports the rows the query returned, and a subquery's body is measured as
//! the inner tree that ran.

#![cfg(feature = "native")]

use fluree_db_api::admin::ReindexOptions;
use fluree_db_api::{
    CommitOpts, Fluree, FlureeBuilder, GraphDb, IndexConfig, QueryExecutionOptions, TxnOpts,
};
use serde_json::{json, Value};

mod support;

const PREFIX: &str = "PREFIX ex: <http://example.org/ns/>\n";

fn data() -> String {
    let mut ttl = String::from("@prefix ex: <http://example.org/ns/> .\n");
    for c in ["US", "DE", "FR"] {
        ttl.push_str(&format!("ex:{c} a ex:Country .\n"));
    }
    for i in 0..60 {
        let c = ["US", "DE", "FR", "US"][i % 4];
        ttl.push_str(&format!(
            "ex:p{i} ex:country ex:{c} ; ex:size {} .\n",
            i % 7
        ));
        if i % 3 == 0 {
            ttl.push_str(&format!("ex:p{i} ex:label \"p{i}\" .\n"));
        }
    }
    ttl
}

fn queries() -> Vec<(&'static str, String)> {
    [
        (
            "count one predicate",
            "SELECT (COUNT(?s) AS ?n) WHERE { ?s ex:country ?c }",
        ),
        (
            "count a join",
            "SELECT (COUNT(*) AS ?n) WHERE { ?s ex:country ?c . ?s ex:size ?z }",
        ),
        (
            "group count over a join",
            "SELECT ?c (COUNT(?s) AS ?n) WHERE { ?s ex:country ?c . ?s ex:size ?z } GROUP BY ?c",
        ),
        (
            "grouped COUNT(*) over a join",
            "SELECT ?c (COUNT(*) AS ?n) WHERE { ?s ex:country ?c . ?s ex:size ?z } GROUP BY ?c",
        ),
        (
            "COUNT(*) over a filtered join",
            "SELECT (COUNT(*) AS ?n) WHERE { ?s ex:country ?c . ?s ex:size ?z FILTER(?z > 2) }",
        ),
        (
            "join with a filter",
            "SELECT ?s ?z WHERE { ?s ex:country ex:US . ?s ex:size ?z FILTER(?z > 2) }",
        ),
        (
            "subquery",
            "SELECT ?c ?n WHERE { ?c a ex:Country . \
             { SELECT ?c (COUNT(?s) AS ?n) WHERE { ?s ex:country ?c } GROUP BY ?c } }",
        ),
        (
            "optional",
            "SELECT ?s ?l WHERE { ?s ex:size 3 OPTIONAL { ?s ex:label ?l } }",
        ),
        (
            "union",
            "SELECT ?s WHERE { { ?s ex:size 1 } UNION { ?s ex:size 2 } }",
        ),
        (
            "minus",
            "SELECT ?s WHERE { ?s ex:country ex:DE MINUS { ?s ex:label ?l } }",
        ),
        (
            "exists",
            "SELECT ?s WHERE { ?s ex:country ex:FR FILTER EXISTS { ?s ex:label ?l } }",
        ),
        (
            "ordered top-k",
            "SELECT ?s ?z WHERE { ?s ex:size ?z } ORDER BY DESC(?z) ?s LIMIT 5",
        ),
    ]
    .into_iter()
    .map(|(name, q)| (name, format!("{PREFIX}{q}")))
    .collect()
}

async fn indexed(dir: &std::path::Path) -> (Fluree, GraphDb) {
    let fluree = FlureeBuilder::file(dir.to_string_lossy().to_string())
        .build()
        .expect("build Fluree");
    let id = "analyze:main";
    fluree.create_ledger(id).await.expect("create");
    let ledger = fluree.ledger(id).await.expect("ledger");
    fluree
        .insert_turtle_with_opts(
            ledger,
            &data(),
            TxnOpts::default(),
            CommitOpts::default(),
            &IndexConfig {
                reindex_min_bytes: usize::MAX,
                reindex_max_bytes: usize::MAX,
            },
            None,
        )
        .await
        .expect("insert");
    fluree
        .reindex(id, ReindexOptions::default())
        .await
        .expect("reindex");
    let db = fluree.db(id).await.expect("db");
    (fluree, db)
}

/// Every node of the report, depth first.
fn nodes(report: &Value) -> Vec<&Value> {
    fn walk<'a>(node: &'a Value, out: &mut Vec<&'a Value>) {
        out.push(node);
        for child in node["children"].as_array().into_iter().flatten() {
            walk(child, out);
        }
    }
    let mut out = Vec::new();
    for root in report["analyze"]["roots"].as_array().expect("roots") {
        walk(root, &mut out);
    }
    out
}

/// The fast-path outcomes stamped since `before`, sorted.
fn stamps(store: &support::span_capture::SpanStore, before: usize) -> Vec<(String, String)> {
    let mut out: Vec<_> = store.find_events("fast-path outcome")[before..]
        .iter()
        .map(|e| {
            (
                e.fields.get("site").cloned().unwrap_or_default(),
                e.fields.get("outcome").cloned().unwrap_or_default(),
            )
        })
        .collect();
    out.sort();
    out
}

#[tokio::test(flavor = "current_thread")]
async fn analyze_measures_the_query_that_runs_and_does_not_change_it() {
    let (store, _tracing) = support::span_capture::init_test_tracing();
    let dir = tempfile::tempdir().expect("tmpdir");
    let (fluree, db) = indexed(dir.path()).await;
    let mut failures = Vec::new();

    for (name, sparql) in queries() {
        let before = store.find_events("fast-path outcome").len();
        let plain = fluree.query(&db, sparql.as_str()).await.expect(name);
        let plain_stamps = stamps(&store, before);
        let plain_rows = plain.row_count();

        let before = store.find_events("fast-path outcome").len();
        let report = fluree
            .explain_analyze(&db, sparql.as_str(), QueryExecutionOptions::default())
            .await
            .unwrap_or_else(|e| panic!("{name}: {e}"));
        let analyzed_stamps = stamps(&store, before);

        if plain_stamps != analyzed_stamps {
            failures.push(format!(
                "{name}: stamps differ\n  plain    {plain_stamps:?}\n  analyzed {analyzed_stamps:?}"
            ));
        }
        let analyze = &report["analyze"];
        if analyze["rows"] != json!(plain_rows) {
            failures.push(format!(
                "{name}: analyzed {} rows, plain {plain_rows}",
                analyze["rows"]
            ));
        }
        let roots = analyze["roots"].as_array().expect("roots");
        if roots.len() != 1 || roots[0]["actual"]["rows"] != json!(plain_rows) {
            failures.push(format!("{name}: root rows {roots:?} vs {plain_rows}"));
        }
        if analyze["prepares"] != json!(1) {
            failures.push(format!("{name}: prepares {}", analyze["prepares"]));
        }
        // A stamp the run made is on a node, or on the prepare.
        let noted: usize = nodes(&report)
            .iter()
            .flat_map(|n| n["fast-paths"].as_array().into_iter().flatten())
            .chain(
                analyze["prepare-fast-paths"]
                    .as_array()
                    .into_iter()
                    .flatten(),
            )
            .map(|f| f["count"].as_u64().unwrap() as usize)
            .sum();
        if noted != analyzed_stamps.len() {
            failures.push(format!(
                "{name}: {noted} stamps on nodes, {} made",
                analyzed_stamps.len()
            ));
        }
        // A count drain the query is answered by still answers: the wrapper
        // forwards it rather than taking the trait's declining default.
        let drained = |kind: &str, field: &str| {
            nodes(&report)
                .iter()
                .any(|n| n["actual"][kind][field].as_u64().is_some_and(|v| v > 0))
        };
        let drain_answers = match name {
            "grouped COUNT(*) over a join" => drained("grouped-count-drains", "groups"),
            "COUNT(*) over a filtered join" => drained("count-drains", "answered"),
            _ => true,
        };
        if !drain_answers {
            failures.push(format!("{name}: no count drain answered"));
        }
        // Every executed node ran through its own calls.
        for node in nodes(&report) {
            if node["executed"] == json!(true)
                && node["actual"]["next-calls"] == json!(0)
                && node["actual"]["count-drains"].is_null()
                && node["actual"]["grouped-count-drains"].is_null()
            {
                failures.push(format!("{name}: {} opened but never pulled", node["op"]));
            }
        }
    }

    // The subquery's body is the inner tree that ran, under the subquery.
    let (_, sparql) = queries()
        .into_iter()
        .find(|(n, _)| *n == "subquery")
        .unwrap();
    let report = fluree
        .explain_analyze(&db, sparql.as_str(), QueryExecutionOptions::default())
        .await
        .expect("subquery");
    let all = nodes(&report);
    let subquery = all
        .iter()
        .find(|n| n["op"] == json!("SubqueryOperator"))
        .expect("a subquery node");
    let body: Vec<&Value> = subquery["children"]
        .as_array()
        .expect("subquery children")
        .iter()
        .filter(|c| c["edge"] == json!("runtime"))
        .collect();
    if body.len() != 1 || body[0]["executed"] != json!(true) {
        failures.push(format!("subquery body: {body:?}"));
    } else if body[0]["actual"]["rows"] != json!(3) {
        failures.push(format!("subquery body rows: {}", body[0]["actual"]["rows"]));
    }

    // JSON-LD runs through the same entry.
    let jsonld = json!({
        "@context": {"ex": "http://example.org/ns/"},
        "select": ["?s", "?z"],
        "where": [{"@id": "?s", "ex:country": {"@id": "ex:US"}, "ex:size": "?z"}]
    });
    let plain = fluree.query(&db, &jsonld).await.expect("jsonld");
    let report = fluree
        .explain_analyze(&db, &jsonld, QueryExecutionOptions::default())
        .await
        .expect("jsonld analyze");
    if report["analyze"]["rows"] != json!(plain.row_count()) {
        failures.push(format!(
            "jsonld: analyzed {} rows, plain {}",
            report["analyze"]["rows"],
            plain.row_count()
        ));
    }

    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

/// Every node in `tree` carrying the planner's step estimate, with the
/// estimate of the nearest such node below it along first children (the step
/// it joins onto).
fn estimate_chain(tree: &Value) -> Vec<(Value, Option<Value>)> {
    fn first_estimate_below(node: &Value) -> Option<Value> {
        let mut cur = node["children"].as_array()?.first()?;
        loop {
            let cur_node = if cur.get("node").is_some() {
                &cur["node"]
            } else {
                cur
            };
            if let Some(e) = cur_node["details"].get("estimate") {
                return Some(e.clone());
            }
            cur = cur_node["children"].as_array()?.first()?;
        }
    }
    fn walk(v: &Value, out: &mut Vec<(Value, Option<Value>)>) {
        match v {
            Value::Object(m) => {
                if let Some(e) = m.get("details").and_then(|d| d.get("estimate")) {
                    out.push((e.clone(), first_estimate_below(v)));
                }
                for x in m.values() {
                    walk(x, out);
                }
            }
            Value::Array(a) => a.iter().for_each(|x| walk(x, out)),
            _ => {}
        }
    }
    let mut out = Vec::new();
    walk(tree, &mut out);
    out
}

/// Both explain modes report the planner's running estimate on each join
/// step: rows in, the pattern's estimate, rows out, a step's rows in being
/// the rows out of the step it joins onto. Analyze pairs it with the rows
/// the step returned.
#[tokio::test(flavor = "current_thread")]
async fn both_explain_modes_report_the_planners_step_estimates() {
    let dir = tempfile::tempdir().expect("tmpdir");
    let (fluree, db) = indexed(dir.path()).await;
    let sparql = format!(
        "{PREFIX}SELECT ?c ?s ?l WHERE {{ ?c a ex:Country . ?s ex:country ?c . ?s ex:label ?l }}"
    );
    let plan = fluree.explain_sparql(&db, &sparql).await.expect("explain");
    let report = fluree
        .explain_analyze(&db, sparql.as_str(), QueryExecutionOptions::default())
        .await
        .expect("analyze");
    for (mode, tree) in [("explain", &plan), ("analyze", &report)] {
        let chain = estimate_chain(tree);
        assert!(
            chain.len() >= 2,
            "{mode}: steps with estimates: {chain:?}\n{tree}"
        );
        for (estimate, below) in &chain {
            let input = estimate["input-rows"].as_u64().expect("input-rows");
            let pattern = estimate["pattern-rows"].as_f64().expect("pattern-rows");
            let output = estimate["output-rows"].as_u64().expect("output-rows");
            assert!(
                (output as f64 - input as f64 * pattern).abs() <= 1.0,
                "{mode}: {estimate}"
            );
            if let Some(below) = below {
                assert_eq!(
                    input,
                    below["output-rows"].as_u64().unwrap(),
                    "{mode}: {estimate} on {below}"
                );
            }
        }
    }
    // Analyze: the step that drives the chain enters with one row, and every
    // step with an estimate reports the rows it returned beside it.
    let measured: Vec<&Value> = nodes(&report)
        .into_iter()
        .filter(|n| n["details"].get("estimate").is_some())
        .collect();
    assert!(
        measured
            .iter()
            .any(|n| n["details"]["estimate"]["input-rows"] == json!(1)),
        "{report}"
    );
    for n in &measured {
        assert_eq!(n["executed"], json!(true), "{n}");
        assert!(n["actual"]["rows"].as_u64().is_some(), "{n}");
    }
}

/// Two correlated EXISTS in one filter build two inner trees per row; each is
/// its own node, though their roots are the same operator, and a clause
/// rebuilt per row stays one node.
#[tokio::test(flavor = "current_thread")]
async fn two_exists_clauses_in_one_filter_are_two_nodes() {
    let dir = tempfile::tempdir().expect("tmpdir");
    let (fluree, db) = indexed(dir.path()).await;
    let sparql = format!(
        "{PREFIX}SELECT ?s WHERE {{ ?s ex:country ?c \
         FILTER(EXISTS {{ ?s ex:size 2 }} || EXISTS {{ ?s ex:size 3 }}) }}"
    );
    let plain = fluree.query(&db, sparql.as_str()).await.expect("query");
    let report = fluree
        .explain_analyze(&db, sparql.as_str(), QueryExecutionOptions::default())
        .await
        .expect("analyze");
    assert_eq!(report["analyze"]["rows"], json!(plain.row_count()));
    let runtime_children = |n: &Value| -> Vec<Value> {
        n["children"]
            .as_array()
            .into_iter()
            .flatten()
            .filter(|c| c["edge"] == json!("runtime"))
            .cloned()
            .collect()
    };
    let parent = nodes(&report)
        .into_iter()
        .find(|n| !runtime_children(n).is_empty())
        .unwrap_or_else(|| panic!("no inner trees measured: {report}"));
    let clauses = runtime_children(parent);
    assert_eq!(clauses.len(), 2, "{parent}");
    assert_ne!(clauses[0]["details"], clauses[1]["details"], "{parent}");
    for clause in &clauses {
        // One per row of the filter's input: 60 subjects with a country.
        assert_eq!(clause["instances"], json!(60), "{clause}");
    }
}
