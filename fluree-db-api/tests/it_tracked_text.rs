//! `execute_tracked_string`: a tracked query's answer in a text format (CSV,
//! TSV, SPARQL Results XML, Turtle, N-Triples, RDF/XML, TriG, N-Quads, or a
//! JSON format), byte for byte as `execute_formatted_string` writes it, with
//! the tally beside it. A text format has no envelope to carry the tally, and
//! before this terminal a caller asking for one could not learn whether a
//! reasoning budget had cut the answer short (#2569).

use crate::support;
use fluree_db_api::{
    ApiError, DataSetDb, FlureeBuilder, FormatError, FormatterConfig, GovernanceOptions,
    QueryExecutionOptions, TrackedText,
};
use serde_json::{json, Value as JsonValue};

const LEDGER: &str = "it/tracked-text:main";

/// Four people, three of whom earn enough for the stored rule to derive
/// `ex:HighEarner`: a budget of one fact caps the run.
const DATA: &str = r#"
@prefix ex: <http://example.org/> .
@prefix f: <https://ns.flur.ee/db#> .
ex:p0 ex:name "P0" ; ex:salary 150000 .
ex:p1 ex:name "P1" ; ex:salary 250000 .
ex:p2 ex:name "P2" ; ex:salary 300000 .
ex:p3 ex:name "P3, \"quoted\"" ; ex:salary 400000 .
ex:highEarnerRule f:rule """PREFIX ex: <http://example.org/>
    CONSTRUCT { ?p a ex:HighEarner } WHERE { ?p ex:salary ?s FILTER(?s > 200000) }"""^^f:sparql .
"#;

const PREFIX: &str = "PREFIX ex: <http://example.org/> ";

async fn seeded() -> fluree_db_api::Fluree {
    let fluree = FlureeBuilder::memory().build_memory();
    fluree.create_ledger(LEDGER).await.expect("create");
    fluree
        .graph(LEDGER)
        .transact()
        .insert_turtle(DATA)
        .commit()
        .await
        .expect("insert");
    fluree
}

fn ctx() -> JsonValue {
    json!({"ex": "http://example.org/"})
}

/// Every text format, with a query of the form it serializes: a solution
/// table for CSV, TSV, SPARQL Results XML and the JSON formats, a graph for
/// the graph text formats.
fn sparql_cases() -> Vec<(&'static str, String, FormatterConfig)> {
    let select =
        format!("{PREFIX}SELECT ?s ?n ?y WHERE {{ ?s ex:name ?n ; ex:salary ?y }} ORDER BY ?n");
    let construct = format!("{PREFIX}CONSTRUCT {{ ?s ex:earns ?y }} WHERE {{ ?s ex:salary ?y }}");
    vec![
        ("csv", select.clone(), FormatterConfig::csv()),
        ("tsv", select.clone(), FormatterConfig::tsv()),
        ("sparql-xml", select.clone(), FormatterConfig::sparql_xml()),
        (
            "sparql-json",
            select.clone(),
            FormatterConfig::sparql_json(),
        ),
        (
            "sparql-json pretty",
            select,
            FormatterConfig::sparql_json().with_pretty(),
        ),
        ("turtle", construct.clone(), FormatterConfig::turtle()),
        ("n-triples", construct.clone(), FormatterConfig::ntriples()),
        ("rdf-xml", construct.clone(), FormatterConfig::rdf_xml()),
        ("trig", construct.clone(), FormatterConfig::trig()),
        ("n-quads", construct.clone(), FormatterConfig::nquads()),
        ("construct json-ld", construct, FormatterConfig::jsonld()),
    ]
}

/// The JSON-LD twins of the solution-table cases.
fn jsonld_cases() -> Vec<(&'static str, JsonValue, FormatterConfig)> {
    let select = json!({
        "@context": ctx(),
        "select": ["?s", "?n", "?y"],
        "where": {"@id": "?s", "ex:name": "?n", "ex:salary": "?y"},
        "orderBy": "?n"
    });
    vec![
        ("csv", select.clone(), FormatterConfig::csv()),
        ("tsv", select.clone(), FormatterConfig::tsv()),
        ("sparql-xml", select.clone(), FormatterConfig::sparql_xml()),
        ("jsonld", select, FormatterConfig::jsonld()),
    ]
}

/// The tally a tracked run reports: what `track_all` asks for.
fn assert_tallied(tracked: &TrackedText, what: &str) {
    let tally = tracked
        .tally()
        .unwrap_or_else(|| panic!("{what}: no tally"));
    assert!(tally.fuel.is_some_and(|f| f >= 1.0), "{what}: {tally:?}");
    assert!(tally.time.is_some(), "{what}: {tally:?}");
}

/// On every builder the tracked text is the untracked text, byte for byte,
/// in every format, from both query languages, with the tally beside it.
#[tokio::test]
async fn tracked_text_is_the_untracked_text_on_every_builder() {
    let fluree = seeded().await;
    let view = support::graphdb_from_ledger(&fluree.ledger(LEDGER).await.unwrap());
    let dataset = DataSetDb::new().with_default(view.clone());

    for (name, sparql, config) in sparql_cases() {
        // A single view.
        let untracked = view
            .query(&fluree)
            .sparql(&sparql)
            .format(config.clone())
            .execute_formatted_string()
            .await
            .expect(name);
        assert!(!untracked.is_empty(), "{name}");
        let tracked = view
            .query(&fluree)
            .sparql(&sparql)
            .format(config.clone())
            .track_all()
            .execute_tracked_string()
            .await
            .expect(name);
        assert_eq!(tracked.text(), untracked, "view sparql {name}");
        assert_tallied(&tracked, name);

        // A dataset.
        let untracked = dataset
            .query(&fluree)
            .sparql(&sparql)
            .format(config.clone())
            .execute_formatted_string()
            .await
            .expect(name);
        let tracked = dataset
            .query(&fluree)
            .sparql(&sparql)
            .format(config.clone())
            .track_all()
            .execute_tracked_string()
            .await
            .expect(name);
        assert_eq!(tracked.text(), untracked, "dataset sparql {name}");
        assert_tallied(&tracked, name);

        // FROM-driven.
        let from = sparql.replacen(" WHERE", &format!(" FROM <{LEDGER}> WHERE"), 1);
        let untracked = fluree
            .query_from()
            .sparql(&from)
            .format(config.clone())
            .execute_formatted_string()
            .await
            .expect(name);
        let tracked = fluree
            .query_from()
            .sparql(&from)
            .format(config.clone())
            .track_all()
            .execute_tracked_string()
            .await
            .expect(name);
        assert_eq!(tracked.text(), untracked, "from sparql {name}");
        assert_tallied(&tracked, name);
    }

    for (name, query, config) in jsonld_cases() {
        let untracked = view
            .query(&fluree)
            .jsonld(&query)
            .format(config.clone())
            .execute_formatted_string()
            .await
            .expect(name);
        let tracked = view
            .query(&fluree)
            .jsonld(&query)
            .format(config.clone())
            .track_all()
            .execute_tracked_string()
            .await
            .expect(name);
        assert_eq!(tracked.text(), untracked, "view jsonld {name}");
        assert_tallied(&tracked, name);

        let untracked = dataset
            .query(&fluree)
            .jsonld(&query)
            .format(config.clone())
            .execute_formatted_string()
            .await
            .expect(name);
        let tracked = dataset
            .query(&fluree)
            .jsonld(&query)
            .format(config.clone())
            .track_all()
            .execute_tracked_string()
            .await
            .expect(name);
        assert_eq!(tracked.text(), untracked, "dataset jsonld {name}");
        assert_tallied(&tracked, name);

        // FROM-driven, tracked through the query's own `opts.meta`.
        let mut from = query.clone();
        from["from"] = json!(LEDGER);
        let untracked = fluree
            .query_from()
            .jsonld(&from)
            .format(config.clone())
            .execute_formatted_string()
            .await
            .expect(name);
        from["opts"] = json!({"meta": true});
        let tracked = fluree
            .query_from()
            .jsonld(&from)
            .format(config.clone())
            .execute_tracked_string()
            .await
            .expect(name);
        assert_eq!(tracked.text(), untracked, "from jsonld {name}");
        assert_tallied(&tracked, name);
    }
}

/// A reasoning run its budget capped says so beside a text answer, on every
/// builder and in both languages: the case the issue is about. The same
/// query without the budget runs to the end and says that.
#[tokio::test]
async fn a_capped_reasoning_run_is_reported_beside_a_text_answer() {
    let fluree = seeded().await;
    let view = support::graphdb_from_ledger(&fluree.ledger(LEDGER).await.unwrap());
    let dataset = DataSetDb::new().with_default(view.clone());
    let capped = |tracked: &TrackedText| {
        tracked
            .tally()
            .and_then(|t| t.reasoning.as_ref())
            .map(|r| r.capped)
    };

    let jsonld = |budget: bool| {
        let mut q = json!({
            "@context": ctx(),
            "select": ["?n"],
            "where": {"@id": "?p", "@type": "ex:HighEarner", "ex:name": "?n"},
            "reasoning": "datalog"
        });
        if budget {
            q["reasoningBudget"] = json!({"maxFacts": 1});
        }
        q
    };
    for budget in [true, false] {
        let tracked = view
            .query(&fluree)
            .jsonld(&jsonld(budget))
            .format(FormatterConfig::csv())
            .track_all()
            .execute_tracked_string()
            .await
            .expect("view csv");
        assert_eq!(capped(&tracked), Some(budget), "view csv: {tracked:?}");
        let tracked = dataset
            .query(&fluree)
            .jsonld(&jsonld(budget))
            .format(FormatterConfig::tsv())
            .track_all()
            .execute_tracked_string()
            .await
            .expect("dataset tsv");
        assert_eq!(capped(&tracked), Some(budget), "dataset tsv: {tracked:?}");
        let mut from = jsonld(budget);
        from["from"] = json!(LEDGER);
        from["opts"] = json!({"meta": true});
        let tracked = fluree
            .query_from()
            .jsonld(&from)
            .format(FormatterConfig::sparql_xml())
            .execute_tracked_string()
            .await
            .expect("from xml");
        assert_eq!(capped(&tracked), Some(budget), "from xml: {tracked:?}");
    }

    let sparql = |budget: bool, from: &str| {
        let pragma = if budget {
            "# PRAGMA reasoning-max-facts: 1\n"
        } else {
            ""
        };
        format!(
            "# PRAGMA reasoning: datalog\n{pragma}{PREFIX}\
             CONSTRUCT {{ ?p a ex:HighEarner }} {from}WHERE {{ ?p a ex:HighEarner }}"
        )
    };
    for budget in [true, false] {
        let tracked = view
            .query(&fluree)
            .sparql(&sparql(budget, ""))
            .format(FormatterConfig::turtle())
            .track_all()
            .execute_tracked_string()
            .await
            .expect("view turtle");
        assert_eq!(capped(&tracked), Some(budget), "view turtle: {tracked:?}");
        let tracked = dataset
            .query(&fluree)
            .sparql(&sparql(budget, ""))
            .format(FormatterConfig::ntriples())
            .track_all()
            .execute_tracked_string()
            .await
            .expect("dataset n-triples");
        assert_eq!(
            capped(&tracked),
            Some(budget),
            "dataset n-triples: {tracked:?}"
        );
        if !budget {
            assert_eq!(
                tracked.text().lines().count(),
                3,
                "the complete run derives all three: {}",
                tracked.text()
            );
        }
        let tracked = fluree
            .query_from()
            .sparql(&sparql(budget, &format!("FROM <{LEDGER}> ")))
            .format(FormatterConfig::rdf_xml())
            .track_all()
            .execute_tracked_string()
            .await
            .expect("from rdf-xml");
        assert_eq!(capped(&tracked), Some(budget), "from rdf-xml: {tracked:?}");
    }
}

/// A caller under a non-root view policy is shown the trimmed reasoning
/// tally beside a text answer, as beside a JSON one: whether the run was
/// capped, its time, the rule set's digest and the data it read, and
/// nothing that names the rules or counts the closure.
#[tokio::test]
async fn a_restricted_caller_is_shown_the_trimmed_reasoning_tally() {
    let fluree = seeded().await;
    let policy = json!([{
        "@id": "ex:readNames",
        "f:onProperty": [{"@id": "http://example.org/name"}],
        "f:action": "f:view",
        "f:allow": true
    }]);
    let sparql = format!(
        "# PRAGMA reasoning: datalog\n{PREFIX}\
         SELECT ?n FROM <{LEDGER}> WHERE {{ ?p a ex:HighEarner ; ex:name ?n }}"
    );
    let jsonld = json!({
        "@context": ctx(),
        "from": LEDGER,
        "select": ["?n"],
        "where": {"@id": "?p", "@type": "ex:HighEarner", "ex:name": "?n"},
        "reasoning": "datalog",
        "opts": {"meta": true, "policy": policy, "default-allow": false}
    });
    let sparql_answer = fluree
        .query_from()
        .sparql(&sparql)
        .connection_opts(GovernanceOptions {
            policy: Some(policy.clone()),
            default_allow: Some(false),
            ..Default::default()
        })
        .format(FormatterConfig::csv())
        .track_all()
        .execute_tracked_string()
        .await
        .expect("sparql");
    let jsonld_answer = fluree
        .query_from()
        .jsonld(&jsonld)
        .format(FormatterConfig::tsv())
        .execute_tracked_string()
        .await
        .expect("jsonld");
    for (answer, surface) in [(sparql_answer, "SPARQL"), (jsonld_answer, "JSON-LD")] {
        let reasoning = answer
            .tally()
            .and_then(|t| t.reasoning.as_ref())
            .unwrap_or_else(|| panic!("{surface}: a reasoning tally: {answer:?}"));
        let shown = serde_json::to_value(reasoning).unwrap();
        let mut keys: Vec<&str> = shown
            .as_object()
            .unwrap()
            .keys()
            .map(String::as_str)
            .collect();
        keys.sort_unstable();
        assert_eq!(
            keys,
            ["capped", "data", "duration_ms", "rule_set"],
            "{surface}: nothing else is shown: {shown}"
        );
        assert!(!reasoning.capped, "{surface}");
    }
}

/// The tracked JSON terminals write a CONSTRUCT as JSON-LD whatever format
/// was asked for: the default SPARQL Results JSON, and CSV or TSV too, which
/// the formatter refuses to build a value for. The text terminal writes the
/// format asked for. The one rule all the tracked paths share.
#[tokio::test]
async fn tracked_json_writes_a_construct_as_jsonld() {
    let fluree = seeded().await;
    let view = support::graphdb_from_ledger(&fluree.ledger(LEDGER).await.unwrap());
    let construct = format!("{PREFIX}CONSTRUCT {{ ?s ex:earns ?y }} WHERE {{ ?s ex:salary ?y }}");
    let jsonld = view
        .query(&fluree)
        .sparql(&construct)
        .format(FormatterConfig::jsonld())
        .execute_formatted()
        .await
        .unwrap();
    for config in [
        None,
        Some(FormatterConfig::sparql_json()),
        Some(FormatterConfig::csv()),
        Some(FormatterConfig::tsv()),
    ] {
        let builder = || {
            let b = view.query(&fluree).sparql(&construct).track_all();
            match &config {
                Some(c) => b.format(c.clone()),
                None => b,
            }
        };
        let tree = builder().execute_tracked().await.unwrap();
        assert_eq!(tree.result, jsonld, "{config:?}");
        let text = builder().execute_tracked_json().await.unwrap();
        assert_eq!(
            text.result(),
            serde_json::to_string(&jsonld).unwrap(),
            "{config:?}"
        );
    }
}

/// A tracked text answer is held to the response-size limit as the untracked
/// one is, and reports it with its own type. A limit of 0 is no limit.
#[tokio::test]
async fn a_tracked_text_answer_is_held_to_the_response_size_limit() {
    let fluree = seeded().await;
    let view = support::graphdb_from_ledger(&fluree.ledger(LEDGER).await.unwrap());
    for (name, sparql, config) in sparql_cases() {
        let fits = view
            .query(&fluree)
            .sparql(&sparql)
            .format(config.clone())
            .execute_formatted_string()
            .await
            .expect(name);
        for (max, passes) in [(fits.len(), true), (fits.len() - 1, false), (0, true)] {
            let tracked = view
                .query(&fluree)
                .sparql(&sparql)
                .format(config.clone())
                .track_all()
                .execution_options(QueryExecutionOptions::new().with_max_response_bytes(max))
                .execute_tracked_string()
                .await;
            match (tracked, passes) {
                (Ok(tracked), true) => assert_eq!(tracked.text(), fits, "{name}"),
                (Err(err), false) => {
                    assert!(
                        matches!(&err, ApiError::Format(FormatError::ResponseTooLarge { limit }) if *limit == max),
                        "{name}: {err:?}"
                    );
                    assert_eq!(err.error_type(), "err:db/ResponseTooLarge", "{name}");
                }
                (other, _) => panic!("{name} at {max} bytes: {other:?}"),
            }
        }
    }
}
