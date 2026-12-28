//! An IRI constant on a templated object (`?s ex:account <.../account/42>`) is
//! reversed through the template into filters on the template's columns, pushed
//! into the table scan. The push may only skip rows that do not mint the
//! constant: every query must answer as the plan that pushes nothing does, for
//! constants the template mints and for constants that only look like it.
//!
//! The source is the committed local Iceberg table `sets.keys`
//! (`scripts/local/write_local_iceberg_table.py`): one column of each type an
//! object template can name, holding the values that stress the reversal, in
//! two files. Its `id`, the subject's only column, repeats, and no key is
//! declared, so a star over it is separate scans joined on the subject.
//!
//! The oracle for `?s <p> <c>` is `?s <p> ?o`, which pushes nothing, filtered
//! here to the rows whose object is exactly `<c>`. The constants are every
//! object any predicate mints, and mutations of each one: other spellings of
//! the number, other escapings, another case, a longer or shorter path.
//!
//! Own binary: it sets `FLUREE_ICEBERG_LOCAL_ROOTS` and reads scan spans.

#![cfg(all(feature = "iceberg", feature = "native"))]

#[path = "support/span_capture.rs"]
mod span_capture;

use std::collections::{BTreeMap, BTreeSet};

use fluree_db_api::{Fluree, FlureeBuilder, GovernanceOptions, R2rmlCreateConfig};
use serde_json::{json, Value};

const EX: &str = "http://example.org/";
const F: &str = "https://ns.flur.ee/db#";
const SOURCE: &str = "iri-constants";

/// Each predicate of the mapping, and its object templates.
const PREDICATES: [(&str, &[&str]); 18] = [
    ("i32", &["k/i32/{i32}"]),
    ("i64", &["k/i64/{i64}"]),
    ("seq", &["k/seq/{seq}"]),
    ("dec0", &["k/dec0/{dec0}"]),
    ("dec2", &["k/dec2/{dec2}"]),
    ("text", &["k/text/{text}"]),
    ("suffix", &["k/suffix/{text}/end"]),
    ("pair", &["k/pair/{c}/{a}"]),
    ("mixed", &["k/{a}/mixed/{text}"]),
    ("twice", &["k/twice/{i64}/{i64}"]),
    // No exact filter for the column's type.
    ("f64", &["k/f64/{f64}"]),
    ("flag", &["k/flag/{flag}"]),
    ("day", &["k/day/{day}"]),
    ("ts", &["k/ts/{ts}"]),
    // Not reversible: a separator a value can hold, none, and one that starts
    // like an escape.
    ("soft", &["k/soft/{c}-{seq}"]),
    ("adjacent", &["k/adjacent/{c}{seq}"]),
    ("pct", &["k/pct/{c}%2F{seq}"]),
    // Two object maps: a row can match through either, and `k/multi/plain/`
    // reads as text the first does not mint it from.
    ("multi", &["k/multi/{text}", "k/multi/{text}/"]),
];

/// The mapping: the rows of `sets.keys`, and a second map over the same table
/// minting `ex:text` from another column, on the first one's subjects
/// (`overlap`) or on its own.
fn mapping(overlap: bool) -> String {
    let mut poms = String::new();
    for (pred, templates) in PREDICATES {
        for template in templates {
            poms.push_str(&format!(
                "        rr:predicateObjectMap [ rr:predicate ex:{pred} ; \
                 rr:objectMap [ rr:template \"{EX}{template}\" ; rr:termType rr:IRI ] ] ;\n"
            ));
        }
    }
    let other = if overlap { "row" } else { "other" };
    format!(
        r#"
    @prefix rr: <http://www.w3.org/ns/r2rml#> .
    @prefix ex: <{EX}> .

    <{EX}mapping#Row>
        a rr:TriplesMap ;
        rr:logicalTable [ rr:tableName "sets.keys" ] ;
        rr:subjectMap [ rr:template "{EX}row/{{id}}" ; rr:class ex:Row ] ;
{poms}        rr:predicateObjectMap [ rr:predicate ex:label ; rr:objectMap [ rr:column "label" ] ] .

    <{EX}mapping#Other>
        a rr:TriplesMap ;
        rr:logicalTable [ rr:tableName "sets.keys" ] ;
        rr:subjectMap [ rr:template "{EX}{other}/{{a}}" ; rr:class ex:Other ] ;
        rr:predicateObjectMap [ rr:predicate ex:text ;
            rr:objectMap [ rr:template "{EX}k/text/{{c}}" ; rr:termType rr:IRI ] ] .
"#
    )
}

async fn source(overlap: bool) -> Fluree {
    // SAFETY: set before any storage or scan is built; every test in this
    // binary sets the same value.
    std::env::set_var(
        "FLUREE_ICEBERG_LOCAL_ROOTS",
        format!("{}/tests/fixtures/iceberg", env!("CARGO_MANIFEST_DIR")),
    );
    let fluree = FlureeBuilder::memory().build_memory();
    let root = format!(
        "file://{}/tests/fixtures/iceberg/sets",
        env!("CARGO_MANIFEST_DIR")
    );
    fluree
        .create_r2rml_graph_source(
            R2rmlCreateConfig::new_direct(SOURCE, &root, mapping(overlap))
                .with_mapping_media_type("text/turtle"),
        )
        .await
        .expect("create graph source");
    fluree
}

/// A view policy on one class or property of the mapping.
fn deny(id: &str, target: Value) -> Value {
    let mut policy = json!({
        "@id": format!("{EX}{id}"),
        "@type": format!("{F}AccessPolicy"),
        format!("{F}action"): { "@id": format!("{F}view") },
        format!("{F}allow"): false,
    });
    policy
        .as_object_mut()
        .unwrap()
        .extend(target.as_object().unwrap().clone());
    policy
}

/// The policies a pass runs under; `None` is an ungoverned query.
type Policies = Option<Vec<Value>>;

async fn run_sparql(fluree: &Fluree, policies: &Policies, select: &str, body: &str) -> Vec<String> {
    let sparql = format!("SELECT {select} FROM <{SOURCE}:main> WHERE {{ {body} }}");
    let mut query = fluree.query_from().sparql(&sparql);
    if let Some(policies) = policies {
        query = query.connection_opts(GovernanceOptions {
            policy: Some(json!(policies)),
            default_allow: Some(true),
            ..GovernanceOptions::default()
        });
    }
    let result = query.execute_formatted().await;
    let result = result.unwrap_or_else(|e| panic!("{sparql}: {e}"));
    let vars: Vec<&str> = select
        .split_whitespace()
        .map(|v| v.trim_start_matches('?'))
        .collect();
    let mut rows: Vec<String> = result["results"]["bindings"]
        .as_array()
        .unwrap_or_else(|| panic!("not a result: {result}"))
        .iter()
        .map(|row| {
            vars.iter()
                .map(|v| row[*v]["value"].as_str().unwrap_or_default())
                .collect::<Vec<_>>()
                .join(" | ")
        })
        .collect();
    rows.sort();
    rows
}

async fn run_jsonld(
    fluree: &Fluree,
    policies: &Policies,
    select: &[&str],
    body: Value,
) -> Vec<String> {
    let mut q = json!({ "from": format!("{SOURCE}:main"), "select": select, "where": body });
    if let Some(policies) = policies {
        q["opts"] = json!({ "policy": policies, "default-allow": true });
    }
    let result = fluree.query_from().jsonld(&q).execute_formatted().await;
    let result = result.unwrap_or_else(|e| panic!("{q}: {e}"));
    let text = |v: &Value| match v {
        Value::String(s) => s.clone(),
        Value::Object(o) => o["@id"].as_str().expect("an IRI").to_string(),
        other => panic!("not a term: {other}"),
    };
    let mut rows: Vec<String> = result
        .as_array()
        .unwrap_or_else(|| panic!("not a result: {result}"))
        .iter()
        .map(|row| match row {
            Value::Array(cells) => cells.iter().map(text).collect::<Vec<_>>().join(" | "),
            cell => text(cell),
        })
        .collect();
    rows.sort();
    rows
}

/// Spellings near `iri` that the template minting it may or may not mint.
fn mutations(iri: &str) -> BTreeSet<String> {
    let mut out = BTreeSet::from([iri.to_string()]);
    let (head, tail) = iri.rsplit_once('/').unwrap();
    let mut add = |tail: &str| {
        out.insert(format!("{head}/{tail}"));
    };
    for prefix in ["0", "00", "+", "-", "%20", "%30"] {
        add(&format!("{prefix}{tail}"));
    }
    for suffix in [
        ".0", ".00", "0", "/", "/1", "%20", "%", "%4", "%zz", "-1", "#x", "\u{e9}",
    ] {
        add(&format!("{tail}{suffix}"));
    }
    add("");
    add(&tail.to_lowercase());
    add(&tail.to_uppercase());
    add(tail.strip_prefix('0').unwrap_or(tail));
    if let Some(first) = tail.chars().next().filter(char::is_ascii) {
        // The same text, escaped where the template would not escape it.
        add(&format!("%{:02X}{}", first as u32, &tail[1..]));
        add(&tail[1..]);
    }
    // Escapes decoded, and spelled in lower case.
    add(&tail.replace("%2F", "/"));
    add(&tail.replace("%2F", "%2f"));
    add(&tail.replace("%20", " "));
    add(&tail.replace("%25", "%"));
    add(&tail.replace("%C3%A9", "\u{e9}"));
    out.insert(format!("{head}x/{tail}"));
    out.insert(iri.replace("/k/", "/K/"));
    out
}

/// Whether `iri` can be written between `<` and `>` in SPARQL.
fn is_sparql_iriref(iri: &str) -> bool {
    !iri.chars().any(|c| c <= ' ' || "<>\"{}|^`\\".contains(c))
}

/// The constants `pred` is asked for: its own objects, every other mutation of
/// each one where its template holds numbers or text a spelling can vary (of
/// two otherwise), and one object of each other predicate.
fn constants(objects: &BTreeMap<&str, BTreeSet<String>>, pred: &str) -> BTreeSet<String> {
    let mut out = objects[pred].clone();
    let varied = matches!(pred, "i64" | "dec0" | "dec2" | "text" | "pair");
    let take = if varied { usize::MAX } else { 2 };
    let mutated = objects[pred].iter().take(take).flat_map(|o| mutations(o));
    out.extend(mutated.step_by(2));
    out.extend(objects.values().filter_map(|o| o.first().cloned()));
    out
}

/// `?s <p> ?o` for each predicate, the plan that pushes nothing.
async fn unpushed(
    fluree: &Fluree,
    policies: &Policies,
) -> BTreeMap<&'static str, Vec<(String, String)>> {
    let mut pairs = BTreeMap::new();
    for (pred, _) in PREDICATES {
        let rows = run_sparql(fluree, policies, "?s ?o", &format!("?s <{EX}{pred}> ?o")).await;
        let rows: Vec<(String, String)> = rows
            .into_iter()
            .map(|row| {
                let (s, o) = row.split_once(" | ").unwrap();
                (s.to_string(), o.to_string())
            })
            .collect();
        pairs.insert(pred, rows);
    }
    pairs
}

/// Ask every predicate for its constants (every `step`th), alone and in a star
/// with `ex:label`, in JSON-LD and in SPARQL (where the constant can be written
/// there), and describe each answer that differs from the one computed from the
/// unpushed plan. Returns `(checked, matched, wrong)`.
async fn check(fluree: &Fluree, policies: &Policies, step: usize) -> (usize, usize, Vec<String>) {
    let pairs = unpushed(fluree, policies).await;
    let labels = run_sparql(fluree, policies, "?s ?l", &format!("?s <{EX}label> ?l")).await;
    let objects: BTreeMap<&str, BTreeSet<String>> = pairs
        .iter()
        .map(|(pred, rows)| (*pred, rows.iter().map(|(_, o)| o.clone()).collect()))
        .collect();
    let (mut checked, mut matched, mut wrong) = (0, 0, Vec::new());
    for (pred, rows) in &pairs {
        let p = format!("{EX}{pred}");
        for c in constants(&objects, pred).into_iter().step_by(step) {
            // A subject holding the constant once is one solution.
            let subjects: BTreeSet<&String> = rows
                .iter()
                .filter(|(_, o)| *o == c)
                .map(|(s, _)| s)
                .collect();
            let want: Vec<String> = subjects.iter().map(|s| (*s).clone()).collect();
            // The graph pairs the subject's constant with each of its labels,
            // whichever rows hold them.
            let mut want_star: Vec<String> = labels
                .iter()
                .filter(|row| {
                    let (s, _) = row.split_once(" | ").unwrap();
                    subjects.contains(&s.to_string())
                })
                .cloned()
                .collect();
            want_star.sort();
            checked += 1;
            matched += usize::from(!want.is_empty());

            // Both shapes on both surfaces: they share the IR, and a lowering
            // that differs would show here.
            let label = format!("{EX}label");
            let mut got = vec![
                (
                    "JSON-LD",
                    run_jsonld(
                        fluree,
                        policies,
                        &["?s"],
                        json!({ "@id": "?s", &p: { "@id": c } }),
                    )
                    .await,
                    &want,
                ),
                (
                    "JSON-LD star",
                    run_jsonld(
                        fluree,
                        policies,
                        &["?s", "?l"],
                        json!({ "@id": "?s", &label: "?l", &p: { "@id": c } }),
                    )
                    .await,
                    &want_star,
                ),
            ];
            if is_sparql_iriref(&c) {
                let body = format!("?s <{p}> <{c}>");
                got.push((
                    "SPARQL",
                    run_sparql(fluree, policies, "?s", &body).await,
                    &want,
                ));
                let body = format!("?s <{label}> ?l ; <{p}> <{c}>");
                got.push((
                    "SPARQL star",
                    run_sparql(fluree, policies, "?s ?l", &body).await,
                    &want_star,
                ));
            }
            for (surface, got, want) in got {
                if got != *want {
                    wrong.push(format!(
                        "{surface} ?s ex:{pred} <{c}>: {got:?}, want {want:?}"
                    ));
                }
            }
        }
    }
    (checked, matched, wrong)
}

#[tokio::test(flavor = "multi_thread")]
async fn an_iri_constant_answers_as_the_unpushed_plan() {
    let fluree = source(true).await;
    let (checked, matched, wrong) = check(&fluree, &None, 1).await;
    assert!(
        wrong.is_empty(),
        "{} wrong:\n{}",
        wrong.len(),
        wrong.join("\n")
    );
    // The constants cover both answers.
    assert!(matched > 200, "{matched} of {checked} match a row");
    assert!(
        checked - matched > 500,
        "{matched} of {checked} match a row"
    );
}

/// Under a view policy that hides a class, a predicate or a subject, a pushed
/// scan shows what the unpushed one does.
#[tokio::test(flavor = "multi_thread")]
async fn a_governed_iri_constant_answers_as_the_unpushed_plan() {
    let fluree = source(false).await;
    let open = unpushed(&fluree, &None).await;
    for policy in [
        deny(
            "p-class",
            json!({ format!("{F}onClass"): [{ "@id": format!("{EX}Other") }] }),
        ),
        deny(
            "p-prop",
            json!({ format!("{F}onProperty"): [{ "@id": format!("{EX}i64") }] }),
        ),
        deny(
            "p-subject",
            json!({ format!("{F}onSubject"): [{ "@id": format!("{EX}row/4") }] }),
        ),
    ] {
        let policies = Some(vec![policy.clone()]);
        let governed = unpushed(&fluree, &policies).await;
        assert_ne!(governed, open, "{policy} hides something");
        let (_, matched, wrong) = check(&fluree, &policies, 7).await;
        assert!(wrong.is_empty(), "{policy}: {}", wrong.join("\n"));
        assert!(matched > 20, "{policy}: {matched} constants match a row");
    }
}

/// The pushes the equality above is about are made: a constant one of the two
/// files holds reads that file alone where the template reverses to columns
/// whose types take an exact filter, and both files where it does not.
#[tokio::test(flavor = "current_thread")]
async fn an_iri_constant_prunes_files_where_its_template_reverses() {
    let fluree = source(true).await;
    let (store, _guard) = span_capture::init_test_tracing();
    for (pred, iri, files) in [
        ("seq", "k/seq/3", "1"),
        ("seq", "k/seq/31", "1"),
        ("seq", "k/seq/003", "1"),
        ("seq", "k/seq/99", "0"),
        // Not a value of the column, or not one the template mints.
        ("seq", "k/seq/x", "2"),
        ("seq", "other/3", "2"),
        // A composite key, and one column of it.
        ("pair", "k/pair/zz/1", "0"),
        ("pair", "k/pair/x/99", "0"),
        ("suffix", "k/suffix/%F0%9F%98%80/end", "0"),
        // Not reversible, or two object maps.
        ("soft", "k/soft/x-3", "2"),
        ("adjacent", "k/adjacent/x3", "2"),
        ("pct", "k/pct/x%2F3", "2"),
        ("multi", "k/multi/%F0%9F%98%80", "2"),
        // No exact filter for the type.
        ("day", "k/day/1999-01-01", "2"),
    ] {
        let before = store.find_spans("iceberg.scan_plan").len();
        let body = format!("?s <{EX}{pred}> <{EX}{iri}>");
        run_sparql(&fluree, &None, "?s", &body).await;
        let plans = store.find_spans("iceberg.scan_plan");
        let selected: Vec<&str> = plans[before..]
            .iter()
            .filter_map(|s| s.fields.get("files_selected").map(String::as_str))
            .collect();
        assert_eq!(selected, [files], "{pred} <{iri}>");
    }
}
