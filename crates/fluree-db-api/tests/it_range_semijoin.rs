//! `RangeSemiJoinOperator`: a probe whose object feeds a correlated range
//! FILTER and is otherwise dead is answered as an index-walk semi-join
//! (`crates/fluree-db-query/src/range_semijoin.rs`). The shape is BSBM Explore Q5.
//!
//! Expected rows are computed independently in Rust over the generated data,
//! so the assertions do not depend on the engine agreeing with itself.

#![cfg(feature = "native")]

mod support;

use fluree_db_api::{FlureeBuilder, QueryInput};
use num_bigdecimal::BigDecimal;
use serde_json::{json, Value as JsonValue};
use std::str::FromStr;
use support::{
    genesis_ledger, normalize_rows, rebuild_and_publish_index, span_capture, MemoryFluree,
};

const LEDGER: &str = "range-semijoin:main";
const ANCHOR_N1: i64 = 100;
const ANCHOR_N2: i64 = 500;

/// One product: shared features, numeric values (a string stands in for a
/// non-numeric value), labels.
struct Product {
    id: String,
    features: Vec<&'static str>,
    n1: Vec<JsonValue>,
    n2: Vec<JsonValue>,
    labels: Vec<String>,
}

fn products() -> Vec<Product> {
    let p = |id: &str,
             features: Vec<&'static str>,
             n1: Vec<JsonValue>,
             n2: Vec<JsonValue>,
             labels: Vec<&str>| Product {
        id: id.to_string(),
        features,
        n1,
        n2,
        labels: labels.into_iter().map(str::to_string).collect(),
    };
    let mut out = vec![
        // in / in
        p(
            "A",
            vec!["f1"],
            vec![json!(150)],
            vec![json!(600)],
            vec!["a"],
        ),
        // n1 out
        p(
            "B",
            vec!["f1"],
            vec![json!(300)],
            vec![json!(600)],
            vec!["b"],
        ),
        // both just inside the strict bounds
        p(
            "C",
            vec!["f2"],
            vec![json!(219)],
            vec![json!(331)],
            vec!["c"],
        ),
        // n1 exactly on the (exclusive) upper bound
        p(
            "D",
            vec!["f2"],
            vec![json!(220)],
            vec![json!(400)],
            vec!["d"],
        ),
        // multi-valued n1: one out, one in
        p(
            "E",
            vec!["f1"],
            vec![json!(-100), json!(190)],
            vec![json!(400)],
            vec!["e"],
        ),
        // no n1 at all
        p("F", vec!["f1"], vec![], vec![json!(400)], vec!["f"]),
        // shares both features (duplicate candidate) and has two labels
        p(
            "G",
            vec!["f1", "f2"],
            vec![json!(120)],
            vec![json!(340)],
            vec!["g1", "g2"],
        ),
        // shares no feature with the anchor
        p(
            "H",
            vec!["f3"],
            vec![json!(100)],
            vec![json!(500)],
            vec!["h"],
        ),
        // non-numeric n1
        p(
            "I",
            vec!["f1"],
            vec![json!("abc")],
            vec![json!(400)],
            vec!["i"],
        ),
        // n2 exactly on the (exclusive) lower bound
        p(
            "J",
            vec!["f2"],
            vec![json!(100)],
            vec![json!(330)],
            vec!["j"],
        ),
        // two in-range n1 values (semi-join keeps the row once)
        p(
            "K",
            vec!["f1"],
            vec![json!(110), json!(130)],
            vec![json!(450)],
            vec!["k"],
        ),
        // a rare feature shared by three products only: the capped-walk case
        p(
            "R",
            vec!["f_rare"],
            vec![json!(100)],
            vec![json!(500)],
            vec!["r"],
        ),
        p(
            "R1",
            vec!["f_rare"],
            vec![json!(7)],
            vec![json!(-40)],
            vec!["r1"],
        ),
        p(
            "R2",
            vec!["f_rare"],
            vec![json!(1999)],
            vec![json!(1999)],
            vec!["r2"],
        ),
    ];
    let numeric = |value: &str, kind: &str| {
        json!({
            "@value": value, "@type": format!("http://www.w3.org/2001/XMLSchema#{kind}")
        })
    };
    for (id, value) in [
        ("decimal_in", "150.5"),
        ("decimal_out", "220"),
        ("decimal_below", "-20.5"),
        ("overflow_decimal_in", "150.1234567890123456789"),
        ("overflow_decimal_out", "220.1234567890123456789"),
        ("overflow_decimal_below", "-20.1234567890123456789"),
    ] {
        out.push(p(
            id,
            vec!["f1"],
            vec![numeric(value, "decimal")],
            vec![json!(500)],
            vec![id],
        ));
    }
    // Compared by a FILTER at single precision: the two edge values are
    // inside the window as written but round to its strict bounds as floats.
    for (id, value) in [
        ("float_in", "150.25"),
        ("float_at_upper", "219.999999"),
        ("float_at_lower", "-19.9999999"),
    ] {
        out.push(p(
            id,
            vec!["f1"],
            vec![numeric(value, "float")],
            vec![json!(500)],
            vec![id],
        ));
    }
    // The rare anchor's products the capped walk leaves to the subject
    // probes, which test each value against the window as FILTER would: a
    // float at single precision (100099.999 rounds to 100100, on the strict
    // upper bound), values no numeric comparison matches, and numerics just
    // inside the bound.
    let typed = |value: &str, iri: &str| json!({"@value": value, "@type": iri});
    for (id, n1) in [
        ("rare_float_at_upper", numeric("100099.999", "float")),
        ("rare_short_in", numeric("150", "short")),
        (
            "rare_decimal_in",
            numeric("100099.9999999999999", "decimal"),
        ),
        ("rare_double_in", numeric("100099.99", "double")),
        ("rare_bool", json!(true)),
        ("rare_text", json!("150")),
        ("rare_lang", json!({"@value": "150", "@language": "en"})),
        ("rare_date", numeric("2024-01-01", "date")),
        ("rare_duration", numeric("P1Y", "duration")),
        ("rare_custom", typed("150", "http://example.org/ns/units")),
        ("rare_ref", json!({"@id": "ex:R1"})),
    ] {
        out.push(p(id, vec!["f_rare"], vec![n1], vec![json!(500)], vec![id]));
    }
    out.push(p(
        "rare_float_n2_at_upper",
        vec!["f_rare"],
        vec![json!(150)],
        vec![numeric("100499.999", "float")],
        vec!["rare_float_n2_at_upper"],
    ));
    for (id, value) in [
        ("big_in", "9223372036854776001"),
        ("big_out", "9223372036854776120"),
    ] {
        out.push(p(
            id,
            vec!["fbig"],
            vec![numeric(value, "integer")],
            vec![json!(500)],
            vec![id],
        ));
    }
    // List values: 130 is the second item of the first list and the first
    // item of the others, so the facts of `list_x` and `list_z` order one way
    // by list index and the other way by subject.
    out.push(p(
        "list_x",
        vec!["f1"],
        vec![json!({"@list": [900, 130]})],
        vec![json!(500)],
        vec!["list_x"],
    ));
    out.push(p(
        "list_y",
        vec!["f1"],
        vec![json!({"@list": [130, 900]})],
        vec![json!(500)],
        vec!["list_y"],
    ));
    out.push(p(
        "list_z",
        vec!["f1"],
        vec![json!({"@list": [130, 900]})],
        vec![json!(500)],
        vec!["list_z"],
    ));
    // Bulk products so the planner's driving-row estimate clears the lane's
    // minimum on the indexed ledger; deterministic LCG values, ~12% / ~17%
    // of them inside each range as in BSBM. Each carries a few features so
    // `feature` averages several flakes per subject and the anchor's single-
    // valued numerics win the seed race ahead of its feature list, as at scale.
    const EXTRA_FEATURES: [&str; 6] = ["f4", "f5", "f6", "f7", "f8", "f9"];
    let mut seed: u64 = 0x9E37_79B9_7F4A_7C15;
    let mut next = || {
        seed = seed
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        (seed >> 33) as i64
    };
    for i in 0..1500 {
        let n1 = next() % 2000;
        let n2 = next() % 2000;
        let extra_a = EXTRA_FEATURES[(next() as usize) % EXTRA_FEATURES.len()];
        let mut extra_b = EXTRA_FEATURES[(next() as usize) % EXTRA_FEATURES.len()];
        if extra_b == extra_a {
            extra_b = EXTRA_FEATURES[(EXTRA_FEATURES.iter().position(|f| *f == extra_a).unwrap()
                + 1)
                % EXTRA_FEATURES.len()];
        }
        out.push(p(
            &format!("bulk{i}"),
            vec!["f1", extra_a, extra_b],
            vec![json!(n1)],
            vec![json!(n2)],
            vec![],
        ));
        out.last_mut().unwrap().labels = vec![format!("bulk-{i:04}")];
    }
    out
}

/// A product's `ex:d` date, derived from its first integer `n1` so the
/// expected rows need no second fixture: months and days spread over 2024.
fn date_of(p: &Product) -> Option<String> {
    let n = p.n1.iter().find_map(JsonValue::as_i64)?;
    Some(format!(
        "2024-{:02}-{:02}T00:00:00Z",
        1 + n.rem_euclid(12),
        1 + (n / 12).rem_euclid(28)
    ))
}

const DATE_LO: &str = "2024-03-15T00:00:00Z";
const DATE_HI: &str = "2024-09-15T00:00:00Z";

/// (label) rows the date-window query must return, in label order.
fn expected_date_labels(products: &[Product]) -> Vec<String> {
    let anchor_features = ["f1", "f2"];
    let mut labels: Vec<String> = products
        .iter()
        .filter(|p| p.features.iter().any(|f| anchor_features.contains(f)))
        .filter(|p| date_of(p).is_some_and(|d| d.as_str() > DATE_LO && d.as_str() < DATE_HI))
        .flat_map(|p| p.labels.iter().cloned())
        .collect();
    labels.sort();
    labels
}

/// A value as a FILTER compares it: an `xsd:float` at single precision
/// (the window bounds are integers, which a float comparison reads as floats
/// exactly), anything else exactly.
fn numeric_value(v: &JsonValue) -> Option<BigDecimal> {
    if let Some(n) = v.as_i64() {
        return Some(n.into());
    }
    let lexical = v.get("@value")?.as_str()?;
    let datatype = v.get("@type")?.as_str()?;
    // A literal of another datatype is no number, however it reads.
    if !datatype.starts_with("http://www.w3.org/2001/XMLSchema#") {
        return None;
    }
    if datatype.ends_with("#float") {
        let single: f32 = lexical.parse().ok()?;
        return BigDecimal::try_from(single).ok();
    }
    BigDecimal::from_str(lexical).ok()
}

/// The numbers among `values`, a list counting as each of its items.
fn numbers(values: &[JsonValue]) -> impl Iterator<Item = BigDecimal> + '_ {
    values
        .iter()
        .flat_map(|v| match v.get("@list").and_then(JsonValue::as_array) {
            Some(items) => items.iter().collect::<Vec<_>>(),
            None => vec![v],
        })
        .filter_map(numeric_value)
}

fn in_range(values: &[JsonValue], center: i64, half: i64) -> bool {
    numbers(values).any(|n| n < center + half && n > center - half)
}

/// (label) rows the DISTINCT query must return, in label order.
fn expected_labels(products: &[Product]) -> Vec<String> {
    let anchor_features = ["f1", "f2"];
    let mut labels: Vec<String> = products
        .iter()
        .filter(|p| p.features.iter().any(|f| anchor_features.contains(f)))
        .filter(|p| in_range(&p.n1, ANCHOR_N1, 120) && in_range(&p.n2, ANCHOR_N2, 170))
        .flat_map(|p| p.labels.iter().cloned())
        .collect();
    labels.sort();
    labels
}

fn graph(products: &[Product]) -> JsonValue {
    let mut nodes = vec![json!({
        "@id": "ex:P",
        "ex:feature": [{"@id": "ex:f1"}, {"@id": "ex:f2"}],
        "ex:n1": ANCHOR_N1,
        "ex:n2": ANCHOR_N2,
        "ex:dlo": {"@value": DATE_LO, "@type": "http://www.w3.org/2001/XMLSchema#dateTime"},
        "ex:dhi": {"@value": DATE_HI, "@type": "http://www.w3.org/2001/XMLSchema#dateTime"},
        "ex:label": "anchor"
    })];
    nodes.push(json!({
        "@id": "ex:BigAnchor", "ex:feature": {"@id": "ex:fbig"},
        "ex:n1": {"@value": "9223372036854776000", "@type": "http://www.w3.org/2001/XMLSchema#integer"},
        "ex:n2": 500, "ex:label": "big_anchor"
    }));
    for p in products {
        let mut node = serde_json::Map::new();
        node.insert("@id".into(), json!(format!("ex:{}", p.id)));
        node.insert(
            "ex:feature".into(),
            JsonValue::Array(
                p.features
                    .iter()
                    .map(|f| json!({"@id": format!("ex:{f}")}))
                    .collect(),
            ),
        );
        if !p.n1.is_empty() {
            node.insert("ex:n1".into(), JsonValue::Array(p.n1.clone()));
        }
        if !p.n2.is_empty() {
            node.insert("ex:n2".into(), JsonValue::Array(p.n2.clone()));
        }
        if let Some(d) = date_of(p) {
            node.insert(
                "ex:d".into(),
                json!({"@value": d, "@type": "http://www.w3.org/2001/XMLSchema#dateTime"}),
            );
        }
        node.insert(
            "ex:label".into(),
            JsonValue::Array(p.labels.iter().map(|l| json!(l)).collect()),
        );
        nodes.push(JsonValue::Object(node));
    }
    json!({"@context": {"ex": "http://example.org/ns/"}, "@graph": nodes})
}

const Q5_SHAPE: &str = "PREFIX ex: <http://example.org/ns/>\n\
    SELECT DISTINCT ?product ?label WHERE {\n\
      ?product ex:label ?label .\n\
      FILTER (ex:P != ?product)\n\
      ex:P ex:feature ?f .\n\
      ?product ex:feature ?f .\n\
      ex:P ex:n1 ?o1 .\n\
      ?product ex:n1 ?s1 .\n\
      FILTER (?s1 < (?o1 + 120) && ?s1 > (?o1 - 120))\n\
      ex:P ex:n2 ?o2 .\n\
      ?product ex:n2 ?s2 .\n\
      FILTER (?s2 < (?o2 + 170) && ?s2 > (?o2 - 170))\n\
    } ORDER BY ?label";

/// Same body, but `?s1` is projected: the value is live, so the probe must
/// stay a real join (one row per in-range value) and no fold may apply.
const S1_LIVE: &str = "PREFIX ex: <http://example.org/ns/>\n\
    SELECT DISTINCT ?label ?s1 WHERE {\n\
      ?product ex:label ?label .\n\
      FILTER (ex:P != ?product)\n\
      ex:P ex:feature ?f .\n\
      ?product ex:feature ?f .\n\
      ex:P ex:n1 ?o1 .\n\
      ?product ex:n1 ?s1 .\n\
      FILTER (?s1 < (?o1 + 120) && ?s1 > (?o1 - 120))\n\
      ex:P ex:n2 ?o2 .\n\
      ?product ex:n2 ?s2 .\n\
      FILTER (?s2 < (?o2 + 170) && ?s2 > (?o2 - 170))\n\
      FILTER (?label = \"k\" || ?label = \"e\")\n\
    } ORDER BY ?label ?s1";

/// Q5 shape anchored on the rare-feature product with a range wide enough
/// to cover every value: three driving rows against a whole-predicate
/// envelope, so the walk must cap out and the batch must be answered by probes.
const WIDE_RANGE_RARE_ANCHOR: &str = "PREFIX ex: <http://example.org/ns/>\n\
    SELECT DISTINCT ?product ?label WHERE {\n\
      ?product ex:label ?label .\n\
      FILTER (ex:R != ?product)\n\
      ex:R ex:feature ?f .\n\
      ?product ex:feature ?f .\n\
      ex:R ex:n1 ?o1 .\n\
      ?product ex:n1 ?s1 .\n\
      FILTER (?s1 < (?o1 + 100000) && ?s1 > (?o1 - 100000))\n\
      ex:R ex:n2 ?o2 .\n\
      ?product ex:n2 ?s2 .\n\
      FILTER (?s2 < (?o2 + 100000) && ?s2 > (?o2 - 100000))\n\
    } ORDER BY ?label";

/// Q5 shape over a date window whose bounds come from the anchor (a constant
/// bound would be pushed into the probe instead of folded): the fold applies
/// but the walk keys inline numerics only, so every batch must be answered by
/// probes with the filter re-evaluated on the decoded dates.
const DATE_WINDOW: &str = "PREFIX ex: <http://example.org/ns/>\n\
    SELECT DISTINCT ?product ?label WHERE {\n\
      ?product ex:label ?label .\n\
      FILTER (ex:P != ?product)\n\
      ex:P ex:feature ?f .\n\
      ?product ex:feature ?f .\n\
      ex:P ex:dlo ?lo .\n\
      ex:P ex:dhi ?hi .\n\
      ?product ex:d ?sd .\n\
      FILTER (?sd > ?lo && ?sd < ?hi)\n\
    } ORDER BY ?label";

/// Routing stamps for the semi-join site since `before`, as outcome labels.
fn semijoin_outcomes(store: &span_capture::SpanStore, before: usize) -> Vec<String> {
    store.find_events("fast-path outcome")[before..]
        .iter()
        .filter(|e| e.fields.get("site").map(String::as_str) == Some("range-semijoin"))
        .filter_map(|e| e.fields.get("outcome").cloned())
        .collect()
}

/// How each assembly of a predicate's novelty ops since `before` went: the
/// segments whose kept ops it reused, and the ops it merged into them.
fn assemblies(store: &span_capture::SpanStore, before: usize) -> Vec<(usize, usize)> {
    store.find_events("overlay ops: assembled from segments")[before..]
        .iter()
        .map(|e| {
            let field = |name: &str| e.fields[name].parse().expect("a count");
            (field("reused"), field("merged"))
        })
        .collect()
}

async fn rows_of(
    fluree: &MemoryFluree,
    view: &fluree_db_api::GraphDb,
    sparql: &str,
) -> Vec<JsonValue> {
    let res = fluree
        .query(view, QueryInput::Sparql(sparql))
        .await
        .expect("sparql query");
    normalize_rows(&res.to_jsonld(&view.snapshot).expect("to_jsonld"))
}

/// [`Q5_SHAPE`]'s labels from the generic join and FILTER: both values are
/// projected, so neither probe is folded into a semi-join.
async fn generic_labels(fluree: &MemoryFluree, view: &fluree_db_api::GraphDb) -> Vec<String> {
    let sparql = Q5_SHAPE.replace(
        "SELECT DISTINCT ?product ?label WHERE",
        "SELECT DISTINCT ?label ?s1 ?s2 WHERE",
    );
    assert_ne!(sparql, Q5_SHAPE);
    let mut labels: Vec<String> = rows_of(fluree, view, &sparql)
        .await
        .iter()
        .filter_map(|row| row.as_array()?.first()?.as_str().map(str::to_string))
        .collect();
    labels.sort();
    labels.dedup();
    labels
}

/// The label column of the Q5-shaped query's rows, sorted.
async fn labels_of(
    fluree: &MemoryFluree,
    view: &fluree_db_api::GraphDb,
    sparql: &str,
) -> Vec<String> {
    let mut labels: Vec<String> = rows_of(fluree, view, sparql)
        .await
        .iter()
        .map(|row| {
            row.as_array()
                .and_then(|r| r.last())
                .and_then(JsonValue::as_str)
                .map(str::to_string)
                .unwrap_or_else(|| row.to_string())
        })
        .collect();
    labels.sort();
    labels
}

fn ops(node: &JsonValue, out: &mut Vec<String>) {
    if let Some(op) = node["op"].as_str() {
        out.push(match node["details"]["right"].as_str() {
            Some(right) => format!("{op} {right}"),
            None => op.to_string(),
        });
    }
    if let Some(children) = node["children"].as_array() {
        for c in children {
            ops(&c["node"], out);
        }
    }
}

#[tokio::test]
async fn correlated_range_probes_fold_into_a_semijoin_with_exact_rows() {
    // This is the only test in the binary, so the process-wide walk floor is
    // ours to set before the first walk reads it: a tiny floor makes the
    // wide-range case cap out (three driving rows against ~1500 in-range
    // rows) while the Q5 shape stays within 16 rows per driving row.
    std::env::set_var("FLUREE_RANGE_SEMIJOIN_WALK_FLOOR", "100");
    let (events, _tracing_guard) = span_capture::init_test_tracing();
    let products = products();
    let expected = expected_labels(&products);
    assert!(
        expected.iter().any(|l| l == "e") && expected.iter().any(|l| l == "g2"),
        "fixture sanity: multi-valued and duplicate-candidate cases are in range"
    );
    assert!(
        expected.iter().any(|l| l == "float_in")
            && !expected.iter().any(|l| l.starts_with("float_at")),
        "fixture sanity: a float inside the window, and two on its bounds at single precision"
    );

    let fluree = FlureeBuilder::memory().build_memory();
    let ledger0 = genesis_ledger(&fluree, LEDGER).await;
    let ledger = fluree
        .insert(ledger0, &graph(&products))
        .await
        .expect("insert")
        .ledger;

    // Pure novelty (no statistics): the fold fires on the estimate-free gate.
    let novelty_view = support::graphdb_from_ledger(&ledger);
    assert_eq!(labels_of(&fluree, &novelty_view, Q5_SHAPE).await, expected);

    check_constant_filter(&fluree, &novelty_view, &products).await;
    check_fallback_rows(&novelty_view).await;

    // Binary index: EncodedSid keys, the POST walk, planner statistics.
    rebuild_and_publish_index(&fluree, LEDGER).await;
    let view = fluree.db(LEDGER).await.expect("indexed view");
    let before = events.find_events("fast-path outcome").len();
    assert_eq!(labels_of(&fluree, &view, Q5_SHAPE).await, expected);
    // The generic join and FILTER, which no fold reaches, agree.
    for v in [&novelty_view, &view] {
        assert_eq!(generic_labels(&fluree, v).await, expected);
    }
    let outcomes = semijoin_outcomes(&events, before);
    assert!(
        !outcomes.is_empty() && outcomes.iter().all(|o| o == "proceed"),
        "every batch of the Q5 shape is answered from a built index: {outcomes:?}"
    );

    assert_eq!(
        labels_of(&fluree, &view, &Q5_SHAPE.replace("ex:P", "ex:BigAnchor")).await,
        vec!["big_in"]
    );
    check_constant_filter(&fluree, &view, &products).await;
    check_growing_envelopes(&view, &events).await;

    // Restricted views must use the generic batch fallback and obey policy.
    let restricted = fluree.db_with_policy(LEDGER, &fluree_db_api::GovernanceOptions {
        policy: Some(json!([
            {"@id":"ex:denyA", "@type":"f:AccessPolicy", "f:action":"f:view",
             "f:onSubject":[{"@id":"http://example.org/ns/A"}], "f:allow":false},
            {"@id":"ex:allowAll", "@type":"f:AccessPolicy", "f:action":"f:view", "f:allow":true}
        ])),
        default_allow: Some(true),
        ..Default::default()
    }).await.expect("restricted view");
    assert!(!restricted.is_root());
    let before = events.find_events("range semijoin exhausted").len();
    let allowed: Vec<String> = expected
        .iter()
        .filter(|label| label.as_str() != "a")
        .cloned()
        .collect();
    assert_eq!(labels_of(&fluree, &restricted, Q5_SHAPE).await, allowed);
    let fallback = events.find_events("range semijoin exhausted");
    assert!(
        fallback[before..].iter().any(|event| {
            let rows: usize = event.fields["fallback"].parse().unwrap();
            let batches: usize = event.fields["fallback_batches"].parse().unwrap();
            rows > 0 && batches > 0 && batches < rows
        }),
        "restricted results must exercise batch fallback"
    );

    // Wide range on a rare anchor: the walk caps out and the batch is
    // answered by subject probes, with exactly the same rows.
    let before = events.find_events("fast-path outcome").len();
    let expected_rare = {
        let mut labels: Vec<String> = products
            .iter()
            .filter(|p| p.features.contains(&"f_rare") && p.id != "R")
            .filter(|p| in_range(&p.n1, 100, 100_000) && in_range(&p.n2, 500, 100_000))
            .flat_map(|p| p.labels.iter().cloned())
            .collect();
        labels.sort();
        labels
    };
    assert_eq!(
        labels_of(&fluree, &view, WIDE_RANGE_RARE_ANCHOR).await,
        expected_rare,
        "capped walk falls back to probes with exact rows"
    );
    let outcomes = semijoin_outcomes(&events, before);
    assert!(
        outcomes.iter().any(|o| o == "fallback:gate_declined"),
        "the wide range must cap the walk and take the probe fallback: {outcomes:?}"
    );

    // Date window: non-numeric bounds never build a walked index (which
    // holds inline numerics only); the batch takes the probe path and the
    // filter is re-evaluated on the decoded dates.
    let before = events.find_events("fast-path outcome").len();
    let expected_dates = expected_date_labels(&products);
    assert!(
        expected_dates.len() > 100 && expected_dates.len() < products.len(),
        "fixture sanity: the date window keeps some but not all products"
    );
    assert_eq!(
        labels_of(&fluree, &view, DATE_WINDOW).await,
        expected_dates,
        "date bounds are answered by probes with exact rows"
    );
    let outcomes = semijoin_outcomes(&events, before);
    assert!(
        !outcomes.is_empty() && outcomes.iter().all(|o| o == "fallback:gate_declined"),
        "non-numeric bounds must take the probe fallback on every batch: {outcomes:?}"
    );
    let plan = fluree
        .explain_sparql(&view, DATE_WINDOW)
        .await
        .expect("explain");
    let mut names = Vec::new();
    ops(&plan["plan"]["physical"], &mut names);
    assert!(
        names.iter().any(|n| n == "RangeSemiJoinOperator"),
        "the date probe folds like a numeric one: {names:?}"
    );

    let plan = fluree
        .explain_sparql(&view, Q5_SHAPE)
        .await
        .expect("explain");
    let mut names = Vec::new();
    ops(&plan["plan"]["physical"], &mut names);
    assert!(
        names.iter().any(|n| n == "RangeSemiJoinOperator"),
        "both numeric probes fold into one RangeSemiJoinOperator: {names:?}"
    );
    assert!(
        !names
            .iter()
            .any(|n| n.contains("ex:n1>") || n.contains("ns/n1>") || n.contains(":n1> ?")),
        "the folded probes must not remain as joins: {names:?}"
    );

    // Novelty on top of the index: the walk reconciles its rows against the
    // predicate's novelty, so every batch is still answered from a built
    // index. A product that exists only in the overlay (subject id minted
    // after the index) is keyed consistently with the driving rows.
    let indexed = fluree.ledger(LEDGER).await.expect("reload");
    let ledger2 = fluree
        .insert(
            indexed,
            &json!({
                "@context": {"ex": "http://example.org/ns/"},
                "@graph": [{
                    "@id": "ex:N",
                    "ex:feature": [{"@id": "ex:f1"}],
                    "ex:n1": 105,
                    "ex:n2": 505,
                    "ex:label": "n"
                }, {
                    "@id": "ex:O",
                    "ex:feature": [{"@id": "ex:f1"}],
                    "ex:n1": 105,
                    "ex:n2": 505,
                    "ex:label": "o"
                }]
            }),
        )
        .await
        .expect("overlay insert")
        .ledger;
    assert!(ledger2.t() > 1, "overlay commit landed");
    let view2 = fluree.db(LEDGER).await.expect("view with novelty");
    let with = |base: &[String], add: &[&str], remove: &[&str]| {
        let mut labels: Vec<String> = base
            .iter()
            .filter(|l| !remove.contains(&l.as_str()))
            .cloned()
            .chain(add.iter().map(std::string::ToString::to_string))
            .collect();
        labels.sort();
        labels
    };
    let expected_with_novelty = with(&expected, &["n", "o"], &[]);
    let before = events.find_events("fast-path outcome").len();
    assert_eq!(
        labels_of(&fluree, &view2, Q5_SHAPE).await,
        expected_with_novelty,
        "novelty-only products with in-range values are kept"
    );
    let outcomes = semijoin_outcomes(&events, before);
    assert!(
        !outcomes.is_empty() && outcomes.iter().all(|o| o == "proceed"),
        "novelty on the walked predicate keeps the walk: {outcomes:?}"
    );

    // Values of indexed products retracted, replaced and added in novelty.
    let xsd = |value: &str, kind: &str| {
        json!({
            "@value": value, "@type": format!("http://www.w3.org/2001/XMLSchema#{kind}")
        })
    };
    let ledger3 = fluree
        .update(
            ledger2,
            &json!({
                "@context": {"ex": "http://example.org/ns/"},
                "delete": [
                    // the only in-range value: out
                    {"@id": "ex:A", "ex:n1": 150},
                    // an out-of-range value replaced by one in range: in
                    {"@id": "ex:B", "ex:n1": 300},
                    // one of two in-range values: stays
                    {"@id": "ex:K", "ex:n1": 110},
                    // the in-range one of two values: out
                    {"@id": "ex:E", "ex:n1": 190},
                    // the second condition's only in-range value: out
                    {"@id": "ex:G", "ex:n2": 340},
                    // a value the commit before this one asserted, so its
                    // retraction meets the assertion in the kept ops: out
                    {"@id": "ex:O", "ex:n2": 505},
                    // every item of two lists, whose in-range items share
                    // their value with a third list's: out, the third stays
                    {"@id": "ex:list_x", "ex:n1": "?x"},
                    {"@id": "ex:list_z", "ex:n1": "?z"}
                ],
                "where": [
                    {"@id": "ex:list_x", "ex:n1": "?x"},
                    {"@id": "ex:list_z", "ex:n1": "?z"}
                ],
                "insert": [
                    {"@id": "ex:B", "ex:n1": 200},
                    // an out-of-range value beside an in-range one: stays
                    {"@id": "ex:C", "ex:n1": 1000},
                    // a float inside the window, and one on its bound at
                    // single precision
                    {"@id": "ex:F", "ex:n1": xsd("150.25", "float")},
                    {"@id": "ex:I", "ex:n1": xsd("219.999999", "float")},
                    // a double, for a product whose integer is on the bound
                    {"@id": "ex:J", "ex:n2": xsd("330.5", "double")},
                    // a second in-range value on a product already in
                    {"@id": "ex:N", "ex:n1": 106}
                ]
            }),
        )
        .await
        .expect("overlay update")
        .ledger;
    let view3 = fluree.db(LEDGER).await.expect("view with novelty");
    let expected_changed = with(
        &expected_with_novelty,
        &["b", "f", "j"],
        &["a", "e", "g1", "g2", "list_x", "list_z", "o"],
    );
    let before = events.find_events("fast-path outcome").len();
    let assembled = events
        .find_events("overlay ops: assembled from segments")
        .len();
    assert_eq!(
        labels_of(&fluree, &view3, Q5_SHAPE).await,
        expected_changed,
        "the walk skips retracted values and adds asserted ones"
    );
    // The ops read before this commit are kept: its own are merged into them.
    let assemblies_after_update = assemblies(&events, assembled);
    assert!(
        assemblies_after_update
            .iter()
            .any(|&(reused, merged)| reused > 0 && merged > 0),
        "a commit's ops are merged into the kept ones: {assemblies_after_update:?}"
    );
    let outcomes = semijoin_outcomes(&events, before);
    assert!(
        !outcomes.is_empty() && outcomes.iter().all(|o| o == "proceed"),
        "retracts and typed asserts keep the walk: {outcomes:?}"
    );
    assert_eq!(generic_labels(&fluree, &view3).await, expected_changed);

    // A big number is not keyed inline, so novelty holding one leaves the
    // predicate to the probes, with the same rows.
    let ledger4 = fluree
        .insert(
            ledger3,
            &json!({
                "@context": {"ex": "http://example.org/ns/"},
                "@id": "ex:D",
                "ex:n1": xsd("9223372036854776001", "integer")
            }),
        )
        .await
        .expect("overlay insert")
        .ledger;
    assert!(ledger4.t() > 3, "overlay commits landed");
    let view4 = fluree.db(LEDGER).await.expect("view with novelty");
    let before = events.find_events("fast-path outcome").len();
    let assembled = events
        .find_events("overlay ops: assembled from segments")
        .len();
    assert_eq!(labels_of(&fluree, &view4, Q5_SHAPE).await, expected_changed);
    // This commit wrote `ex:n1` alone: the kept ops of `ex:n2` stand as they are.
    let assemblies_after_insert = assemblies(&events, assembled);
    assert!(
        assemblies_after_insert
            .iter()
            .any(|&(reused, merged)| reused > 0 && merged == 0),
        "a commit that wrote none of a predicate leaves its ops: {assemblies_after_insert:?}"
    );
    let outcomes = semijoin_outcomes(&events, before);
    assert!(
        outcomes.iter().any(|o| o == "fallback:gate_declined"),
        "a big number in novelty declines the walk: {outcomes:?}"
    );

    // Indexed, the same rows from the walk alone.
    rebuild_and_publish_index(&fluree, LEDGER).await;
    let reindexed = support::graphdb_from_ledger(&fluree.ledger(LEDGER).await.expect("reload"));
    let before = events.find_events("fast-path outcome").len();
    assert_eq!(
        labels_of(&fluree, &reindexed, Q5_SHAPE).await,
        expected_changed
    );
    let outcomes = semijoin_outcomes(&events, before);
    assert!(
        !outcomes.is_empty() && outcomes.iter().all(|o| o == "proceed"),
        "{outcomes:?}"
    );

    // A live value var keeps the real join for THAT probe (the still-dead n2
    // probe may fold on its own): K has two in-range values and yields two
    // rows, E's out-of-range value yields nothing.
    let live = rows_of(&fluree, &view, S1_LIVE).await;
    assert_eq!(
        live,
        normalize_rows(&json!([["e", 190], ["k", 110], ["k", 130]])),
        "one row per in-range value: {live:?}"
    );
    let plan = fluree
        .explain_sparql(&view, S1_LIVE)
        .await
        .expect("explain");
    let mut names = Vec::new();
    ops(&plan["plan"]["physical"], &mut names);
    assert!(
        names
            .iter()
            .any(|n| n.starts_with("NestedLoopJoinOperator") && n.contains(":n1> ?")),
        "the probe whose value is projected must stay a join: {names:?}"
    );
}

async fn check_constant_filter(
    fluree: &MemoryFluree,
    view: &fluree_db_api::GraphDb,
    products: &[Product],
) {
    for (op, bound) in [(">", 150), (">=", 150), ("<", 130), ("<=", 130), ("=", 150)] {
        let query = Q5_SHAPE.replace(
            "} ORDER BY",
            &format!("FILTER (?s1 {op} {bound}) }} ORDER BY"),
        );
        let mut expected: Vec<String> = products
            .iter()
            .filter(|p| p.features.iter().any(|f| ["f1", "f2"].contains(f)))
            .filter(|p| in_range(&p.n2, ANCHOR_N2, 170))
            .filter(|p| {
                numbers(&p.n1).any(|v| {
                    v > -20
                        && v < 220
                        && match op {
                            ">" => v > bound,
                            ">=" => v >= bound,
                            "<" => v < bound,
                            "<=" => v <= bound,
                            _ => v == bound,
                        }
                })
            })
            .flat_map(|p| p.labels.iter().cloned())
            .collect();
        expected.sort();
        assert_eq!(
            labels_of(fluree, view, &query).await,
            expected,
            "constant + correlated: {op}"
        );
    }
}

// Supply deterministic batch boundaries; a query-level hash join may scramble
// drifting anchors and hide repeated envelope rebuilds.
struct Batches {
    schema: std::sync::Arc<[fluree_db_query::VarId]>,
    batches: std::collections::VecDeque<fluree_db_query::binding::Batch>,
}

#[async_trait::async_trait]
impl fluree_db_query::operator::Operator for Batches {
    fn schema(&self) -> &[fluree_db_query::VarId] {
        &self.schema
    }
    async fn open(
        &mut self,
        _: &fluree_db_query::context::ExecutionContext<'_>,
    ) -> fluree_db_query::error::Result<()> {
        Ok(())
    }
    async fn next_batch(
        &mut self,
        _: &fluree_db_query::context::ExecutionContext<'_>,
    ) -> fluree_db_query::error::Result<Option<fluree_db_query::binding::Batch>> {
        Ok(self.batches.pop_front())
    }
    fn close(&mut self) {}
}

async fn run_direct_batches(
    view: &fluree_db_api::GraphDb,
    rows: Vec<Vec<(i64, fluree_db_query::binding::Binding, i64, i64)>>,
) -> Vec<i64> {
    use fluree_db_core::{FlakeValue, Sid};
    use fluree_db_query::binding::{Batch, Binding};
    use fluree_db_query::ir::{Expression, Ref};
    use fluree_db_query::operator::Operator;
    use fluree_db_query::range_semijoin::{RangeSemiJoinCondition, RangeSemiJoinOperator};
    let mut vars = fluree_db_query::VarRegistry::new();
    let tag = vars.get_or_insert("?tag");
    let subject = vars.get_or_insert("?s");
    let lo = vars.get_or_insert("?lo");
    let hi = vars.get_or_insert("?hi");
    let value = vars.get_or_insert("?value");
    let schema: std::sync::Arc<[_]> = vec![tag, subject, lo, hi].into();
    let lit = |n| Binding::lit(FlakeValue::Long(n), Sid::new(2, "long"));
    let batches = rows
        .into_iter()
        .map(|rows| {
            let mut columns = vec![Vec::new(); 4];
            for (tag, s, lo, hi) in rows {
                columns[0].push(lit(tag));
                columns[1].push(s);
                columns[2].push(lit(lo));
                columns[3].push(lit(hi));
            }
            Batch::new(schema.clone(), columns).unwrap()
        })
        .collect();
    let condition = RangeSemiJoinCondition {
        predicate: Ref::Iri("http://example.org/ns/n1".into()),
        value_var: value,
        lower: Some((Expression::Var(lo), false)),
        upper: Some((Expression::Var(hi), false)),
        filter: Expression::and(vec![
            Expression::gt(Expression::Var(value), Expression::Var(lo)),
            Expression::lt(Expression::Var(value), Expression::Var(hi)),
        ]),
    };
    let mut op = RangeSemiJoinOperator::new(
        Box::new(Batches { schema, batches }),
        subject,
        vec![condition],
        Some(&[tag]),
        fluree_db_query::temporal_mode::PlanningContext::current(),
    );
    let ctx = fluree_db_query::context::ExecutionContext::from_graph_db_ref(
        view.as_graph_db_ref(),
        &vars,
    );
    op.open(&ctx).await.unwrap();
    let mut tags = Vec::new();
    while let Some(batch) = op.next_batch(&ctx).await.unwrap() {
        for row in 0..batch.len() {
            let Some(Binding::Lit {
                val: FlakeValue::Long(n),
                ..
            }) = batch.get(row, tag)
            else {
                panic!("missing tag")
            };
            tags.push(*n);
        }
    }
    op.close();
    tags
}

async fn check_fallback_rows(view: &fluree_db_api::GraphDb) {
    use fluree_db_query::binding::Binding;
    let a = Binding::Iri("http://example.org/ns/A".into());
    assert_eq!(
        run_direct_batches(
            view,
            vec![vec![
                (10, a.clone(), 100, 160),
                (20, a, 160, 170),
                (30, Binding::Unbound, 149, 151),
                (40, Binding::Unbound, -999, -998),
                (50, Binding::Poisoned, 100, 160),
                (
                    60,
                    Binding::Iri("http://example.org/ns/missing".into()),
                    100,
                    160
                ),
            ]]
        )
        .await,
        vec![10, 30],
        "fallback keeps row identity and unbound-subject semantics"
    );
}

async fn check_growing_envelopes(view: &fluree_db_api::GraphDb, events: &span_capture::SpanStore) {
    use fluree_db_query::binding::Binding;
    let s_id = view
        .binary_store()
        .unwrap()
        .find_subject_id("http://example.org/ns/A")
        .unwrap()
        .unwrap();
    let a = Binding::EncodedSid {
        s_id,
        t: None,
        op: None,
    };
    let before = events
        .find_events("range semijoin index built by POST walk")
        .len();
    assert_eq!(
        run_direct_batches(
            view,
            (1..=10)
                .map(|i| vec![(i, a.clone(), 0, i * 20); 1000])
                .collect()
        )
        .await,
        (8..=10)
            .flat_map(|i| std::iter::repeat_n(i, 1000))
            .collect::<Vec<_>>()
    );
    let walks = events
        .find_events("range semijoin index built by POST walk")
        .len()
        - before;
    assert_eq!(
        walks, 4,
        "drifting bounds have bounded rebuild work; later batches use probes"
    );
}
