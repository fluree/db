//! A class lookup reads where its subjects are, and each row at most once.
//!
//! Policy filtering resolves the classes of the subjects it judges with one
//! batched `rdf:type` read. Subjects far apart in id must not cost every row
//! between them (under a class policy a nested-loop join asks once per row,
//! for one subject), and subjects near each other must not cost a cursor each
//! nor share a leaflet across cursors.

use crate::support::genesis_ledger;
use crate::support::span_capture::init_test_tracing;
use fluree_db_api::{
    CommitOpts, Fluree, FlureeBuilder, GovernanceOptions, IndexConfig, ReindexOptions, TxnOpts,
};
use fluree_db_core::Sid;
use serde_json::json;
use std::collections::HashMap;

const EX: &str = "http://example.org/";
const SUBJECTS: usize = 2_000;

const NO_BACKGROUND: IndexConfig = IndexConfig {
    reindex_min_bytes: 1_000_000_000,
    reindex_max_bytes: 1_000_000_000,
};

/// `SUBJECTS` subjects, each of one of five classes, indexed in four-row
/// leaflets so `rdf:type` spans hundreds of them.
async fn typed_ledger(fluree: &Fluree, id: &str) {
    let ledger = genesis_ledger(fluree, id).await;
    let graph: Vec<_> = (0..SUBJECTS)
        .map(|i| json!({"@id": format!("ex:s{i:04}"), "@type": format!("ex:T{}", i % 5)}))
        .collect();
    fluree
        .insert_with_opts(
            ledger,
            &json!({"@context": {"ex": EX}, "@graph": graph}),
            TxnOpts::default(),
            CommitOpts::default(),
            &NO_BACKGROUND,
        )
        .await
        .expect("insert");
    let opts = ReindexOptions::default().with_indexer_config(
        fluree_db_indexer::IndexerConfig::default()
            .with_leaflet_rows(4)
            .with_leaf_rows(16),
    );
    fluree.reindex(id, opts).await.expect("reindex");
}

fn sid(db: &fluree_db_api::GraphDb, name: &str) -> Sid {
    db.snapshot
        .encode_iri(&format!("{EX}{name}"))
        .unwrap_or_else(|| panic!("{name} encodes"))
}

/// Each subject's classes by local name, sorted.
fn named(
    db: &fluree_db_api::GraphDb,
    classes: HashMap<Sid, Vec<Sid>>,
) -> Vec<(String, Vec<String>)> {
    let name = |s: &Sid| {
        db.snapshot
            .decode_sid(s)
            .expect("decodes")
            .trim_start_matches(EX)
            .to_string()
    };
    let mut out: Vec<(String, Vec<String>)> = classes
        .iter()
        .map(|(s, cs)| {
            let mut cs: Vec<String> = cs.iter().map(name).collect();
            cs.sort();
            (name(s), cs)
        })
        .collect();
    out.sort();
    out
}

struct Lookup {
    classes: Vec<(String, Vec<String>)>,
    cursors: usize,
    rows_read: usize,
}

async fn lookup(id: &str, indices: &[usize]) -> Lookup {
    let fluree = FlureeBuilder::memory().build_memory();
    typed_ledger(&fluree, id).await;
    let db = fluree.db(id).await.expect("db");
    let subjects: Vec<Sid> = indices
        .iter()
        .map(|i| sid(&db, &format!("s{i:04}")))
        .collect();

    let (store, guard) = init_test_tracing();
    let classes = fluree_db_policy::lookup_subject_classes(&subjects, db.as_graph_db_ref())
        .await
        .expect("lookup");
    let events = store.find_events("batched refs lookup");
    drop(guard);

    assert_eq!(events.len(), 1, "{events:?}");
    let field = |name: &str| -> usize {
        events[0].fields[name]
            .parse()
            .unwrap_or_else(|_| panic!("{name}: {:?}", events[0].fields))
    };
    Lookup {
        classes: named(&db, classes),
        cursors: field("cursors"),
        rows_read: field("rows_read"),
    }
}

fn expected(indices: &[usize]) -> Vec<(String, Vec<String>)> {
    indices
        .iter()
        .map(|i| (format!("s{i:04}"), vec![format!("T{}", i % 5)]))
        .collect()
}

/// Every hundredth subject, leaves apart: each is a point read of its own
/// row, not a scan of its leaflet.
#[tokio::test]
async fn lone_subjects_are_point_reads() {
    let indices: Vec<usize> = (0..SUBJECTS).step_by(100).collect();
    let got = lookup("class-lookup/lone:main", &indices).await;
    assert_eq!(got.classes, expected(&indices));
    assert_eq!(got.cursors, indices.len());
    assert_eq!(got.rows_read, indices.len());
}

/// Two subjects a few leaflets apart, within a leaf or two: one cursor,
/// skipping the leaflets between them.
#[tokio::test]
async fn neighbours_share_a_cursor_and_skip_between() {
    let indices = [0, 12];
    let got = lookup("class-lookup/neighbours:main", &indices).await;
    assert_eq!(got.classes, expected(&indices));
    assert_eq!(got.cursors, 1);
    assert!(got.rows_read <= 8, "read {} rows", got.rows_read);
}

/// Every subject: one cursor, each row read once.
#[tokio::test]
async fn a_dense_set_reads_each_row_once() {
    let indices: Vec<usize> = (0..SUBJECTS).collect();
    let got = lookup("class-lookup/dense:main", &indices).await;
    assert_eq!(got.classes, expected(&indices));
    assert_eq!(got.cursors, 1);
    assert_eq!(got.rows_read, SUBJECTS);
}

/// Novelty after the index: one subject gains a class, one loses its only
/// class, and a new subject gets one. Each is its own cursor, merging only
/// its own novelty; the new subject's lies past the index's last leaf.
#[tokio::test]
async fn sought_subjects_see_their_novelty() {
    let fluree = FlureeBuilder::memory().build_memory();
    let id = "class-lookup/seek-novelty:main";
    typed_ledger(&fluree, id).await;
    let last = format!("s{:04}", SUBJECTS - 1);
    let ledger = fluree.ledger(id).await.expect("ledger");
    fluree
        .update_with_opts(
            ledger,
            &json!({
                "@context": {"ex": EX},
                "delete": {"@id": "ex:s0000", "@type": "ex:T0"},
                "insert": [
                    {"@id": format!("ex:{last}"), "@type": "ex:Extra"},
                    {"@id": "ex:fresh", "@type": "ex:New"}
                ]
            }),
            TxnOpts::default(),
            CommitOpts::default(),
            &NO_BACKGROUND,
        )
        .await
        .expect("update");
    let db = fluree.db(id).await.expect("db");
    let subjects = [sid(&db, "s0000"), sid(&db, &last), sid(&db, "fresh")];
    let classes = fluree_db_policy::lookup_subject_classes(&subjects, db.as_graph_db_ref())
        .await
        .expect("lookup");
    assert_eq!(
        named(&db, classes),
        vec![
            ("fresh".to_string(), vec!["New".to_string()]),
            (
                last,
                vec!["Extra".to_string(), format!("T{}", (SUBJECTS - 1) % 5)]
            ),
        ]
    );
}

/// Under a deny default every property read is filtered, but a governed join
/// looks up classes only where a rule on a class decides the property it
/// reads, and not at all when that rule governs writes alone.
#[tokio::test]
async fn a_property_rule_looks_up_classes_only_where_it_is_read() {
    const F: &str = "https://ns.flur.ee/db#";
    const PEOPLE: usize = 20;
    let fluree = FlureeBuilder::memory().build_memory();
    let id = "class-lookup/property-rule:main";
    // An allow on `properties` in the policy classes `sets`, for the
    // instances of `class` if given.
    let allow = |sets: &[&str], action: &str, properties: &[&str], class: Option<&str>| {
        let types = sets.iter().map(|set| format!("ex:{set}"));
        let on = properties.iter().map(|p| json!({"@id": p}));
        let mut rule = json!({
            "@id": format!("ex:rule-{}-{}", sets.join("-"), properties.join("-").replace(':', "")),
            "@type": std::iter::once("f:AccessPolicy".to_string()).chain(types).collect::<Vec<_>>(),
            "f:onProperty": on.collect::<Vec<_>>(),
            "f:action": {"@id": action},
            "f:allow": true
        });
        if let Some(class) = class {
            rule["f:onClass"] = json!({"@id": class});
        }
        rule
    };
    let mut graph: Vec<_> = (0..PEOPLE)
        .map(|i| {
            json!({
                "@id": format!("ex:s{i:02}"),
                "@type": format!("ex:T{}", i % 5),
                "ex:knows": {"@id": format!("ex:s{:02}", (i + 7) % PEOPLE)},
                "ex:name": format!("n{i}"),
                "ex:ssn": format!("{i}")
            })
        })
        .collect();
    graph.extend([
        allow(
            &["Reads", "Writes"],
            "f:view",
            &["ex:knows", "ex:name"],
            None,
        ),
        allow(&["Reads"], "f:view", &["ex:ssn"], Some("ex:T0")),
        allow(&["Writes"], "f:modify", &["ex:name"], Some("ex:T0")),
    ]);
    fluree
        .insert_with_opts(
            genesis_ledger(&fluree, id).await,
            &json!({"@context": {"ex": EX, "f": F}, "@graph": graph}),
            TxnOpts::default(),
            CommitOpts::default(),
            &NO_BACKGROUND,
        )
        .await
        .expect("insert");
    fluree
        .reindex(id, ReindexOptions::default())
        .await
        .expect("reindex");

    // How many rows a join to `property` returns under the policy class
    // `set`, and how many class lookups it makes.
    let read = async |set: &str, property: &str| {
        let opts = GovernanceOptions {
            policy_class: Some(vec![format!("{EX}{set}")]),
            default_allow: Some(false),
            ..Default::default()
        };
        let view = fluree.db_with_policy(id, &opts).await.expect("view");
        let query = json!({
            "@context": {"ex": EX},
            "select": ["?a", "?v"],
            "where": [
                {"@id": "?a", "ex:knows": "?b"},
                {"@id": "?b", format!("ex:{property}"): "?v"}
            ]
        });
        let (store, guard) = init_test_tracing();
        let result = fluree.query(&view, &query).await.expect("query");
        let lookups = store.find_events("batched refs lookup").len();
        drop(guard);
        let rows = result.to_jsonld(&view.snapshot).expect("rows");
        (rows.as_array().expect("an array").len(), lookups)
    };

    let unchecked = [read("Reads", "name").await, read("Writes", "name").await];
    assert_eq!(unchecked, [(PEOPLE, 0), (PEOPLE, 0)]);
    let (rows, lookups) = read("Reads", "ssn").await;
    assert_eq!(rows, PEOPLE / 5);
    assert!(lookups > 0, "the class rule decides these");
}
