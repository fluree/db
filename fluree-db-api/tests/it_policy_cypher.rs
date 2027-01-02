// Cypher query strings are written as raw strings (`r#"..."#`) for consistency.
#![allow(clippy::needless_raw_string_hashes)]

//! View-policy enforcement on Cypher metadata reads.
//!
//! The metadata functions (`properties`/`keys`/`labels`/`type`/…) and
//! loop-local member access (`[x IN list | x.prop]`) read graph flakes lazily
//! during scalar expression evaluation. Under a non-root view policy those
//! reads must surface only policy-visible flakes — the same guarantee the scan
//! path already gives. These tests pin both halves: a restrictive policy hides
//! the protected property, and the identical query under no policy returns it
//! (so the feature works generally, not merely fail-closed).

mod support;

use fluree_db_api::{FlureeBuilder, GovernanceOptions};
use serde_json::{json, Value as JsonValue};
use support::{genesis_ledger, graphdb_from_ledger};

fn ctx() -> JsonValue {
    json!({})
}

/// Two Person nodes, each with a visible `name` and a sensitive `secret`.
/// Everything is bare namespace-0 names, matching Cypher's default
/// resolution of `n.name` / `n.secret`.
async fn seed(fluree: &support::MemoryFluree, ledger_id: &str) -> fluree_db_api::LedgerState {
    let ledger0 = genesis_ledger(fluree, ledger_id).await;
    fluree
        .insert(
            ledger0,
            &json!({
                "@context": ctx(),
                "@graph": [
                    {"@id": "alice", "@type": "Person",
                     "name": "Alice", "secret": "ALICE-SECRET"},
                    {"@id": "bob", "@type": "Person",
                     "name": "Bob", "secret": "BOB-SECRET"},
                ]
            }),
        )
        .await
        .expect("seed")
        .ledger
}

/// Policy: deny the `ex:secret` property; allow everything else.
fn deny_secret_policy() -> JsonValue {
    json!([
        {
            "@id": "denySecret",
            "@type": "f:AccessPolicy",
            "f:action": "f:view",
            "f:onProperty": [{"@id": "secret"}],
            "f:allow": false
        },
        {
            "@id": "allowAll",
            "@type": "f:AccessPolicy",
            "f:action": "f:view",
            "f:allow": true
        }
    ])
}

fn flatten_strings(v: &JsonValue, out: &mut Vec<String>) {
    match v {
        JsonValue::String(s) => out.push(s.clone()),
        JsonValue::Array(a) => a.iter().for_each(|e| flatten_strings(e, out)),
        JsonValue::Object(o) => o.values().for_each(|e| flatten_strings(e, out)),
        _ => {}
    }
}

/// Every string anywhere in the JSON result, for leak assertions.
fn all_strings(v: &JsonValue) -> Vec<String> {
    let mut out = Vec::new();
    flatten_strings(v, &mut out);
    out
}

#[tokio::test]
async fn cypher_properties_under_policy_hides_protected_property() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "it/policy-cypher:properties";
    let l = seed(&fluree, ledger_id).await;

    let qc_opts = GovernanceOptions {
        policy: Some(deny_secret_policy()),
        default_allow: Some(true),
        ..Default::default()
    };
    let db_policy = fluree
        .db_with_policy(ledger_id, &qc_opts)
        .await
        .expect("db_with_policy");

    // properties(n) under policy: name present, secret absent.
    let policed = fluree
        .query_cypher(
            &db_policy,
            "MATCH (n:Person) RETURN n.name AS name, properties(n) AS props ORDER BY name",
        )
        .await
        .expect("cypher properties under policy")
        .to_jsonld_async(db_policy.as_graph_db_ref())
        .await
        .expect("jsonld");

    // Inspect the props column (index 1) specifically — not the whole row,
    // so we don't credit the `name` column for `properties(n)`'s output.
    let props_strings: Vec<String> = policed
        .as_array()
        .expect("rows")
        .iter()
        .flat_map(|row| all_strings(&row[1]))
        .collect();
    assert!(
        !props_strings.iter().any(|s| s.contains("SECRET")),
        "properties(n) must not surface the policy-hidden secret: {policed}"
    );
    assert!(
        props_strings.iter().any(|s| s == "Alice"),
        "properties(n) must still include the visible name value: {policed}"
    );

    // Positive control: the same query under no policy DOES return the secret,
    // proving the read works generally and is only filtered, not disabled.
    let db_root = graphdb_from_ledger(&l);
    let rooted = fluree
        .query_cypher(
            &db_root,
            "MATCH (n:Person) RETURN n.name AS name, properties(n) AS props ORDER BY name",
        )
        .await
        .expect("cypher properties root")
        .to_jsonld_async(db_root.as_graph_db_ref())
        .await
        .expect("jsonld");
    assert!(
        all_strings(&rooted).iter().any(|s| s.contains("SECRET")),
        "without policy, properties(n) must include the secret: {rooted}"
    );
}

#[tokio::test]
async fn cypher_keys_under_policy_omits_protected_key() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "it/policy-cypher:keys";
    seed(&fluree, ledger_id).await;

    let qc_opts = GovernanceOptions {
        policy: Some(deny_secret_policy()),
        default_allow: Some(true),
        ..Default::default()
    };
    let db_policy = fluree
        .db_with_policy(ledger_id, &qc_opts)
        .await
        .expect("db_with_policy");

    let policed = fluree
        .query_cypher(
            &db_policy,
            "MATCH (n:Person) RETURN n.name AS name, keys(n) AS ks ORDER BY name",
        )
        .await
        .expect("cypher keys under policy")
        .to_jsonld_async(db_policy.as_graph_db_ref())
        .await
        .expect("jsonld");

    let leaked = all_strings(&policed);
    assert!(
        !leaked.iter().any(|s| s == "secret"),
        "keys(n) must not list the policy-hidden property key: {policed}"
    );
    assert!(
        leaked.iter().any(|s| s == "name"),
        "keys(n) must still list the visible property key: {policed}"
    );
}

#[tokio::test]
async fn cypher_unwind_metadata_under_policy_emits_visible_values() {
    // UNWIND resolves its list per row like BIND does; without the metadata
    // resolve the fail-closed synchronous readers dropped every row.
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "it/policy-cypher:unwind";
    seed(&fluree, ledger_id).await;

    let qc_opts = GovernanceOptions {
        policy: Some(deny_secret_policy()),
        default_allow: Some(true),
        ..Default::default()
    };
    let db_policy = fluree
        .db_with_policy(ledger_id, &qc_opts)
        .await
        .expect("db_with_policy");

    for (q, expected) in [
        (
            r#"MATCH (n:Person {name: "Alice"}) UNWIND keys(n) AS k RETURN k"#,
            json!([["name"]]),
        ),
        (
            r#"MATCH (n:Person {name: "Alice"}) UNWIND labels(n) AS l RETURN l"#,
            json!([["Person"]]),
        ),
    ] {
        let policed = fluree
            .query_cypher(&db_policy, q)
            .await
            .expect("cypher unwind under policy")
            .to_jsonld_async(db_policy.as_graph_db_ref())
            .await
            .expect("jsonld");
        assert_eq!(policed, expected, "{q}: {policed}");
    }
}

#[tokio::test]
async fn cypher_pattern_comprehension_metadata_under_policy_emits_visible_values() {
    // The projection of a pattern comprehension is evaluated per inner match;
    // without the metadata resolve the fail-closed synchronous readers turned
    // every match into an empty list.
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "it/policy-cypher:pattern-comprehension";
    let ledger = seed(&fluree, ledger_id).await;
    let ledger = fluree
        .insert(
            ledger,
            &json!({"@context": ctx(), "@id": "alice", "KNOWS": {"@id": "bob"}}),
        )
        .await
        .expect("alice knows bob")
        .ledger;

    let qc_opts = GovernanceOptions {
        policy: Some(deny_secret_policy()),
        default_allow: Some(true),
        ..Default::default()
    };
    let db_policy = fluree
        .db_with_policy(ledger_id, &qc_opts)
        .await
        .expect("db_with_policy");
    let db_root = graphdb_from_ledger(&ledger);

    // (query, rows under no policy, rows under the policy)
    for (q, root, policed) in [
        (
            r#"MATCH (n:Person {name: "Alice"}) RETURN [(n)-[:KNOWS]->(b) | keys(b)] AS x"#,
            json!([[[["name", "secret"]]]]),
            json!([[[["name"]]]]),
        ),
        (
            r#"MATCH (n:Person {name: "Alice"}) RETURN [(n)-[:KNOWS]->(b) | labels(b)] AS x"#,
            json!([[[["Person"]]]]),
            json!([[[["Person"]]]]),
        ),
        // The list of an UNWIND.
        (
            r#"MATCH (n:Person {name: "Alice"}) UNWIND [(n)-[:KNOWS]->(b) | labels(b)] AS x RETURN x"#,
            json!([[["Person"]]]),
            json!([[["Person"]]]),
        ),
        // A projection that needs both steps: an embedded pattern, and metadata
        // outside it and inside it.
        (
            r#"MATCH (n:Person {name: "Alice"})
               RETURN [(n)-[:KNOWS]->(b) | [size(keys(b)), EXISTS { (b)<-[:KNOWS]-(:Person) }, [(b)<-[:KNOWS]-(c) | keys(c)]]] AS x"#,
            json!([[[[2, true, [["name", "secret"]]]]]]),
            json!([[[[1, true, [["name"]]]]]]),
        ),
    ] {
        for (db, expected) in [(&db_root, root), (&db_policy, policed)] {
            let rows = fluree
                .query_cypher(db, q)
                .await
                .expect("cypher pattern comprehension")
                .to_jsonld_async(db.as_graph_db_ref())
                .await
                .expect("jsonld");
            assert_eq!(rows, expected, "{q}: {rows}");
        }
    }
}

#[tokio::test]
async fn cypher_where_metadata_filter_under_policy_sees_filtered_flakes() {
    // A WHERE referencing a metadata read must also resolve through the policy
    // filter (FilterOperator's async path), not the synchronous inline path.
    // `size(keys(n)) > 1` is true only when a node has >1 visible data property;
    // under the deny-secret policy each node has just `name`, so none match.
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "it/policy-cypher:where";
    let l = seed(&fluree, ledger_id).await;

    let qc_opts = GovernanceOptions {
        policy: Some(deny_secret_policy()),
        default_allow: Some(true),
        ..Default::default()
    };
    let db_policy = fluree
        .db_with_policy(ledger_id, &qc_opts)
        .await
        .expect("db_with_policy");

    let q = "MATCH (n:Person) WHERE size(keys(n)) > 1 RETURN n.name AS name ORDER BY name";

    let policed = fluree
        .query_cypher(&db_policy, q)
        .await
        .expect("cypher where-metadata under policy")
        .to_jsonld_async(db_policy.as_graph_db_ref())
        .await
        .expect("jsonld");
    assert_eq!(
        policed.as_array().map_or(0, Vec::len),
        0,
        "with secret hidden, each node has a single visible key → none pass size>1: {policed}"
    );

    // Positive control: without policy both keys are visible, so both pass.
    let db_root = graphdb_from_ledger(&l);
    let rooted = fluree
        .query_cypher(&db_root, q)
        .await
        .expect("cypher where-metadata root")
        .to_jsonld_async(db_root.as_graph_db_ref())
        .await
        .expect("jsonld");
    assert_eq!(
        rooted.as_array().map_or(0, Vec::len),
        2,
        "without policy both keys visible → both nodes pass size>1: {rooted}"
    );
}

#[tokio::test]
async fn cypher_with_where_metadata_after_aggregation_under_policy_sees_filtered_flakes() {
    // After an aggregating WITH, the WHERE lowers to HAVING, which evaluates
    // with FILTER's predicate: a metadata read resolves through the policy
    // filter. With the synchronous readers (fail-closed under policy) keys(n)
    // read as empty, so `size(keys(n)) = 1` matched no node.
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "it/policy-cypher:with-where";
    let l = seed(&fluree, ledger_id).await;

    let qc_opts = GovernanceOptions {
        policy: Some(deny_secret_policy()),
        default_allow: Some(true),
        ..Default::default()
    };
    let db_policy = fluree
        .db_with_policy(ledger_id, &qc_opts)
        .await
        .expect("db_with_policy");
    let q = |keys: usize| {
        format!(
            "MATCH (n:Person) WITH n, count(*) AS c WHERE size(keys(n)) = {keys} \
             RETURN n.name AS name ORDER BY name"
        )
    };

    let policed = fluree
        .query_cypher(&db_policy, &q(1))
        .await
        .expect("cypher with-where metadata under policy")
        .to_jsonld_async(db_policy.as_graph_db_ref())
        .await
        .expect("jsonld");
    assert_eq!(
        all_strings(&policed),
        ["Alice", "Bob"],
        "with secret hidden, each node has one visible key: {policed}"
    );

    // Control: without policy each node has both keys.
    let db_root = graphdb_from_ledger(&l);
    let rooted = fluree
        .query_cypher(&db_root, &q(2))
        .await
        .expect("cypher with-where metadata root")
        .to_jsonld_async(db_root.as_graph_db_ref())
        .await
        .expect("jsonld");
    assert_eq!(
        all_strings(&rooted),
        ["Alice", "Bob"],
        "without policy each node has two keys: {rooted}"
    );
}

/// Every string inside a typed cell tree (node labels, property keys and
/// values, nested lists/maps), for leak assertions on the Bolt-facing
/// typed-table formatter.
fn typed_cell_strings(
    cell: &fluree_db_api::format::cypher_typed::CypherCell,
    out: &mut Vec<String>,
) {
    use fluree_db_api::format::cypher_typed::CypherCell;
    match cell {
        CypherCell::Value(v) => flatten_strings(v, out),
        CypherCell::Decimal(s) | CypherCell::BigInt(s) => out.push(s.clone()),
        CypherCell::Temporal(_) => {}
        CypherCell::List(cells) => cells.iter().for_each(|c| typed_cell_strings(c, out)),
        CypherCell::Map(entries) => entries.iter().for_each(|(k, c)| {
            out.push(k.clone());
            typed_cell_strings(c, out);
        }),
        CypherCell::Node(n) => {
            out.push(n.iri.to_string());
            out.extend(n.labels.iter().map(ToString::to_string));
            for (k, c) in &n.properties {
                out.push(k.to_string());
                typed_cell_strings(c, out);
            }
        }
        CypherCell::Relationship(r) => {
            out.push(r.type_name.to_string());
            for (k, c) in &r.properties {
                out.push(k.to_string());
                typed_cell_strings(c, out);
            }
        }
        CypherCell::Path(p) => {
            for n in &p.nodes {
                typed_cell_strings(&CypherCell::Node(Box::new(n.clone())), out);
            }
            for r in &p.rels {
                typed_cell_strings(&CypherCell::Relationship(Box::new(r.clone())), out);
            }
        }
    }
}

#[tokio::test]
async fn cypher_typed_table_under_policy_filters_node_hydration() {
    // The typed-table formatter (Bolt's node/relationship transport) hydrates
    // node properties from raw SPOT state at format time — a read that
    // bypasses the scan operators. Under a view policy that hydration must
    // filter per flake (it used to fail closed instead).
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "it/policy-cypher:typed-table";
    let l = seed(&fluree, ledger_id).await;

    let qc_opts = GovernanceOptions {
        policy: Some(deny_secret_policy()),
        default_allow: Some(true),
        ..Default::default()
    };
    let db_policy = fluree
        .db_with_policy(ledger_id, &qc_opts)
        .await
        .expect("db_with_policy");

    let q = "MATCH (n:Person) RETURN n ORDER BY n.name";
    let (_, rows) = fluree
        .query_cypher(&db_policy, q)
        .await
        .expect("cypher typed under policy")
        .to_cypher_typed_table(&db_policy)
        .await
        .expect("typed table must work under a view policy (filtered, not refused)");

    let mut strings = Vec::new();
    for row in &rows {
        for cell in row {
            typed_cell_strings(cell, &mut strings);
        }
    }
    assert!(
        !strings
            .iter()
            .any(|s| s.contains("SECRET") || s == "secret"),
        "hydrated node must not carry the policy-hidden property: {strings:?}"
    );
    assert!(
        strings.iter().any(|s| s == "Alice"),
        "hydrated node must keep visible properties: {strings:?}"
    );
    assert!(
        strings.iter().any(|s| s == "Person"),
        "hydrated node must keep its labels: {strings:?}"
    );

    // Positive control: the same typed table without policy carries the secret.
    let db_root = graphdb_from_ledger(&l);
    let (_, rows) = fluree
        .query_cypher(&db_root, q)
        .await
        .expect("cypher typed root")
        .to_cypher_typed_table(&db_root)
        .await
        .expect("typed table");
    let mut strings = Vec::new();
    for row in &rows {
        for cell in row {
            typed_cell_strings(cell, &mut strings);
        }
    }
    assert!(
        strings.iter().any(|s| s.contains("SECRET")),
        "without policy the secret property is present: {strings:?}"
    );
}

#[tokio::test]
async fn cypher_list_comprehension_member_under_policy_is_filtered() {
    // The loop-local `x.secret` is an `Expression::Member` over a list element,
    // the one metadata path that bypasses the scan join — it must resolve
    // through the policy-filtered async path.
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "it/policy-cypher:comprehension";
    let l = seed(&fluree, ledger_id).await;

    let qc_opts = GovernanceOptions {
        policy: Some(deny_secret_policy()),
        default_allow: Some(true),
        ..Default::default()
    };
    let db_policy = fluree
        .db_with_policy(ledger_id, &qc_opts)
        .await
        .expect("db_with_policy");

    let q = "MATCH (n:Person) WITH collect(n) AS ns \
             RETURN [x IN ns | x.secret] AS secrets";

    let policed = fluree
        .query_cypher(&db_policy, q)
        .await
        .expect("cypher comprehension under policy")
        .to_jsonld_async(db_policy.as_graph_db_ref())
        .await
        .expect("jsonld");
    assert!(
        !all_strings(&policed).iter().any(|s| s.contains("SECRET")),
        "[x IN ns | x.secret] must not leak hidden values under policy: {policed}"
    );

    // Positive control under no policy: the secrets ARE projected.
    let db_root = graphdb_from_ledger(&l);
    let rooted = fluree
        .query_cypher(&db_root, q)
        .await
        .expect("cypher comprehension root")
        .to_jsonld_async(db_root.as_graph_db_ref())
        .await
        .expect("jsonld");
    assert!(
        all_strings(&rooted).iter().any(|s| s.contains("SECRET")),
        "without policy, [x IN ns | x.secret] must project the secrets: {rooted}"
    );
}

/// The `db.*`/`apoc.meta.data` procedure shims answer from aggregate ledger
/// stats rather than a per-flake scan, so they need their own policy gate —
/// a restricted identity must not see a policy-hidden property key in the
/// catalog, nor its count via `apoc.meta.data`.
#[tokio::test]
async fn cypher_call_procedures_hide_policy_denied_property() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "it/policy-cypher:procedures";
    let l = seed(&fluree, ledger_id).await;

    let qc_opts = GovernanceOptions {
        policy: Some(deny_secret_policy()),
        default_allow: Some(true),
        ..Default::default()
    };
    let db_policy = fluree
        .db_with_policy(ledger_id, &qc_opts)
        .await
        .expect("db_with_policy");

    let keys = fluree
        .query_cypher(&db_policy, "CALL db.propertyKeys()")
        .await
        .expect("db.propertyKeys under policy")
        .to_jsonld_async(db_policy.as_graph_db_ref())
        .await
        .expect("jsonld");
    let keys: Vec<String> = keys
        .as_array()
        .expect("rows")
        .iter()
        .map(|row| row[0].as_str().expect("string cell").to_string())
        .collect();
    assert!(
        keys.contains(&"name".to_string()),
        "the visible `name` property key must still be listed: {keys:?}"
    );
    assert!(
        !keys.contains(&"secret".to_string()),
        "the policy-denied `secret` property key must not be listed: {keys:?}"
    );

    let meta = fluree
        .query_cypher(
            &db_policy,
            "CALL apoc.meta.data() YIELD property RETURN property",
        )
        .await
        .expect("apoc.meta.data under policy")
        .to_jsonld_async(db_policy.as_graph_db_ref())
        .await
        .expect("jsonld");
    let meta_props: Vec<String> = meta
        .as_array()
        .expect("rows")
        .iter()
        .map(|row| row[0].as_str().expect("string cell").to_string())
        .collect();
    assert!(
        !meta_props.contains(&"secret".to_string()),
        "apoc.meta.data must not surface the policy-denied `secret` property: {meta_props:?}"
    );

    // Positive control: the same procedures under no policy DO list `secret`,
    // proving the read works generally and is only filtered, not disabled.
    let db_root = graphdb_from_ledger(&l);
    let rooted_keys = fluree
        .query_cypher(&db_root, "CALL db.propertyKeys()")
        .await
        .expect("db.propertyKeys root")
        .to_jsonld_async(db_root.as_graph_db_ref())
        .await
        .expect("jsonld");
    let rooted_keys: Vec<String> = rooted_keys
        .as_array()
        .expect("rows")
        .iter()
        .map(|row| row[0].as_str().expect("string cell").to_string())
        .collect();
    assert!(
        rooted_keys.contains(&"secret".to_string()),
        "without policy, db.propertyKeys() must list `secret`: {rooted_keys:?}"
    );
}

/// Under ledger reasoning defaults a typed node renders what the query saw:
/// a rule makes `alice` a `HighEarner`, so a root caller sees that label,
/// and a deny on the class hides every fact of hers from a restricted one,
/// though a visible edge from `eve` still reaches her node.
#[tokio::test]
async fn cypher_typed_node_renders_what_a_reasoning_query_saw() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "it/policy-cypher:reasoned-node";
    let ledger = genesis_ledger(&fluree, ledger_id).await;
    let rule = json!({
        "@context": {},
        "where": [{"@id": "?p", "salary": "?s"}, ["filter", "(> ?s 200000)"]],
        "insert": {"@id": "?p", "@type": "HighEarner"}
    });
    let ledger = fluree
        .insert(
            ledger,
            &json!({
                "@context": {"f": "https://ns.flur.ee/db#"},
                "@graph": [
                    {"@id": "highEarnerRule", "f:rule": {"@type": "@json", "@value": rule}},
                    {"@id": "alice", "@type": "Person", "name": "Alice", "salary": 250_000},
                    {"@id": "eve", "@type": "Person", "name": "Eve", "knows": {"@id": "alice"}}
                ]
            }),
        )
        .await
        .expect("seed")
        .ledger;
    fluree
        .stage_owned(ledger)
        .upsert_turtle(&format!(
            r"
            @prefix f:   <https://ns.flur.ee/db#> .
            @prefix rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .
            GRAPH <urn:fluree:{ledger_id}#config> {{
                <urn:cfg:main> rdf:type f:LedgerConfig ;
                               f:reasoningDefaults <urn:cfg:reason> .
                <urn:cfg:reason> f:reasoningModes f:datalog .
            }}
            "
        ))
        .execute()
        .await
        .expect("reasoning defaults");
    let opts = GovernanceOptions {
        policy: Some(json!([{
            "@id": "denyHighEarner",
            "f:required": true,
            "f:onClass": [{"@id": "HighEarner"}],
            "f:action": "f:view",
            "f:allow": false
        }])),
        default_allow: Some(true),
        ..Default::default()
    };
    let restricted = fluree
        .db_with_policy(ledger_id, &opts)
        .await
        .expect("db_with_policy");
    let root = graphdb_from_ledger(&fluree.ledger(ledger_id).await.unwrap());
    let typed = |db: fluree_db_api::GraphDb, q: &'static str| {
        let fluree = &fluree;
        async move {
            let result = fluree.query_cypher(&db, q).await.expect("query");
            result.to_cypher_typed_table(&db).await.map(|(_, rows)| {
                let mut strings = Vec::new();
                for cell in rows.iter().flatten() {
                    typed_cell_strings(cell, &mut strings);
                }
                strings
            })
        }
    };
    let node = "MATCH (e:Person {name: 'Eve'})-[:knows]->(n) RETURN n";

    let rendered = typed(root, node).await.expect("root node");
    for expected in ["alice", "HighEarner", "Person", "Alice", "salary"] {
        assert!(rendered.iter().any(|s| s == expected), "{rendered:?}");
    }
    let rendered = typed(restricted.clone(), node)
        .await
        .expect("restricted node");
    assert_eq!(rendered, vec!["alice".to_string()]);
    let eve = "MATCH (e:Person {name: 'Eve'}) RETURN e";
    let rendered = typed(restricted, eve).await.expect("restricted eve");
    for expected in ["eve", "Person", "Eve"] {
        assert!(rendered.iter().any(|s| s == expected), "{rendered:?}");
    }
}
