//! What a policy-restricted caller may set on reasoning the ledger's rules
//! run under.
//!
//! The administrator's stored rules decide what is derived, and a class or
//! `f:query` policy reading derived facts decides from that what a caller
//! sees. A caller under a non-root view policy may therefore not choose the
//! inputs that shape the closure: the evaluation time rule bodies read
//! (`reasoningTime`). Each is refused with a 400, as query-time rules are,
//! and the same query runs without it, and with it for an unrestricted
//! caller.

use crate::support::{genesis_ledger, normalize_rows};
use fluree_db_api::{FlureeBuilder, GovernanceOptions};
use serde_json::{json, Value};

const EX: &str = "http://example.org/";

fn context() -> Value {
    json!({
        "ex": EX,
        "f": "https://ns.flur.ee/db#",
        "xsd": "http://www.w3.org/2001/XMLSchema#"
    })
}

fn stored_rule(id: &str, rule: Value) -> Value {
    json!({"@id": id, "f:rule": {"@type": "@json", "@value": rule}})
}

/// A grant `ex:u` held on `ex:secret` until 2020: an administrator's rule
/// derives `ex:u ex:mayRead ex:secret` while the grant has not expired at
/// the evaluation time (`NOW()`).
fn grants() -> Value {
    json!({
        "@context": context(),
        "@graph": [
            stored_rule("ex:grantRule", json!({
                "@context": {"ex": EX},
                "where": [
                    {"@id": "?g", "ex:grantee": "?u", "ex:doc": "?d", "ex:until": "?until"},
                    ["filter", "(> ?until (now))"]
                ],
                "insert": {"@id": "?u", "ex:mayRead": {"@id": "?d"}}
            })),
            {"@id": "ex:u", "ex:name": "U"},
            {
                "@id": "ex:g1",
                "ex:grantee": {"@id": "ex:u"},
                "ex:doc": {"@id": "ex:secret"},
                "ex:until": {"@value": "2020-01-01T00:00:00Z", "@type": "xsd:dateTime"}
            },
            {"@id": "ex:secret", "ex:title": "Secret"}
        ]
    })
}

/// `ex:u` may view a subject it may read (`?$identity ex:mayRead ?$this`),
/// and nothing else.
fn as_grantee() -> Value {
    json!({
        "identity": format!("{EX}u"),
        "policy": [{
            "@id": "ex:readGranted",
            "f:action": "f:view",
            "f:query": {"@type": "@json", "@value": {
                "@context": {"ex": EX},
                "where": {"@id": "?$identity", "ex:mayRead": {"@id": "?$this"}}
            }}
        }],
        "default-allow": false
    })
}

fn title_query(ledger_id: &str, extra: Value) -> Value {
    let mut query = json!({
        "@context": context(),
        "from": ledger_id,
        "select": "?t",
        "where": {"@id": "ex:secret", "ex:title": "?t"},
        "reasoning": "datalog"
    });
    for (key, value) in extra.as_object().expect("an object") {
        query[key] = value.clone();
    }
    query
}

/// A time before the grant expired: what the caller would choose to regain
/// access.
const BEFORE_EXPIRY: &str = "2019-06-01T00:00:00Z";

/// A restricted caller's `reasoningTime` is refused on both surfaces: the
/// administrator's rule reads `NOW()`, and the policy reads what it derives,
/// so choosing the time chooses access. Without the time, the expired grant
/// derives nothing and the title stays hidden; an unrestricted caller may
/// still set it.
#[tokio::test]
async fn a_restricted_caller_may_not_set_the_reasoning_time() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "test/policy-inputs/time:main";
    let ledger = genesis_ledger(&fluree, ledger_id);
    fluree.insert(ledger, &grants()).await.expect("seed");
    let titles = |result: fluree_db_api::QueryResult, snapshot| -> Vec<Value> {
        normalize_rows(&result.to_jsonld(snapshot).expect("to_jsonld"))
    };
    let loaded = fluree.ledger(ledger_id).await.expect("load");

    // Unrestricted, the requested time sets the clock.
    let root = fluree
        .query_connection(&title_query(
            ledger_id,
            json!({"reasoningTime": BEFORE_EXPIRY}),
        ))
        .await
        .expect("an unrestricted caller sets the time");
    assert_eq!(titles(root, &loaded.snapshot), vec![json!("Secret")]);

    // Restricted, without a time: the grant has expired.
    let hidden = fluree
        .query_connection(&title_query(ledger_id, json!({"opts": as_grantee()})))
        .await
        .expect("a restricted caller reasons at the commit time");
    assert_eq!(titles(hidden, &loaded.snapshot), Vec::<Value>::new());

    // Restricted, with a time before the grant expired.
    let mut opts = as_grantee();
    opts["reasoningTime"] = json!(BEFORE_EXPIRY);
    let jsonld = fluree
        .query_connection(&title_query(ledger_id, json!({"opts": opts})))
        .await;
    let sparql = fluree
        .query_from()
        .sparql(&format!(
            "# PRAGMA reasoning: datalog\n\
             # PRAGMA reasoning-time: {BEFORE_EXPIRY}\n\
             PREFIX ex: <{EX}>\n\
             SELECT ?t FROM <{ledger_id}> WHERE {{ ex:secret ex:title ?t }}"
        ))
        .connection_opts(GovernanceOptions {
            identity: Some(format!("{EX}u")),
            policy: Some(as_grantee()["policy"].clone()),
            default_allow: Some(false),
            ..Default::default()
        })
        .execute()
        .await;
    for (result, surface) in [(jsonld, "JSON-LD"), (sparql, "SPARQL")] {
        let err = match result {
            Ok(rows) => panic!(
                "{surface}: the caller's time was used: {:?}",
                titles(rows, &loaded.snapshot)
            ),
            Err(err) => err,
        };
        assert_eq!(err.status_code(), 400, "{surface}: {err}");
        assert!(
            err.to_string()
                .contains("a query's reasoningTime needs an unrestricted view"),
            "{surface}: {err}"
        );
    }
}
