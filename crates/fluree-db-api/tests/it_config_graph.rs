//! Config graph integration tests
//!
//! End-to-end coverage that the config graph (g_id=2) is reserved/readable,
//! config can be written via TriG, defaults apply automatically, per-graph
//! overrides work, override control blocks/permits query-time overrides,
//! and config is time-travel consistent.

use crate::support;
use crate::support::genesis_ledger;
use fluree_db_api::config_resolver;
use fluree_db_api::{FlureeBuilder, GovernanceOptions, QueryExecutionOptions, VerifiedIdentity};
use serde_json::json;

/// Build the config graph IRI for a canonical ledger id.
fn config_graph_iri(ledger_id: &str) -> String {
    format!("urn:fluree:{ledger_id}#config")
}

/// Commit a JSON-LD insert without the API's post-staging checks (SHACL,
/// uniqueness, the config guard): the way history written before those
/// checks existed reaches a ledger. Seeds degenerate config state.
async fn commit_unchecked(
    fluree: &fluree_db_api::Fluree,
    ledger: fluree_db_api::LedgerState,
    doc: &serde_json::Value,
) -> fluree_db_api::LedgerState {
    let ledger_id = ledger.snapshot.ledger_id.to_string();
    let mut ns = fluree_db_transact::NamespaceRegistry::from_db(&ledger.snapshot);
    let txn = fluree_db_transact::parse_transaction(
        doc,
        fluree_db_transact::TxnType::Insert,
        fluree_db_transact::TxnOpts::default(),
        &mut ns,
        &ledger_id,
    )
    .expect("parse");
    let (view, ns) =
        fluree_db_transact::stage(ledger, txn, ns, fluree_db_transact::StageOptions::new())
            .await
            .expect("stage");
    fluree
        .commit_staged(
            view,
            ns,
            &fluree.default_index_config(),
            fluree_db_api::CommitOpts::default(),
        )
        .await
        .expect("commit")
        .1
}

/// The codes of a ledger's `configDiagnostics` (ledger info), sorted.
async fn config_diagnostic_codes(fluree: &fluree_db_api::Fluree, ledger_id: &str) -> Vec<String> {
    let info = fluree
        .ledger_info(ledger_id)
        .execute()
        .await
        .expect("ledger info");
    let mut codes: Vec<String> = info
        .get("configDiagnostics")
        .and_then(serde_json::Value::as_array)
        .map(|d| {
            d.iter()
                .filter_map(|d| d["code"].as_str().map(String::from))
                .collect()
        })
        .unwrap_or_default();
    codes.sort();
    codes
}

/// A config with two `f:shaclDefaults` values: the group whose IRI sorts first
/// is empty in `#config` (its field was written to the default graph, the
/// #1979 shape), the other is the corrected group. Written without the config
/// guard, as a config re-inserted before the guard existed would be.
async fn seed_double_shacl_pointer(
    fluree: &fluree_db_api::Fluree,
    ledger: fluree_db_api::LedgerState,
) -> fluree_db_api::LedgerState {
    commit_unchecked(
        fluree,
        ledger,
        &json!({
            "@context": {"f": "https://ns.flur.ee/db#"},
            "@graph": [
                {
                    "@id": "urn:it:cfg:ledger",
                    "@type": "f:LedgerConfig",
                    "@graph": "config",
                    "f:shaclDefaults": [
                        {"@id": "urn:it:cfg:a-empty"},
                        {"@id": "urn:it:cfg:b-full", "f:shaclEnabled": true}
                    ]
                },
                {"@id": "urn:it:cfg:a-empty", "f:shaclEnabled": true}
            ]
        }),
    )
    .await
}

/// A double group pointer resolves deterministically to the non-empty group
/// (lowest IRI among the non-empty ones). The first binding used to win,
/// which here is the empty group: SHACL read as disabled.
#[tokio::test]
async fn reader_picks_the_non_empty_group_of_a_double_pointer() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "it/config-double-pointer:main";
    seed_double_shacl_pointer(&fluree, genesis_ledger(&fluree, ledger_id).await).await;
    let view = fluree.db(ledger_id).await.unwrap();
    let shacl = view
        .ledger_config()
        .and_then(|c| c.shacl.clone())
        .expect("a SHACL group is read");
    assert_eq!(shacl.enabled, Some(true), "the populated group wins");
}

/// Ledger info reports the degenerate state: the ambiguous pointer, the
/// empty group, and the fields stranded in the default graph.
#[tokio::test]
async fn diagnostics_report_empty_stranded_and_ambiguous_config() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "it/config-diagnostics:main";
    seed_double_shacl_pointer(&fluree, genesis_ledger(&fluree, ledger_id).await).await;
    assert_eq!(
        config_diagnostic_codes(&fluree, ledger_id).await,
        ["ambiguous-pointer", "empty-group", "stranded-fields"]
    );
}

/// The query group is diagnosed like every setting group: one whose
/// `f:unionDefaultGraph` was written outside the config graph reads as empty,
/// with its field stranded.
#[tokio::test]
async fn diagnostics_report_an_empty_query_group() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "it/config-diagnostics-query:main";
    commit_unchecked(
        &fluree,
        genesis_ledger(&fluree, ledger_id).await,
        &json!({
            "@context": {"f": "https://ns.flur.ee/db#"},
            "@graph": [
                {
                    "@id": "urn:it:cfg:ledger",
                    "@type": "f:LedgerConfig",
                    "@graph": "config",
                    "f:queryDefaults": {"@id": "urn:it:cfg:query"}
                },
                {"@id": "urn:it:cfg:query", "f:unionDefaultGraph": true}
            ]
        }),
    )
    .await;
    assert_eq!(
        config_diagnostic_codes(&fluree, ledger_id).await,
        ["empty-group", "stranded-fields"]
    );
    let view = fluree.db(ledger_id).await.unwrap();
    assert!(
        view.ledger_config().and_then(|c| c.query.clone()).is_none(),
        "an empty query group reads as absent"
    );
}

/// Shapes with no config enabling SHACL are reported ("shapes present; SHACL
/// enforcement not configured"); enabling SHACL on the existing config
/// subject clears it.
#[tokio::test]
async fn diagnostics_report_shapes_without_enforcement() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "it/config-diagnostics-shapes:main";
    let ledger = fluree
        .insert(
            genesis_ledger(&fluree, ledger_id).await,
            &json!({
                "@context": {"sh": "http://www.w3.org/ns/shacl#", "ex": "http://example.org/"},
                "@id": "ex:PersonShape",
                "@type": "sh:NodeShape",
                "sh:targetClass": {"@id": "ex:Person"}
            }),
        )
        .await
        .unwrap()
        .ledger;
    assert_eq!(
        config_diagnostic_codes(&fluree, ledger_id).await,
        ["shacl-not-configured"]
    );

    fluree
        .insert(
            ledger,
            &json!({
                "@context": {"f": "https://ns.flur.ee/db#"},
                "@id": "urn:it:cfg:ledger",
                "@type": "f:LedgerConfig",
                "@graph": "config",
                "f:shaclDefaults": {"f:shaclEnabled": true}
            }),
        )
        .await
        .unwrap();
    assert!(config_diagnostic_codes(&fluree, ledger_id).await.is_empty());

    // An untyped shape (a target predicate and no `sh:NodeShape` type) is a
    // shape the compiler enforces where SHACL is on, so it is reported too.
    let ledger_id = "it/config-diagnostics-untyped-shape:main";
    let ledger = fluree
        .insert(
            genesis_ledger(&fluree, ledger_id).await,
            &json!({
                "@context": {"sh": "http://www.w3.org/ns/shacl#", "ex": "http://example.org/"},
                "@id": "ex:PersonShape",
                "sh:targetClass": {"@id": "ex:Person"},
                "sh:property": {"sh:path": {"@id": "ex:name"}, "sh:minCount": 1}
            }),
        )
        .await
        .unwrap()
        .ledger;
    assert_eq!(
        config_diagnostic_codes(&fluree, ledger_id).await,
        ["shacl-not-configured"]
    );

    // SHACL switched off in the config is the ledger's posture, not a gap.
    fluree
        .insert(
            ledger,
            &json!({
                "@context": {"f": "https://ns.flur.ee/db#"},
                "@id": "urn:it:cfg:ledger",
                "@type": "f:LedgerConfig",
                "@graph": "config",
                "f:shaclDefaults": {"f:shaclEnabled": false}
            }),
        )
        .await
        .unwrap();
    assert!(config_diagnostic_codes(&fluree, ledger_id).await.is_empty());
}

/// SHACL enabled for one graph only is configured: the shapes are enforced
/// there, so no "not configured" diagnostic is reported.
#[tokio::test]
async fn diagnostics_count_shacl_enabled_for_one_graph() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "it/config-diagnostics-graph-shacl:main";
    fluree
        .insert(
            genesis_ledger(&fluree, ledger_id).await,
            &json!({
                "@context": {
                    "f": "https://ns.flur.ee/db#",
                    "sh": "http://www.w3.org/ns/shacl#",
                    "ex": "http://example.org/"
                },
                "@graph": [
                    {
                        "@id": "ex:PersonShape",
                        "@type": "sh:NodeShape",
                        "sh:targetClass": {"@id": "ex:Person"}
                    },
                    {
                        "@id": "urn:it:cfg:ledger",
                        "@type": "f:LedgerConfig",
                        "@graph": "config",
                        "f:graphOverrides": {
                            "@id": "urn:it:cfg:scratch",
                            "@type": "f:GraphConfig",
                            "f:targetGraph": {"@id": "http://example.org/scratch"},
                            "f:shaclDefaults": {"f:shaclEnabled": true}
                        }
                    }
                ]
            }),
        )
        .await
        .unwrap();
    assert!(config_diagnostic_codes(&fluree, ledger_id).await.is_empty());
}

/// Two graph overrides for one graph: the reader uses one of them, and ledger
/// info says so.
#[tokio::test]
async fn diagnostics_report_duplicate_graph_overrides() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "it/config-diagnostics-dup-override:main";
    let cfg = config_graph_iri(ledger_id);
    fluree
        .stage_owned(genesis_ledger(&fluree, ledger_id).await)
        .upsert_turtle(&format!(
            r"
            @prefix f: <https://ns.flur.ee/db#> .
            @prefix rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .

            GRAPH <{cfg}> {{
                <urn:config:main> rdf:type f:LedgerConfig ;
                    f:graphOverrides <urn:config:a>, <urn:config:b> .
                <urn:config:a> rdf:type f:GraphConfig ;
                    f:targetGraph <http://example.org/scratch> ;
                    f:shaclDefaults <urn:config:a-shacl> .
                <urn:config:a-shacl> f:shaclEnabled true .
                <urn:config:b> rdf:type f:GraphConfig ;
                    f:targetGraph <http://example.org/scratch> ;
                    f:shaclDefaults <urn:config:b-shacl> .
                <urn:config:b-shacl> f:shaclEnabled false .
            }}
        "
        ))
        .execute()
        .await
        .expect("config write");
    assert_eq!(
        config_diagnostic_codes(&fluree, ledger_id).await,
        ["duplicate-graph-override"]
    );
}

/// A clean config has no diagnostics (the field is omitted).
#[tokio::test]
async fn diagnostics_are_empty_for_a_clean_config() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "it/config-diagnostics-clean:main";
    fluree
        .insert(
            genesis_ledger(&fluree, ledger_id).await,
            &json!({
                "@context": {"f": "https://ns.flur.ee/db#"},
                "@id": "urn:it:cfg:ledger",
                "@type": "f:LedgerConfig",
                "@graph": "config",
                "f:policyDefaults": {"f:defaultAllow": true}
            }),
        )
        .await
        .unwrap();
    assert!(config_diagnostic_codes(&fluree, ledger_id).await.is_empty());
}

// =============================================================================
// Config guard: degenerate config writes are refused
// =============================================================================

/// The message of a config write the guard refused, checked to render as a
/// parse error (the class clients map to a 400).
fn config_guard_refusal(err: fluree_db_api::ApiError) -> String {
    match err {
        fluree_db_api::ApiError::Transact(e @ fluree_db_transact::TransactError::Parse(_)) => {
            let message = e.to_string();
            assert!(message.starts_with("Parse error: "), "{message}");
            message
        }
        other => panic!("expected a config guard refusal, got {other:?}"),
    }
}

/// A config group whose fields land outside the config graph reads as empty,
/// so the write is refused, on each surface that can split one: a SPARQL blank
/// node shared across a GRAPH boundary, a TriG group named in the config graph
/// with its fields in the default graph, and a JSON-LD group explicitly scoped
/// to the default graph.
#[tokio::test]
async fn config_guard_refuses_a_group_split_across_graphs() {
    let ledger_id = "it/config-guard-split:main";
    let cfg = config_graph_iri(ledger_id);

    let fluree = FlureeBuilder::memory().build_memory();
    let err = sparql_update(
        &fluree,
        genesis_ledger(&fluree, ledger_id).await,
        &format!(
            "PREFIX f: <https://ns.flur.ee/db#> \
             INSERT DATA {{ \
               GRAPH <{cfg}> {{ <urn:config:main> a f:LedgerConfig ; f:shaclDefaults _:g }} \
               _:g f:shaclEnabled true \
             }}"
        ),
    )
    .await
    .expect_err("SPARQL: a blank group split across graphs");
    let message = config_guard_refusal(err);
    assert!(
        message.contains("f:shaclDefaults")
            && message.contains("f:shaclEnabled")
            && message.contains("the default graph"),
        "{message}"
    );

    let fluree = FlureeBuilder::memory().build_memory();
    let err = fluree
        .stage_owned(genesis_ledger(&fluree, ledger_id).await)
        .upsert_turtle(&format!(
            r"
            @prefix f: <https://ns.flur.ee/db#> .
            @prefix rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .

            GRAPH <{cfg}> {{
                <urn:config:main> rdf:type f:LedgerConfig ;
                                  f:shaclDefaults <urn:config:shacl> .
            }}
            <urn:config:shacl> f:shaclEnabled true .
        "
        ))
        .execute()
        .await
        .expect_err("TriG: the group's fields outside the config graph");
    config_guard_refusal(err);

    let fluree = FlureeBuilder::memory().build_memory();
    let err = fluree
        .insert(
            genesis_ledger(&fluree, ledger_id).await,
            &json!({
                "@context": {"f": "https://ns.flur.ee/db#"},
                "@id": "urn:config:main",
                "@type": "f:LedgerConfig",
                "@graph": "config",
                "f:shaclDefaults": {
                    "@id": "urn:config:shacl",
                    "@graph": "default",
                    "f:shaclEnabled": true
                }
            }),
        )
        .await
        .expect_err("JSON-LD: a group explicitly scoped out of the config graph");
    config_guard_refusal(err);
}

/// The same split cannot be reached in two accepted writes, in either order:
/// the edge first and the fields later outside the config graph (the #1979
/// shape: a policy group's `f:defaultAllow false` lost), or the fields first
/// outside it and the edge later. Moving the fields into the config graph in
/// the transaction that adds the edge is accepted.
#[tokio::test]
async fn config_guard_refuses_a_group_split_across_transactions() {
    let ledger_id = "it/config-guard-split-txns:main";
    let cfg = config_graph_iri(ledger_id);
    let f_ctx = json!({"f": "https://ns.flur.ee/db#"});

    // Edge first, fields later.
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger = sparql_update(
        &fluree,
        genesis_ledger(&fluree, ledger_id).await,
        &format!(
            "PREFIX f: <https://ns.flur.ee/db#> \
             INSERT DATA {{ GRAPH <{cfg}> {{ \
               <urn:config:main> a f:LedgerConfig ; f:policyDefaults <urn:config:policy> \
             }} }}"
        ),
    )
    .await
    .expect("the edge alone")
    .ledger;
    let err = fluree
        .insert(
            ledger,
            &json!({"@context": f_ctx, "@id": "urn:config:policy", "f:defaultAllow": false}),
        )
        .await
        .expect_err("the group's fields outside the config graph");
    let message = config_guard_refusal(err);
    assert!(
        message.contains("f:policyDefaults")
            && message.contains("f:defaultAllow")
            && message.contains("the default graph"),
        "{message}"
    );

    // Fields first, edge later.
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger = fluree
        .insert(
            genesis_ledger(&fluree, ledger_id).await,
            &json!({"@context": f_ctx, "@id": "urn:config:shacl", "f:shaclEnabled": true}),
        )
        .await
        .expect("f: data in the default graph, not yet part of any config")
        .ledger;
    let edge = format!(
        "PREFIX f: <https://ns.flur.ee/db#> \
         INSERT DATA {{ GRAPH <{cfg}> {{ \
           <urn:config:main> a f:LedgerConfig ; f:shaclDefaults <urn:config:shacl> \
         }} }}"
    );
    let err = sparql_update(&fluree, ledger.clone(), &edge)
        .await
        .expect_err("an edge to a group whose fields are in the default graph");
    let message = config_guard_refusal(err);
    assert!(
        message.contains("f:shaclDefaults")
            && message.contains("f:shaclEnabled")
            && message.contains("the default graph"),
        "{message}"
    );

    // The same edge, moving the fields into the config graph with it.
    let ledger = sparql_update(
        &fluree,
        ledger,
        &format!(
            "PREFIX f: <https://ns.flur.ee/db#> \
             DELETE {{ <urn:config:shacl> f:shaclEnabled true }} \
             INSERT {{ GRAPH <{cfg}> {{ \
               <urn:config:main> a f:LedgerConfig ; f:shaclDefaults <urn:config:shacl> . \
               <urn:config:shacl> f:shaclEnabled true \
             }} }} WHERE {{}}"
        ),
    )
    .await
    .expect("the repair moves the fields with the edge")
    .ledger;
    let view = fluree.db(ledger_id).await.unwrap();
    assert_eq!(
        view.ledger_config()
            .and_then(|c| c.shacl.clone())
            .and_then(|s| s.enabled),
        Some(true)
    );
    let _ = ledger;
}

// -----------------------------------------------------------------------------
// The guard on branch operations: they re-check the target's config groups.
// -----------------------------------------------------------------------------

/// The message of a branch operation the guard refused: a conflict with the
/// target's state, naming the group and the repair.
fn branch_op_refusal(err: fluree_db_api::ApiError, group: &str) -> String {
    assert_eq!(err.status_code(), 409, "{err}");
    let message = match err {
        fluree_db_api::ApiError::BranchConflict(message) => message,
        other => panic!("expected a branch conflict, got {other:?}"),
    };
    assert!(message.contains(group), "{message}");
    assert!(
        message.contains("Repairing a config split across graphs"),
        "{message}"
    );
    message
}

/// A ledger `name` with one data node, and a `dev` branch of it.
async fn ledger_with_branch(
    fluree: &fluree_db_api::Fluree,
    name: &str,
) -> fluree_db_api::LedgerState {
    let ledger = fluree.create_ledger(name).await.unwrap();
    let main = fluree
        .insert(
            ledger,
            &json!({"@context": {"ex": "http://example.org/"}, "@id": "ex:seed", "ex:p": 1}),
        )
        .await
        .unwrap()
        .ledger;
    fluree.create_branch(name, "dev", None, None).await.unwrap();
    main
}

/// A config linking the SHACL group `urn:config:shacl`, which has no fields
/// yet.
fn config_linking_the_shacl_group() -> serde_json::Value {
    json!({
        "@context": {"f": "https://ns.flur.ee/db#"},
        "@id": "urn:config:main",
        "@type": "f:LedgerConfig",
        "@graph": "config",
        "f:shaclDefaults": {"@id": "urn:config:shacl"}
    })
}

/// `urn:config:shacl f:shaclEnabled true`, written to the default graph.
fn shacl_group_field_in_the_default_graph() -> serde_json::Value {
    json!({
        "@context": {"f": "https://ns.flur.ee/db#"},
        "@id": "urn:config:shacl",
        "f:shaclEnabled": true
    })
}

/// Config written on a branch configures that branch only. A merge or
/// fast-forward carrying it into the branch's parent is refused, naming the
/// target's config graph; the preview reports it. Merging the other way, from
/// the branch a branch was created from, carries the parent's later config
/// changes into the branch, as the fork carried the earlier ones.
#[tokio::test]
async fn a_merge_carrying_config_written_on_another_branch_is_refused() {
    let edits = [
        // A group of the branch's own, on the config it read from main.
        "<urn:config:main> f:transactDefaults <urn:config:devtx> .
         <urn:config:devtx> f:uniqueEnabled true .",
        // A setting on a group main's config links.
        "<urn:config:shacl> f:validationMode f:ValidationWarn .",
    ];
    for (i, edit) in edits.into_iter().enumerate() {
        for fast_forward in [true, false] {
            let fluree = FlureeBuilder::memory().build_memory();
            let name = format!("it-config-branch-own-{i}-{fast_forward}");
            let ledger = fluree.create_ledger(&name).await.unwrap();
            let main = fluree
                .stage_owned(ledger)
                .upsert_turtle(&format!(
                    "@prefix f: <https://ns.flur.ee/db#> . @prefix ex: <http://example.org/> .
                     ex:seed ex:p 1 .
                     GRAPH <{}> {{ <urn:config:main> a f:LedgerConfig ;
                       f:shaclDefaults <urn:config:shacl> . <urn:config:shacl> f:shaclEnabled true . }}",
                    config_graph_iri(&format!("{name}:main"))
                ))
                .execute()
                .await
                .expect("main's config")
                .ledger;
            fluree
                .create_branch(&name, "dev", None, None)
                .await
                .unwrap();
            let dev_cfg = config_graph_iri(&format!("{name}:dev"));
            let dev = fluree.ledger(&format!("{name}:dev")).await.unwrap();
            fluree
                .stage_owned(dev)
                .upsert_turtle(&format!(
                    "@prefix f: <https://ns.flur.ee/db#> . GRAPH <{dev_cfg}> {{ {edit} }}"
                ))
                .execute()
                .await
                .expect("dev configures itself");
            if !fast_forward {
                fluree
                    .insert(main, &json!({"@context": {"ex": "http://example.org/"}, "@id": "ex:x", "ex:p": 2}))
                    .await
                    .unwrap();
            }
            let preview = fluree
                .merge_preview_with(
                    &name,
                    "dev",
                    None,
                    fluree_db_api::MergePreviewOpts::default(),
                )
                .await
                .expect("preview");
            assert!(
                !preview.mergeable,
                "{i}/{fast_forward}: the preview refuses"
            );
            let err = fluree
                .merge_branch(
                    &name,
                    "dev",
                    None,
                    fluree_db_api::ConflictStrategy::default(),
                )
                .await
                .expect_err("a merge carrying dev's config");
            assert_eq!(err.status_code(), 409, "{i}/{fast_forward}: {err}");
            let message = err.to_string();
            assert!(
                message.contains("this branch's config graph")
                    && message.contains(&config_graph_iri(&format!("{name}:main"))),
                "{i}/{fast_forward}: {message}"
            );
            let view = fluree.db(&format!("{name}:main")).await.unwrap();
            assert_eq!(
                view.ledger_config()
                    .and_then(|c| c.shacl.as_ref())
                    .and_then(|s| s.enabled),
                Some(true),
                "{i}/{fast_forward}: main's config is untouched"
            );
        }
    }

    // From the parent: main's config change after the fork merges into dev
    // and configures it.
    for fast_forward in [true, false] {
        let fluree = FlureeBuilder::memory().build_memory();
        let name = format!("it-config-branch-parent-{fast_forward}");
        let main = ledger_with_branch(&fluree, &name).await;
        if !fast_forward {
            let dev = fluree.ledger(&format!("{name}:dev")).await.unwrap();
            fluree
                .insert(
                    dev,
                    &json!({"@context": {"ex": "http://example.org/"}, "@id": "ex:d", "ex:p": 1}),
                )
                .await
                .unwrap();
        }
        fluree
            .stage_owned(main)
            .upsert_turtle(&format!(
                "@prefix f: <https://ns.flur.ee/db#> .
                 GRAPH <{}> {{ <urn:config:main> a f:LedgerConfig ;
                   f:shaclDefaults <urn:config:shacl> . <urn:config:shacl> f:shaclEnabled true . }}",
                config_graph_iri(&format!("{name}:main"))
            ))
            .execute()
            .await
            .expect("main's config");
        let preview = fluree
            .merge_preview_with(
                &name,
                "main",
                Some("dev"),
                fluree_db_api::MergePreviewOpts::default(),
            )
            .await
            .expect("preview");
        assert!(preview.mergeable, "{fast_forward}: the preview accepts");
        fluree
            .merge_branch(
                &name,
                "main",
                Some("dev"),
                fluree_db_api::ConflictStrategy::default(),
            )
            .await
            .expect("main's history merges into dev");
        let view = fluree.db(&format!("{name}:dev")).await.unwrap();
        assert_eq!(
            view.ledger_config()
                .and_then(|c| c.shacl.as_ref())
                .and_then(|s| s.enabled),
            Some(true),
            "{fast_forward}: main's config configures dev"
        );
    }

    // Plain data a branch wrote to its own config graph is refused the same
    // way, also into a target whose config governs no writes, where a
    // fast-forward is checked only when its commits carry config settings.
    for fast_forward in [true, false] {
        let fluree = FlureeBuilder::memory().build_memory();
        let name = format!("it-config-branch-own-data-{fast_forward}");
        let ledger = fluree.create_ledger(&name).await.unwrap();
        let main = fluree
            .insert(
                ledger,
                &json!({"@context": {"ex": "http://example.org/"}, "@id": "ex:seed", "ex:p": 1}),
            )
            .await
            .unwrap()
            .ledger;
        fluree
            .create_branch(&name, "dev", None, None)
            .await
            .unwrap();
        let dev_cfg = config_graph_iri(&format!("{name}:dev"));
        fluree
            .graph(&format!("{name}:dev"))
            .transact()
            .upsert_turtle(&format!(
                "@prefix ex: <http://example.org/> . GRAPH <{dev_cfg}> {{ ex:note ex:p 1 . }}"
            ))
            .commit()
            .await
            .expect("dev writes data to its config graph");
        if !fast_forward {
            fluree
                .insert(
                    main,
                    &json!({"@context": {"ex": "http://example.org/"}, "@id": "ex:x", "ex:p": 2}),
                )
                .await
                .unwrap();
        }
        let err = fluree
            .merge_branch(
                &name,
                "dev",
                None,
                fluree_db_api::ConflictStrategy::default(),
            )
            .await
            .expect_err("a merge carrying dev's config graph data");
        assert_eq!(err.status_code(), 409, "{fast_forward}: {err}");
        let message = err.to_string();
        assert!(
            message.contains("this branch's config graph")
                && message.contains(&config_graph_iri(&format!("{name}:main"))),
            "{fast_forward}: {message}"
        );
    }
}

/// A branch cannot write under its source's system graph IRIs: each branch
/// has its own config and txn-meta graphs, so on the branch a write naming the
/// source's config graph IRI (replacing or deleting a setting) or its txn-meta
/// graph IRI is refused (400), naming the IRI, and nothing reaches the source's
/// config.
#[tokio::test]
async fn a_branch_cannot_write_under_its_sources_system_graph_iris() {
    let fluree = FlureeBuilder::memory().build_memory();
    let name = "it-config-branch-target";
    let main_id = format!("{name}:main");
    let main_cfg = config_graph_iri(&main_id);
    let main_txn = fluree_db_core::graph_registry::txn_meta_graph_iri(&main_id);
    let ledger = fluree.create_ledger(name).await.unwrap();
    fluree
        .stage_owned(ledger)
        .upsert_turtle(&format!(
            "@prefix f: <https://ns.flur.ee/db#> . @prefix ex: <http://example.org/> .
             ex:seed ex:p 1 .
             GRAPH <{main_cfg}> {{ <urn:config:main> a f:LedgerConfig ;
               f:shaclDefaults <urn:config:shacl> . <urn:config:shacl> f:shaclEnabled true . }}"
        ))
        .execute()
        .await
        .expect("main's config");
    fluree.create_branch(name, "dev", None, None).await.unwrap();
    for (what, graph, edit) in [
        (
            "a setting replaced",
            &main_cfg,
            "DELETE DATA { GRAPH <IRI> { <urn:config:shacl> f:shaclEnabled true } } ;
             INSERT DATA { GRAPH <IRI> { <urn:config:shacl> f:shaclEnabled false } }",
        ),
        (
            "a setting deleted",
            &main_cfg,
            "DELETE DATA { GRAPH <IRI> { <urn:config:shacl> f:shaclEnabled true } }",
        ),
        (
            "commit metadata written",
            &main_txn,
            "INSERT DATA { GRAPH <IRI> { <urn:x:commit> f:message \"from dev\" } }",
        ),
    ] {
        let err = fluree
            .graph(&format!("{name}:dev"))
            .transact()
            .sparql_update(&format!(
                "PREFIX f: <https://ns.flur.ee/db#> {}",
                edit.replace("<IRI>", &format!("<{graph}>"))
            ))
            .commit()
            .await
            .map(|_| ())
            .expect_err(what);
        assert_eq!(err.status_code(), 400, "{what}: {err}");
        assert!(err.to_string().contains(graph.as_str()), "{what}: {err}");
    }
    let view = fluree.db(&main_id).await.unwrap();
    assert_eq!(
        view.ledger_config()
            .and_then(|c| c.shacl.as_ref())
            .and_then(|s| s.enabled),
        Some(true),
        "main's config is untouched"
    );
}

/// A merge may not split one of the target's config groups. After the fork
/// the target links a group from its config graph, and the branch writes the
/// group's field in the default graph (through JSON-LD, or SPARQL). Each
/// write is accepted where it is made; the merge that would bring them
/// together is refused, naming the group and the repair, and its preview
/// says so.
#[tokio::test]
async fn config_guard_refuses_a_merge_that_splits_a_group() {
    for (i, sparql) in [false, true].into_iter().enumerate() {
        let fluree = FlureeBuilder::memory().build_memory();
        let name = format!("it-config-guard-merge-split-{i}");
        let main = ledger_with_branch(&fluree, &name).await;
        fluree
            .insert(main, &config_linking_the_shacl_group())
            .await
            .expect("the target links the group");
        let dev = fluree.ledger(&format!("{name}:dev")).await.unwrap();
        if sparql {
            sparql_update(
                &fluree,
                dev,
                "PREFIX f: <https://ns.flur.ee/db#>
                 INSERT DATA { <urn:config:shacl> f:shaclEnabled true }",
            )
            .await
            .expect("the branch writes the field");
        } else {
            fluree
                .insert(dev, &shacl_group_field_in_the_default_graph())
                .await
                .expect("the branch writes the field");
        }

        let preview = fluree
            .merge_preview(&name, "dev", None)
            .await
            .expect("preview");
        assert!(!preview.fast_forward);
        assert!(!preview.mergeable);
        let validation = preview.validation.expect("the merge validates");
        assert!(!validation.conforms);
        let report = validation.report.unwrap_or_default();
        assert!(report.contains("urn:config:shacl"), "{report}");

        let err = fluree
            .merge_branch(
                &name,
                "dev",
                None,
                fluree_db_api::ConflictStrategy::default(),
            )
            .await
            .expect_err("the merge would split the group");
        branch_op_refusal(err, "urn:config:shacl");
    }
}

/// A fast-forward may not split one of the target's config groups either. The
/// target links a group before the fork; the branch carries the group's field
/// in the default graph from before these checks (seeded unchecked, as that
/// history reaches a ledger). The fast-forward is refused until the config is
/// repaired, and its preview says so.
#[tokio::test]
async fn config_guard_refuses_a_fast_forward_carrying_a_split_group() {
    let fluree = FlureeBuilder::memory().build_memory();
    let name = "it-config-guard-ff-split";
    let ledger = fluree.create_ledger(name).await.unwrap();
    fluree
        .insert(ledger, &config_linking_the_shacl_group())
        .await
        .expect("the target links the group");
    fluree.create_branch(name, "dev", None, None).await.unwrap();
    let dev = fluree.ledger(&format!("{name}:dev")).await.unwrap();
    commit_unchecked(&fluree, dev, &shacl_group_field_in_the_default_graph()).await;

    let preview = fluree
        .merge_preview(name, "dev", None)
        .await
        .expect("preview");
    assert!(preview.fast_forward);
    assert!(!preview.mergeable);
    let validation = preview
        .validation
        .expect("a fast-forward carrying config settings is checked");
    assert!(!validation.conforms);

    let err = fluree
        .merge_branch(
            name,
            "dev",
            None,
            fluree_db_api::ConflictStrategy::default(),
        )
        .await
        .expect_err("the fast-forward would split the group");
    branch_op_refusal(err, "urn:config:shacl");
}

/// A revert may not split a config group: undoing the repair of a split config
/// (the #1979 state, seeded unchecked, then repaired with the recipe that moves
/// the fields into the config graph) would put the field back where the reader
/// does not look. The revert is refused, and its preview says so.
#[tokio::test]
async fn config_guard_refuses_a_revert_that_undoes_a_repair() {
    let fluree = FlureeBuilder::memory().build_memory();
    let name = "it-config-guard-revert-repair";
    let cfg = config_graph_iri(&format!("{name}:main"));
    let ledger = fluree.create_ledger(name).await.unwrap();
    let ledger = commit_unchecked(
        &fluree,
        ledger,
        &json!({
            "@context": {"f": "https://ns.flur.ee/db#"},
            "@graph": [
                {
                    "@id": "urn:config:main",
                    "@type": "f:LedgerConfig",
                    "@graph": "config",
                    "f:shaclDefaults": {"@id": "urn:config:shacl"}
                },
                {"@id": "urn:config:shacl", "f:shaclEnabled": true}
            ]
        }),
    )
    .await;
    let repair = sparql_update(
        &fluree,
        ledger,
        &format!(
            "PREFIX f: <https://ns.flur.ee/db#>
             DELETE {{ ?n ?p ?o }}
             INSERT {{ GRAPH <{cfg}> {{ ?n ?p ?o }} }}
             WHERE {{ GRAPH <{cfg}> {{ ?parent f:shaclDefaults ?n }} ?n ?p ?o . }}"
        ),
    )
    .await
    .expect("the repair commits");
    let commit = fluree_db_api::CommitRef::Exact(repair.receipt.commit_id.clone());

    let preview = fluree
        .revert_commit_preview(name, "main", commit.clone())
        .await
        .expect("preview");
    assert!(!preview.revertable);
    let validation = preview.validation.expect("the revert validates");
    assert!(!validation.conforms);

    let err = fluree
        .revert_commit(name, "main", commit, fluree_db_api::ConflictStrategy::Abort)
        .await
        .expect_err("the revert would split the group again");
    branch_op_refusal(err, "urn:config:shacl");
}

/// The re-check does not stand in the way of a merge that leaves the target's
/// config groups whole: the target changes its config after the fork while
/// the branch writes data, an `f:enforceUnique` annotation among it, which
/// the guard looks at and accepts. The merge commits.
#[tokio::test]
async fn config_guard_merges_a_branch_while_the_target_changes_its_config() {
    let fluree = FlureeBuilder::memory().build_memory();
    let name = "it-config-guard-merge-clean";
    let main = ledger_with_branch(&fluree, name).await;
    fluree
        .insert(
            main,
            &json!({
                "@context": {"f": "https://ns.flur.ee/db#"},
                "@id": "urn:config:main",
                "@type": "f:LedgerConfig",
                "@graph": "config",
                "f:transactDefaults": {"@id": "urn:config:transact", "f:uniqueEnabled": true}
            }),
        )
        .await
        .expect("the target changes its config");
    let dev = fluree.ledger(&format!("{name}:dev")).await.unwrap();
    fluree
        .insert(
            dev,
            &json!({
                "@context": {"ex": "http://example.org/", "f": "https://ns.flur.ee/db#"},
                "@graph": [
                    {"@id": "ex:email", "f:enforceUnique": true},
                    {"@id": "ex:u1", "ex:email": "a@x"}
                ]
            }),
        )
        .await
        .expect("the branch writes data");

    let preview = fluree
        .merge_preview(name, "dev", None)
        .await
        .expect("preview");
    assert!(!preview.fast_forward);
    assert!(preview.mergeable);
    fluree
        .merge_branch(
            name,
            "dev",
            None,
            fluree_db_api::ConflictStrategy::default(),
        )
        .await
        .expect("the merge leaves the config groups whole");
}

/// A revert that leaves the config groups whole is accepted: switching SHACL
/// off and reverting that brings the setting back, with one value.
#[tokio::test]
async fn config_guard_accepts_a_revert_of_a_config_change() {
    let fluree = FlureeBuilder::memory().build_memory();
    let name = "it-config-guard-revert-clean";
    let ledger = fluree.create_ledger(name).await.unwrap();
    let ledger = fluree
        .insert(
            ledger,
            &json!({
                "@context": {"f": "https://ns.flur.ee/db#"},
                "@id": "urn:config:main",
                "@type": "f:LedgerConfig",
                "@graph": "config",
                "f:shaclDefaults": {"@id": "urn:config:shacl", "f:shaclEnabled": true}
            }),
        )
        .await
        .unwrap()
        .ledger;
    let change = fluree
        .upsert(
            ledger,
            &json!({
                "@context": {"f": "https://ns.flur.ee/db#"},
                "@id": "urn:config:shacl",
                "@graph": "config",
                "f:shaclEnabled": false
            }),
        )
        .await
        .expect("switch SHACL off");
    fluree
        .revert_commit(
            name,
            "main",
            fluree_db_api::CommitRef::Exact(change.receipt.commit_id),
            fluree_db_api::ConflictStrategy::Abort,
        )
        .await
        .expect("the revert leaves one value");
    let view = fluree.db(&format!("{name}:main")).await.unwrap();
    assert_eq!(
        view.ledger_config()
            .and_then(|c| c.shacl.clone())
            .and_then(|s| s.enabled),
        Some(true)
    );
}

/// A config typed outside the config graph is never read, so the write is
/// refused: the JSON-LD shape `concepts/reasoning.md` showed (no graph, so the
/// default graph), and the same config through Turtle insert.
#[tokio::test]
async fn config_guard_refuses_a_config_typed_outside_the_config_graph() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "it/config-guard-inert:main";
    let err = fluree
        .insert(
            genesis_ledger(&fluree, ledger_id).await,
            &json!({
                "@context": {"f": "https://ns.flur.ee/db#"},
                "@id": "urn:config:main",
                "@type": "f:LedgerConfig",
                "f:reasoningDefaults": {"f:reasoningModes": {"@id": "f:rdfs"}}
            }),
        )
        .await
        .expect_err("a config in the default graph has no effect");
    let message = config_guard_refusal(err);
    assert!(
        message.contains(&config_graph_iri(ledger_id)) && message.contains("the default graph"),
        "{message}"
    );

    let err = fluree
        .insert_turtle(
            genesis_ledger(&fluree, "it/config-guard-inert-ttl:main").await,
            "@prefix f: <https://ns.flur.ee/db#> . <urn:config:main> a f:LedgerConfig .",
        )
        .await
        .expect_err("Turtle insert: a config in the default graph has no effect");
    config_guard_refusal(err);
}

/// The guard runs on a branch as it does on main: a config typed outside the
/// config graph is refused, and `"@graph": "config"` takes it.
#[tokio::test]
async fn config_guard_runs_on_a_branch() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger = fluree
        .create_ledger("it-config-guard-branch")
        .await
        .unwrap();
    fluree
        .insert(
            ledger,
            &json!({"@context": {"ex": "http://example.org/"}, "@id": "ex:seed", "ex:p": 1}),
        )
        .await
        .unwrap();
    fluree
        .create_branch("it-config-guard-branch", "dev", None, None)
        .await
        .unwrap();
    let dev = fluree.ledger("it-config-guard-branch:dev").await.unwrap();
    let config = |graph: &str| {
        json!({
            "@context": {"f": "https://ns.flur.ee/db#"},
            "@id": "urn:config:main",
            "@type": "f:LedgerConfig",
            "@graph": graph,
            "f:shaclDefaults": {"f:shaclEnabled": true}
        })
    };

    let err = fluree
        .insert(dev.clone(), &config("default"))
        .await
        .expect_err("a config typed outside the config graph");
    let message = config_guard_refusal(err);
    assert!(message.contains("f:LedgerConfig"), "{message}");

    fluree
        .insert(dev, &config("config"))
        .await
        .expect("the config graph takes it");
}

/// A single-valued setting the config graph would hold two values of is
/// refused (a re-insert with a new value), while an identical re-insert and
/// an upsert are not. A second `f:LedgerConfig` subject is refused too.
#[tokio::test]
async fn config_guard_refuses_a_second_value_for_a_single_valued_setting() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "it/config-guard-values:main";
    let group = |enabled: bool| {
        json!({
            "@context": {"f": "https://ns.flur.ee/db#"},
            "@id": "urn:config:shacl",
            "@graph": "config",
            "f:shaclEnabled": enabled
        })
    };
    let ledger = fluree
        .insert(
            genesis_ledger(&fluree, ledger_id).await,
            &json!({
                "@context": {"f": "https://ns.flur.ee/db#"},
                "@id": "urn:config:main",
                "@type": "f:LedgerConfig",
                "@graph": "config",
                "f:shaclDefaults": {"@id": "urn:config:shacl", "f:shaclEnabled": true}
            }),
        )
        .await
        .expect("first config write")
        .ledger;

    let err = fluree
        .insert(ledger.clone(), &group(false))
        .await
        .expect_err("a second value for f:shaclEnabled");
    let message = config_guard_refusal(err);
    assert!(
        message.contains("f:shaclEnabled") && message.contains("upsert"),
        "{message}"
    );

    let ledger = fluree
        .insert(ledger, &group(true))
        .await
        .expect("an identical re-insert adds no value")
        .ledger;
    let ledger = fluree
        .upsert(ledger, &group(false))
        .await
        .expect("an upsert replaces the value")
        .ledger;
    let view = fluree.db(ledger_id).await.unwrap();
    assert_eq!(
        view.ledger_config()
            .and_then(|c| c.shacl.clone())
            .and_then(|s| s.enabled),
        Some(false)
    );

    let err = fluree
        .insert(
            ledger,
            &json!({
                "@context": {"f": "https://ns.flur.ee/db#"},
                "@id": "urn:config:other",
                "@type": "f:LedgerConfig",
                "@graph": "config"
            }),
        )
        .await
        .expect_err("a second f:LedgerConfig subject");
    let message = config_guard_refusal(err);
    assert!(message.contains("f:LedgerConfig"), "{message}");
}

/// The query group is a setting group like the others: its
/// `f:unionDefaultGraph` belongs in the config graph with the edge (R1), and
/// takes one value (R3).
#[tokio::test]
async fn config_guard_checks_the_query_defaults_group() {
    let fluree = FlureeBuilder::memory().build_memory();
    let err = fluree
        .insert(
            genesis_ledger(&fluree, "it/config-guard-query-split:main").await,
            &json!({
                "@context": {"f": "https://ns.flur.ee/db#"},
                "@id": "urn:config:main",
                "@type": "f:LedgerConfig",
                "@graph": "config",
                "f:queryDefaults": {
                    "@id": "urn:config:query",
                    "@graph": "default",
                    "f:unionDefaultGraph": true
                }
            }),
        )
        .await
        .expect_err("a query group split across graphs");
    let message = config_guard_refusal(err);
    assert!(
        message.contains("f:queryDefaults") && message.contains("f:unionDefaultGraph"),
        "{message}"
    );

    let ledger = fluree
        .insert(
            genesis_ledger(&fluree, "it/config-guard-query-values:main").await,
            &json!({
                "@context": {"f": "https://ns.flur.ee/db#"},
                "@id": "urn:config:main",
                "@type": "f:LedgerConfig",
                "@graph": "config",
                "f:queryDefaults": {"@id": "urn:config:query", "f:unionDefaultGraph": true}
            }),
        )
        .await
        .expect("the query group")
        .ledger;
    let err = fluree
        .insert(
            ledger,
            &json!({
                "@context": {"f": "https://ns.flur.ee/db#"},
                "@id": "urn:config:query",
                "@graph": "config",
                "f:unionDefaultGraph": false
            }),
        )
        .await
        .expect_err("a second value for f:unionDefaultGraph");
    let message = config_guard_refusal(err);
    assert!(
        message.contains("f:unionDefaultGraph") && message.contains("upsert"),
        "{message}"
    );
}

/// A multi-operation SPARQL update on `name` (created here, seeded with
/// `trig`): every operation is governed by the state before the request.
async fn seed_multi_op_ledger(fluree: &fluree_db_api::Fluree, name: &str, trig: &str) -> String {
    fluree.create_ledger(name).await.expect("create");
    let ledger_id = format!("{name}:main");
    fluree
        .graph(&ledger_id)
        .transact()
        .upsert_turtle(trig)
        .commit()
        .await
        .expect("seed");
    ledger_id
}

async fn multi_op(
    fluree: &fluree_db_api::Fluree,
    ledger_id: &str,
    sparql: &str,
) -> fluree_db_api::Result<fluree_db_api::TransactResultRef> {
    fluree
        .graph(ledger_id)
        .transact()
        .sparql_update(sparql)
        .commit()
        .await
}

/// Every operation of a multi-operation update is checked against the config,
/// shapes and uniqueness constraints in effect before the request, as a
/// single transaction is: an earlier operation that turns enforcement off, or
/// removes the shape or constraint, does not admit a later operation's data,
/// even when the request turns it back on. Enforcement switched on inside the
/// request does not apply to it either, as in one transaction.
#[cfg(feature = "shacl")]
#[tokio::test]
async fn multi_operation_update_is_governed_by_the_state_before_it() {
    let fluree = FlureeBuilder::memory().build_memory();
    let shacl_seed = |cfg: &str, enabled: bool| {
        format!(
            "@prefix f: <https://ns.flur.ee/db#> . @prefix sh: <http://www.w3.org/ns/shacl#> .
             @prefix ex: <http://example.org/> .
             ex:PersonShape a sh:NodeShape ; sh:targetClass ex:Person ;
               sh:property [ sh:path ex:name ; sh:minCount 1 ] .
             GRAPH <{cfg}> {{
               <urn:config:main> a f:LedgerConfig ; f:shaclDefaults <urn:config:shacl> .
               <urn:config:shacl> f:shaclEnabled {enabled} .
             }}"
        )
    };
    let prefixes = "PREFIX f: <https://ns.flur.ee/db#> PREFIX ex: <http://example.org/>
                    PREFIX sh: <http://www.w3.org/ns/shacl#>";
    for (i, (what, ops)) in [
        (
            "SHACL off, then the violation",
            "DELETE DATA { GRAPH <CFG> { <urn:config:shacl> f:shaclEnabled true } } ;
             INSERT DATA { ex:bad a ex:Person }",
        ),
        (
            "SHACL off, the violation, SHACL back on",
            "DELETE DATA { GRAPH <CFG> { <urn:config:shacl> f:shaclEnabled true } } ;
             INSERT DATA { ex:bad a ex:Person } ;
             INSERT DATA { GRAPH <CFG> { <urn:config:shacl> f:shaclEnabled true } }",
        ),
        (
            "the shape removed, then the violation",
            "DELETE WHERE { ex:PersonShape sh:targetClass ex:Person } ;
             INSERT DATA { ex:bad a ex:Person }",
        ),
    ]
    .into_iter()
    .enumerate()
    {
        let name = format!("it/multi-op-governed-shacl-{i}");
        let cfg = config_graph_iri(&format!("{name}:main"));
        let ledger_id = seed_multi_op_ledger(&fluree, &name, &shacl_seed(&cfg, true)).await;
        let err = multi_op(
            &fluree,
            &ledger_id,
            &format!("{prefixes} {}", ops.replace("CFG", &cfg)),
        )
        .await
        .expect_err(what);
        assert!(
            matches!(
                err,
                fluree_db_api::ApiError::Transact(
                    fluree_db_transact::TransactError::ShaclViolation(_)
                )
            ),
            "{what}: {err:?}"
        );
    }

    // Enabled inside the request: not in effect for it.
    let name = "it/multi-op-governed-shacl-enable";
    let cfg = config_graph_iri(&format!("{name}:main"));
    let ledger_id = seed_multi_op_ledger(&fluree, name, &shacl_seed(&cfg, false)).await;
    multi_op(
        &fluree,
        &ledger_id,
        &format!(
            "{prefixes}
             DELETE DATA {{ GRAPH <{cfg}> {{ <urn:config:shacl> f:shaclEnabled false }} }} ;
             INSERT DATA {{ GRAPH <{cfg}> {{ <urn:config:shacl> f:shaclEnabled true }} }} ;
             INSERT DATA {{ ex:early a ex:Person }}"
        ),
    )
    .await
    .expect("enforcement switched on inside the request does not apply to it");
    let err = multi_op(
        &fluree,
        &ledger_id,
        &format!("{prefixes} INSERT DATA {{ ex:late a ex:Person }}"),
    )
    .await
    .expect_err("it applies to the next request");
    assert!(
        matches!(
            err,
            fluree_db_api::ApiError::Transact(fluree_db_transact::TransactError::ShaclViolation(_))
        ),
        "{err:?}"
    );
}

/// The same for uniqueness, switched off in config or by removing the
/// property's `f:enforceUnique` annotation (data in the default graph).
#[tokio::test]
async fn multi_operation_update_is_governed_by_the_state_before_it_for_uniqueness() {
    let fluree = FlureeBuilder::memory().build_memory();
    for (i, (what, off, on)) in [
        (
            "uniqueness off in config",
            "DELETE DATA { GRAPH <CFG> { <urn:config:tx> f:uniqueEnabled true } }",
            "INSERT DATA { GRAPH <CFG> { <urn:config:tx> f:uniqueEnabled true } }",
        ),
        (
            "the constraint annotation removed",
            "DELETE DATA { ex:email f:enforceUnique true }",
            "INSERT DATA { ex:email f:enforceUnique true }",
        ),
    ]
    .into_iter()
    .enumerate()
    {
        let name = format!("it/multi-op-governed-unique-{i}");
        let cfg = config_graph_iri(&format!("{name}:main"));
        let ledger_id = seed_multi_op_ledger(
            &fluree,
            &name,
            &format!(
                "@prefix f: <https://ns.flur.ee/db#> . @prefix ex: <http://example.org/> .
                 ex:email f:enforceUnique true .
                 ex:u1 ex:email \"a@x\" .
                 GRAPH <{cfg}> {{
                   <urn:config:main> a f:LedgerConfig ; f:transactDefaults <urn:config:tx> .
                   <urn:config:tx> f:uniqueEnabled true .
                 }}"
            ),
        )
        .await;
        let err = multi_op(
            &fluree,
            &ledger_id,
            &format!(
                "PREFIX f: <https://ns.flur.ee/db#> PREFIX ex: <http://example.org/>
                 {} ; INSERT DATA {{ ex:u2 ex:email \"a@x\" }} ; {}",
                off.replace("CFG", &cfg),
                on.replace("CFG", &cfg)
            ),
        )
        .await
        .expect_err(what);
        assert!(
            matches!(
                err,
                fluree_db_api::ApiError::Transact(
                    fluree_db_transact::TransactError::UniqueConstraintViolation { .. }
                )
            ),
            "{what}: {err:?}"
        );
    }
}

/// The config guard judges a multi-operation update by what it commits, not
/// by the order of its operations: replacing a single-valued setting by
/// inserting the new value before deleting the old one is accepted, and a
/// request whose result holds two values is still refused.
#[tokio::test]
async fn multi_operation_update_is_guarded_on_its_result() {
    let fluree = FlureeBuilder::memory().build_memory();
    let seed = |cfg: &str| {
        format!(
            "@prefix f: <https://ns.flur.ee/db#> .
             GRAPH <{cfg}> {{
               <urn:config:main> a f:LedgerConfig ; f:shaclDefaults <urn:config:shacl> .
               <urn:config:shacl> f:shaclEnabled true .
             }}"
        )
    };
    let name = "it/multi-op-guard-result";
    let cfg = config_graph_iri(&format!("{name}:main"));
    let ledger_id = seed_multi_op_ledger(&fluree, name, &seed(&cfg)).await;
    multi_op(
        &fluree,
        &ledger_id,
        &format!(
            "PREFIX f: <https://ns.flur.ee/db#>
             INSERT DATA {{ GRAPH <{cfg}> {{ <urn:config:shacl> f:shaclEnabled false }} }} ;
             DELETE DATA {{ GRAPH <{cfg}> {{ <urn:config:shacl> f:shaclEnabled true }} }}"
        ),
    )
    .await
    .expect("insert-then-delete leaves one value");
    let view = fluree.db(&ledger_id).await.unwrap();
    assert_eq!(
        view.ledger_config()
            .and_then(|c| c.shacl.as_ref())
            .and_then(|s| s.enabled),
        Some(false)
    );

    let name = "it/multi-op-guard-result-refused";
    let cfg = config_graph_iri(&format!("{name}:main"));
    let ledger_id = seed_multi_op_ledger(&fluree, name, &seed(&cfg)).await;
    let err = multi_op(
        &fluree,
        &ledger_id,
        &format!(
            "PREFIX f: <https://ns.flur.ee/db#> PREFIX ex: <http://example.org/>
             INSERT DATA {{ GRAPH <{cfg}> {{ <urn:config:shacl> f:shaclEnabled false }} }} ;
             INSERT DATA {{ ex:x ex:p 1 }}"
        ),
    )
    .await
    .expect_err("two values in the result");
    let message = config_guard_refusal(err);
    assert!(message.contains("f:shaclEnabled"), "{message}");
}

/// A transaction ([`fluree_db_api::Transaction`]) is governed like a
/// multi-operation update: every operation it stages, a whole multi-operation
/// SPARQL update or a Cypher statement included, reads SHACL and the config
/// from the state the transaction began on, its shapes and uniqueness
/// constraints as well as its config. An operation that turns SHACL off, or
/// removes a shape or a property's `f:enforceUnique`, does not admit a later
/// one's violating data; one that turns SHACL on, or adds `f:enforceUnique`,
/// does not apply it to the transaction.
#[cfg(feature = "shacl")]
#[tokio::test]
async fn transaction_is_governed_by_the_state_it_began_on() {
    use fluree_db_api::{TransactionOptions, TxnOperation};
    let fluree = FlureeBuilder::memory().build_memory();
    let shacl_seed = |cfg: &str, enabled: bool| {
        format!(
            "@prefix f: <https://ns.flur.ee/db#> . @prefix sh: <http://www.w3.org/ns/shacl#> .
             @prefix ex: <http://example.org/> .
             ex:PersonShape a sh:NodeShape ; sh:targetClass ex:Person ;
               sh:property [ sh:path ex:name ; sh:minCount 1 ] .
             GRAPH <{cfg}> {{
               <urn:config:main> a f:LedgerConfig ; f:shaclDefaults <urn:config:shacl> .
               <urn:config:shacl> f:shaclEnabled {enabled} .
             }}"
        )
    };
    let flip = |cfg: &str, from: bool, to: bool| {
        format!(
            "PREFIX f: <https://ns.flur.ee/db#>
             DELETE DATA {{ GRAPH <{cfg}> {{ <urn:config:shacl> f:shaclEnabled {from} }} }} ;
             INSERT DATA {{ GRAPH <{cfg}> {{ <urn:config:shacl> f:shaclEnabled {to} }} }}"
        )
    };
    let violating = || {
        TxnOperation::Insert(json!({
            "@context": {"ex": "http://example.org/"},
            "@id": "ex:nameless",
            "@type": "ex:Person"
        }))
    };

    // SHACL on: turning it off in the transaction does not admit the data,
    // whether the data is its own operation, a Cypher statement, or a later
    // operation of the same SPARQL update.
    for (case, data) in [
        ("JSON-LD", Some(violating())),
        ("Cypher", None),
        ("in the same SPARQL update", None),
        ("in a later multi-operation SPARQL update", None),
    ] {
        let name = format!("it/txn-gov-on-{}", case.replace(' ', "-"));
        let cfg = config_graph_iri(&format!("{name}:main"));
        let ledger_id = seed_multi_op_ledger(&fluree, &name, &shacl_seed(&cfg, true)).await;
        let mut txn = fluree
            .begin_transaction(&ledger_id, TransactionOptions::default())
            .await
            .expect("begin");
        let result = match (case, data) {
            (_, Some(data)) => {
                txn.stage(TxnOperation::SparqlUpdate(flip(&cfg, true, false), None))
                    .await
                    .expect("the config change stages");
                txn.stage(data).await
            }
            ("Cypher", None) => {
                txn.stage(TxnOperation::SparqlUpdate(flip(&cfg, true, false), None))
                    .await
                    .expect("the config change stages");
                txn.stage_cypher("CREATE (:`http://example.org/Person`)", None)
                    .await
                    .map(|_| ())
            }
            ("in a later multi-operation SPARQL update", None) => {
                txn.stage(TxnOperation::SparqlUpdate(flip(&cfg, true, false), None))
                    .await
                    .expect("the config change stages");
                txn.stage(TxnOperation::SparqlUpdate(
                    "PREFIX ex: <http://example.org/>
                     INSERT DATA { ex:other ex:p 1 } ;
                     INSERT DATA { ex:nameless a ex:Person }"
                        .to_string(),
                    None,
                ))
                .await
            }
            _ => {
                let both = format!(
                    "{} ;
                     PREFIX ex: <http://example.org/>
                     INSERT DATA {{ ex:nameless a ex:Person }}",
                    flip(&cfg, true, false)
                );
                txn.stage(TxnOperation::SparqlUpdate(both, None)).await
            }
        };
        let err = result.expect_err(case);
        assert!(err.to_string().contains("SHACL"), "{case}: {err}");
    }

    // SHACL off: turning it on in the transaction does not apply it to the
    // transaction's own data.
    let name = "it/txn-gov-off";
    let cfg = config_graph_iri(&format!("{name}:main"));
    let ledger_id = seed_multi_op_ledger(&fluree, name, &shacl_seed(&cfg, false)).await;
    let mut txn = fluree
        .begin_transaction(&ledger_id, TransactionOptions::default())
        .await
        .expect("begin");
    txn.stage(TxnOperation::SparqlUpdate(flip(&cfg, false, true), None))
        .await
        .expect("the config change stages");
    txn.stage(violating())
        .await
        .expect("not enforced within the transaction that enables it");
    txn.commit(Default::default()).await.expect("commit");

    // The shape removed in the transaction still applies to it.
    let name = "it/txn-gov-shape-removed";
    let cfg = config_graph_iri(&format!("{name}:main"));
    let ledger_id = seed_multi_op_ledger(&fluree, name, &shacl_seed(&cfg, true)).await;
    let mut txn = fluree
        .begin_transaction(&ledger_id, TransactionOptions::default())
        .await
        .expect("begin");
    txn.stage(TxnOperation::SparqlUpdate(
        "PREFIX sh: <http://www.w3.org/ns/shacl#> PREFIX ex: <http://example.org/>
         DELETE DATA { ex:PersonShape sh:targetClass ex:Person }"
            .to_string(),
        None,
    ))
    .await
    .expect("the shape change stages");
    let err = txn.stage(violating()).await.expect_err("shape removed");
    assert!(err.to_string().contains("SHACL"), "shape removed: {err}");

    // Uniqueness: a constraint removed in the transaction still applies to
    // it, and one added does not yet.
    let unique_seed = |cfg: &str, annotated: bool| {
        format!(
            "@prefix f: <https://ns.flur.ee/db#> . @prefix ex: <http://example.org/> .
             {}
             ex:u1 ex:email \"a@x\" .
             GRAPH <{cfg}> {{
               <urn:config:main> a f:LedgerConfig ; f:transactDefaults <urn:config:tx> .
               <urn:config:tx> f:uniqueEnabled true .
             }}",
            if annotated {
                "ex:email f:enforceUnique true ."
            } else {
                ""
            }
        )
    };
    let annotation = |op: &str| {
        TxnOperation::SparqlUpdate(
            format!(
                "PREFIX f: <https://ns.flur.ee/db#> PREFIX ex: <http://example.org/>
                 {op} DATA {{ ex:email f:enforceUnique true }}"
            ),
            None,
        )
    };
    let duplicate = || {
        TxnOperation::Insert(json!({
            "@context": {"ex": "http://example.org/"},
            "@id": "ex:u2",
            "ex:email": "a@x"
        }))
    };
    let name = "it/txn-gov-unique-removed";
    let cfg = config_graph_iri(&format!("{name}:main"));
    let ledger_id = seed_multi_op_ledger(&fluree, name, &unique_seed(&cfg, true)).await;
    let mut txn = fluree
        .begin_transaction(&ledger_id, TransactionOptions::default())
        .await
        .expect("begin");
    txn.stage(annotation("DELETE"))
        .await
        .expect("the constraint change stages");
    let err = txn
        .stage(duplicate())
        .await
        .expect_err("constraint removed");
    assert!(
        matches!(
            err,
            fluree_db_api::ApiError::Transact(
                fluree_db_transact::TransactError::UniqueConstraintViolation { .. }
            )
        ),
        "constraint removed: {err:?}"
    );

    let name = "it/txn-gov-unique-added";
    let cfg = config_graph_iri(&format!("{name}:main"));
    let ledger_id = seed_multi_op_ledger(&fluree, name, &unique_seed(&cfg, false)).await;
    let mut txn = fluree
        .begin_transaction(&ledger_id, TransactionOptions::default())
        .await
        .expect("begin");
    txn.stage(annotation("INSERT"))
        .await
        .expect("the constraint change stages");
    txn.stage(duplicate())
        .await
        .expect("not enforced within the transaction that adds it");
    txn.commit(Default::default()).await.expect("commit");
}

/// A transaction's config guard judges what it commits, once, as a
/// multi-operation update's does: a second value inserted before the old one
/// is deleted commits; a second value left in the result is refused when the
/// transaction commits.
#[tokio::test]
async fn transaction_is_guarded_on_its_result() {
    use fluree_db_api::{TransactionOptions, TxnOperation};
    let fluree = FlureeBuilder::memory().build_memory();
    let seed = |cfg: &str| {
        format!(
            "@prefix f: <https://ns.flur.ee/db#> .
             GRAPH <{cfg}> {{
               <urn:config:main> a f:LedgerConfig ; f:shaclDefaults <urn:config:shacl> .
               <urn:config:shacl> f:shaclEnabled true .
             }}"
        )
    };
    let stage = |cfg: &str, op: &str| {
        TxnOperation::SparqlUpdate(
            format!(
                "PREFIX f: <https://ns.flur.ee/db#>
                 {op} DATA {{ GRAPH <{cfg}> {{ <urn:config:shacl> f:shaclEnabled {} }} }}",
                op == "DELETE"
            ),
            None,
        )
    };

    let name = "it/txn-guard-result";
    let cfg = config_graph_iri(&format!("{name}:main"));
    let ledger_id = seed_multi_op_ledger(&fluree, name, &seed(&cfg)).await;
    let mut txn = fluree
        .begin_transaction(&ledger_id, TransactionOptions::default())
        .await
        .expect("begin");
    txn.stage(stage(&cfg, "INSERT"))
        .await
        .expect("insert false");
    txn.stage(stage(&cfg, "DELETE")).await.expect("delete true");
    txn.commit(Default::default())
        .await
        .expect("insert-then-delete leaves one value");
    let view = fluree.db(&ledger_id).await.unwrap();
    assert_eq!(
        view.ledger_config()
            .and_then(|c| c.shacl.as_ref())
            .and_then(|s| s.enabled),
        Some(false)
    );

    // The same when the second value comes from a multi-operation update:
    // that update's own result is not guarded on its own, only the
    // transaction's.
    let name = "it/txn-guard-result-nested";
    let cfg = config_graph_iri(&format!("{name}:main"));
    let ledger_id = seed_multi_op_ledger(&fluree, name, &seed(&cfg)).await;
    let mut txn = fluree
        .begin_transaction(&ledger_id, TransactionOptions::default())
        .await
        .expect("begin");
    txn.stage(TxnOperation::SparqlUpdate(
        format!(
            "PREFIX f: <https://ns.flur.ee/db#> PREFIX ex: <http://example.org/>
             INSERT DATA {{ GRAPH <{cfg}> {{ <urn:config:shacl> f:shaclEnabled false }} }} ;
             INSERT DATA {{ ex:x ex:p 1 }}"
        ),
        None,
    ))
    .await
    .expect("the guard waits for the transaction's result");
    txn.stage(stage(&cfg, "DELETE")).await.expect("delete true");
    txn.commit(Default::default())
        .await
        .expect("one value in the transaction's result");

    let name = "it/txn-guard-result-refused";
    let cfg = config_graph_iri(&format!("{name}:main"));
    let ledger_id = seed_multi_op_ledger(&fluree, name, &seed(&cfg)).await;
    let mut txn = fluree
        .begin_transaction(&ledger_id, TransactionOptions::default())
        .await
        .expect("begin");
    txn.stage(stage(&cfg, "INSERT"))
        .await
        .expect("the guard waits for the result");
    txn.stage(TxnOperation::Insert(json!({
        "@context": {"ex": "http://example.org/"},
        "@id": "ex:x",
        "ex:p": 1
    })))
    .await
    .expect("data stages");
    let err = txn
        .commit(Default::default())
        .await
        .expect_err("two values in the result");
    let message = config_guard_refusal(err);
    assert!(message.contains("f:shaclEnabled"), "{message}");
}

/// A repair recipe exactly as `docs/ledger-config/writing-config.md` gives
/// it, for `ledger_id`: the first (`which` 0) starts from the config subject
/// in the config graph, the second from the recommended subject when the
/// config graph holds none.
#[cfg(feature = "shacl")]
fn docs_repair_recipe(ledger_id: &str, which: usize) -> String {
    let doc = include_str!("../../../docs/ledger-config/writing-config.md");
    let section = doc
        .split_once("## Repairing a config split across graphs")
        .expect("the repair section")
        .1;
    let recipe = section
        .split("```sparql")
        .nth(which + 1)
        .and_then(|rest| rest.split_once("```"))
        .expect("the recipe")
        .0;
    recipe
        .replace("urn:fluree:mydb:main#config", &config_graph_iri(ledger_id))
        .replace(
            "urn:fluree:mydb:main:config:ledger",
            &format!("urn:fluree:{ledger_id}:config:ledger"),
        )
}

/// The repair recipe (`docs/ledger-config/writing-config.md`, run as the docs
/// give it) restores each config the pre-fix JSON-LD parser could split
/// across graphs: a setting group's fields in the default graph; the config
/// subject's own group link and group there; a per-graph override's target
/// and groups there; a group partly in the config graph; an anonymous group
/// (a blank node, as the documented JSON-LD form wrote it); and (with the second
/// recipe) a whole config on the recommended subject in the default graph,
/// untyped, with no config subject in the config graph. Before the repair
/// each reads without its SHACL setting (the forbidden record commits) and
/// ledger info reports `stranded-fields`; after it, nothing is stranded and
/// SHACL enforces again.
#[cfg(feature = "shacl")]
#[tokio::test]
async fn repair_recipe_restores_a_split_config() {
    let shape = json!({
        "@id": "ex:PersonShape",
        "@type": "sh:NodeShape",
        "sh:targetClass": {"@id": "ex:Person"},
        "sh:property": [{"sh:path": {"@id": "ex:name"}, "sh:minCount": 1}]
    });
    let cases: Vec<(&str, Option<&str>, Vec<serde_json::Value>)> = vec![
        (
            "the whole config on the recommended subject in the default graph",
            None,
            vec![
                json!({"@id": "urn:fluree:{ledger}:config:ledger",
                       "f:shaclDefaults": {"@id": "urn:config:shacl"}}),
                json!({"@id": "urn:config:shacl", "f:shaclEnabled": true}),
            ],
        ),
        (
            "a group's fields in the default graph",
            None,
            vec![
                json!({"@id": "urn:config:main", "@type": "f:LedgerConfig", "@graph": "config",
                       "f:shaclDefaults": {"@id": "urn:config:shacl"}}),
                json!({"@id": "urn:config:shacl", "f:shaclEnabled": true,
                       "f:validationMode": {"@id": "f:ValidationReject"}}),
            ],
        ),
        (
            "the config subject's group link and group in the default graph",
            None,
            vec![
                json!({"@id": "urn:config:main", "@type": "f:LedgerConfig", "@graph": "config"}),
                json!({"@id": "urn:config:main", "f:shaclDefaults": {"@id": "urn:config:shacl"}}),
                json!({"@id": "urn:config:shacl", "f:shaclEnabled": true}),
            ],
        ),
        (
            "a per-graph override's target and group in the default graph",
            Some("ex:g"),
            vec![
                json!({"@id": "urn:config:main", "@type": "f:LedgerConfig", "@graph": "config",
                       "f:graphOverrides": {"@id": "urn:config:g"}}),
                json!({"@id": "urn:config:g", "@type": "f:GraphConfig",
                       "f:targetGraph": {"@id": "ex:g"},
                       "f:shaclDefaults": {"@id": "urn:config:gshacl"}}),
                json!({"@id": "urn:config:gshacl", "f:shaclEnabled": true}),
            ],
        ),
        (
            "a group partly in the config graph",
            None,
            vec![
                json!({"@id": "urn:config:main", "@type": "f:LedgerConfig", "@graph": "config",
                       "f:shaclDefaults": {"@id": "urn:config:shacl"}}),
                json!({"@id": "urn:config:shacl", "@graph": "config",
                       "f:validationMode": {"@id": "f:ValidationReject"}}),
                json!({"@id": "urn:config:shacl", "f:shaclEnabled": true}),
            ],
        ),
        (
            "an anonymous group (a blank node) in the default graph",
            None,
            vec![
                json!({"@id": "urn:config:main", "@type": "f:LedgerConfig", "@graph": "config",
                       "f:shaclDefaults": {"@id": "_:group"}}),
                json!({"@id": "_:group", "f:shaclEnabled": true,
                       "f:validationMode": {"@id": "f:ValidationReject"}}),
            ],
        ),
    ];
    for (i, (what, data_graph, config)) in cases.into_iter().enumerate() {
        let fluree = FlureeBuilder::memory().build_memory();
        let ledger_id = format!("it/config-repair-recipe-{i}:main");
        let forbidden = |id: &str| {
            let mut doc =
                json!({"@context": {"ex": "http://example.org/"}, "@id": id, "@type": "ex:Person"});
            if let Some(g) = data_graph {
                doc["@graph"] = json!(g);
            }
            doc
        };
        let mut seed = vec![shape.clone()];
        seed.extend(config.into_iter().map(|node| {
            let node = node.to_string().replace("{ledger}", &ledger_id);
            serde_json::from_str::<serde_json::Value>(&node).unwrap()
        }));
        let recipe = docs_repair_recipe(&ledger_id, usize::from(i == 0));
        // The state as the pre-fix parser (and writes before the config guard)
        // left it, seeded unchecked, as that history reaches a ledger.
        let ledger = commit_unchecked(
            &fluree,
            genesis_ledger(&fluree, &ledger_id).await,
            &json!({
                "@context": {
                    "f": "https://ns.flur.ee/db#",
                    "sh": "http://www.w3.org/ns/shacl#",
                    "ex": "http://example.org/"
                },
                "@graph": seed
            }),
        )
        .await;
        assert!(
            config_diagnostic_codes(&fluree, &ledger_id)
                .await
                .contains(&"stranded-fields".to_string()),
            "{what}: reported before the repair"
        );
        let ledger = fluree
            .insert(ledger, &forbidden("ex:before"))
            .await
            .unwrap_or_else(|e| panic!("{what}: the split setting is not in effect: {e}"))
            .ledger;

        let ledger = sparql_update(&fluree, ledger, &recipe)
            .await
            .unwrap_or_else(|e| panic!("{what}: the repair recipe commits: {e}"))
            .ledger;

        assert!(
            !config_diagnostic_codes(&fluree, &ledger_id)
                .await
                .contains(&"stranded-fields".to_string()),
            "{what}: nothing stranded after the repair"
        );
        let err = fluree
            .insert(ledger, &forbidden("ex:after"))
            .await
            .expect_err(what);
        assert!(
            matches!(
                err,
                fluree_db_api::ApiError::Transact(
                    fluree_db_transact::TransactError::ShaclViolation(_)
                )
            ),
            "{what}: {err:?}"
        );
    }
}

/// Fields of the ledger's config subject belong in the config graph like a
/// group's: written without it (JSON-LD with no `@graph`, SPARQL `INSERT
/// DATA` with no `GRAPH`), they would never be read, so the write is
/// refused, naming the config subject and the config graph. So is typing a
/// subject `f:LedgerConfig` in the config graph whose config fields already
/// sit in another graph.
#[tokio::test]
async fn config_guard_refuses_fields_of_the_config_subject_outside_the_config_graph() {
    let fluree = FlureeBuilder::memory().build_memory();
    for (i, form) in ["jsonld", "sparql"].into_iter().enumerate() {
        let name = format!("it/config-guard-root-{i}");
        fluree.create_ledger(&name).await.unwrap();
        let ledger_id = format!("{name}:main");
        let cfg = config_graph_iri(&ledger_id);
        let root = format!("urn:fluree:{ledger_id}:config:ledger");
        fluree
            .graph(&ledger_id)
            .transact()
            .upsert_turtle(&format!(
                "@prefix f: <https://ns.flur.ee/db#> . GRAPH <{cfg}> {{ <{root}> a f:LedgerConfig . }}"
            ))
            .commit()
            .await
            .expect("the config subject");
        let result = if form == "jsonld" {
            fluree
                .graph(&ledger_id)
                .transact()
                .insert(&json!({
                    "@context": {"f": "https://ns.flur.ee/db#"},
                    "@id": root,
                    "f:shaclDefaults": {"f:shaclEnabled": true}
                }))
                .commit()
                .await
        } else {
            fluree
                .graph(&ledger_id)
                .transact()
                .sparql_update(&format!(
                    "PREFIX f: <https://ns.flur.ee/db#>
                     INSERT DATA {{ <{root}> f:shaclDefaults <urn:x:shacl> .
                                    <urn:x:shacl> f:shaclEnabled true . }}"
                ))
                .commit()
                .await
        };
        let message = config_guard_refusal(result.expect_err(form));
        assert!(
            message.contains("config subject") && message.contains(&cfg),
            "{form}: {message}"
        );
    }

    // The reverse order: the fields first (no config yet), then the typing.
    let name = "it/config-guard-root-late";
    fluree.create_ledger(name).await.unwrap();
    let ledger_id = format!("{name}:main");
    let cfg = config_graph_iri(&ledger_id);
    fluree
        .graph(&ledger_id)
        .transact()
        .insert(&json!({
            "@context": {"f": "https://ns.flur.ee/db#"},
            "@id": "urn:config:main",
            "f:shaclDefaults": {"@id": "urn:config:shacl"}
        }))
        .commit()
        .await
        .expect("an f: field on a subject that is not config yet is data");
    let err = fluree
        .graph(&ledger_id)
        .transact()
        .upsert_turtle(&format!(
            "@prefix f: <https://ns.flur.ee/db#> . GRAPH <{cfg}> {{ <urn:config:main> a f:LedgerConfig . }}"
        ))
        .commit()
        .await
        .expect_err("typing it in the config graph would leave its group link outside");
    let message = config_guard_refusal(err);
    assert!(message.contains("already has fields"), "{message}");
}

/// The conventional config subject (`urn:fluree:<ledger>:config:ledger`) is
/// the config subject by its IRI, before the config graph holds it: on a
/// ledger with no config, its fields written without the config graph would
/// never be read, so the write is refused (JSON-LD with no `@graph`, SPARQL
/// `INSERT DATA` with no `GRAPH`), naming the config graph. Written past the
/// guard (data from an earlier release), ledger info reports them.
#[tokio::test]
async fn config_guard_refuses_the_conventional_config_subject_outside_the_config_graph() {
    let fluree = FlureeBuilder::memory().build_memory();
    for (i, form) in ["jsonld", "sparql"].into_iter().enumerate() {
        let name = format!("it/config-guard-conventional-{i}");
        fluree.create_ledger(&name).await.unwrap();
        let ledger_id = format!("{name}:main");
        let cfg = config_graph_iri(&ledger_id);
        let root = format!("urn:fluree:{ledger_id}:config:ledger");
        let result = if form == "jsonld" {
            fluree
                .graph(&ledger_id)
                .transact()
                .insert(&json!({
                    "@context": {"f": "https://ns.flur.ee/db#"},
                    "@id": root,
                    "f:shaclDefaults": {"@id": "urn:x:shacl", "f:shaclEnabled": true}
                }))
                .commit()
                .await
        } else {
            fluree
                .graph(&ledger_id)
                .transact()
                .sparql_update(&format!(
                    "PREFIX f: <https://ns.flur.ee/db#>
                     INSERT DATA {{ <{root}> f:shaclDefaults <urn:x:shacl> .
                                    <urn:x:shacl> f:shaclEnabled true . }}"
                ))
                .commit()
                .await
        };
        let message = config_guard_refusal(result.expect_err(form));
        assert!(
            message.contains("config subject") && message.contains(&root) && message.contains(&cfg),
            "{form}: {message}"
        );
    }

    let ledger_id = "it/config-diagnostics-conventional:main";
    let root = format!("urn:fluree:{ledger_id}:config:ledger");
    commit_unchecked(
        &fluree,
        genesis_ledger(&fluree, ledger_id).await,
        &json!({
            "@context": {"f": "https://ns.flur.ee/db#"},
            "@id": root,
            "f:shaclDefaults": {"@id": "urn:x:shacl", "f:shaclEnabled": true}
        }),
    )
    .await;
    assert_eq!(
        config_diagnostic_codes(&fluree, ledger_id).await,
        ["stranded-fields"]
    );
}

/// Ledger info reports every config node with config fields outside the
/// config graph, not only empty groups: a per-graph override whose target and
/// groups were written to the default graph (reported, with the override the
/// reader skips for want of a target), and a group partly in the config
/// graph.
#[tokio::test]
async fn diagnostics_report_every_stranded_config_node() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "it/config-diagnostics-override:main";
    commit_unchecked(
        &fluree,
        genesis_ledger(&fluree, ledger_id).await,
        &json!({
            "@context": {"f": "https://ns.flur.ee/db#", "ex": "http://example.org/"},
            "@graph": [
                {"@id": "urn:config:main", "@type": "f:LedgerConfig", "@graph": "config",
                 "f:graphOverrides": {"@id": "urn:config:g"}},
                {"@id": "urn:config:g", "@type": "f:GraphConfig",
                 "f:targetGraph": {"@id": "ex:g"},
                 "f:shaclDefaults": {"@id": "urn:config:gshacl"}},
                {"@id": "urn:config:gshacl", "f:shaclEnabled": true}
            ]
        }),
    )
    .await;
    assert_eq!(
        config_diagnostic_codes(&fluree, ledger_id).await,
        ["empty-group", "stranded-fields"]
    );

    let ledger_id = "it/config-diagnostics-partial:main";
    commit_unchecked(
        &fluree,
        genesis_ledger(&fluree, ledger_id).await,
        &json!({
            "@context": {"f": "https://ns.flur.ee/db#"},
            "@graph": [
                {"@id": "urn:config:main", "@type": "f:LedgerConfig", "@graph": "config",
                 "f:shaclDefaults": {"@id": "urn:config:shacl"}},
                {"@id": "urn:config:shacl", "@graph": "config",
                 "f:validationMode": {"@id": "f:ValidationReject"}},
                {"@id": "urn:config:shacl", "f:shaclEnabled": true}
            ]
        }),
    )
    .await;
    assert_eq!(
        config_diagnostic_codes(&fluree, ledger_id).await,
        ["stranded-fields"]
    );
}

// =============================================================================
// Test 1: config graph reserved at g_id=2
// =============================================================================

#[tokio::test]
async fn config_graph_reserved_at_gid2() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "it/config-gid2:main";
    let ledger = genesis_ledger(&fluree, ledger_id).await;

    // Transact anything to materialize the ledger
    fluree
        .insert(
            ledger,
            &json!({
                "@context": {"ex": "http://example.org/"},
                "@graph": [{"@id": "ex:a", "ex:val": 1}]
            }),
        )
        .await
        .unwrap();

    let view = fluree.db(ledger_id).await.unwrap();
    // Config graph IRI should resolve to g_id=2
    let config_iri = config_graph_iri(ledger_id);
    let g_id = view.snapshot.graph_registry.assigned_graph_id(&config_iri);
    assert_eq!(g_id, Some(2), "config graph should be reserved at g_id=2");
}

// =============================================================================
// Test 2: config write via TriG roundtrip
// =============================================================================

#[tokio::test]
async fn config_write_trig_roundtrip() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "it/config-trig:main";
    let ledger = genesis_ledger(&fluree, ledger_id).await;

    let config_iri = config_graph_iri(ledger_id);
    let trig = format!(
        r"
        @prefix f: <https://ns.flur.ee/db#> .
        @prefix rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .

        GRAPH <{config_iri}> {{
            <urn:config:main> rdf:type f:LedgerConfig .
            <urn:config:main> f:policyDefaults <urn:config:policy> .
            <urn:config:policy> f:defaultAllow false .
        }}
    "
    );

    fluree
        .stage_owned(ledger)
        .upsert_turtle(&trig)
        .execute()
        .await
        .expect("config write should succeed");

    let view = fluree.db(ledger_id).await.unwrap();
    let config = view
        .ledger_config()
        .expect("config should be attached after writing to config graph");
    let policy = config
        .policy
        .as_ref()
        .expect("policy defaults should be read from config");
    assert_eq!(
        policy.default_allow,
        Some(false),
        "defaultAllow should round-trip as false"
    );
}

// =============================================================================
// Test 3: config write via JSON-LD insert
// =============================================================================

#[tokio::test]
async fn config_write_trig_iri_groups() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "it/config-jsonld:main";
    let ledger = genesis_ledger(&fluree, ledger_id).await;

    let config_iri = config_graph_iri(ledger_id);

    // Write config using TriG with JSON-LD-style structure
    let trig = format!(
        r"
        @prefix f: <https://ns.flur.ee/db#> .
        @prefix rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .

        GRAPH <{config_iri}> {{
            <urn:config:main> rdf:type f:LedgerConfig .
            <urn:config:main> f:policyDefaults <urn:config:policy> .
            <urn:config:policy> f:defaultAllow true .
            <urn:config:main> f:reasoningDefaults <urn:config:reasoning> .
            <urn:config:reasoning> f:reasoningModes f:rdfs .
        }}
    "
    );

    fluree
        .stage_owned(ledger)
        .upsert_turtle(&trig)
        .execute()
        .await
        .expect("config write should succeed");

    let view = fluree.db(ledger_id).await.unwrap();
    let config = view.ledger_config().expect("config should be attached");
    assert_eq!(
        config.policy.as_ref().and_then(|p| p.default_allow),
        Some(true)
    );
    assert_eq!(
        config
            .reasoning
            .as_ref()
            .and_then(|r| r.modes.as_ref())
            .map(std::vec::Vec::as_slice),
        Some(["https://ns.flur.ee/db#rdfs".to_string()].as_slice()),
        "reasoning modes should round-trip as full IRIs"
    );
}

/// #1979: the JSON-LD recipe in `docs/ledger-config/writing-config.md`,
/// verbatim apart from the ledger name. The nested `f:shaclDefaults` group
/// inherits the node's `"@graph"` selector, so all four statements land in
/// `#config` (two used to land in the default graph, leaving an empty SHACL
/// group that read as disabled) and the configured SHACL enforces.
#[cfg(feature = "shacl")]
#[tokio::test]
async fn config_write_json_ld_nested_groups_land_in_config() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "it/config-jsonld-nested:main";
    let config_iri = config_graph_iri(ledger_id);
    let ledger = genesis_ledger(&fluree, ledger_id).await;
    let ledger = fluree
        .insert(
            ledger,
            &json!({
                "@context": {"sh": "http://www.w3.org/ns/shacl#", "ex": "http://example.org/"},
                "@id": "ex:PersonShape",
                "@type": "sh:NodeShape",
                "sh:targetClass": {"@id": "ex:Person"},
                "sh:property": [{"sh:path": {"@id": "ex:name"}, "sh:minCount": 1}]
            }),
        )
        .await
        .unwrap()
        .ledger;

    let ledger = fluree
        .insert(
            ledger,
            &json!({
                "@context": { "f": "https://ns.flur.ee/db#" },
                "@graph": [
                    {
                        "@id": format!("urn:fluree:{ledger_id}:config:ledger"),
                        "@type": "f:LedgerConfig",
                        "@graph": config_iri,
                        "f:shaclDefaults": {
                            "f:shaclEnabled": true,
                            "f:validationMode": { "@id": "f:ValidationReject" }
                        }
                    }
                ]
            }),
        )
        .await
        .expect("documented config write")
        .ledger;

    let view = fluree.db(ledger_id).await.unwrap();
    let shacl = view
        .ledger_config()
        .and_then(|c| c.shacl.clone())
        .expect("SHACL group read from #config");
    assert_eq!(
        shacl.enabled,
        Some(true),
        "f:shaclEnabled landed in #config"
    );
    assert_eq!(
        shacl.validation_mode,
        Some(fluree_db_core::ledger_config::ValidationMode::Reject),
        "f:validationMode landed in #config"
    );

    let err = fluree
        .insert(
            ledger,
            &json!({
                "@context": {"ex": "http://example.org/"},
                "@id": "ex:alice",
                "@type": "ex:Person"
            }),
        )
        .await
        .expect_err("the record the shape forbids must be refused");
    assert!(
        matches!(
            err,
            fluree_db_api::ApiError::Transact(fluree_db_transact::TransactError::ShaclViolation(_))
        ),
        "{err:?}"
    );
}

/// A transaction that writes an unrecognized `f:reasoningModes` into #config
/// must be rejected at commit, not silently accepted (and then ignored at
/// query time).
#[tokio::test]
async fn config_write_rejects_unknown_reasoning_mode() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "it/config-bad-reasoning:main";
    let ledger = genesis_ledger(&fluree, ledger_id).await;
    let config_iri = config_graph_iri(ledger_id);

    let trig = format!(
        r"
        @prefix f: <https://ns.flur.ee/db#> .
        @prefix rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .

        GRAPH <{config_iri}> {{
            <urn:config:main> rdf:type f:LedgerConfig .
            <urn:config:main> f:reasoningDefaults <urn:config:reasoning> .
            <urn:config:reasoning> f:reasoningModes f:owltypo .
        }}
    "
    );

    let err = fluree
        .stage_owned(ledger)
        .upsert_turtle(&trig)
        .execute()
        .await
        .expect_err("unknown reasoning mode in #config must be rejected");
    let msg = err.to_string();
    assert!(
        msg.contains("reasoningModes") && msg.contains("owltypo"),
        "error should name the offending mode, got: {msg}"
    );
}

/// An unrecognized `f:reasoningModes` IRI in a namespace the config write
/// itself introduces is rejected like one in a namespace the ledger knows:
/// the guard reads the mode with the write's own namespaces rather than
/// leaving out a mode it cannot name.
#[tokio::test]
async fn config_write_rejects_unknown_reasoning_mode_in_a_new_namespace() {
    let fluree = FlureeBuilder::memory().build_memory();
    for known in [false, true] {
        let ledger_id = format!("it/config-bad-reasoning-new-ns-{known}:main");
        let ledger = genesis_ledger(&fluree, &ledger_id).await;
        let ledger = if known {
            fluree
                .insert_turtle(
                    ledger,
                    "<http://modes.example/seed> <http://example.org/ns/note> \"seen\" .",
                )
                .await
                .expect("register the namespace")
                .ledger
        } else {
            ledger
        };
        let config_iri = config_graph_iri(&ledger_id);
        let trig = format!(
            r"
            @prefix f: <https://ns.flur.ee/db#> .
            @prefix rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .

            GRAPH <{config_iri}> {{
                <urn:config:main> rdf:type f:LedgerConfig .
                <urn:config:main> f:reasoningDefaults <urn:config:reasoning> .
                <urn:config:reasoning> f:reasoningModes <http://modes.example/rdfs> .
            }}
        "
        );
        let err = fluree
            .stage_owned(ledger)
            .upsert_turtle(&trig)
            .execute()
            .await
            .expect_err("an unknown reasoning mode in #config must be rejected");
        let msg = err.to_string();
        assert!(
            msg.contains("reasoningModes") && msg.contains("http://modes.example/rdfs"),
            "namespace known before the write: {known}; error should name the mode, got: {msg}"
        );
    }
}

/// Recognized `f:reasoningModes` (multiple mode IRIs) commit normally and
/// round-trip — the validator only rejects unrecognized names.
#[tokio::test]
async fn config_write_accepts_reasoning_modes() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "it/config-good-reasoning:main";
    let ledger = genesis_ledger(&fluree, ledger_id).await;
    let config_iri = config_graph_iri(ledger_id);

    let trig = format!(
        r"
        @prefix f: <https://ns.flur.ee/db#> .
        @prefix rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .

        GRAPH <{config_iri}> {{
            <urn:config:main> rdf:type f:LedgerConfig .
            <urn:config:main> f:reasoningDefaults <urn:config:reasoning> .
            <urn:config:reasoning> f:reasoningModes f:rdfs, f:owl2rl .
        }}
    "
    );

    fluree
        .stage_owned(ledger)
        .upsert_turtle(&trig)
        .execute()
        .await
        .expect("recognized reasoning modes must commit");

    let view = fluree.db(ledger_id).await.unwrap();
    let config = view.ledger_config().expect("config attached");
    let mut modes = config
        .reasoning
        .as_ref()
        .and_then(|r| r.modes.as_ref())
        .expect("modes present")
        .clone();
    modes.sort();
    assert_eq!(
        modes,
        vec![
            "https://ns.flur.ee/db#owl2rl".to_string(),
            "https://ns.flur.ee/db#rdfs".to_string(),
        ]
    );
}

// =============================================================================
// Test 4: policy defaults apply
// =============================================================================

#[tokio::test]
async fn policy_defaults_apply() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "it/config-policy-apply:main";
    let ledger = genesis_ledger(&fluree, ledger_id).await;

    // 1. Seed data and a policy class in the default graph
    let result = fluree
        .insert(
            ledger,
            &json!({
                "@context": {
                    "ex": "http://example.org/ns/",
                    "f": "https://ns.flur.ee/db#",
                    "rdf": "http://www.w3.org/1999/02/22-rdf-syntax-ns#"
                },
                "@graph": [
                    {"@id": "ex:alice", "@type": "ex:User", "ex:name": "Alice"},
                    {"@id": "ex:bob", "@type": "ex:User", "ex:name": "Bob"},
                    {
                        "@id": "ex:DenyAllPolicy",
                        "@type": ["f:Policy"],
                        "f:targetClass": {"@id": "ex:User"},
                        "f:allow": []
                    }
                ]
            }),
        )
        .await
        .unwrap();
    let ledger = result.ledger;

    // 2. Write config: defaultAllow=false, policyClass=ex:DenyAllPolicy
    let config_iri = config_graph_iri(ledger_id);
    let trig = format!(
        r"
        @prefix f: <https://ns.flur.ee/db#> .
        @prefix rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .
        @prefix ex: <http://example.org/ns/> .

        GRAPH <{config_iri}> {{
            <urn:config:main> rdf:type f:LedgerConfig .
            <urn:config:main> f:policyDefaults <urn:config:policy> .
            <urn:config:policy> f:defaultAllow false .
            <urn:config:policy> f:policyClass ex:DenyAllPolicy .
        }}
    "
    );

    fluree
        .stage_owned(ledger)
        .upsert_turtle(&trig)
        .execute()
        .await
        .expect("config write");

    // 3. Verify config is attached and has the expected defaults
    let view = fluree.db(ledger_id).await.unwrap();
    let config = view.ledger_config().expect("config should be attached");
    let policy = config.policy.as_ref().expect("policy defaults");
    assert_eq!(policy.default_allow, Some(false));
    assert!(policy.policy_class.is_some(), "policy_class should be set");

    // 4. Verify config defaults actually flow through merge_policy_opts:
    //    empty opts → config's defaultAllow and policyClass should be applied
    let resolved = view.resolved_config().expect("resolved config");
    let empty_opts = GovernanceOptions::default();
    let merged = config_resolver::merge_policy_opts(resolved, &empty_opts).unwrap();
    assert_eq!(
        merged.default_allow,
        Some(false),
        "config's defaultAllow=false should apply when no query opts"
    );
    assert!(
        merged.policy_class.is_some(),
        "config's policyClass should apply when no query opts"
    );
}

/// `f:policyClass` written as an RDF list reads its members, whether the list
/// is stored compactly (`( … )`) or as the `rdf:first`/`rdf:rest` triples it
/// stands for — a chain head used to be read as one blank-node "class".
#[tokio::test]
async fn policy_class_list_reads_its_members_in_either_shape() {
    for (name, list) in [
        ("collection", "( ex:A ex:B )".to_string()),
        (
            "chain",
            "_:c0 . _:c0 rdf:first ex:A ; rdf:rest _:c1 . _:c1 rdf:first ex:B ; rdf:rest rdf:nil"
                .to_string(),
        ),
    ] {
        let fluree = FlureeBuilder::memory().build_memory();
        let ledger_id = format!("it/config-policy-class-{name}:main");
        let ledger = genesis_ledger(&fluree, &ledger_id).await;
        let config_iri = config_graph_iri(&ledger_id);
        let trig = format!(
            r"
            @prefix f: <https://ns.flur.ee/db#> .
            @prefix rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .
            @prefix ex: <http://example.org/ns/> .

            GRAPH <{config_iri}> {{
                <urn:config:main> rdf:type f:LedgerConfig .
                <urn:config:main> f:policyDefaults <urn:config:policy> .
                <urn:config:policy> f:policyClass {list} .
            }}
        "
        );
        fluree
            .stage_owned(ledger)
            .upsert_turtle(&trig)
            .execute()
            .await
            .unwrap_or_else(|e| panic!("{name}: config write: {e}"));

        let view = fluree.db(&ledger_id).await.unwrap();
        let config = view.ledger_config().expect("config should be attached");
        let mut classes = config
            .policy
            .as_ref()
            .and_then(|p| p.policy_class.clone())
            .unwrap_or_default();
        classes.sort();
        assert_eq!(
            classes,
            ["http://example.org/ns/A", "http://example.org/ns/B"],
            "{name}"
        );
    }
}

// =============================================================================
// Test 5: reasoning defaults apply (RDFS subProperty)
// =============================================================================

#[tokio::test]
async fn reasoning_defaults_apply() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "it/config-reasoning-apply:main";
    let ledger = genesis_ledger(&fluree, ledger_id).await;

    // 1. Seed ontology + data: ex:childName rdfs:subPropertyOf ex:name
    let result = fluree
        .insert(
            ledger,
            &json!({
                "@context": {
                    "ex": "http://example.org/",
                    "rdfs": "http://www.w3.org/2000/01/rdf-schema#"
                },
                "@graph": [
                    {"@id": "ex:childName", "rdfs:subPropertyOf": {"@id": "ex:name"}},
                    {"@id": "ex:alice", "ex:childName": "Alice"}
                ]
            }),
        )
        .await
        .unwrap();
    let ledger = result.ledger;

    // 2. Write config: reasoningDefaults with modes=["rdfs"], overrideControl=f:OverrideAll
    let config_iri = config_graph_iri(ledger_id);
    let trig = format!(
        r"
        @prefix f: <https://ns.flur.ee/db#> .
        @prefix rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .

        GRAPH <{config_iri}> {{
            <urn:config:main> rdf:type f:LedgerConfig .
            <urn:config:main> f:reasoningDefaults <urn:config:reasoning> .
            <urn:config:reasoning> f:reasoningModes f:rdfs .
            <urn:config:reasoning> f:overrideControl f:OverrideAll .
        }}
    "
    );

    fluree
        .stage_owned(ledger)
        .upsert_turtle(&trig)
        .execute()
        .await
        .expect("config write");

    // 3. Verify config is attached
    let view = fluree.db(ledger_id).await.unwrap();
    let config = view.ledger_config().expect("config should be attached");
    let reasoning = config.reasoning.as_ref().expect("reasoning defaults");
    assert_eq!(
        reasoning.modes.as_deref(),
        Some(["https://ns.flur.ee/db#rdfs".to_string()].as_slice()),
        "reasoning modes should be stored as full IRIs"
    );

    // 4. Query: SELECT ?v WHERE { ex:alice ex:name ?v } — without "reasoning" in query
    //    If config reasoning is applied, RDFS subProperty expansion should find "Alice"
    let query = json!({
        "@context": {"ex": "http://example.org/"},
        "from": ledger_id,
        "select": "?v",
        "where": {"@id": "ex:alice", "ex:name": "?v"}
    });

    let result = fluree.query_connection(&query).await.expect("query");
    let ledger_state = fluree.ledger(ledger_id).await.expect("load ledger");
    let jsonld = result.to_jsonld(&ledger_state.snapshot).expect("to_jsonld");

    // Should find "Alice" via RDFS subProperty expansion (ex:childName subPropertyOf ex:name)
    assert_eq!(
        jsonld,
        json!(["Alice"]),
        "RDFS reasoning from config should auto-expand subProperty"
    );

    // 5. Query WITH "reasoning": "none" — should override config (AllowAll permits override)
    let query_none = json!({
        "@context": {"ex": "http://example.org/"},
        "from": ledger_id,
        "select": "?v",
        "where": {"@id": "ex:alice", "ex:name": "?v"},
        "reasoning": "none"
    });

    let result_none = fluree
        .query_connection(&query_none)
        .await
        .expect("query none");
    let jsonld_none = result_none
        .to_jsonld(&ledger_state.snapshot)
        .expect("to_jsonld");

    // With reasoning disabled, subProperty expansion should NOT happen
    assert_eq!(
        jsonld_none,
        json!([]),
        "reasoning='none' should override config AllowAll and return no results"
    );
}

// =============================================================================
// Test 5b: config reasoning "none" disables reasoning by default
// =============================================================================

#[tokio::test]
async fn reasoning_none_disables_by_default() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "it/config-reasoning-none:main";
    let ledger = genesis_ledger(&fluree, ledger_id).await;

    // 1. Seed ontology + data: ex:childName rdfs:subPropertyOf ex:name
    let result = fluree
        .insert(
            ledger,
            &json!({
                "@context": {
                    "ex": "http://example.org/",
                    "rdfs": "http://www.w3.org/2000/01/rdf-schema#"
                },
                "@graph": [
                    {"@id": "ex:childName", "rdfs:subPropertyOf": {"@id": "ex:name"}},
                    {"@id": "ex:alice", "ex:childName": "Alice"}
                ]
            }),
        )
        .await
        .unwrap();
    let ledger = result.ledger;

    // 2. Write config: reasoningDefaults with modes=["none"]
    let config_iri = config_graph_iri(ledger_id);
    let trig = format!(
        r"
        @prefix f: <https://ns.flur.ee/db#> .
        @prefix rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .

        GRAPH <{config_iri}> {{
            <urn:config:main> rdf:type f:LedgerConfig .
            <urn:config:main> f:reasoningDefaults <urn:config:reasoning> .
            <urn:config:reasoning> f:reasoningModes f:none .
        }}
    "
    );

    fluree
        .stage_owned(ledger)
        .upsert_turtle(&trig)
        .execute()
        .await
        .expect("config write");

    // 3. Verify from_mode_strings produces explicit_none
    let view = fluree.db(ledger_id).await.unwrap();
    let config = view.ledger_config().expect("config should be attached");
    let reasoning = config.reasoning.as_ref().expect("reasoning defaults");
    let mode_strings = reasoning.modes.as_deref().unwrap();
    let modes = fluree_db_query::ReasoningModes::from_mode_strings(mode_strings);
    assert!(
        modes.is_disabled(),
        "from_mode_strings(['none']) should produce explicit_none=true"
    );
    assert!(
        !modes.has_any_enabled(),
        "from_mode_strings(['none']) should have no enabled modes"
    );

    // 4. Query asking for subProperty expansion — should NOT work because config
    //    force-disables reasoning via "none"
    let query = json!({
        "@context": {"ex": "http://example.org/"},
        "from": ledger_id,
        "select": ["?v"],
        "where": {"@id": "ex:alice", "ex:name": "?v"}
    });

    let result = fluree.query_connection(&query).await.expect("query");
    let ledger_state = fluree.ledger(ledger_id).await.expect("load ledger");
    let jsonld = result.to_jsonld(&ledger_state.snapshot).expect("to_jsonld");

    assert_eq!(
        jsonld,
        json!([]),
        "config reasoning 'none' should disable RDFS expansion by default"
    );
}

// =============================================================================
// Test 6: per-graph override
// =============================================================================

#[tokio::test]
async fn per_graph_override() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "it/config-per-graph:main";
    let ledger = genesis_ledger(&fluree, ledger_id).await;

    let config_iri = config_graph_iri(ledger_id);

    // 1. Seed data in default graph via TriG
    let trig = format!(
        r#"
        @prefix f: <https://ns.flur.ee/db#> .
        @prefix rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .
        @prefix ex: <http://example.org/> .

        ex:alice ex:name "Alice" .

        GRAPH <{config_iri}> {{
            <urn:config:main> rdf:type f:LedgerConfig .
            <urn:config:main> f:policyDefaults <urn:config:policy> .
            <urn:config:policy> f:defaultAllow true .
            <urn:config:main> f:graphOverrides <urn:config:go1> .
            <urn:config:go1> f:targetGraph f:defaultGraph .
            <urn:config:go1> f:policyDefaults <urn:config:go1-policy> .
            <urn:config:go1-policy> f:defaultAllow false .
        }}
    "#
    );

    fluree
        .stage_owned(ledger)
        .upsert_turtle(&trig)
        .execute()
        .await
        .expect("seed + config");

    // 2. Load view and check resolved config
    let view = fluree.db(ledger_id).await.unwrap();
    let resolved = view.resolved_config().expect("resolved config");

    // Default graph should have the per-graph override (defaultAllow=false)
    let policy = resolved.policy.as_ref().expect("resolved policy");
    assert_eq!(
        policy.default_allow,
        Some(false),
        "per-graph override should set defaultAllow=false for default graph"
    );
}

// =============================================================================
// Test 7: override_control_none_blocks
// =============================================================================

#[tokio::test]
async fn override_control_none_blocks() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "it/config-override-none:main";
    let ledger = genesis_ledger(&fluree, ledger_id).await;

    // 1. Seed data
    let result = fluree
        .insert(
            ledger,
            &json!({
                "@context": {"ex": "http://example.org/ns/"},
                "@graph": [{"@id": "ex:alice", "ex:name": "Alice"}]
            }),
        )
        .await
        .unwrap();
    let ledger = result.ledger;

    // 2. Write config: policyDefaults with defaultAllow=false, overrideControl=OverrideNone
    let config_iri = config_graph_iri(ledger_id);
    let trig = format!(
        r"
        @prefix f: <https://ns.flur.ee/db#> .
        @prefix rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .

        GRAPH <{config_iri}> {{
            <urn:config:main> rdf:type f:LedgerConfig .
            <urn:config:main> f:policyDefaults <urn:config:policy> .
            <urn:config:policy> f:defaultAllow false .
            <urn:config:policy> f:overrideControl f:OverrideNone .
        }}
    "
    );

    fluree
        .stage_owned(ledger)
        .upsert_turtle(&trig)
        .execute()
        .await
        .expect("config write");

    // 3. Verify the override control is set correctly
    let view = fluree.db(ledger_id).await.unwrap();
    let resolved = view.resolved_config().expect("resolved config");
    let policy = resolved.policy.as_ref().expect("policy");
    assert_eq!(
        policy.default_allow,
        Some(false),
        "config sets defaultAllow=false"
    );

    // 4. Check that merge_policy_opts respects OverrideNone: opts specifying
    //    default_allow=true are refused, naming the option.
    let opts_with_override = GovernanceOptions {
        default_allow: Some(true),
        ..Default::default()
    };
    let err = config_resolver::merge_policy_opts(resolved, &opts_with_override)
        .expect_err("OverrideNone should refuse a query-time default_allow override");
    assert!(err.to_string().contains("default-allow"), "{err}");
}

/// A control mode this release does not recognize (one a newer release
/// wrote) reads as naming no control: the group's configured policy holds,
/// and a request that would weaken it is refused.
#[tokio::test]
async fn an_unrecognized_override_control_mode_names_no_control() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "it/config-override-unknown:main";
    let ledger = genesis_ledger(&fluree, ledger_id).await;

    let config_iri = config_graph_iri(ledger_id);
    let trig = format!(
        r"
        @prefix f: <https://ns.flur.ee/db#> .
        @prefix rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .

        GRAPH <{config_iri}> {{
            <urn:config:main> rdf:type f:LedgerConfig .
            <urn:config:main> f:policyDefaults <urn:config:policy> .
            <urn:config:policy> f:defaultAllow false .
            <urn:config:policy> f:overrideControl <urn:config:oc> .
            <urn:config:oc> f:controlMode <http://example.org/SomethingNew> .
        }}
    "
    );
    fluree
        .stage_owned(ledger)
        .upsert_turtle(&trig)
        .execute()
        .await
        .expect("config write");

    let view = fluree.db(ledger_id).await.unwrap();
    let resolved = view.resolved_config().expect("resolved config");
    assert!(
        resolved
            .policy
            .as_ref()
            .expect("policy")
            .override_control
            .is_none(),
        "an unrecognized mode names no control"
    );
    let err = config_resolver::merge_policy_opts(
        resolved,
        &GovernanceOptions {
            default_allow: Some(true),
            ..Default::default()
        },
    )
    .expect_err("an unrecognized control mode lets no request weaken the configured policy");
    assert!(err.to_string().contains("default-allow"), "{err}");
}

// =============================================================================
// Test 8: override_control_identity_restricted
// =============================================================================

#[tokio::test]
async fn override_control_identity_restricted() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "it/config-identity:main";
    let ledger = genesis_ledger(&fluree, ledger_id).await;

    let config_iri = config_graph_iri(ledger_id);

    // Write config with IdentityRestricted override control
    let trig = format!(
        r"
        @prefix f: <https://ns.flur.ee/db#> .
        @prefix rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .

        GRAPH <{config_iri}> {{
            <urn:config:main> rdf:type f:LedgerConfig .
            <urn:config:main> f:policyDefaults <urn:config:policy> .
            <urn:config:policy> f:defaultAllow false .
            <urn:config:policy> f:overrideControl <urn:config:oc> .
            <urn:config:oc> f:controlMode f:IdentityRestricted .
            <urn:config:oc> f:allowedIdentities <did:key:admin> .
        }}
    "
    );

    fluree
        .stage_owned(ledger)
        .upsert_turtle(&trig)
        .execute()
        .await
        .expect("config write");

    let view = fluree.db(ledger_id).await.unwrap();
    let resolved = view.resolved_config().expect("resolved config");
    let policy = resolved.policy.as_ref().expect("policy");

    // Verify the override control round-trips correctly
    assert!(
        matches!(
            &policy.override_control,
            Some(fluree_db_core::ledger_config::OverrideControl::IdentityRestricted { .. })
        ),
        "override_control should be IdentityRestricted"
    );

    // Test actual gating behavior via merge_policy_opts. The identity that
    // gates the override is the auth-layer-verified `server_identity`.
    let opts_as = |server_identity: Option<&str>| GovernanceOptions {
        default_allow: Some(true),
        server_identity: server_identity.map(VerifiedIdentity::new),
        ..Default::default()
    };

    // Admin identity → override permitted (opts.default_allow=true passes through)
    let merged_admin =
        config_resolver::merge_policy_opts(resolved, &opts_as(Some("did:key:admin"))).unwrap();
    assert_eq!(
        merged_admin.default_allow,
        Some(true),
        "admin identity should be permitted to override"
    );

    // Unknown identity → override refused
    assert!(
        config_resolver::merge_policy_opts(resolved, &opts_as(Some("did:key:user"))).is_err(),
        "non-admin identity should be refused the override"
    );

    // No identity → override refused
    assert!(
        config_resolver::merge_policy_opts(resolved, &opts_as(None)).is_err(),
        "no identity should be refused the override"
    );

    // The allow-listed DID carried only as the policy `identity` (what a
    // caller can write into `opts`) must not satisfy the allow-list.
    let identity_only = GovernanceOptions {
        identity: Some("did:key:admin".into()),
        ..opts_as(None)
    };
    assert!(
        config_resolver::merge_policy_opts(resolved, &identity_only).is_err(),
        "opts.identity alone must not authorize an override"
    );
}

/// Query `ex:alice`'s name through a policy-wrapped view built from `opts`.
async fn names_through_policy(
    fluree: &fluree_db_api::Fluree,
    ledger_id: &str,
    opts: GovernanceOptions,
) -> serde_json::Value {
    let view = fluree.db(ledger_id).await.expect("db");
    let view = fluree.wrap_policy(view, &opts).await.expect("wrap policy");
    let query = json!({
        "@context": {"ex": "http://example.org/"},
        "select": "?v",
        "where": {"@id": "ex:alice", "ex:name": "?v"}
    });
    let ledger_state = fluree.ledger(ledger_id).await.expect("load ledger");
    fluree
        .query(&view, &query)
        .await
        .expect("query")
        .to_jsonld(&ledger_state.snapshot)
        .expect("to_jsonld")
}

/// The same allow-list driven through `wrap_policy` and a real query. Config
/// closes policy (`f:defaultAllow false`); a request asking to open it
/// (`default_allow: true`) is honored only for the allow-listed verified
/// identity, so the row is visible to it, and refused for everyone else.
#[tokio::test]
async fn policy_override_identity_restricted_end_to_end() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "it/config-identity-e2e:main";
    let ledger = genesis_ledger(&fluree, ledger_id).await;
    let ledger = fluree
        .insert(
            ledger,
            &json!({
                "@context": {"ex": "http://example.org/"},
                "@id": "ex:alice",
                "ex:name": "Alice"
            }),
        )
        .await
        .expect("seed")
        .ledger;

    let config_iri = config_graph_iri(ledger_id);
    let trig = format!(
        r"
        @prefix f: <https://ns.flur.ee/db#> .
        @prefix rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .

        GRAPH <{config_iri}> {{
            <urn:config:main> rdf:type f:LedgerConfig .
            <urn:config:main> f:policyDefaults <urn:config:policy> .
            <urn:config:policy> f:defaultAllow false .
            <urn:config:policy> f:overrideControl <urn:config:oc> .
            <urn:config:oc> f:controlMode f:IdentityRestricted .
            <urn:config:oc> f:allowedIdentities <did:key:admin> .
        }}
    "
    );
    fluree
        .stage_owned(ledger)
        .upsert_turtle(&trig)
        .execute()
        .await
        .expect("config write");

    // Every request names a policy identity so a real policy context is
    // built; with no identity at all there is nothing to enforce. The only
    // thing that varies is the verified identity.
    let opens_as = |server_identity: Option<&str>| GovernanceOptions {
        identity: Some("did:key:user".into()),
        default_allow: Some(true),
        server_identity: server_identity.map(VerifiedIdentity::new),
        ..Default::default()
    };

    assert_eq!(
        names_through_policy(&fluree, ledger_id, opens_as(Some("did:key:admin"))).await,
        json!(["Alice"]),
        "the allow-listed verified identity may open policy"
    );
    let identity_only = GovernanceOptions {
        identity: Some("did:key:admin".into()),
        ..opens_as(None)
    };
    for (opts, why) in [
        (
            opens_as(Some("did:key:other")),
            "a verified identity outside the allow-list",
        ),
        (opens_as(None), "an anonymous request"),
        (identity_only, "opts.identity naming the allow-listed DID"),
    ] {
        let view = fluree.db(ledger_id).await.expect("db");
        let err = fluree.wrap_policy(view, &opts).await.expect_err(why);
        assert_eq!(err.status_code(), 400, "{why}: {err}");
    }
    // Without asking to open it, the same identity reads under config.
    let closed = GovernanceOptions {
        identity: Some("did:key:user".into()),
        ..Default::default()
    };
    assert_eq!(
        names_through_policy(&fluree, ledger_id, closed).await,
        json!([]),
        "config's closed policy governs a request that changes nothing"
    );
}

// =============================================================================
// Test 9: override monotonicity
// =============================================================================

#[tokio::test]
async fn override_monotonicity() {
    // Case A: ledger-wide AllowAll + per-graph OverrideNone → tightened to OverrideNone
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "it/config-mono-a:main";
    let ledger = genesis_ledger(&fluree, ledger_id).await;

    let config_iri = config_graph_iri(ledger_id);
    let trig = format!(
        r"
        @prefix f: <https://ns.flur.ee/db#> .
        @prefix rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .

        GRAPH <{config_iri}> {{
            <urn:config:main> rdf:type f:LedgerConfig .
            <urn:config:main> f:policyDefaults <urn:config:policy> .
            <urn:config:policy> f:defaultAllow true .
            <urn:config:policy> f:overrideControl f:OverrideAll .
            <urn:config:main> f:graphOverrides <urn:config:go1> .
            <urn:config:go1> f:targetGraph f:defaultGraph .
            <urn:config:go1> f:policyDefaults <urn:config:go1-policy> .
            <urn:config:go1-policy> f:overrideControl f:OverrideNone .
        }}
    "
    );

    fluree
        .stage_owned(ledger)
        .upsert_turtle(&trig)
        .execute()
        .await
        .expect("config write");

    let view = fluree.db(ledger_id).await.unwrap();
    let resolved = view.resolved_config().expect("resolved config");
    let policy = resolved.policy.as_ref().expect("policy");

    // effective_min(AllowAll, OverrideNone) = OverrideNone
    assert!(
        matches!(
            &policy.override_control,
            Some(fluree_db_core::ledger_config::OverrideControl::None)
        ),
        "Case A: per-graph OverrideNone should tighten AllowAll to None"
    );

    // Case B: ledger-wide OverrideNone + per-graph AllowAll → ledger-wide blocks per-graph entirely
    let fluree_b = FlureeBuilder::memory().build_memory();
    let ledger_id_b = "it/config-mono-b:main";
    let ledger_b = genesis_ledger(&fluree_b, ledger_id_b).await;

    let config_iri_b = config_graph_iri(ledger_id_b);
    let trig_b = format!(
        r"
        @prefix f: <https://ns.flur.ee/db#> .
        @prefix rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .

        GRAPH <{config_iri_b}> {{
            <urn:config:main> rdf:type f:LedgerConfig .
            <urn:config:main> f:policyDefaults <urn:config:policy> .
            <urn:config:policy> f:defaultAllow false .
            <urn:config:policy> f:overrideControl f:OverrideNone .
            <urn:config:main> f:graphOverrides <urn:config:go1> .
            <urn:config:go1> f:targetGraph f:defaultGraph .
            <urn:config:go1> f:policyDefaults <urn:config:go1-policy> .
            <urn:config:go1-policy> f:defaultAllow true .
            <urn:config:go1-policy> f:overrideControl f:OverrideAll .
        }}
    "
    );

    fluree_b
        .stage_owned(ledger_b)
        .upsert_turtle(&trig_b)
        .execute()
        .await
        .expect("config write");

    let view_b = fluree_b.db(ledger_id_b).await.unwrap();
    let resolved_b = view_b.resolved_config().expect("resolved config");
    let policy_b = resolved_b.policy.as_ref().expect("policy");

    // Ledger-wide OverrideNone blocks per-graph entirely
    assert!(
        matches!(
            &policy_b.override_control,
            Some(fluree_db_core::ledger_config::OverrideControl::None)
        ),
        "Case B: ledger-wide OverrideNone should block per-graph override"
    );
    assert_eq!(
        policy_b.default_allow,
        Some(false),
        "Case B: defaultAllow should remain false (ledger-wide value, per-graph blocked)"
    );
}

// =============================================================================
// Test 10: empty config returns None
// =============================================================================

#[tokio::test]
async fn empty_config_returns_none() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "it/config-empty:main";
    let ledger = genesis_ledger(&fluree, ledger_id).await;

    // Transact data (no config)
    fluree
        .insert(
            ledger,
            &json!({
                "@context": {"ex": "http://example.org/"},
                "@graph": [{"@id": "ex:a", "ex:val": 1}]
            }),
        )
        .await
        .unwrap();

    let view = fluree.db(ledger_id).await.unwrap();
    assert!(
        view.ledger_config().is_none(),
        "ledger_config should be None when no config is written"
    );
    assert!(
        view.resolved_config().is_none(),
        "resolved_config should be None when no config is written"
    );
}

// =============================================================================
// Test 11: multiple configs — lexicographic tiebreaker
// =============================================================================

#[tokio::test]
async fn multiple_configs_lexicographic_tiebreaker() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "it/config-tiebreak:main";

    // Two LedgerConfig nodes: alpha (defaultAllow=false) and beta
    // (defaultAllow=true). The config guard refuses a second subject, so they
    // are seeded the way history written before the guard reaches a ledger.
    commit_unchecked(
        &fluree,
        genesis_ledger(&fluree, ledger_id).await,
        &json!({
            "@context": {"f": "https://ns.flur.ee/db#"},
            "@graph": [
                {
                    "@id": "urn:config:alpha",
                    "@type": "f:LedgerConfig",
                    "@graph": "config",
                    "f:policyDefaults": {"@id": "urn:config:alpha-policy", "f:defaultAllow": false}
                },
                {
                    "@id": "urn:config:beta",
                    "@type": "f:LedgerConfig",
                    "@graph": "config",
                    "f:policyDefaults": {"@id": "urn:config:beta-policy", "f:defaultAllow": true}
                }
            ]
        }),
    )
    .await;

    let view = fluree.db(ledger_id).await.unwrap();
    let config = view
        .ledger_config()
        .expect("config should be attached with tiebreaker");
    let policy = config.policy.as_ref().expect("policy defaults");

    // "urn:config:alpha" sorts before "urn:config:beta" lexicographically
    assert_eq!(
        policy.default_allow,
        Some(false),
        "alpha (lex-first) config should win with defaultAllow=false"
    );
}

// =============================================================================
// Test 12: config is time-travel consistent
// =============================================================================

#[tokio::test]
async fn config_time_travel_consistent() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "it/config-timetravel:main";
    let ledger = genesis_ledger(&fluree, ledger_id).await;

    // t=1: seed data (no config)
    let result1 = fluree
        .insert(
            ledger,
            &json!({
                "@context": {"ex": "http://example.org/"},
                "@graph": [{"@id": "ex:a", "ex:val": 1}]
            }),
        )
        .await
        .unwrap();
    assert_eq!(result1.receipt.t, 1);

    // t=2: write config
    let config_iri = config_graph_iri(ledger_id);
    let trig = format!(
        r"
        @prefix f: <https://ns.flur.ee/db#> .
        @prefix rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .

        GRAPH <{config_iri}> {{
            <urn:config:main> rdf:type f:LedgerConfig .
            <urn:config:main> f:policyDefaults <urn:config:policy> .
            <urn:config:policy> f:defaultAllow false .
        }}
    "
    );

    let result2 = fluree
        .stage_owned(result1.ledger)
        .upsert_turtle(&trig)
        .execute()
        .await
        .expect("config write");
    assert_eq!(result2.receipt.t, 2);

    // View at t=1: no config
    let view_t1 = fluree.db_at_t(ledger_id, 1).await.unwrap();
    assert!(
        view_t1.ledger_config().is_none(),
        "at t=1, config graph should be empty (no config)"
    );

    // View at t=2: config present
    let view_t2 = fluree.db_at_t(ledger_id, 2).await.unwrap();
    let config = view_t2
        .ledger_config()
        .expect("at t=2, config should be present");
    let policy = config.policy.as_ref().expect("policy defaults");
    assert_eq!(
        policy.default_allow,
        Some(false),
        "at t=2, config should have defaultAllow=false"
    );
}

// =============================================================================
// Test 14: SHACL config disables validation
// =============================================================================

/// When config sets `shaclDefaults.enabled = false`, SHACL violations should
/// be ignored and the transaction should succeed.
#[cfg(feature = "shacl")]
#[tokio::test]
async fn shacl_config_disables_validation() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "it/shacl-disable:main";
    let ledger = genesis_ledger(&fluree, ledger_id).await;

    // Step 1: Seed a SHACL shape requiring ex:name on ex:Person
    let result = fluree
        .insert(
            ledger,
            &json!({
                "@context": {
                    "sh": "http://www.w3.org/ns/shacl#",
                    "ex": "http://example.org/",
                    "xsd": "http://www.w3.org/2001/XMLSchema#"
                },
                "@id": "ex:PersonShape",
                "@type": "sh:NodeShape",
                "sh:targetClass": {"@id": "ex:Person"},
                "sh:property": [{
                    "sh:path": {"@id": "ex:name"},
                    "sh:minCount": 1,
                    "sh:datatype": {"@id": "xsd:string"}
                }]
            }),
        )
        .await
        .unwrap();
    let ledger = result.ledger;

    // Step 2: Enable SHACL in config; the violation fails
    let config_iri = config_graph_iri(ledger_id);
    let trig = format!(
        r"
        @prefix f: <https://ns.flur.ee/db#> .
        @prefix rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .

        GRAPH <{config_iri}> {{
            <urn:config:main> rdf:type f:LedgerConfig .
            <urn:config:main> f:shaclDefaults <urn:config:shacl> .
            <urn:config:shacl> f:shaclEnabled true .
        }}
    "
    );
    let ledger = fluree
        .stage_owned(ledger)
        .upsert_turtle(&trig)
        .execute()
        .await
        .expect("config write should succeed")
        .ledger;
    let err = fluree
        .insert(
            ledger.clone(),
            &json!({
                "@context": {"ex": "http://example.org/"},
                "@id": "ex:bob",
                "@type": "ex:Person"
            }),
        )
        .await
        .unwrap_err();
    assert!(
        matches!(
            err,
            fluree_db_api::ApiError::Transact(fluree_db_transact::TransactError::ShaclViolation(_))
        ),
        "with SHACL enabled, the violation is rejected: {err:?}"
    );

    // Step 3: Write config disabling SHACL
    let trig = format!(
        r"
        @prefix f: <https://ns.flur.ee/db#> .
        @prefix rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .

        GRAPH <{config_iri}> {{
            <urn:config:main> rdf:type f:LedgerConfig .
            <urn:config:main> f:shaclDefaults <urn:config:shacl> .
            <urn:config:shacl> f:shaclEnabled false .
        }}
    "
    );

    let result = fluree
        .stage_owned(ledger)
        .upsert_turtle(&trig)
        .execute()
        .await
        .expect("config write should succeed");
    let ledger = result.ledger;

    // Step 4: Same violating data should now succeed
    fluree
        .insert(
            ledger,
            &json!({
                "@context": {"ex": "http://example.org/"},
                "@id": "ex:bob",
                "@type": "ex:Person"
            }),
        )
        .await
        .expect("SHACL disabled by config — violation should be ignored");
}

// =============================================================================
// Test 15: SHACL config warn mode
// =============================================================================

/// When config sets `validationMode = f:ValidationWarn`, SHACL violations
/// should be logged but the transaction should still succeed.
#[cfg(feature = "shacl")]
#[tokio::test]
async fn shacl_config_warn_mode() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "it/shacl-warn:main";
    let ledger = genesis_ledger(&fluree, ledger_id).await;

    // Seed a SHACL shape
    let result = fluree
        .insert(
            ledger,
            &json!({
                "@context": {
                    "sh": "http://www.w3.org/ns/shacl#",
                    "ex": "http://example.org/",
                    "xsd": "http://www.w3.org/2001/XMLSchema#"
                },
                "@id": "ex:PersonShape",
                "@type": "sh:NodeShape",
                "sh:targetClass": {"@id": "ex:Person"},
                "sh:property": [{
                    "sh:path": {"@id": "ex:name"},
                    "sh:minCount": 1,
                    "sh:datatype": {"@id": "xsd:string"}
                }]
            }),
        )
        .await
        .unwrap();
    let ledger = result.ledger;

    // Write config: SHACL enabled but in Warn mode
    let config_iri = config_graph_iri(ledger_id);
    let trig = format!(
        r"
        @prefix f: <https://ns.flur.ee/db#> .
        @prefix rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .

        GRAPH <{config_iri}> {{
            <urn:config:main> rdf:type f:LedgerConfig .
            <urn:config:main> f:shaclDefaults <urn:config:shacl> .
            <urn:config:shacl> f:shaclEnabled true .
            <urn:config:shacl> f:validationMode f:ValidationWarn .
        }}
    "
    );

    let result = fluree
        .stage_owned(ledger)
        .upsert_turtle(&trig)
        .execute()
        .await
        .expect("config write should succeed");
    let ledger = result.ledger;

    // Violating data should succeed in Warn mode (logged, not rejected)
    fluree
        .insert(
            ledger,
            &json!({
                "@context": {"ex": "http://example.org/"},
                "@id": "ex:charlie",
                "@type": "ex:Person"
            }),
        )
        .await
        .expect("SHACL warn mode — violation should be logged but transaction succeeds");
}

// =============================================================================
// Test 15b: f:shapesSource points shape compilation at a named graph
// =============================================================================

/// Shapes stored in a named graph (referenced by `f:shapesSource`) are
/// enforced. Shapes in the default graph are NOT — the source config
/// scopes which graph(s) shapes are compiled from.
#[cfg(feature = "shacl")]
#[tokio::test]
async fn shacl_shapes_source_points_to_named_graph() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "it/shacl-shapes-source:main";
    let ledger = genesis_ledger(&fluree, ledger_id).await;

    // Write the shape into a named graph (ex:shapes), NOT the default graph.
    // Same transaction also writes config pointing `f:shapesSource` at that
    // named graph and enabling SHACL.
    let config_iri = config_graph_iri(ledger_id);
    let trig = format!(
        r"
        @prefix f: <https://ns.flur.ee/db#> .
        @prefix rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .
        @prefix sh: <http://www.w3.org/ns/shacl#> .
        @prefix xsd: <http://www.w3.org/2001/XMLSchema#> .
        @prefix ex: <http://example.org/> .

        GRAPH <http://example.org/shapes> {{
            ex:PersonShape rdf:type sh:NodeShape ;
                           sh:targetClass ex:Person ;
                           sh:property ex:pshape_name .
            ex:pshape_name sh:path ex:name ;
                           sh:minCount 1 ;
                           sh:datatype xsd:string .
        }}

        GRAPH <{config_iri}> {{
            <urn:config:main> rdf:type f:LedgerConfig .
            <urn:config:main> f:shaclDefaults <urn:config:shacl> .
            <urn:config:shacl> f:shaclEnabled true .
            <urn:config:shacl> f:shapesSource <urn:config:shapes-ref> .
            <urn:config:shapes-ref> rdf:type f:GraphRef ;
                                    f:graphSource <urn:config:shapes-source> .
            <urn:config:shapes-source> f:graphSelector <http://example.org/shapes> .
        }}
    "
    );

    let result = fluree
        .stage_owned(ledger)
        .upsert_turtle(&trig)
        .execute()
        .await
        .expect("config + shape write should succeed");
    let ledger = result.ledger;

    // Inserting a violating ex:Person (no ex:name) must be rejected — the
    // named-graph shape is discovered via f:shapesSource. Pre-fix, the
    // engine only compiled from the default graph, so the shape was
    // invisible and this txn would have passed.
    let err = fluree
        .insert(
            ledger,
            &json!({
                "@context": {"ex": "http://example.org/"},
                "@id": "ex:charlie",
                "@type": "ex:Person"
            }),
        )
        .await
        .unwrap_err();
    assert!(
        matches!(
            err,
            fluree_db_api::ApiError::Transact(fluree_db_transact::TransactError::ShaclViolation(_))
        ),
        "shape in named graph referenced by f:shapesSource must be enforced: {err:?}"
    );
}

/// When `f:shapesSource` points at a named graph, shapes in the **default
/// graph** are NOT compiled — only the configured source graph contributes.
/// This is the other half of the `f:shapesSource` contract: the source is
/// authoritative, not additive.
#[cfg(feature = "shacl")]
#[tokio::test]
async fn shacl_shapes_source_excludes_default_graph() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "it/shacl-shapes-source-exclusive:main";
    let ledger = genesis_ledger(&fluree, ledger_id).await;

    // Stash a shape in the DEFAULT graph that would fail the violating data.
    let result = fluree
        .insert(
            ledger,
            &json!({
                "@context": {
                    "sh": "http://www.w3.org/ns/shacl#",
                    "ex": "http://example.org/",
                    "xsd": "http://www.w3.org/2001/XMLSchema#"
                },
                "@id": "ex:PersonShape",
                "@type": "sh:NodeShape",
                "sh:targetClass": {"@id": "ex:Person"},
                "sh:property": [{
                    "sh:path": {"@id": "ex:name"},
                    "sh:minCount": 1
                }]
            }),
        )
        .await
        .unwrap();
    let ledger = result.ledger;

    // Write config pointing `f:shapesSource` at a DIFFERENT named graph
    // (which has no SHACL shapes). SHACL is enabled.
    let config_iri = config_graph_iri(ledger_id);
    let trig = format!(
        r#"
        @prefix f: <https://ns.flur.ee/db#> .
        @prefix rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .
        @prefix ex: <http://example.org/> .

        GRAPH <http://example.org/shapes> {{
            ex:someMarker ex:unrelated "value" .
        }}

        GRAPH <{config_iri}> {{
            <urn:config:main> rdf:type f:LedgerConfig .
            <urn:config:main> f:shaclDefaults <urn:config:shacl> .
            <urn:config:shacl> f:shaclEnabled true .
            <urn:config:shacl> f:shapesSource <urn:config:shapes-ref> .
            <urn:config:shapes-ref> rdf:type f:GraphRef ;
                                    f:graphSource <urn:config:shapes-source> .
            <urn:config:shapes-source> f:graphSelector <http://example.org/shapes> .
        }}
    "#
    );
    let result = fluree
        .stage_owned(ledger)
        .upsert_turtle(&trig)
        .execute()
        .await
        .expect("config write should succeed");
    let ledger = result.ledger;

    // Violating ex:Person must PASS — the default-graph shape is no longer
    // the source of truth. f:shapesSource explicitly directed compilation to
    // a graph that has no shapes.
    fluree
        .insert(
            ledger,
            &json!({
                "@context": {"ex": "http://example.org/"},
                "@id": "ex:dan",
                "@type": "ex:Person"
            }),
        )
        .await
        .expect(
            "f:shapesSource is authoritative — default-graph shapes must NOT \
             leak in when the source is an unrelated named graph",
        );
}

/// `sh:class` value-set: the enumerated members of the target class live in
/// the **shapes-source graph**, while the referencing data lives in a different
/// (default) graph. Membership resolution unions the focus node's data graph
/// with the `f:shapesSource` vocabulary graph, so a shared value-set (here: US
/// states) is honoured cross-graph.
///
/// Pre-fix, `validate_class_constraint` looked up each value's `rdf:type` only
/// in the focus node's own graph, so the vocabulary living in the shapes graph
/// was invisible and the valid insert would have been rejected as a false
/// violation.
#[cfg(feature = "shacl")]
#[tokio::test]
async fn shacl_class_value_set_in_shapes_graph() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "it/shacl-class-value-set:main";
    let ledger = genesis_ledger(&fluree, ledger_id).await;

    // Shapes graph carries BOTH the shape and the value-set vocabulary (the US
    // states). Config points `f:shapesSource` at it.
    let config_iri = config_graph_iri(ledger_id);
    let trig = format!(
        r"
        @prefix f: <https://ns.flur.ee/db#> .
        @prefix rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .
        @prefix sh: <http://www.w3.org/ns/shacl#> .
        @prefix ex: <http://example.org/> .

        GRAPH <http://example.org/shapes> {{
            ex:PersonShape rdf:type sh:NodeShape ;
                           sh:targetClass ex:Person ;
                           sh:property ex:pshape_state .
            ex:pshape_state sh:path ex:homeState ;
                            sh:class ex:USState .

            ex:illinois rdf:type ex:USState .
            ex:iowa rdf:type ex:USState .
        }}

        GRAPH <{config_iri}> {{
            <urn:config:main> rdf:type f:LedgerConfig .
            <urn:config:main> f:shaclDefaults <urn:config:shacl> .
            <urn:config:shacl> f:shaclEnabled true .
            <urn:config:shacl> f:shapesSource <urn:config:shapes-ref> .
            <urn:config:shapes-ref> rdf:type f:GraphRef ;
                                    f:graphSource <urn:config:shapes-source> .
            <urn:config:shapes-source> f:graphSelector <http://example.org/shapes> .
        }}
    "
    );

    let result = fluree
        .stage_owned(ledger)
        .upsert_turtle(&trig)
        .execute()
        .await
        .expect("config + shape + vocabulary write should succeed");
    let ledger = result.ledger;

    // A person in the DEFAULT graph referencing a state defined only in the
    // shapes graph must PASS — membership unions the shapes-source graph.
    let result = fluree
        .insert(
            ledger,
            &json!({
                "@context": {"ex": "http://example.org/"},
                "@id": "ex:alice",
                "@type": "ex:Person",
                "ex:homeState": {"@id": "ex:illinois"}
            }),
        )
        .await
        .expect(
            "sh:class value-set member defined in the f:shapesSource graph must \
             satisfy the constraint even though the data is in another graph",
        );
    let ledger = result.ledger;

    // Multiple subjects referencing the SAME value-set member in one
    // transaction exercise the per-transaction membership memo — the second
    // `(ex:illinois, ex:USState, g0)` check is a cache hit.
    let result = fluree
        .insert(
            ledger,
            &json!({
                "@context": {"ex": "http://example.org/"},
                "@graph": [
                    {"@id": "ex:carol", "@type": "ex:Person", "ex:homeState": {"@id": "ex:illinois"}},
                    {"@id": "ex:dave", "@type": "ex:Person", "ex:homeState": {"@id": "ex:illinois"}}
                ]
            }),
        )
        .await
        .expect("repeated value-set members in one transaction must pass (memoized)");
    let ledger = result.ledger;

    // A person referencing a non-member must be REJECTED — ex:atlantis is not
    // typed ex:USState in any consulted graph.
    let err = fluree
        .insert(
            ledger,
            &json!({
                "@context": {"ex": "http://example.org/"},
                "@id": "ex:bob",
                "@type": "ex:Person",
                "ex:homeState": {"@id": "ex:atlantis"}
            }),
        )
        .await
        .unwrap_err();
    assert!(
        matches!(
            err,
            fluree_db_api::ApiError::Transact(fluree_db_transact::TransactError::ShaclViolation(_))
        ),
        "value outside the sh:class value-set must be rejected: {err:?}"
    );
}

// =============================================================================
// Test 15d: Per-graph SHACL enable/disable
// =============================================================================

/// A per-graph `f:shaclEnabled false` override must disable SHACL for that
/// graph only — while ledger-wide SHACL remains enabled for every other
/// graph. Pre-fix, `resolve_txn_shacl_config` ORed enablement across all
/// graphs, so any graph's `enabled: true` (including the ledger-wide
/// baseline) forced SHACL on for every participating graph. That broke the
/// documented semantic in `docs/ledger-config/override-control.md`.
#[cfg(feature = "shacl")]
#[tokio::test]
async fn shacl_per_graph_disable_honored() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "it/shacl-pergraph-disable:main";
    let ledger = genesis_ledger(&fluree, ledger_id).await;

    // Seed a shape + enable SHACL ledger-wide, AND disable SHACL for a
    // specific named graph (ex:scratch). Writes that land in ex:scratch
    // must pass even if they would violate the shape; writes in the
    // default graph must still fail.
    let config_iri = config_graph_iri(ledger_id);
    let trig = format!(
        r"
        @prefix f: <https://ns.flur.ee/db#> .
        @prefix rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .
        @prefix sh: <http://www.w3.org/ns/shacl#> .
        @prefix xsd: <http://www.w3.org/2001/XMLSchema#> .
        @prefix ex: <http://example.org/> .

        ex:PersonShape rdf:type sh:NodeShape ;
                       sh:targetClass ex:Person ;
                       sh:property ex:pshape_name .
        ex:pshape_name sh:path ex:name ;
                       sh:minCount 1 ;
                       sh:datatype xsd:string .

        GRAPH <{config_iri}> {{
            <urn:config:main> rdf:type f:LedgerConfig .
            <urn:config:main> f:shaclDefaults <urn:config:shacl> .
            <urn:config:shacl> f:shaclEnabled true .

            <urn:config:main> f:graphOverrides <urn:config:scratch-override> .
            <urn:config:scratch-override> rdf:type f:GraphConfig ;
                                          f:targetGraph <http://example.org/scratch> ;
                                          f:shaclDefaults <urn:config:scratch-shacl> .
            <urn:config:scratch-shacl> f:shaclEnabled false .
        }}
    "
    );
    let result = fluree
        .stage_owned(ledger)
        .upsert_turtle(&trig)
        .execute()
        .await
        .expect("config + shape write should succeed");
    let ledger = result.ledger;

    // Violating ex:Person written into ex:scratch MUST pass — that graph
    // has SHACL disabled via per-graph override.
    let scratch_trig = r"
        @prefix ex: <http://example.org/> .
        @prefix rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .

        GRAPH <http://example.org/scratch> {
            ex:temp_person rdf:type ex:Person .
        }
    ";
    let result = fluree
        .stage_owned(ledger)
        .upsert_turtle(scratch_trig)
        .execute()
        .await
        .expect(
            "violating ex:Person in ex:scratch must pass — per-graph \
             shaclEnabled=false disables SHACL for that graph only",
        );
    let ledger = result.ledger;

    // Same violating payload written to the DEFAULT graph must fail —
    // ledger-wide SHACL is still enabled and there's no per-graph override
    // disabling the default graph.
    let err = fluree
        .insert(
            ledger,
            &json!({
                "@context": {"ex": "http://example.org/"},
                "@id": "ex:other_person",
                "@type": "ex:Person"
            }),
        )
        .await
        .unwrap_err();
    assert!(
        matches!(
            err,
            fluree_db_api::ApiError::Transact(fluree_db_transact::TransactError::ShaclViolation(_))
        ),
        "default-graph violation must still be rejected: {err:?}"
    );
}

/// Per-graph SHACL mode: a `Warn`-mode graph with violations must NOT
/// reject the transaction even when other graphs are in `Reject` mode.
/// Conversely, violations in a `Reject` graph still fail the transaction.
///
/// Pre-fix, modes were merged "strictest wins" at the txn level, so any
/// graph in `Reject` forced every graph's violations to fail the txn.
#[cfg(feature = "shacl")]
#[tokio::test]
async fn shacl_per_graph_mode_warn_vs_reject() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "it/shacl-pergraph-mode:main";
    let ledger = genesis_ledger(&fluree, ledger_id).await;

    // Ledger-wide SHACL enabled in Reject mode. Named graph ex:scratch
    // overridden to Warn mode. Shape applies to both.
    let config_iri = config_graph_iri(ledger_id);
    let trig = format!(
        r"
        @prefix f: <https://ns.flur.ee/db#> .
        @prefix rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .
        @prefix sh: <http://www.w3.org/ns/shacl#> .
        @prefix xsd: <http://www.w3.org/2001/XMLSchema#> .
        @prefix ex: <http://example.org/> .

        ex:PersonShape rdf:type sh:NodeShape ;
                       sh:targetClass ex:Person ;
                       sh:property ex:pshape_name .
        ex:pshape_name sh:path ex:name ;
                       sh:minCount 1 ;
                       sh:datatype xsd:string .

        GRAPH <{config_iri}> {{
            <urn:config:main> rdf:type f:LedgerConfig .
            <urn:config:main> f:shaclDefaults <urn:config:shacl> .
            <urn:config:shacl> f:shaclEnabled true ;
                               f:validationMode f:ValidationReject .

            <urn:config:main> f:graphOverrides <urn:config:scratch-override> .
            <urn:config:scratch-override> rdf:type f:GraphConfig ;
                                          f:targetGraph <http://example.org/scratch> ;
                                          f:shaclDefaults <urn:config:scratch-shacl> .
            <urn:config:scratch-shacl> f:shaclEnabled true ;
                                       f:validationMode f:ValidationWarn .
        }}
    "
    );
    let result = fluree
        .stage_owned(ledger)
        .upsert_turtle(&trig)
        .execute()
        .await
        .expect("config + shape write should succeed");
    let ledger = result.ledger;

    // Violating ex:Person in ex:scratch (warn mode) must pass — even though
    // the ledger-wide mode is Reject. Pre-fix, "strictest wins" would have
    // promoted this to Reject and failed the txn.
    let scratch_trig = r"
        @prefix ex: <http://example.org/> .
        @prefix rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .

        GRAPH <http://example.org/scratch> {
            ex:temp_person rdf:type ex:Person .
        }
    ";
    let result = fluree
        .stage_owned(ledger)
        .upsert_turtle(scratch_trig)
        .execute()
        .await
        .expect(
            "violating ex:Person in ex:scratch (warn mode) must pass — \
             per-graph mode must not be overridden by ledger-wide Reject",
        );
    let ledger = result.ledger;

    // Same violating payload in the default graph (reject mode) must fail.
    let err = fluree
        .insert(
            ledger,
            &json!({
                "@context": {"ex": "http://example.org/"},
                "@id": "ex:default_person",
                "@type": "ex:Person"
            }),
        )
        .await
        .unwrap_err();
    assert!(
        matches!(
            err,
            fluree_db_api::ApiError::Transact(fluree_db_transact::TransactError::ShaclViolation(_))
        ),
        "default-graph violation under Reject mode must fail: {err:?}"
    );
}

/// Per-graph SHACL governance reaches graphs a SPARQL UPDATE writes through a
/// `GRAPH ?g` template. The graph is only known once the WHERE runs, so it
/// must still be counted among the transaction's graphs: missed, the Warn
/// override below would not apply and the ledger-wide Reject would.
#[cfg(feature = "shacl")]
#[tokio::test]
async fn shacl_per_graph_mode_applies_to_graph_variable_targets() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "it/shacl-pergraph-graph-var:main";
    let ledger = genesis_ledger(&fluree, ledger_id).await;

    let config_iri = config_graph_iri(ledger_id);
    let trig = format!(
        r"
        @prefix f: <https://ns.flur.ee/db#> .
        @prefix rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .
        @prefix sh: <http://www.w3.org/ns/shacl#> .
        @prefix xsd: <http://www.w3.org/2001/XMLSchema#> .
        @prefix ex: <http://example.org/> .

        ex:PersonShape rdf:type sh:NodeShape ;
                       sh:targetClass ex:Person ;
                       sh:property ex:pshape_name .
        ex:pshape_name sh:path ex:name ;
                       sh:minCount 1 ;
                       sh:datatype xsd:string .

        GRAPH <{config_iri}> {{
            <urn:config:main> rdf:type f:LedgerConfig .
            <urn:config:main> f:shaclDefaults <urn:config:shacl> .
            <urn:config:shacl> f:shaclEnabled true ;
                               f:validationMode f:ValidationReject .

            <urn:config:main> f:graphOverrides <urn:config:scratch-override> .
            <urn:config:scratch-override> rdf:type f:GraphConfig ;
                                          f:targetGraph <http://example.org/scratch> ;
                                          f:shaclDefaults <urn:config:scratch-shacl> .
            <urn:config:scratch-shacl> f:shaclEnabled true ;
                                       f:validationMode f:ValidationWarn .
        }}
    "
    );
    let ledger = fluree
        .stage_owned(ledger)
        .upsert_turtle(&trig)
        .execute()
        .await
        .expect("config + shape write should succeed")
        .ledger;

    let update = |graph: &str| {
        format!(
            r"INSERT {{ GRAPH ?g {{
                  <http://example.org/p1> a <http://example.org/Person> }} }}
              WHERE {{ BIND(<{graph}> AS ?g) }}"
        )
    };
    let stage = |ledger: fluree_db_api::LedgerState, sparql: String| {
        let fluree = &fluree;
        async move {
            let parsed = fluree_db_sparql::parse_sparql(&sparql);
            assert!(!parsed.has_errors(), "{:?}", parsed.diagnostics);
            let ast = parsed.ast.expect("SPARQL AST");
            let mut ns = fluree_db_transact::NamespaceRegistry::from_db(&ledger.snapshot);
            let txn = fluree_db_transact::lower_sparql_update_ast(
                &ast,
                &mut ns,
                fluree_db_transact::TxnOpts::default(),
            )
            .expect("lower SPARQL UPDATE");
            fluree.stage_owned(ledger).txn(txn).execute().await
        }
    };

    let ledger = stage(ledger, update("http://example.org/scratch"))
        .await
        .expect("violation in the Warn-mode graph must pass when reached through ?g")
        .ledger;

    let err = stage(ledger, update("http://example.org/strict"))
        .await
        .expect_err("violation in a Reject-mode graph reached through ?g must fail");
    assert!(
        matches!(
            err,
            fluree_db_api::ApiError::Transact(fluree_db_transact::TransactError::ShaclViolation(_))
        ),
        "expected a SHACL violation: {err:?}"
    );
}

/// Per-graph SHACL governance reaches a new graph written beside a new graph
/// the transaction only deletes from. The commit does not register the
/// second, so the first takes the id the second would have taken (it sorts
/// first); the staged flakes must be routed to that id, or validation looks
/// under another id and the Reject override, the only one enabled, never
/// applies.
#[cfg(feature = "shacl")]
#[tokio::test]
async fn shacl_per_graph_mode_reaches_a_new_graph_beside_one_only_deleted_from() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "it/shacl-pergraph-delete-only:main";
    let ledger = genesis_ledger(&fluree, ledger_id).await;

    let config_iri = config_graph_iri(ledger_id);
    let trig = format!(
        r#"
        @prefix f: <https://ns.flur.ee/db#> .
        @prefix rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .
        @prefix sh: <http://www.w3.org/ns/shacl#> .
        @prefix ex: <http://example.org/> .

        ex:PersonShape rdf:type sh:NodeShape ;
                       sh:targetClass ex:Person ;
                       sh:property ex:pshape_name .
        ex:pshape_name sh:path ex:name ;
                       sh:minCount 1 .
        ex:alice ex:name "Alice" .

        GRAPH <{config_iri}> {{
            <urn:config:main> rdf:type f:LedgerConfig .
            <urn:config:main> f:graphOverrides <urn:config:strict-override> .
            <urn:config:strict-override> rdf:type f:GraphConfig ;
                                         f:targetGraph <http://example.org/strict> ;
                                         f:shaclDefaults <urn:config:strict-shacl> .
            <urn:config:strict-shacl> f:shaclEnabled true ;
                                      f:validationMode f:ValidationReject .
        }}
    "#
    );
    let ledger = fluree
        .stage_owned(ledger)
        .upsert_turtle(&trig)
        .execute()
        .await
        .expect("config + shape write should succeed")
        .ledger;

    let parsed = fluree_db_sparql::parse_sparql(
        r"PREFIX ex: <http://example.org/>
          DELETE { GRAPH <http://example.org/also> { ?s ex:name ?o } }
          INSERT { GRAPH <http://example.org/strict> { ex:bob a ex:Person } }
          WHERE { ?s ex:name ?o }",
    );
    assert!(!parsed.has_errors(), "{:?}", parsed.diagnostics);
    let mut ns = fluree_db_transact::NamespaceRegistry::from_db(&ledger.snapshot);
    let txn = fluree_db_transact::lower_sparql_update_ast(
        &parsed.ast.expect("SPARQL AST"),
        &mut ns,
        fluree_db_transact::TxnOpts::default(),
    )
    .expect("lower SPARQL UPDATE");
    let err = fluree
        .stage_owned(ledger)
        .txn(txn)
        .execute()
        .await
        .expect_err("a nameless ex:Person in the Reject-mode graph must fail");
    assert!(
        matches!(
            err,
            fluree_db_api::ApiError::Transact(fluree_db_transact::TransactError::ShaclViolation(_))
        ),
        "expected a SHACL violation: {err:?}"
    );
}

/// Shape requiring `ex:name` on every `ex:Person`, ledger-wide SHACL in
/// Reject mode, and two named graphs registered in order — `g/a`, then `g/b`
/// holding alice's name. A transaction numbers its own graphs from a small
/// local counter, so a write to `g/b` or to a new graph carries a local id
/// that names a different ledger graph; validation must read the graph the
/// write actually lands in.
#[cfg(feature = "shacl")]
async fn seed_person_shape_and_named_graphs(
    fluree: &fluree_db_api::Fluree,
    ledger_id: &str,
) -> fluree_db_api::LedgerState {
    let ledger = genesis_ledger(fluree, ledger_id).await;
    let config_iri = config_graph_iri(ledger_id);
    let trig = format!(
        r#"
        @prefix f: <https://ns.flur.ee/db#> .
        @prefix rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .
        @prefix sh: <http://www.w3.org/ns/shacl#> .
        @prefix ex: <http://example.org/> .

        ex:PersonShape rdf:type sh:NodeShape ;
                       sh:targetClass ex:Person ;
                       sh:property ex:pshape_name .
        ex:pshape_name sh:path ex:name ;
                       sh:minCount 1 .

        GRAPH <{config_iri}> {{
            <urn:config:main> rdf:type f:LedgerConfig .
            <urn:config:main> f:shaclDefaults <urn:config:shacl> .
            <urn:config:shacl> f:shaclEnabled true ;
                               f:validationMode f:ValidationReject .
        }}
        GRAPH <http://example.org/g/a> {{ ex:x ex:other "1" . }}
        GRAPH <http://example.org/g/b> {{ ex:alice ex:name "Alice" . }}
    "#
    );
    fluree
        .stage_owned(ledger)
        .upsert_turtle(&trig)
        .execute()
        .await
        .expect("seed shape, config and named graphs")
        .ledger
}

#[cfg(feature = "shacl")]
async fn sparql_type_person(
    fluree: &fluree_db_api::Fluree,
    ledger: fluree_db_api::LedgerState,
    graph: &str,
    person: &str,
) -> fluree_db_api::Result<fluree_db_api::TransactResult> {
    let parsed = fluree_db_sparql::parse_sparql(&format!(
        "INSERT DATA {{ GRAPH <{graph}> {{ <http://example.org/{person}> a <http://example.org/Person> }} }}"
    ));
    let ast = parsed.ast.expect("SPARQL AST");
    let mut ns = fluree_db_transact::NamespaceRegistry::from_db(&ledger.snapshot);
    let txn = fluree_db_transact::lower_sparql_update_ast(
        &ast,
        &mut ns,
        fluree_db_transact::TxnOpts::default(),
    )
    .expect("lower SPARQL UPDATE");
    fluree.stage_owned(ledger).txn(txn).execute().await
}

#[cfg(feature = "shacl")]
async fn jsonld_type_person(
    fluree: &fluree_db_api::Fluree,
    ledger: fluree_db_api::LedgerState,
    graph: &str,
    person: &str,
) -> fluree_db_api::Result<fluree_db_api::TransactResult> {
    fluree
        .update(
            ledger,
            &json!({
                "@context": {"ex": "http://example.org/"},
                "graph": graph,
                "insert": {"@id": format!("ex:{person}"), "@type": "ex:Person"}
            }),
        )
        .await
}

#[cfg(feature = "shacl")]
const NAMED_GRAPH_TARGETS: [&str; 3] = [
    "http://example.org/g/a",
    "http://example.org/g/b",
    "http://example.org/g/new",
];

#[cfg(feature = "shacl")]
#[tokio::test]
async fn shacl_rejects_violation_in_any_named_graph_sparql() {
    for graph in NAMED_GRAPH_TARGETS {
        let fluree = FlureeBuilder::memory().build_memory();
        let ledger =
            seed_person_shape_and_named_graphs(&fluree, "it/shacl-ng-reject-sparql:main").await;
        let err = sparql_type_person(&fluree, ledger, graph, "bob")
            .await
            .expect_err("a nameless ex:Person must be rejected");
        assert!(
            matches!(
                err,
                fluree_db_api::ApiError::Transact(
                    fluree_db_transact::TransactError::ShaclViolation(_)
                )
            ),
            "<{graph}>: expected a SHACL violation: {err:?}"
        );
    }
}

#[cfg(feature = "shacl")]
#[tokio::test]
async fn shacl_rejects_violation_in_any_named_graph_jsonld() {
    for graph in NAMED_GRAPH_TARGETS {
        let fluree = FlureeBuilder::memory().build_memory();
        let ledger =
            seed_person_shape_and_named_graphs(&fluree, "it/shacl-ng-reject-jsonld:main").await;
        let err = jsonld_type_person(&fluree, ledger, graph, "bob")
            .await
            .expect_err("a nameless ex:Person must be rejected");
        assert!(
            matches!(
                err,
                fluree_db_api::ApiError::Transact(
                    fluree_db_transact::TransactError::ShaclViolation(_)
                )
            ),
            "<{graph}>: expected a SHACL violation: {err:?}"
        );
    }
}

#[cfg(feature = "shacl")]
#[tokio::test]
async fn shacl_reads_the_named_graph_the_write_lands_in() {
    // Alice's name is in g/b, so typing her there conforms on both surfaces.
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger =
        seed_person_shape_and_named_graphs(&fluree, "it/shacl-ng-own-data-sparql:main").await;
    sparql_type_person(&fluree, ledger, "http://example.org/g/b", "alice")
        .await
        .expect("SPARQL: alice has a name in the graph she is typed in");
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger =
        seed_person_shape_and_named_graphs(&fluree, "it/shacl-ng-own-data-jsonld:main").await;
    jsonld_type_person(&fluree, ledger, "http://example.org/g/b", "alice")
        .await
        .expect("JSON-LD: alice has a name in the graph she is typed in");
}

// =============================================================================
// Test 16: shapes without config do not enforce (explicit-only SHACL)
// =============================================================================

/// Shapes alone never enable SHACL: a ledger that holds shapes but no config
/// enabling SHACL accepts the record they forbid (#1979's control).
/// `config_write_json_ld_nested_groups_land_in_config` refuses the same record
/// once the documented config enables SHACL.
#[cfg(feature = "shacl")]
#[tokio::test]
async fn shacl_shapes_without_config_do_not_enforce() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "it/shacl-shapes-only:main";
    let ledger = genesis_ledger(&fluree, ledger_id).await;

    // Seed SHACL shapes — no config graph at all
    let result = fluree
        .insert(
            ledger,
            &json!({
                "@context": {
                    "sh": "http://www.w3.org/ns/shacl#",
                    "ex": "http://example.org/",
                    "xsd": "http://www.w3.org/2001/XMLSchema#"
                },
                "@id": "ex:PersonShape",
                "@type": "sh:NodeShape",
                "sh:targetClass": {"@id": "ex:Person"},
                "sh:property": [{
                    "sh:path": {"@id": "ex:name"},
                    "sh:minCount": 1,
                    "sh:datatype": {"@id": "xsd:string"}
                }]
            }),
        )
        .await
        .unwrap();
    let ledger = result.ledger;

    // The record the shape forbids commits: no config enables SHACL.
    fluree
        .insert(
            ledger,
            &json!({
                "@context": {"ex": "http://example.org/"},
                "@id": "ex:alice",
                "@type": "ex:Person"
            }),
        )
        .await
        .expect("no config enables SHACL, so the shapes are not enforced");
}

/// Run a SPARQL UPDATE against `ledger`.
async fn sparql_update(
    fluree: &fluree_db_api::Fluree,
    ledger: fluree_db_api::LedgerState,
    sparql: &str,
) -> fluree_db_api::Result<fluree_db_api::TransactResult> {
    let ast = fluree_db_sparql::parse_sparql(sparql)
        .ast
        .expect("SPARQL AST");
    let mut ns = fluree_db_transact::NamespaceRegistry::from_db(&ledger.snapshot);
    let txn = fluree_db_transact::lower_sparql_update_ast(
        &ast,
        &mut ns,
        fluree_db_transact::TxnOpts::default(),
    )
    .expect("lower SPARQL UPDATE");
    fluree.stage_owned(ledger).txn(txn).execute().await
}

/// A shape requiring `ex:name` on every `ex:Person`, in the default graph.
#[cfg(feature = "shacl")]
fn person_name_shape() -> serde_json::Value {
    json!({
        "@context": {"sh": "http://www.w3.org/ns/shacl#", "ex": "http://example.org/"},
        "@id": "ex:PersonShape",
        "@type": "sh:NodeShape",
        "sh:targetClass": {"@id": "ex:Person"},
        "sh:property": [{"sh:path": {"@id": "ex:name"}, "sh:minCount": 1}]
    })
}

/// Explicit-only SHACL: whether a ledger that holds shapes enforces them
/// depends on its config's SHACL group and nothing else. Each config here is
/// written through SPARQL, the record the shape forbids through SPARQL too.
#[cfg(feature = "shacl")]
#[tokio::test]
async fn shacl_posture_is_explicit_only() {
    let shacl_enabled = |flag: &str| {
        format!(
            "<urn:config:main> a f:LedgerConfig ; f:shaclDefaults <urn:config:shacl> . \
             <urn:config:shacl> f:shaclEnabled {flag} ."
        )
    };
    let per_graph_only = "<urn:config:main> a f:LedgerConfig ; \
                            f:graphOverrides <urn:config:ga> . \
                          <urn:config:ga> a f:GraphConfig ; \
                            f:targetGraph <http://example.org/g/a> ; \
                            f:shaclDefaults <urn:config:ga-shacl> . \
                          <urn:config:ga-shacl> f:shaclEnabled true ."
        .to_string();
    // (case, #config content, graph the forbidden record is written to,
    // whether it is refused)
    let cases: [(&str, String, Option<&str>, bool); 8] = [
        (
            "a config with only reasoning defaults",
            "<urn:config:main> a f:LedgerConfig ; f:reasoningDefaults <urn:config:r> . \
             <urn:config:r> f:reasoningModes f:rdfs ."
                .to_string(),
            None,
            false,
        ),
        (
            "a bare f:LedgerConfig",
            "<urn:config:main> a f:LedgerConfig .".to_string(),
            None,
            false,
        ),
        (
            "an empty SHACL group (read as absent)",
            "<urn:config:main> a f:LedgerConfig ; f:shaclDefaults <urn:config:shacl> .".to_string(),
            None,
            false,
        ),
        ("f:shaclEnabled false", shacl_enabled("false"), None, false),
        ("f:shaclEnabled true", shacl_enabled("true"), None, true),
        (
            "f:shaclEnabled true, write to a named graph",
            shacl_enabled("true"),
            Some("http://example.org/g/a"),
            true,
        ),
        (
            "per-graph f:shaclEnabled true, write to that graph",
            per_graph_only.clone(),
            Some("http://example.org/g/a"),
            true,
        ),
        (
            "per-graph f:shaclEnabled true, write to the default graph",
            per_graph_only,
            None,
            false,
        ),
    ];
    for (case, config, graph, refused) in cases {
        let fluree = FlureeBuilder::memory().build_memory();
        let ledger_id = "it/shacl-explicit-only:main";
        let ledger = fluree
            .insert(
                genesis_ledger(&fluree, ledger_id).await,
                &person_name_shape(),
            )
            .await
            .expect("shape insert")
            .ledger;
        let ledger = sparql_update(
            &fluree,
            ledger,
            &format!(
                "PREFIX f: <https://ns.flur.ee/db#> \
                 INSERT DATA {{ GRAPH <{}> {{ {config} }} }}",
                config_graph_iri(ledger_id)
            ),
        )
        .await
        .unwrap_or_else(|e| panic!("{case}: config write: {e}"))
        .ledger;

        let record = "<http://example.org/alice> a <http://example.org/Person> .";
        let write = match graph {
            Some(g) => format!("INSERT DATA {{ GRAPH <{g}> {{ {record} }} }}"),
            None => format!("INSERT DATA {{ {record} }}"),
        };
        let result = sparql_update(&fluree, ledger, &write).await;
        match (refused, result) {
            (true, Err(err)) => assert!(
                matches!(
                    err,
                    fluree_db_api::ApiError::Transact(
                        fluree_db_transact::TransactError::ShaclViolation(_)
                    )
                ),
                "{case}: expected a SHACL violation: {err:?}"
            ),
            (true, Ok(_)) => panic!("{case}: the forbidden record must be refused"),
            (false, Err(err)) => panic!("{case}: the record must commit: {err:?}"),
            (false, Ok(_)) => {}
        }
    }
}

/// `f:shaclEnabled true` with a local `f:shapesSource` naming a graph the
/// ledger does not have: data writes fail closed, and the config repair
/// commits (a config-only write resolves no shapes source), after which data
/// writes commit.
#[cfg(feature = "shacl")]
#[tokio::test]
async fn unknown_local_shapes_source_fails_closed_and_the_config_repair_commits() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "it/shacl-unknown-shapes-graph:main";
    let config_iri = config_graph_iri(ledger_id);
    let ledger = fluree
        .stage_owned(genesis_ledger(&fluree, ledger_id).await)
        .upsert_turtle(&format!(
            r"
            @prefix f: <https://ns.flur.ee/db#> .
            @prefix rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .

            GRAPH <{config_iri}> {{
                <urn:config:main> rdf:type f:LedgerConfig .
                <urn:config:main> f:shaclDefaults <urn:config:shacl> .
                <urn:config:shacl> f:shaclEnabled true .
                <urn:config:shacl> f:shapesSource <urn:config:shapes-ref> .
                <urn:config:shapes-ref> rdf:type f:GraphRef ;
                                        f:graphSource <urn:config:shapes-src> .
                <urn:config:shapes-src> f:graphSelector <http://example.org/no-such-graph> .
            }}
        "
        ))
        .execute()
        .await
        .expect("config write")
        .ledger;
    let record = json!({
        "@context": {"ex": "http://example.org/"},
        "@id": "ex:alice",
        "ex:name": "Alice"
    });

    let err = fluree
        .insert(ledger.clone(), &record)
        .await
        .expect_err("SHACL is on and its shapes graph does not exist: fail closed");
    assert!(err.to_string().contains("no-such-graph"), "{err}");

    let ledger = sparql_update(
        &fluree,
        ledger,
        &format!(
            "PREFIX f: <https://ns.flur.ee/db#> \
             DELETE {{ GRAPH <{config_iri}> {{ <urn:config:shacl> f:shaclEnabled ?on }} }} \
             INSERT {{ GRAPH <{config_iri}> {{ <urn:config:shacl> f:shaclEnabled false }} }} \
             WHERE {{ GRAPH <{config_iri}> {{ <urn:config:shacl> f:shaclEnabled ?on }} }}"
        ),
    )
    .await
    .expect("the config repair resolves no shapes source and commits")
    .ledger;
    fluree
        .insert(ledger, &record)
        .await
        .expect("after the repair data writes commit");
}

/// A Turtle insert on a ledger that holds shapes but no config enabling SHACL
/// is not validated (`shacl_turtle_insert_rejected_when_violating` is the
/// enabled twin).
#[cfg(feature = "shacl")]
#[tokio::test]
async fn shacl_turtle_insert_without_config_is_not_validated() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger = genesis_ledger(&fluree, "it/shacl-turtle-no-config:main").await;
    let ledger = fluree
        .insert(ledger, &person_name_shape())
        .await
        .expect("shape insert")
        .ledger;
    fluree
        .insert_turtle(
            ledger,
            "@prefix ex: <http://example.org/> . ex:charlie a ex:Person .",
        )
        .await
        .expect("no config enables SHACL, so the Turtle insert is not validated");
}

/// Push replays a commit under the receiving ledger's configured posture.
/// The source commits here skip the source's own checks, so the forbidden
/// record reaches the receiver either way: where the pushed config enables
/// SHACL it is refused, and where the ledger only holds shapes it is not.
/// The receiver is another instance of the same ledger, as in replication.
#[cfg(feature = "shacl")]
#[tokio::test]
async fn push_validates_only_where_config_enables_shacl() {
    for enabled in [false, true] {
        let source = FlureeBuilder::memory().build_memory();
        let ledger_id = format!("it/shacl-push-{enabled}:main");
        let mut seed = vec![json!({
            "@id": "ex:PersonShape",
            "@type": "sh:NodeShape",
            "sh:targetClass": {"@id": "ex:Person"},
            "sh:property": [{"sh:path": {"@id": "ex:name"}, "sh:minCount": 1}]
        })];
        if enabled {
            seed.push(support::shacl_enabled_config_node());
        }
        let src = commit_unchecked(
            &source,
            genesis_ledger(&source, &ledger_id).await,
            &json!({
                "@context": {"sh": "http://www.w3.org/ns/shacl#", "ex": "http://example.org/"},
                "@graph": seed
            }),
        )
        .await;
        commit_unchecked(
            &source,
            src,
            &json!({
                "@context": {"ex": "http://example.org/"},
                "@id": "ex:alice",
                "@type": "ex:Person"
            }),
        )
        .await;

        let target = FlureeBuilder::memory().build_memory();
        target
            .create_ledger(&ledger_id)
            .await
            .expect("create target");
        let result = target
            .push_commits(
                &ledger_id,
                newest_commits(&source, &ledger_id, 100).await,
                &GovernanceOptions::default(),
                &target.default_index_config(),
            )
            .await;
        match (enabled, result) {
            (false, Ok(pushed)) => assert_eq!(pushed.accepted, 2),
            (false, Err(err)) => panic!("shapes without config are not enforced on push: {err}"),
            (true, Err(err)) => {
                assert_eq!(err.status_code(), 422, "{err}");
                assert!(err.to_string().contains("SHACL"), "{err}");
            }
            (true, Ok(_)) => panic!("the pushed config enables SHACL: the push must be refused"),
        }
    }
}

/// The newest `limit` commits of `ledger_id`, oldest first, as a push sends
/// them.
async fn newest_commits(
    from: &fluree_db_api::Fluree,
    ledger_id: &str,
    limit: usize,
) -> fluree_db_api::PushCommitsRequest {
    let handle = from.ledger_cached(ledger_id).await.expect("source handle");
    let export = from
        .export_commit_range(
            &handle,
            &fluree_db_api::ExportCommitsRequest {
                limit: Some(limit),
                ..Default::default()
            },
        )
        .await
        .expect("export commits");
    let mut commits = export.commits;
    commits.reverse();
    fluree_db_api::PushCommitsRequest {
        commits,
        blobs: export.blobs,
        missing_blobs: Vec::new(),
        merged_commits: Vec::new(),
        commit_ids: Vec::new(),
        merged_commit_ids: Vec::new(),
        ..Default::default()
    }
}

#[cfg(feature = "shacl")]
fn copy_dir(from: &std::path::Path, to: &std::path::Path) {
    std::fs::create_dir_all(to).expect("create dir");
    for entry in std::fs::read_dir(from).expect("read dir") {
        let entry = entry.expect("dir entry");
        let dest = to.join(entry.file_name());
        if entry.file_type().expect("file type").is_dir() {
            copy_dir(&entry.path(), &dest);
        } else {
            std::fs::copy(entry.path(), dest).expect("copy file");
        }
    }
}

/// A pushed commit is validated in each named graph it writes, under that
/// graph's config, whether or not the receiving ledger is indexed: a graph
/// the ledger has registered, one the pushed commits register (in the same
/// commit or an earlier one of the push), and the default graph alike. The
/// receiver is an unindexed copy of the sender. SHACL is on ledger-wide and
/// off for `ex:a` and for `ex:g7`, which no commit has written before the
/// push; each pushed commit holds a record the shapes forbid, committed at
/// the source under a requested warn the group's `f:OverrideAll` admits.
#[cfg(feature = "shacl")]
#[tokio::test]
async fn push_validates_each_named_graph_under_its_own_config() {
    let dir = tempfile::tempdir().expect("tempdir");
    let base = dir.path().join("base");
    let file_fluree = |path: &std::path::Path| {
        FlureeBuilder::file(path.to_str().expect("utf-8 path"))
            .without_indexing()
            .build()
            .expect("file fluree")
    };
    let name = "it/push-graph-config";
    let ledger_id = format!("{name}:main");
    let cfg = config_graph_iri(&ledger_id);
    {
        let fluree = file_fluree(&base);
        fluree.create_ledger(name).await.expect("create");
        for trig in [
            format!(
                "@prefix f: <https://ns.flur.ee/db#> . @prefix sh: <http://www.w3.org/ns/shacl#> .
                 @prefix ex: <http://example.org/> .
                 ex:PersonShape a sh:NodeShape ; sh:targetClass ex:Person ;
                   sh:property [ sh:path ex:name ; sh:minCount 1 ] .
                 GRAPH <{cfg}> {{
                   <urn:config:main> a f:LedgerConfig ; f:shaclDefaults <urn:config:shacl> ;
                     f:graphOverrides <urn:config:ga>, <urn:config:g7> .
                   <urn:config:shacl> f:shaclEnabled true ; f:overrideControl f:OverrideAll .
                   <urn:config:ga> a f:GraphConfig ; f:targetGraph ex:a ;
                     f:shaclDefaults <urn:config:gashacl> .
                   <urn:config:gashacl> f:shaclEnabled false .
                   <urn:config:g7> a f:GraphConfig ; f:targetGraph ex:g7 ;
                     f:shaclDefaults <urn:config:g7shacl> .
                   <urn:config:g7shacl> f:shaclEnabled false .
                 }}"
            ),
            "@prefix ex: <http://example.org/> . GRAPH ex:a { ex:x1 ex:p 1 . }".to_string(),
            "@prefix ex: <http://example.org/> . GRAPH ex:z { ex:x2 ex:p 2 . }".to_string(),
        ] {
            fluree
                .graph(&ledger_id)
                .transact()
                .upsert_turtle(&trig)
                .commit()
                .await
                .expect("seed");
        }
        // Retire the root's WAL before copying the root. Dropping the instance
        // can leave its log live, and the log's flush thread deletes a segment
        // once the files it covers are on the device, which a copy running at
        // the same time finds missing.
        fluree.disconnect().await;
    }

    let bad = |graph: &str| match graph {
        "" => "ex:bad a ex:Person".to_string(),
        g => format!("GRAPH {g} {{ ex:bad a ex:Person }}"),
    };
    let fine = |graph: &str| format!("GRAPH {graph} {{ ex:fine ex:p 1 }}");
    // (case, the pushed commits' INSERT DATA bodies, whether the push is accepted)
    let cases: Vec<(&str, Vec<String>, bool)> = vec![
        ("a new graph", vec![bad("ex:g2")], false),
        (
            "two new graphs",
            vec![format!("{} {}", fine("ex:g1"), bad("ex:g2"))],
            false,
        ),
        ("a registered graph", vec![bad("ex:z")], false),
        ("the default graph", vec![bad("")], false),
        ("a graph with SHACL off", vec![bad("ex:a")], true),
        ("a new graph with SHACL off", vec![bad("ex:g7")], true),
        (
            "a graph an earlier pushed commit registers",
            vec![fine("ex:g3"), bad("ex:g3")],
            false,
        ),
    ];
    for (i, (case, bodies, accepted)) in cases.into_iter().enumerate() {
        let src_dir = dir.path().join(format!("src-{i}"));
        let tgt_dir = dir.path().join(format!("tgt-{i}"));
        copy_dir(&base, &src_dir);
        copy_dir(&base, &tgt_dir);
        let source = file_fluree(&src_dir);
        for body in &bodies {
            source
                .graph(&ledger_id)
                .transact()
                .txn_opts(fluree_db_api::TxnOpts {
                    validation_mode: Some(fluree_db_core::ledger_config::ValidationMode::Warn),
                    ..Default::default()
                })
                .sparql_update(&format!(
                    "PREFIX ex: <http://example.org/> INSERT DATA {{ {body} }}"
                ))
                .commit()
                .await
                .unwrap_or_else(|e| panic!("{case}: source commit: {e}"));
        }
        let target = file_fluree(&tgt_dir);
        let result = target
            .push_commits(
                &ledger_id,
                newest_commits(&source, &ledger_id, bodies.len()).await,
                &GovernanceOptions::default(),
                &target.default_index_config(),
            )
            .await;
        match (accepted, result) {
            (true, Ok(pushed)) => assert_eq!(pushed.accepted, bodies.len(), "{case}"),
            (true, Err(err)) => panic!("{case}: SHACL is off for this graph: {err}"),
            (false, Err(err)) => {
                assert_eq!(err.status_code(), 422, "{case}: {err}");
                assert!(err.to_string().contains("SHACL"), "{case}: {err}");
            }
            (false, Ok(_)) => panic!("{case}: the shapes apply in this graph"),
        }
    }
}

/// Graphs a push registers are validated apart from the ledger's other
/// graphs, under the ids the ledger gives them when the commits apply, and
/// their data reads back from each graph after the ledger reloads. Here a
/// subject has one email in an existing graph and one in a graph the push
/// registers; each graph conforms to a one-email shape on its own.
#[cfg(feature = "shacl")]
#[tokio::test]
async fn pushed_graphs_are_validated_apart_from_the_ledgers_other_graphs() {
    let dir = tempfile::tempdir().expect("tempdir");
    let file_fluree = |path: &std::path::Path| {
        FlureeBuilder::file(path.to_str().expect("utf-8 path"))
            .without_indexing()
            .build()
            .expect("file fluree")
    };
    let name = "it/push-graph-ids";
    let ledger_id = format!("{name}:main");
    let cfg = config_graph_iri(&ledger_id);
    let base = dir.path().join("base");
    {
        let fluree = file_fluree(&base);
        fluree.create_ledger(name).await.expect("create");
        fluree
            .graph(&ledger_id)
            .transact()
            .upsert_turtle(&format!(
                "@prefix f: <https://ns.flur.ee/db#> . @prefix sh: <http://www.w3.org/ns/shacl#> .
                 @prefix ex: <http://example.org/> .
                 ex:PersonShape a sh:NodeShape ; sh:targetSubjectsOf ex:email ;
                   sh:property [ sh:path ex:email ; sh:maxCount 1 ] .
                 GRAPH <{cfg}> {{
                   <urn:config:main> a f:LedgerConfig ; f:shaclDefaults <urn:config:shacl> .
                   <urn:config:shacl> f:shaclEnabled true .
                 }}
                 GRAPH ex:m {{ ex:s ex:email \"a@example.org\" . }}"
            ))
            .commit()
            .await
            .expect("seed");
        // Retire the root's WAL before copying it, as in the test above.
        fluree.disconnect().await;
    }
    let src_dir = dir.path().join("src");
    let tgt_dir = dir.path().join("tgt");
    copy_dir(&base, &src_dir);
    copy_dir(&base, &tgt_dir);
    let source = file_fluree(&src_dir);
    for body in [
        "GRAPH ex:n1 { ex:t ex:email \"t@example.org\" }",
        "GRAPH ex:n2 { ex:s ex:email \"b@example.org\" }",
    ] {
        source
            .graph(&ledger_id)
            .transact()
            .sparql_update(&format!(
                "PREFIX ex: <http://example.org/> INSERT DATA {{ {body} }}"
            ))
            .commit()
            .await
            .expect("source commit");
    }
    {
        let target = file_fluree(&tgt_dir);
        let pushed = target
            .push_commits(
                &ledger_id,
                newest_commits(&source, &ledger_id, 2).await,
                &GovernanceOptions::default(),
                &target.default_index_config(),
            )
            .await
            .expect("each graph conforms on its own");
        assert_eq!(pushed.accepted, 2);
    }
    let reloaded = file_fluree(&tgt_dir);
    for (graph, email) in [
        ("m", "a@example.org"),
        ("n1", "t@example.org"),
        ("n2", "b@example.org"),
    ] {
        let out = reloaded
            .query_connection(&json!({
                "@context": {"ex": "http://example.org/"},
                "from": format!("{ledger_id}#http://example.org/{graph}"),
                "select": "?email",
                "where": {"@id": "?s", "ex:email": "?email"}
            }))
            .await
            .unwrap_or_else(|e| panic!("query graph {graph}: {e}"));
        let view = reloaded.ledger(&ledger_id).await.expect("reload");
        let rows = out.to_jsonld(&view.snapshot).expect("jsonld");
        assert_eq!(rows, json!([email]), "graph {graph}");
    }
}

/// A pushed flake in a graph that neither the receiving ledger nor the
/// pushed commits register has no graph id to apply under, so the push is
/// refused. Here the sender is a different ledger whose commit writes its
/// own config graph without registering it (a commit staged and committed
/// directly, without the transaction path's graph registration).
#[tokio::test]
async fn push_refuses_a_graph_nothing_registers() {
    let source = FlureeBuilder::memory().build_memory();
    let src_id = "it/push-unregistered-src:main";
    commit_unchecked(
        &source,
        genesis_ledger(&source, src_id).await,
        &json!({
                "@context": {"ex": "http://example.org/"},
                "@graph": [
                    {"@id": "ex:alice", "ex:name": "Alice"},
                support::shacl_enabled_config_node()
            ]
        }),
    )
    .await;

    let dir = tempfile::tempdir().expect("tempdir");
    let tgt_id = "it/push-unregistered-tgt:main";
    let file_fluree = || {
        FlureeBuilder::file(dir.path().to_str().expect("utf-8 path"))
            .without_indexing()
            .build()
            .expect("file fluree")
    };
    let target = file_fluree();
    target.create_ledger(tgt_id).await.expect("create target");
    let result = target
        .push_commits(
            tgt_id,
            newest_commits(&source, src_id, 1).await,
            &GovernanceOptions::default(),
            &target.default_index_config(),
        )
        .await;
    match result {
        Err(err) => {
            assert_eq!(err.status_code(), 422, "{err}");
            let message = err.to_string();
            assert!(
                message.contains(&config_graph_iri(src_id))
                    && message.contains("neither this ledger nor the pushed commits register"),
                "{message}"
            );
        }
        Ok(_) => {
            let reload = file_fluree().ledger(tgt_id).await.map(|_| ());
            panic!("accepted a graph nothing registers; the ledger reloads as: {reload:?}");
        }
    }
}

/// A ledger of two commits: `ex:alice`, then a write to its config graph,
/// which registers the namespace of the ledger's own graph IRIs.
async fn source_with_a_config_write(ledger_id: &str) -> fluree_db_api::Fluree {
    let source = FlureeBuilder::memory().build_memory();
    source
        .create_ledger(ledger_id)
        .await
        .expect("create source");
    source
        .graph(ledger_id)
        .transact()
        .insert(&json!({"@context": {"ex": "http://example.org/"}, "@id": "ex:alice", "ex:name": "Alice"}))
        .commit()
        .await
        .expect("insert");
    source
        .graph(ledger_id)
        .transact()
        .upsert_turtle(&format!(
            "@prefix f: <https://ns.flur.ee/db#> .
             GRAPH <{}> {{ <urn:fluree:{ledger_id}:config:ledger> a f:LedgerConfig . }}",
            config_graph_iri(ledger_id)
        ))
        .commit()
        .await
        .expect("config write");
    source
}

/// The `f:t` of each commit record in `ledger_id`'s txn-meta graph.
async fn txn_meta_commit_ts(fluree: &fluree_db_api::Fluree, ledger_id: &str) -> serde_json::Value {
    let commits = fluree
        .query_connection(&json!({
            "from": format!("{ledger_id}#txn-meta"),
            "select": "?t",
            "where": {"@id": "?c", "https://ns.flur.ee/db#t": "?t"},
            "orderBy": "?t"
        }))
        .await
        .expect("txn-meta query");
    let ledger = fluree.ledger(ledger_id).await.expect("ledger");
    commits.to_jsonld(&ledger.snapshot).unwrap()
}

/// A new instance of `ledger_id` sent `request` by a push or a pull, and how
/// many commits it took.
async fn transfer_to_a_new_instance(
    ledger_id: &str,
    request: fluree_db_api::PushCommitsRequest,
    pull: bool,
) -> (fluree_db_api::Fluree, fluree_db_api::Result<usize>) {
    let target = FlureeBuilder::memory().build_memory();
    target
        .create_ledger(ledger_id)
        .await
        .expect("create target");
    let taken = if pull {
        target
            .import_commits_incremental(ledger_id, request)
            .await
            .map(|pulled| pulled.imported)
    } else {
        target
            .push_commits(
                ledger_id,
                request,
                &GovernanceOptions::default(),
                &target.default_index_config(),
            )
            .await
            .map(|pushed| pushed.accepted)
    };
    (target, taken)
}

/// A push or pull to another instance of the same ledger carries a commit
/// that writes its config graph. That commit registers the namespace of the
/// ledger's own graph IRIs, so the txn-meta graph has another Sid once the
/// commits apply than before; their metadata takes the former, as a reload
/// reads it.
#[tokio::test]
async fn a_config_write_pushed_or_pulled_reaches_the_same_ledger_elsewhere() {
    let ledger_id = "it/push-config-write:main";
    let source = source_with_a_config_write(ledger_id).await;

    for pull in [false, true] {
        let (target, taken) = transfer_to_a_new_instance(
            ledger_id,
            newest_commits(&source, ledger_id, 100).await,
            pull,
        )
        .await;
        assert_eq!(taken.expect("transfer"), 2, "pull: {pull}");
        for reloaded in [false, true] {
            if reloaded {
                target.disconnect_ledger(ledger_id).await;
            }
            let names = target
                .query_connection(&json!({
                    "@context": {"ex": "http://example.org/"},
                    "from": ledger_id,
                    "select": "?name",
                    "where": {"@id": "ex:alice", "ex:name": "?name"}
                }))
                .await
                .expect("query");
            let ledger = target.ledger(ledger_id).await.expect("ledger");
            assert_eq!(names.to_jsonld(&ledger.snapshot).unwrap(), json!(["Alice"]));
            assert_eq!(
                txn_meta_commit_ts(&target, ledger_id).await,
                json!([1, 2]),
                "pull: {pull}, reloaded: {reloaded}"
            );
        }
    }
}

/// A commit record forged into the blob of that config write never becomes
/// a commit, whichever Sid it names the txn-meta graph by. Under the Sid the
/// graph has once the commits apply, it is screened out, as a reload screens
/// it; under the one from before, it has no route and the transfer is refused
/// before the head moves.
#[tokio::test]
async fn a_config_write_pushed_or_pulled_lands_no_forged_commit_record() {
    use fluree_db_api::Base64Bytes;
    use fluree_db_core::commit::codec::{read_commit, write_commit};
    use fluree_db_core::{FlakeValue, Sid};
    use fluree_vocab::namespaces::{EMPTY, FLUREE_COMMIT, FLUREE_DB, XSD};

    let ledger_id = "it/push-config-write-forged:main";
    let source = source_with_a_config_write(ledger_id).await;
    let request = newest_commits(&source, ledger_id, 100).await;
    let config_write = read_commit(&request.commits[1].0).expect("read config write");
    let txn_meta_iri = format!("urn:fluree:{ledger_id}#txn-meta");
    let after = config_write
        .namespace_delta
        .iter()
        .find_map(|(code, prefix)| {
            let local = txn_meta_iri.strip_prefix(prefix.as_str())?;
            Some(Sid::new(*code, local))
        })
        .expect("the config write registers the txn-meta graph's namespace");
    let before = Sid::new(EMPTY, &txn_meta_iri);

    // (txn-meta graph Sid, pull, lands)
    for (graph, pull, lands) in [
        (after.clone(), false, true),
        (after, true, true),
        (before.clone(), false, false),
        (before, true, false),
    ] {
        let mut commit = config_write.clone();
        let mut forged = commit.flakes[0].clone();
        forged.g = Some(graph.clone());
        forged.s = Sid::new(FLUREE_COMMIT, "forged");
        forged.p = Sid::new(FLUREE_DB, "t");
        forged.o = FlakeValue::Long(99);
        forged.dt = Sid::new(XSD, "long");
        forged.op = true;
        commit.flakes.push(forged);
        let mut request = request.clone();
        request.commits[1] = Base64Bytes(write_commit(&commit, false, None).unwrap().bytes);

        let (target, taken) = transfer_to_a_new_instance(ledger_id, request, pull).await;
        if lands {
            assert_eq!(taken.expect("transfer"), 2, "{graph}, pull: {pull}");
            for reloaded in [false, true] {
                if reloaded {
                    target.disconnect_ledger(ledger_id).await;
                }
                assert_eq!(
                    txn_meta_commit_ts(&target, ledger_id).await,
                    json!([1, 2]),
                    "{graph}, pull: {pull}, reloaded: {reloaded}"
                );
            }
        } else {
            assert!(taken.is_err(), "{graph}, pull: {pull}: must be refused");
            target.disconnect_ledger(ledger_id).await;
            let ledger = target.ledger(ledger_id).await.expect("reload");
            assert_eq!(ledger.t(), 0, "{graph}, pull: {pull}");
        }
    }
}

// =============================================================================
// Test 17: No shapes, no config — SHACL skips
// =============================================================================

/// When neither SHACL shapes nor config graph exist, SHACL validation is
/// entirely skipped and any data transacts successfully.
#[cfg(feature = "shacl")]
#[tokio::test]
async fn shacl_no_shapes_no_config_skips() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "it/shacl-noop:main";
    let ledger = genesis_ledger(&fluree, ledger_id).await;

    // No shapes, no config — any data should succeed
    fluree
        .insert(
            ledger,
            &json!({
                "@context": {"ex": "http://example.org/"},
                "@id": "ex:anything",
                "@type": "ex:Whatever",
                "ex:arbitrary": "value"
            }),
        )
        .await
        .expect("no shapes + no config = SHACL has nothing to do");
}

// =============================================================================
// Test 17b: Turtle insert is SHACL-validated under Reject mode
// =============================================================================

/// Before this refactor, `stage_turtle_insert` bypassed config-aware SHACL
/// entirely — it called `stage_flakes` directly without any validation hook.
/// After the shared post-stage helper lands, Turtle inserts must honor the
/// ledger's SHACL policy the same way JSON-LD inserts do.
#[cfg(feature = "shacl")]
#[tokio::test]
async fn shacl_turtle_insert_rejected_when_violating() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "it/shacl-turtle-reject:main";
    let ledger = genesis_ledger(&fluree, ledger_id).await;

    // Seed a SHACL shape requiring ex:name on every ex:Person.
    let result = fluree
        .insert(
            ledger,
            &json!({
                "@context": {
                    "sh": "http://www.w3.org/ns/shacl#",
                    "ex": "http://example.org/",
                    "xsd": "http://www.w3.org/2001/XMLSchema#"
                },
                "@id": "ex:PersonShape",
                "@type": "sh:NodeShape",
                "sh:targetClass": {"@id": "ex:Person"},
                "sh:property": [{
                    "sh:path": {"@id": "ex:name"},
                    "sh:minCount": 1,
                    "sh:datatype": {"@id": "xsd:string"}
                }]
            }),
        )
        .await
        .unwrap();
    let ledger = support::enable_shacl(&fluree, result.ledger).await;

    // Violating Turtle: an ex:Person with no ex:name.
    let turtle = r"
        @prefix ex: <http://example.org/> .
        ex:charlie a ex:Person .
    ";

    let err = fluree
        .insert_turtle(ledger, turtle)
        .await
        .expect_err("Turtle insert must honor SHACL reject mode");

    assert!(
        matches!(
            err,
            fluree_db_api::ApiError::Transact(fluree_db_transact::TransactError::ShaclViolation(_))
        ),
        "Turtle path should route through the shared SHACL helper: {err:?}"
    );
}

// =============================================================================
// Test 17c: Turtle insert under Warn mode logs but succeeds
// =============================================================================

/// Mirrors `shacl_config_warn_mode` but for the Turtle write surface. Verifies
/// that the shared post-stage helper applies warn-mode demotion consistently.
#[cfg(feature = "shacl")]
#[tokio::test]
async fn shacl_turtle_insert_warn_mode_logs_but_succeeds() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "it/shacl-turtle-warn:main";
    let ledger = genesis_ledger(&fluree, ledger_id).await;

    // Seed the shape first.
    let result = fluree
        .insert(
            ledger,
            &json!({
                "@context": {
                    "sh": "http://www.w3.org/ns/shacl#",
                    "ex": "http://example.org/",
                    "xsd": "http://www.w3.org/2001/XMLSchema#"
                },
                "@id": "ex:PersonShape",
                "@type": "sh:NodeShape",
                "sh:targetClass": {"@id": "ex:Person"},
                "sh:property": [{
                    "sh:path": {"@id": "ex:name"},
                    "sh:minCount": 1,
                    "sh:datatype": {"@id": "xsd:string"}
                }]
            }),
        )
        .await
        .unwrap();
    let ledger = result.ledger;

    // Switch SHACL to Warn mode.
    let config_iri = config_graph_iri(ledger_id);
    let trig = format!(
        r"
        @prefix f: <https://ns.flur.ee/db#> .
        @prefix rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .

        GRAPH <{config_iri}> {{
            <urn:config:main> rdf:type f:LedgerConfig .
            <urn:config:main> f:shaclDefaults <urn:config:shacl> .
            <urn:config:shacl> f:shaclEnabled true .
            <urn:config:shacl> f:validationMode f:ValidationWarn .
        }}
    "
    );
    let result = fluree
        .stage_owned(ledger)
        .upsert_turtle(&trig)
        .execute()
        .await
        .expect("config write should succeed");
    let ledger = result.ledger;

    // Violating Turtle should now succeed (warn-logged, not rejected).
    let turtle = r"
        @prefix ex: <http://example.org/> .
        ex:dave a ex:Person .
    ";
    fluree
        .insert_turtle(ledger, turtle)
        .await
        .expect("Turtle insert must respect Warn mode — violation is logged, not rejected");
}

// =============================================================================
// Test 18: Datalog config disables reasoning (merge_datalog_opts)
// =============================================================================

/// When config sets `datalogDefaults.enabled = false` with OverrideNone,
/// merge_datalog_opts should return enabled=false and override_allowed=false.
#[tokio::test]
async fn datalog_config_disables_reasoning() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "it/datalog-disable:main";
    let ledger = genesis_ledger(&fluree, ledger_id).await;

    // Write config: datalog disabled, no overrides permitted
    let config_iri = config_graph_iri(ledger_id);
    let trig = format!(
        r"
        @prefix f: <https://ns.flur.ee/db#> .
        @prefix rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .

        GRAPH <{config_iri}> {{
            <urn:config:main> rdf:type f:LedgerConfig .
            <urn:config:main> f:datalogDefaults <urn:config:datalog> .
            <urn:config:datalog> f:datalogEnabled false .
            <urn:config:datalog> f:overrideControl f:OverrideNone .
        }}
    "
    );

    fluree
        .stage_owned(ledger)
        .upsert_turtle(&trig)
        .execute()
        .await
        .expect("config write");

    let view = fluree.db(ledger_id).await.unwrap();
    let resolved = view.resolved_config().expect("resolved config");
    let datalog = config_resolver::merge_datalog_opts(resolved, None)
        .expect("datalog config should be present");

    assert!(!datalog.enabled, "datalog should be disabled by config");
    assert!(
        !datalog.override_allowed,
        "OverrideNone should block overrides"
    );
}

// =============================================================================
// Test 19: Datalog config blocks query-time rules
// =============================================================================

/// When config sets `allowQueryTimeRules = false`, merge_datalog_opts should
/// reflect this. Combined with override_allowed=false, query-time rule
/// injection is blocked.
#[tokio::test]
async fn datalog_config_blocks_query_time_rules() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "it/datalog-no-rules:main";
    let ledger = genesis_ledger(&fluree, ledger_id).await;

    // Write config: datalog enabled but query-time rules blocked
    let config_iri = config_graph_iri(ledger_id);
    let trig = format!(
        r"
        @prefix f: <https://ns.flur.ee/db#> .
        @prefix rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .

        GRAPH <{config_iri}> {{
            <urn:config:main> rdf:type f:LedgerConfig .
            <urn:config:main> f:datalogDefaults <urn:config:datalog> .
            <urn:config:datalog> f:datalogEnabled true .
            <urn:config:datalog> f:allowQueryTimeRules false .
            <urn:config:datalog> f:overrideControl f:OverrideNone .
        }}
    "
    );

    fluree
        .stage_owned(ledger)
        .upsert_turtle(&trig)
        .execute()
        .await
        .expect("config write");

    let view = fluree.db(ledger_id).await.unwrap();
    let resolved = view.resolved_config().expect("resolved config");
    let datalog = config_resolver::merge_datalog_opts(resolved, None)
        .expect("datalog config should be present");

    assert!(datalog.enabled, "datalog should remain enabled");
    assert!(
        !datalog.allow_query_time_rules,
        "query-time rules should be blocked"
    );
    assert!(
        !datalog.override_allowed,
        "OverrideNone should block overrides"
    );
}

/// `f:datalogEnabled` defaults to `true`: a ledger with no config runs its
/// stored rules when a query asks for datalog, and so does one whose
/// `f:datalogDefaults` leaves the field out, even where no request may
/// override the group (were the default `false`, that query would be
/// refused).
#[tokio::test]
async fn datalog_enabled_defaults_to_true() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "it/datalog-enabled-default:main";
    let ledger = genesis_ledger(&fluree, ledger_id).await;
    let ledger = fluree
        .insert(
            ledger,
            &json!({
                "@context": {"ex": "http://example.org/", "f": "https://ns.flur.ee/db#"},
                "@graph": [
                    {"@id": "ex:alice", "ex:parent": {"@id": "ex:bob"}},
                    {"@id": "ex:bob", "ex:parent": {"@id": "ex:charlie"}},
                    {"@id": "ex:grandparentRule", "f:rule": {"@type": "@json", "@value": {
                        "@context": {"ex": "http://example.org/"},
                        "where": {"@id": "?p", "ex:parent": {"ex:parent": "?g"}},
                        "insert": {"@id": "?p", "ex:grandparent": {"@id": "?g"}}
                    }}}
                ]
            }),
        )
        .await
        .expect("seed")
        .ledger;
    let query = json!({
        "@context": {"ex": "http://example.org/"},
        "select": "?g",
        "where": {"@id": "ex:alice", "ex:grandparent": "?g"},
        "reasoning": "datalog"
    });
    let grandparents = || async {
        let view = fluree.db(ledger_id).await.expect("load");
        let state = fluree.ledger(ledger_id).await.expect("load ledger");
        fluree
            .query(&view, &query)
            .await
            .expect("datalog query")
            .to_jsonld(&state.snapshot)
            .expect("to_jsonld")
    };
    assert_eq!(grandparents().await, json!(["ex:charlie"]), "no config");

    let config_iri = config_graph_iri(ledger_id);
    fluree
        .stage_owned(ledger)
        .upsert_turtle(&format!(
            r"
            @prefix f: <https://ns.flur.ee/db#> .
            @prefix rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .
            GRAPH <{config_iri}> {{
                <urn:config:main> rdf:type f:LedgerConfig .
                <urn:config:main> f:datalogDefaults <urn:config:datalog> .
                <urn:config:datalog> f:overrideControl f:OverrideNone .
            }}"
        ))
        .execute()
        .await
        .expect("config write");
    assert_eq!(
        grandparents().await,
        json!(["ex:charlie"]),
        "a datalog group that leaves f:datalogEnabled out"
    );
    let view = fluree.db(ledger_id).await.unwrap();
    let datalog = config_resolver::merge_datalog_opts(view.resolved_config().unwrap(), None)
        .expect("a datalog group");
    assert!(datalog.enabled && !datalog.override_allowed, "{datalog:?}");
}

// =============================================================================
// Test 20: Datalog override control identity-restricted
// =============================================================================

/// When config uses IdentityRestricted override control, only the allowed
/// identity can override datalog settings.
#[tokio::test]
async fn datalog_override_control_identity_restricted() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "it/datalog-identity:main";
    let ledger = genesis_ledger(&fluree, ledger_id).await;

    // Write config: datalog disabled with identity-restricted override
    let config_iri = config_graph_iri(ledger_id);
    let trig = format!(
        r"
        @prefix f: <https://ns.flur.ee/db#> .
        @prefix rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .

        GRAPH <{config_iri}> {{
            <urn:config:main> rdf:type f:LedgerConfig .
            <urn:config:main> f:datalogDefaults <urn:config:datalog> .
            <urn:config:datalog> f:datalogEnabled false .
            <urn:config:datalog> f:overrideControl <urn:config:oc> .
            <urn:config:oc> f:controlMode f:IdentityRestricted .
            <urn:config:oc> f:allowedIdentities <did:key:admin> .
        }}
    "
    );

    fluree
        .stage_owned(ledger)
        .upsert_turtle(&trig)
        .execute()
        .await
        .expect("config write");

    let view = fluree.db(ledger_id).await.unwrap();
    let resolved = view.resolved_config().expect("resolved config");

    // No identity → override denied
    let no_identity = config_resolver::merge_datalog_opts(resolved, None).expect("datalog config");
    assert!(!no_identity.enabled, "datalog disabled by config");
    assert!(
        !no_identity.override_allowed,
        "no identity → override denied"
    );

    // Admin identity → override permitted
    let admin = config_resolver::merge_datalog_opts(
        resolved,
        Some(&VerifiedIdentity::new("did:key:admin")),
    )
    .expect("datalog config");
    assert!(!admin.enabled, "config still says disabled");
    assert!(
        admin.override_allowed,
        "admin identity → override permitted"
    );

    // Non-admin identity → override denied
    let other = config_resolver::merge_datalog_opts(
        resolved,
        Some(&VerifiedIdentity::new("did:key:other")),
    )
    .expect("datalog config");
    assert!(
        !other.override_allowed,
        "non-admin identity → override denied"
    );
}

// =============================================================================
// Test 21: merge_shacl_opts unit test
// =============================================================================

/// Verify merge_shacl_opts correctly resolves SHACL config from a written
/// config graph, including ValidationWarn mode.
#[tokio::test]
async fn merge_shacl_opts_unit_test() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "it/shacl-merge:main";
    let ledger = genesis_ledger(&fluree, ledger_id).await;

    // Write config with SHACL in Warn mode
    let config_iri = config_graph_iri(ledger_id);
    let trig = format!(
        r"
        @prefix f: <https://ns.flur.ee/db#> .
        @prefix rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .

        GRAPH <{config_iri}> {{
            <urn:config:main> rdf:type f:LedgerConfig .
            <urn:config:main> f:shaclDefaults <urn:config:shacl> .
            <urn:config:shacl> f:shaclEnabled true .
            <urn:config:shacl> f:validationMode f:ValidationWarn .
        }}
    "
    );

    fluree
        .stage_owned(ledger)
        .upsert_turtle(&trig)
        .execute()
        .await
        .expect("config write");

    let view = fluree.db(ledger_id).await.unwrap();
    let resolved = view.resolved_config().expect("resolved config");
    let shacl = config_resolver::merge_shacl_opts(resolved, None, None)
        .expect("no mode was requested")
        .expect("shacl config should be present");

    assert!(shacl.enabled, "SHACL should be enabled");
    assert_eq!(
        shacl.validation_mode,
        fluree_db_core::ledger_config::ValidationMode::Warn,
        "validation mode should be Warn"
    );
}

// =============================================================================
// Unique constraint enforcement tests
// =============================================================================

/// Helper: write config enabling unique enforcement with default graph as constraint source.
async fn write_unique_config(
    fluree: &fluree_db_api::Fluree,
    ledger: fluree_db_ledger::LedgerState,
    ledger_id: &str,
) -> fluree_db_api::tx::TransactResult {
    let config_iri = config_graph_iri(ledger_id);
    let trig = format!(
        r"
        @prefix f: <https://ns.flur.ee/db#> .
        @prefix rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .

        GRAPH <{config_iri}> {{
            <urn:config:main> rdf:type f:LedgerConfig .
            <urn:config:main> f:transactDefaults <urn:config:transact> .
            <urn:config:transact> f:uniqueEnabled true .
        }}
    "
    );

    fluree
        .stage_owned(ledger)
        .upsert_turtle(&trig)
        .execute()
        .await
        .expect("config write should succeed")
}

/// Test: annotations + config enabled → duplicate values rejected.
#[tokio::test]
async fn unique_basic_enforcement() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "it/unique-basic:main";
    let ledger = genesis_ledger(&fluree, ledger_id).await;

    // Step 1: Add enforceUnique annotation + seed data
    let result = fluree
        .insert(
            ledger,
            &json!({
                "@context": {
                    "ex": "http://example.org/",
                    "f": "https://ns.flur.ee/db#"
                },
                "@graph": [
                    {"@id": "ex:email", "f:enforceUnique": true},
                    {"@id": "ex:alice", "ex:email": "alice@example.com"}
                ]
            }),
        )
        .await
        .unwrap();
    let ledger = result.ledger;

    // Step 2: Enable unique enforcement in config
    let result = write_unique_config(&fluree, ledger, ledger_id).await;
    let ledger = result.ledger;

    // Step 3: Try to insert duplicate email — should fail
    let err = fluree
        .insert(
            ledger,
            &json!({
                "@context": {"ex": "http://example.org/"},
                "@id": "ex:bob",
                "ex:email": "alice@example.com"
            }),
        )
        .await
        .unwrap_err();
    assert!(
        matches!(
            &err,
            fluree_db_api::ApiError::Transact(
                fluree_db_transact::TransactError::UniqueConstraintViolation { value, .. }
            ) if value == "alice@example.com"
        ),
        "duplicate email should trigger unique constraint violation: {err:?}"
    );
}

/// Test: a duplicate reference is reported as the IRI it points to.
#[tokio::test]
async fn unique_ref_value_reports_its_iri() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "it/unique-ref:main";
    let ledger = genesis_ledger(&fluree, ledger_id).await;
    let result = fluree
        .insert(
            ledger,
            &json!({
                "@context": {
                    "ex": "http://example.org/",
                    "f": "https://ns.flur.ee/db#"
                },
                "@graph": [
                    {"@id": "ex:badge", "f:enforceUnique": true},
                    {"@id": "ex:alice", "ex:badge": {"@id": "ex:badge-7"}}
                ]
            }),
        )
        .await
        .unwrap();
    let ledger = write_unique_config(&fluree, result.ledger, ledger_id)
        .await
        .ledger;

    let err = fluree
        .insert(
            ledger,
            &json!({
                "@context": {"ex": "http://example.org/"},
                "@id": "ex:bob",
                "ex:badge": {"@id": "ex:badge-7"}
            }),
        )
        .await
        .unwrap_err();
    assert!(
        matches!(
            &err,
            fluree_db_api::ApiError::Transact(
                fluree_db_transact::TransactError::UniqueConstraintViolation { value, .. }
            ) if value == "http://example.org/badge-7"
        ),
        "{err:?}"
    );
}

/// Every write lane runs the same post-staging checks, uniqueness included:
/// a plain Turtle insert (the streaming lane that skips JSON-LD) refuses the
/// duplicate a JSON-LD insert refuses. It used to commit it.
#[tokio::test]
async fn unique_enforced_on_turtle_insert() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "it/unique-turtle:main";
    let ledger = fluree
        .insert(
            genesis_ledger(&fluree, ledger_id).await,
            &json!({
                "@context": {"ex": "http://example.org/", "f": "https://ns.flur.ee/db#"},
                "@graph": [
                    {"@id": "ex:email", "f:enforceUnique": true},
                    {"@id": "ex:alice", "ex:email": "alice@example.com"}
                ]
            }),
        )
        .await
        .unwrap()
        .ledger;
    let ledger = write_unique_config(&fluree, ledger, ledger_id).await.ledger;
    let t = ledger.t();

    let err = fluree
        .stage_owned(ledger)
        .insert_turtle(
            "<http://example.org/bob> <http://example.org/email> \"alice@example.com\" .",
        )
        .execute()
        .await
        .expect_err("the Turtle lane enforces uniqueness");
    assert!(
        matches!(
            err,
            fluree_db_api::ApiError::Transact(
                fluree_db_transact::TransactError::UniqueConstraintViolation { .. }
            )
        ),
        "{err:?}"
    );
    assert_eq!(
        fluree.ledger(ledger_id).await.unwrap().t(),
        t,
        "nothing committed"
    );
}

/// Test: annotations exist but uniqueEnabled not set → duplicates allowed.
#[tokio::test]
async fn unique_not_enabled_no_enforcement() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "it/unique-not-enabled:main";
    let ledger = genesis_ledger(&fluree, ledger_id).await;

    // Add enforceUnique annotation + data but NO config enabling it
    let result = fluree
        .insert(
            ledger,
            &json!({
                "@context": {
                    "ex": "http://example.org/",
                    "f": "https://ns.flur.ee/db#"
                },
                "@graph": [
                    {"@id": "ex:email", "f:enforceUnique": true},
                    {"@id": "ex:alice", "ex:email": "alice@example.com"}
                ]
            }),
        )
        .await
        .unwrap();
    let ledger = result.ledger;

    // Insert duplicate — should succeed (no config enabling uniqueness)
    fluree
        .insert(
            ledger,
            &json!({
                "@context": {"ex": "http://example.org/"},
                "@id": "ex:bob",
                "ex:email": "alice@example.com"
            }),
        )
        .await
        .expect("duplicate should be allowed when uniqueEnabled is not set");
}

/// Test: enable config in same txn as duplicates → allowed (lagging config).
#[tokio::test]
async fn unique_config_not_retroactive() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "it/unique-not-retroactive:main";
    let ledger = genesis_ledger(&fluree, ledger_id).await;

    // Step 1: Add annotation only
    let result = fluree
        .insert(
            ledger,
            &json!({
                "@context": {
                    "ex": "http://example.org/",
                    "f": "https://ns.flur.ee/db#"
                },
                "@id": "ex:email",
                "f:enforceUnique": true
            }),
        )
        .await
        .unwrap();
    let ledger = result.ledger;

    // Step 2: In a SINGLE transaction, enable config AND insert duplicates.
    // The config enablement is lagging (read from pre-txn state), so
    // the duplicates should be allowed.
    let config_iri = config_graph_iri(ledger_id);
    let trig = format!(
        r#"
        @prefix f: <https://ns.flur.ee/db#> .
        @prefix rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .
        @prefix ex: <http://example.org/> .

        ex:alice ex:email "alice@example.com" .
        ex:bob ex:email "alice@example.com" .

        GRAPH <{config_iri}> {{
            <urn:config:main> rdf:type f:LedgerConfig .
            <urn:config:main> f:transactDefaults <urn:config:transact> .
            <urn:config:transact> f:uniqueEnabled true .
        }}
    "#
    );

    fluree
        .stage_owned(ledger)
        .upsert_turtle(&trig)
        .execute()
        .await
        .expect("config + duplicates in same txn should succeed (lagging config)");
}

/// Test: two subjects with same unique value in one txn → rejected.
#[tokio::test]
async fn unique_intra_txn_bulk() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "it/unique-bulk:main";
    let ledger = genesis_ledger(&fluree, ledger_id).await;

    // Step 1: Add annotation
    let result = fluree
        .insert(
            ledger,
            &json!({
                "@context": {
                    "ex": "http://example.org/",
                    "f": "https://ns.flur.ee/db#"
                },
                "@id": "ex:email",
                "f:enforceUnique": true
            }),
        )
        .await
        .unwrap();
    let ledger = result.ledger;

    // Step 2: Enable config
    let result = write_unique_config(&fluree, ledger, ledger_id).await;
    let ledger = result.ledger;

    // Step 3: Insert TWO subjects with the same email in one txn → should fail
    let err = fluree
        .insert(
            ledger,
            &json!({
                "@context": {"ex": "http://example.org/"},
                "@graph": [
                    {"@id": "ex:alice", "ex:email": "shared@example.com"},
                    {"@id": "ex:bob", "ex:email": "shared@example.com"}
                ]
            }),
        )
        .await
        .unwrap_err();
    assert!(
        matches!(
            err,
            fluree_db_api::ApiError::Transact(
                fluree_db_transact::TransactError::UniqueConstraintViolation { .. }
            )
        ),
        "intra-txn duplicates should be rejected: {err:?}"
    );
}

/// Test: different values for unique property → allowed.
#[tokio::test]
async fn unique_different_values_allowed() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "it/unique-diff-vals:main";
    let ledger = genesis_ledger(&fluree, ledger_id).await;

    // Add annotation + first subject
    let result = fluree
        .insert(
            ledger,
            &json!({
                "@context": {
                    "ex": "http://example.org/",
                    "f": "https://ns.flur.ee/db#"
                },
                "@graph": [
                    {"@id": "ex:email", "f:enforceUnique": true},
                    {"@id": "ex:alice", "ex:email": "alice@example.com"}
                ]
            }),
        )
        .await
        .unwrap();
    let ledger = result.ledger;

    // Enable config
    let result = write_unique_config(&fluree, ledger, ledger_id).await;
    let ledger = result.ledger;

    // Insert with different value → should succeed
    fluree
        .insert(
            ledger,
            &json!({
                "@context": {"ex": "http://example.org/"},
                "@id": "ex:bob",
                "ex:email": "bob@example.com"
            }),
        )
        .await
        .expect("different values for unique property should be allowed");
}

// =============================================================================
// Issue #127: Upsert self-conflict on f:enforceUnique
// =============================================================================

/// Regression test for https://github.com/fluree/db-r/issues/127
///
/// Upserting an entity with the same `f:enforceUnique` value it already holds
/// should be an idempotent no-op (retraction + assertion cancel out), NOT a
/// unique constraint violation against itself.
#[tokio::test]
async fn upsert_enforce_unique_self_conflict_should_be_noop() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "it/unique-self-upsert:main";
    let ledger = genesis_ledger(&fluree, ledger_id).await;

    // Step 1: Add enforceUnique annotation on ex:userId + seed an entity
    let result = fluree
        .insert(
            ledger,
            &json!({
                "@context": {
                    "ex": "http://example.org/",
                    "f": "https://ns.flur.ee/db#"
                },
                "@graph": [
                    {"@id": "ex:userId", "f:enforceUnique": true},
                    {
                        "@id": "ex:user1",
                        "@type": "ex:User",
                        "ex:userId": "u-001",
                        "ex:displayName": "alice"
                    }
                ]
            }),
        )
        .await
        .unwrap();
    let ledger = result.ledger;

    // Step 2: Enable unique enforcement in config
    let result = write_unique_config(&fluree, ledger, ledger_id).await;
    let ledger = result.ledger;

    // Step 3: Upsert the SAME entity with the SAME unique value (idempotent update)
    // This is the exact pattern from issue #127: re-asserting the same
    // f:enforceUnique value on the same entity should succeed.
    let result = fluree
        .upsert(
            ledger,
            &json!({
                "@context": {"ex": "http://example.org/"},
                "@id": "ex:user1",
                "@type": "ex:User",
                "ex:userId": "u-001",
                "ex:displayName": "alice-updated"
            }),
        )
        .await;

    assert!(
        result.is_ok(),
        "upsert of same entity with same unique value should succeed (not self-conflict): {:?}",
        result.err()
    );
    let ledger = result.unwrap().ledger;

    // Step 4: Verify entity appears exactly once
    let query = json!({
        "@context": {"ex": "http://example.org/"},
        "where": {"@id": "?u", "@type": "ex:User", "ex:userId": "u-001"},
        "select": {"?u": ["*"]}
    });
    let rows = support::query_jsonld_formatted(&fluree, &ledger, &query)
        .await
        .expect("query should succeed");
    let arr = rows.as_array().expect("result should be array");
    assert_eq!(
        arr.len(),
        1,
        "entity should appear exactly once after idempotent upsert, got: {arr:#?}"
    );

    // Step 5: Verify the displayName was updated
    let entity = &arr[0];
    assert_eq!(
        entity.get("ex:displayName").and_then(|v| v.as_str()),
        Some("alice-updated"),
        "displayName should be updated"
    );
}

/// Regression test for https://github.com/fluree/db-r/issues/127 (corruption variant)
///
/// Even if an upsert fails (e.g., a genuine unique constraint violation), the
/// failure must NOT corrupt in-memory state. A subsequent successful transaction
/// must leave the ledger in a consistent state.
#[tokio::test]
async fn failed_upsert_does_not_corrupt_in_memory_state() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "it/unique-no-corrupt:main";
    let ledger = genesis_ledger(&fluree, ledger_id).await;

    // Step 1: Add enforceUnique annotation + seed two entities with distinct values
    let result = fluree
        .insert(
            ledger,
            &json!({
                "@context": {
                    "ex": "http://example.org/",
                    "f": "https://ns.flur.ee/db#"
                },
                "@graph": [
                    {"@id": "ex:email", "f:enforceUnique": true},
                    {"@id": "ex:alice", "ex:email": "alice@example.com", "ex:name": "Alice"},
                    {"@id": "ex:bob", "ex:email": "bob@example.com", "ex:name": "Bob"}
                ]
            }),
        )
        .await
        .unwrap();
    let ledger = result.ledger;

    // Step 2: Enable unique enforcement
    let result = write_unique_config(&fluree, ledger, ledger_id).await;
    let ledger = result.ledger;

    // Step 3: Attempt an insert that SHOULD fail (bob tries to claim alice's email)
    let err = fluree
        .insert(
            ledger.clone(),
            &json!({
                "@context": {"ex": "http://example.org/"},
                "@id": "ex:bob",
                "ex:email": "alice@example.com"
            }),
        )
        .await;
    assert!(err.is_err(), "should fail with unique constraint violation");

    // Step 4: Perform a SECOND successful transaction on the same ledger state.
    // If the failed transaction corrupted in-memory state, this commit
    // would persist the corruption.
    let result = fluree
        .insert(
            ledger.clone(),
            &json!({
                "@context": {"ex": "http://example.org/"},
                "@id": "ex:charlie",
                "ex:email": "charlie@example.com",
                "ex:name": "Charlie"
            }),
        )
        .await
        .expect("subsequent insert should succeed");
    let ledger = result.ledger;

    // Step 5: Verify alice is NOT duplicated
    let query = json!({
        "@context": {"ex": "http://example.org/"},
        "where": {"@id": "?u", "ex:email": "alice@example.com"},
        "select": {"?u": ["*"]}
    });
    let rows = support::query_jsonld_formatted(&fluree, &ledger, &query)
        .await
        .expect("query should succeed");
    let arr = rows.as_array().expect("result should be array");
    assert_eq!(
        arr.len(),
        1,
        "alice should appear exactly once (no duplication from failed txn): {arr:#?}"
    );

    // Step 6: Verify alice's properties are intact
    let alice = &arr[0];
    assert_eq!(
        alice.get("ex:name").and_then(|v| v.as_str()),
        Some("Alice"),
        "alice's properties should be intact after failed upsert + subsequent commit"
    );
}

// =============================================================================
// Full-text config (`f:fullTextDefaults`) tests
// =============================================================================

/// Minimal `f:fullTextDefaults` round-trip:
/// - `f:defaultLanguage` reads back verbatim.
/// - `f:property` list round-trips all configured `f:target` IRIs.
#[tokio::test]
async fn fulltext_defaults_round_trip() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "it/fulltext-config-rt:main";
    let ledger = genesis_ledger(&fluree, ledger_id).await;

    let config_iri = config_graph_iri(ledger_id);
    let trig = format!(
        r#"
        @prefix f: <https://ns.flur.ee/db#> .
        @prefix rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .
        @prefix ex: <http://example.org/> .

        GRAPH <{config_iri}> {{
            <urn:config:main> rdf:type f:LedgerConfig .
            <urn:config:main> f:fullTextDefaults <urn:config:ft> .
            <urn:config:ft> rdf:type f:FullTextDefaults .
            <urn:config:ft> f:defaultLanguage "fr" .
            <urn:config:ft> f:property <urn:config:ft:title> .
            <urn:config:ft> f:property <urn:config:ft:body> .
            <urn:config:ft:title> rdf:type f:FullTextProperty .
            <urn:config:ft:title> f:target ex:title .
            <urn:config:ft:body> rdf:type f:FullTextProperty .
            <urn:config:ft:body> f:target ex:body .
        }}
    "#
    );

    fluree
        .stage_owned(ledger)
        .upsert_turtle(&trig)
        .execute()
        .await
        .expect("config write should succeed");

    let view = fluree.db(ledger_id).await.unwrap();
    let config = view
        .ledger_config()
        .expect("config should be attached after writing to config graph");
    let ft = config
        .full_text
        .as_ref()
        .expect("full_text defaults should be read from config");

    assert_eq!(
        ft.default_language.as_deref(),
        Some("fr"),
        "defaultLanguage should round-trip verbatim"
    );
    let targets: std::collections::HashSet<&str> =
        ft.properties.iter().map(|p| p.target.as_str()).collect();
    assert!(
        targets.contains("http://example.org/title"),
        "ex:title should be in the configured property list: {targets:?}"
    );
    assert!(
        targets.contains("http://example.org/body"),
        "ex:body should be in the configured property list: {targets:?}"
    );
    assert_eq!(
        ft.properties.len(),
        2,
        "exactly two properties were configured: {targets:?}"
    );
}

/// `f:fullTextDefaults` per-graph override is additive: the override's
/// `f:property` list is appended to the ledger-wide list (deduping by
/// target IRI; per-graph wins), and the override's `f:defaultLanguage`
/// shadows the ledger-wide one.
#[tokio::test]
async fn fulltext_defaults_per_graph_override_additive() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "it/fulltext-config-override:main";
    let ledger = genesis_ledger(&fluree, ledger_id).await;

    let config_iri = config_graph_iri(ledger_id);
    let target_graph = "urn:test:productCatalog";
    let trig = format!(
        r#"
        @prefix f: <https://ns.flur.ee/db#> .
        @prefix rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .
        @prefix ex: <http://example.org/> .

        GRAPH <{config_iri}> {{
            <urn:config:main> rdf:type f:LedgerConfig .
            <urn:config:main> f:fullTextDefaults <urn:config:ft> .
            <urn:config:ft> rdf:type f:FullTextDefaults .
            <urn:config:ft> f:defaultLanguage "en" .
            <urn:config:ft> f:property <urn:config:ft:title> .
            <urn:config:ft:title> rdf:type f:FullTextProperty .
            <urn:config:ft:title> f:target ex:title .

            <urn:config:main> f:graphOverrides <urn:config:gc:catalog> .
            <urn:config:gc:catalog> rdf:type f:GraphConfig .
            <urn:config:gc:catalog> f:targetGraph <{target_graph}> .
            <urn:config:gc:catalog> f:fullTextDefaults <urn:config:ft-catalog> .
            <urn:config:ft-catalog> rdf:type f:FullTextDefaults .
            <urn:config:ft-catalog> f:defaultLanguage "es" .
            <urn:config:ft-catalog> f:property <urn:config:ft-catalog:name> .
            <urn:config:ft-catalog:name> rdf:type f:FullTextProperty .
            <urn:config:ft-catalog:name> f:target ex:productName .
        }}
    "#
    );

    fluree
        .stage_owned(ledger)
        .upsert_turtle(&trig)
        .execute()
        .await
        .expect("config write should succeed");

    let view = fluree.db(ledger_id).await.unwrap();
    let config = view.ledger_config().expect("config attached");

    // Ledger-wide: one property, language "en".
    let ft = config.full_text.as_ref().expect("ledger-wide full_text");
    assert_eq!(ft.default_language.as_deref(), Some("en"));
    assert_eq!(ft.properties.len(), 1);
    assert_eq!(ft.properties[0].target, "http://example.org/title");

    // Effective for the catalog graph: additive merge.
    let effective = config_resolver::resolve_effective_config(config, Some(target_graph));
    let effective_ft = effective
        .full_text
        .as_ref()
        .expect("merged full_text defaults for catalog graph");
    assert_eq!(
        effective_ft.default_language.as_deref(),
        Some("es"),
        "per-graph defaultLanguage 'es' should shadow ledger-wide 'en'"
    );
    let targets: std::collections::HashSet<&str> = effective_ft
        .properties
        .iter()
        .map(|p| p.target.as_str())
        .collect();
    assert!(
        targets.contains("http://example.org/title"),
        "additive merge keeps ledger-wide ex:title: {targets:?}"
    );
    assert!(
        targets.contains("http://example.org/productName"),
        "per-graph ex:productName should be added: {targets:?}"
    );
    assert_eq!(
        effective_ft.properties.len(),
        2,
        "additive merge produces exactly two entries: {targets:?}"
    );
}

/// Ledger-wide `f:OverrideNone` on `f:fullTextDefaults` blocks any per-graph
/// override from taking effect — the effective config is the ledger-wide
/// group unchanged.
#[tokio::test]
async fn fulltext_defaults_override_none_blocks_per_graph() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "it/fulltext-config-override-none:main";
    let ledger = genesis_ledger(&fluree, ledger_id).await;

    let config_iri = config_graph_iri(ledger_id);
    let target_graph = "urn:test:productCatalog";
    let trig = format!(
        r#"
        @prefix f: <https://ns.flur.ee/db#> .
        @prefix rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .
        @prefix ex: <http://example.org/> .

        GRAPH <{config_iri}> {{
            <urn:config:main> rdf:type f:LedgerConfig .
            <urn:config:main> f:fullTextDefaults <urn:config:ft> .
            <urn:config:ft> rdf:type f:FullTextDefaults .
            <urn:config:ft> f:defaultLanguage "en" .
            <urn:config:ft> f:overrideControl f:OverrideNone .
            <urn:config:ft> f:property <urn:config:ft:title> .
            <urn:config:ft:title> rdf:type f:FullTextProperty .
            <urn:config:ft:title> f:target ex:title .

            <urn:config:main> f:graphOverrides <urn:config:gc:catalog> .
            <urn:config:gc:catalog> rdf:type f:GraphConfig .
            <urn:config:gc:catalog> f:targetGraph <{target_graph}> .
            <urn:config:gc:catalog> f:fullTextDefaults <urn:config:ft-catalog> .
            <urn:config:ft-catalog> rdf:type f:FullTextDefaults .
            <urn:config:ft-catalog> f:defaultLanguage "es" .
            <urn:config:ft-catalog> f:property <urn:config:ft-catalog:name> .
            <urn:config:ft-catalog:name> rdf:type f:FullTextProperty .
            <urn:config:ft-catalog:name> f:target ex:productName .
        }}
    "#
    );

    fluree
        .stage_owned(ledger)
        .upsert_turtle(&trig)
        .execute()
        .await
        .expect("config write should succeed");

    let view = fluree.db(ledger_id).await.unwrap();
    let config = view.ledger_config().expect("config attached");

    let effective = config_resolver::resolve_effective_config(config, Some(target_graph));
    let effective_ft = effective
        .full_text
        .as_ref()
        .expect("effective full_text when ledger-wide is Some");

    assert_eq!(
        effective_ft.default_language.as_deref(),
        Some("en"),
        "OverrideNone should keep ledger-wide language, rejecting per-graph 'es'"
    );
    assert_eq!(
        effective_ft.properties.len(),
        1,
        "per-graph property should NOT be added under OverrideNone"
    );
    assert_eq!(
        effective_ft.properties[0].target, "http://example.org/title",
        "ledger-wide property is the only entry"
    );
}

/// `configured_fulltext_properties_for_indexer` produces the flat list the
/// indexer expects: ledger-wide entries as `AnyGraph`, named-graph overrides
/// as `NamedGraph(iri)`, and `f:defaultGraph` / `f:txnMetaGraph` sentinel
/// overrides mapped to their dedicated scope variants so the indexer can
/// route them to the correct `GraphId` without treating the sentinel IRI
/// as a literal graph.
#[tokio::test]
async fn configured_fulltext_properties_for_indexer_shape() {
    use fluree_db_indexer::ConfiguredFulltextScope;

    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "it/fulltext-config-indexer-shape:main";
    let ledger = genesis_ledger(&fluree, ledger_id).await;

    let config_iri = config_graph_iri(ledger_id);
    let target_graph = "urn:test:productCatalog";
    let trig = format!(
        r#"
        @prefix f: <https://ns.flur.ee/db#> .
        @prefix rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .
        @prefix ex: <http://example.org/> .

        GRAPH <{config_iri}> {{
            <urn:config:main> rdf:type f:LedgerConfig .
            <urn:config:main> f:fullTextDefaults <urn:config:ft> .
            <urn:config:ft> rdf:type f:FullTextDefaults .
            <urn:config:ft> f:defaultLanguage "en" .
            <urn:config:ft> f:property <urn:config:ft:title> .
            <urn:config:ft:title> rdf:type f:FullTextProperty .
            <urn:config:ft:title> f:target ex:title .

            <urn:config:main> f:graphOverrides <urn:config:gc:catalog> ,
                                                <urn:config:gc:default> ,
                                                <urn:config:gc:txn> .

            <urn:config:gc:catalog> rdf:type f:GraphConfig .
            <urn:config:gc:catalog> f:targetGraph <{target_graph}> .
            <urn:config:gc:catalog> f:fullTextDefaults <urn:config:ft-catalog> .
            <urn:config:ft-catalog> rdf:type f:FullTextDefaults .
            <urn:config:ft-catalog> f:property <urn:config:ft-catalog:name> .
            <urn:config:ft-catalog:name> rdf:type f:FullTextProperty .
            <urn:config:ft-catalog:name> f:target ex:productName .

            <urn:config:gc:default> rdf:type f:GraphConfig .
            <urn:config:gc:default> f:targetGraph f:defaultGraph .
            <urn:config:gc:default> f:fullTextDefaults <urn:config:ft-default> .
            <urn:config:ft-default> rdf:type f:FullTextDefaults .
            <urn:config:ft-default> f:property <urn:config:ft-default:note> .
            <urn:config:ft-default:note> rdf:type f:FullTextProperty .
            <urn:config:ft-default:note> f:target ex:note .

            <urn:config:gc:txn> rdf:type f:GraphConfig .
            <urn:config:gc:txn> f:targetGraph f:txnMetaGraph .
            <urn:config:gc:txn> f:fullTextDefaults <urn:config:ft-txn> .
            <urn:config:ft-txn> rdf:type f:FullTextDefaults .
            <urn:config:ft-txn> f:property <urn:config:ft-txn:memo> .
            <urn:config:ft-txn:memo> rdf:type f:FullTextProperty .
            <urn:config:ft-txn:memo> f:target ex:memo .
        }}
    "#
    );

    fluree
        .stage_owned(ledger)
        .upsert_turtle(&trig)
        .execute()
        .await
        .expect("config write should succeed");

    let view = fluree.db(ledger_id).await.unwrap();
    let config = view.ledger_config().expect("config attached");
    let props = config_resolver::configured_fulltext_properties_for_indexer(config);

    // Ledger-wide → AnyGraph.
    let any_graph: Vec<&str> = props
        .iter()
        .filter(|p| matches!(p.scope, ConfiguredFulltextScope::AnyGraph))
        .map(|p| p.property_iri.as_str())
        .collect();
    assert!(
        any_graph.contains(&"http://example.org/title"),
        "ledger-wide entry must land under AnyGraph: {any_graph:?}"
    );

    // Named-graph override → NamedGraph(target_graph).
    let named_graph: Vec<&str> = props
        .iter()
        .filter(
            |p| matches!(&p.scope, ConfiguredFulltextScope::NamedGraph(iri) if iri == target_graph),
        )
        .map(|p| p.property_iri.as_str())
        .collect();
    assert_eq!(
        named_graph,
        vec!["http://example.org/productName"],
        "named-graph override must be scoped to its target IRI"
    );

    // `f:defaultGraph` sentinel → DefaultGraph (not AnyGraph!).
    let default_graph: Vec<&str> = props
        .iter()
        .filter(|p| matches!(p.scope, ConfiguredFulltextScope::DefaultGraph))
        .map(|p| p.property_iri.as_str())
        .collect();
    assert_eq!(
        default_graph,
        vec!["http://example.org/note"],
        "`f:defaultGraph` override must land under DefaultGraph, distinct from AnyGraph"
    );

    // `f:txnMetaGraph` sentinel → TxnMetaGraph (NOT NamedGraph(sentinel_iri)).
    let txn_meta: Vec<&str> = props
        .iter()
        .filter(|p| matches!(p.scope, ConfiguredFulltextScope::TxnMetaGraph))
        .map(|p| p.property_iri.as_str())
        .collect();
    assert_eq!(
        txn_meta,
        vec!["http://example.org/memo"],
        "`f:txnMetaGraph` override must land under TxnMetaGraph, not a named graph"
    );

    // And critically: no entry should carry the literal sentinel IRI in a
    // `NamedGraph` scope — that was the bug we're guarding against.
    for prop in &props {
        if let ConfiguredFulltextScope::NamedGraph(iri) = &prop.scope {
            assert_ne!(
                iri, "https://ns.flur.ee/db#defaultGraph",
                "f:defaultGraph sentinel leaked into NamedGraph variant"
            );
            assert_ne!(
                iri, "https://ns.flur.ee/db#txnMetaGraph",
                "f:txnMetaGraph sentinel leaked into NamedGraph variant"
            );
        }
    }
}

// =============================================================================
// f:policySource fail-closed behavior
//
// `build_policy_context` (the path used by server transact handlers and the CLI
// insert command) must NOT silently fall back to the default graph when the
// configured `f:policySource` cannot be resolved. Falling back would re-enable
// any default-graph policy rules under a config the operator clearly intended
// to redirect, and would also swallow the cross-ledger / temporal rejection
// emitted by `resolve_policy_source_g_ids`.
// =============================================================================

#[tokio::test]
async fn policy_source_unknown_graph_fails_closed() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "it/policy-source-unknown:main";
    let ledger = genesis_ledger(&fluree, ledger_id).await;

    // Some data in the default graph (irrelevant to the assertion, but proves
    // the fallback would have had something to enforce against).
    let r1 = fluree
        .insert(
            ledger,
            &json!({
                "@context": {"ex": "http://example.org/ns/"},
                "@graph": [{"@id": "ex:alice", "@type": "ex:User", "ex:name": "Alice"}]
            }),
        )
        .await
        .unwrap();

    // Config points f:policySource at a graph IRI that does not exist in the
    // registry. Pre-fix this logged a warning and returned `[0]`.
    let config_iri = config_graph_iri(ledger_id);
    let trig = format!(
        r"
        @prefix f: <https://ns.flur.ee/db#> .
        @prefix rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .

        GRAPH <{config_iri}> {{
            <urn:config:main> rdf:type f:LedgerConfig .
            <urn:config:main> f:policyDefaults <urn:config:policy> .
            <urn:config:policy> f:policySource <urn:config:policy-ref> .
            <urn:config:policy-ref> rdf:type f:GraphRef ;
                                    f:graphSource <urn:config:policy-source> .
            <urn:config:policy-source> f:graphSelector <http://example.org/does-not-exist> .
        }}
    "
    );
    let r2 = fluree
        .stage_owned(r1.ledger)
        .upsert_turtle(&trig)
        .execute()
        .await
        .expect("config write");
    let ledger = r2.ledger;

    let opts = GovernanceOptions::default();
    let err = fluree_db_api::build_policy_context(
        &ledger.snapshot,
        ledger.novelty.as_ref(),
        Some(ledger.novelty.as_ref()),
        ledger.t(),
        &opts,
    )
    .await
    .expect_err("unknown f:policySource graph must fail closed");

    let msg = err.to_string();
    assert!(
        msg.contains("policySource") && msg.contains("not found"),
        "expected unknown-graph error, got: {msg}"
    );
}

/// The public builders that take options without a `Fluree` handle read the
/// ledger's configured policy as every enforcement point does: a request with
/// no policy inputs is governed by it, and one that would weaken it is
/// refused.
#[tokio::test]
async fn public_policy_builders_apply_the_configured_policy() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "it/config-public-builders:main";
    let ledger = genesis_ledger(&fluree, ledger_id).await;
    let config_iri = config_graph_iri(ledger_id);
    let trig = format!(
        r"
        @prefix f: <https://ns.flur.ee/db#> .
        @prefix rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .

        GRAPH <{config_iri}> {{
            <urn:config:main> rdf:type f:LedgerConfig .
            <urn:config:main> f:policyDefaults <urn:config:policy> .
            <urn:config:policy> f:defaultAllow false .
        }}
    "
    );
    let ledger = fluree
        .stage_owned(ledger)
        .upsert_turtle(&trig)
        .execute()
        .await
        .expect("config write")
        .ledger;

    let build = |opts: GovernanceOptions| {
        let ledger = &ledger;
        async move {
            fluree_db_api::build_policy_context(
                &ledger.snapshot,
                ledger.novelty.as_ref(),
                Some(ledger.novelty.as_ref()),
                ledger.t(),
                &opts,
            )
            .await
        }
    };
    let governed = build(GovernanceOptions::default())
        .await
        .expect("the configured policy governs a request with no inputs");
    assert!(
        !governed.wrapper().is_root(),
        "f:defaultAllow false governs, not root"
    );
    let err = build(GovernanceOptions {
        default_allow: Some(true),
        ..Default::default()
    })
    .await
    .expect_err("a group naming no control refuses default-allow: true");
    assert!(err.to_string().contains("default-allow"), "{err}");

    let wrapped = fluree_db_api::wrap_policy_view(&ledger, &GovernanceOptions::default())
        .await
        .expect("wrap");
    assert!(!wrapped.is_root(), "the wrapped view is governed by config");
    let err = fluree_db_api::wrap_identity_policy_view(&ledger, "did:example:user", true)
        .await
        .err()
        .expect("an explicit default-allow: true is refused");
    assert!(err.to_string().contains("default-allow"), "{err}");
}

/// A governed read as of a `t` before the drop of the `f:policySource` graph
/// is refused: the policy in force then is gone, and governing with none
/// would show what it hid. As of a `t` after the drop, before the graph is
/// written again, the source does not exist, which fails closed as an
/// unknown one does. At the head the rewritten policy governs.
#[tokio::test]
async fn a_read_before_the_drop_of_its_policy_source_is_refused() {
    use fluree_db_api::TimeSpec;

    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "it/policy-source-dropped:main";
    fluree.create_ledger(ledger_id).await.unwrap();
    let config_iri = config_graph_iri(ledger_id);
    let deny_ssn = r"@prefix f: <https://ns.flur.ee/db#> .
        @prefix ex: <http://example.org/> .
        GRAPH <http://example.org/policies> {
            ex:denySsn a f:AccessPolicy ; f:action f:view ;
                f:onProperty ex:ssn ; f:allow false .
        }";
    for trig in [
        r#"@prefix ex: <http://example.org/> . ex:alice ex:ssn "111-11-1111" ."#.to_string(),
        deny_ssn.to_string(),
        format!(
            "@prefix f: <https://ns.flur.ee/db#> .
             GRAPH <{config_iri}> {{
                 <urn:config:main> a f:LedgerConfig ; f:policyDefaults <urn:config:policy> .
                 <urn:config:policy> f:defaultAllow true ; f:policyClass f:AccessPolicy ;
                     f:policySource <urn:config:policy-ref> .
                 <urn:config:policy-ref> a f:GraphRef ;
                     f:graphSource <urn:config:policy-source> .
                 <urn:config:policy-source> f:graphSelector <http://example.org/policies> .
             }}"
        ),
    ] {
        fluree
            .graph(ledger_id)
            .transact()
            .upsert_turtle(&trig)
            .commit()
            .await
            .unwrap();
    }
    let governed_at = fluree.ledger(ledger_id).await.unwrap().t();
    let ssn = |spec: TimeSpec| {
        let fluree = &fluree;
        async move {
            let view = fluree.db_at(ledger_id, spec).await?;
            let view = fluree.wrap_policy_defaults(view).await?;
            let result = fluree
                .query(
                    &view,
                    "SELECT ?ssn WHERE { <http://example.org/alice> <http://example.org/ssn> ?ssn }",
                )
                .await?;
            Ok::<_, fluree_db_api::ApiError>(result.to_jsonld(&view.snapshot)?)
        }
    };
    assert_eq!(ssn(TimeSpec::AtT(governed_at)).await.unwrap(), json!([]));

    let handle = fluree.ledger_cached(ledger_id).await.unwrap();
    let dropped = fluree
        .stage(&handle)
        .sparql_update("DROP GRAPH <http://example.org/policies>")
        .execute()
        .await
        .unwrap()
        .receipt
        .t;
    fluree
        .graph(ledger_id)
        .transact()
        .upsert_turtle(deny_ssn)
        .commit()
        .await
        .unwrap();

    let head = fluree.ledger(ledger_id).await.unwrap().t();
    assert_eq!(ssn(TimeSpec::AtT(head)).await.unwrap(), json!([]));
    let err = ssn(TimeSpec::AtT(governed_at)).await.unwrap_err();
    assert!(
        err.to_string().contains(&format!("dropped at t={dropped}")),
        "{err}"
    );
    let err = ssn(TimeSpec::AtT(dropped)).await.unwrap_err();
    assert!(
        err.to_string().contains("policySource") && err.to_string().contains("not found"),
        "{err}"
    );
}

/// The default graph's twin of the test above: policies stored in the default
/// graph, data in a named graph. A governed read as of a `t` before
/// `DROP DEFAULT` is refused rather than governed by no policy; an ungoverned
/// one reads the named graph as before.
#[tokio::test]
async fn a_governed_read_before_a_drop_of_the_default_graph_is_refused() {
    use fluree_db_api::TimeSpec;

    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "it/policy-default-dropped:main";
    fluree.create_ledger(ledger_id).await.unwrap();
    let config_iri = config_graph_iri(ledger_id);
    let deny_ssn = r"@prefix f: <https://ns.flur.ee/db#> .
        @prefix ex: <http://example.org/> .
        ex:denySsn a f:AccessPolicy ; f:action f:view ;
            f:onProperty ex:ssn ; f:allow false .";
    for trig in [
        r#"@prefix ex: <http://example.org/> .
           GRAPH <http://example.org/people> { ex:alice ex:ssn "111-11-1111" . }"#
            .to_string(),
        deny_ssn.to_string(),
        format!(
            "@prefix f: <https://ns.flur.ee/db#> .
             GRAPH <{config_iri}> {{
                 <urn:config:main> a f:LedgerConfig ; f:policyDefaults <urn:config:policy> .
                 <urn:config:policy> f:defaultAllow true ; f:policyClass f:AccessPolicy .
             }}"
        ),
    ] {
        fluree
            .graph(ledger_id)
            .transact()
            .upsert_turtle(&trig)
            .commit()
            .await
            .unwrap();
    }
    let governed_at = fluree.ledger(ledger_id).await.unwrap().t();
    let ssn = |spec: TimeSpec, governed: bool| {
        let fluree = &fluree;
        async move {
            let mut view = fluree.db_at(ledger_id, spec).await?;
            if governed {
                view = fluree.wrap_policy_defaults(view).await?;
            }
            let result = fluree
                .query(
                    &view,
                    "SELECT ?ssn WHERE { GRAPH <http://example.org/people> { \
                     <http://example.org/alice> <http://example.org/ssn> ?ssn } }",
                )
                .await?;
            Ok::<_, fluree_db_api::ApiError>(result.to_jsonld(&view.snapshot)?)
        }
    };
    let alice_ssn = json!([["111-11-1111"]]);
    assert_eq!(
        ssn(TimeSpec::AtT(governed_at), true).await.unwrap(),
        json!([])
    );

    let handle = fluree.ledger_cached(ledger_id).await.unwrap();
    let dropped = fluree
        .stage(&handle)
        .sparql_update("DROP DEFAULT")
        .execute()
        .await
        .unwrap()
        .receipt
        .t;
    fluree
        .graph(ledger_id)
        .transact()
        .upsert_turtle(deny_ssn)
        .commit()
        .await
        .unwrap();

    let head = fluree.ledger(ledger_id).await.unwrap().t();
    assert_eq!(ssn(TimeSpec::AtT(head), true).await.unwrap(), json!([]));
    let err = ssn(TimeSpec::AtT(governed_at), true).await.unwrap_err();
    assert!(
        err.to_string().contains(&format!("dropped at t={dropped}")),
        "{err}"
    );
    assert_eq!(
        ssn(TimeSpec::AtT(governed_at), false).await.unwrap(),
        alice_ssn
    );
    // As of the drop the default graph holds no policy, which is what governs.
    assert_eq!(ssn(TimeSpec::AtT(dropped), true).await.unwrap(), alice_ssn);
}

#[tokio::test]
async fn policy_source_cross_ledger_fails_closed() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "it/policy-source-xledger:main";
    let ledger = genesis_ledger(&fluree, ledger_id).await;

    let r1 = fluree
        .insert(
            ledger,
            &json!({
                "@context": {"ex": "http://example.org/ns/"},
                "@graph": [{"@id": "ex:alice", "@type": "ex:User"}]
            }),
        )
        .await
        .unwrap();

    // Config asks for cross-ledger policy via f:ledger. `resolve_policy_source_g_ids`
    // already rejects this; the regression we're guarding is the prior fallback
    // in `resolve_policy_graphs_from_config` that swallowed the error.
    let config_iri = config_graph_iri(ledger_id);
    let trig = format!(
        r"
        @prefix f: <https://ns.flur.ee/db#> .
        @prefix rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .

        GRAPH <{config_iri}> {{
            <urn:config:main> rdf:type f:LedgerConfig .
            <urn:config:main> f:policyDefaults <urn:config:policy> .
            <urn:config:policy> f:policySource <urn:config:policy-ref> .
            <urn:config:policy-ref> rdf:type f:GraphRef ;
                                    f:graphSource <urn:config:policy-source> .
            <urn:config:policy-source> f:ledger <urn:fluree:model-ledger:main> ;
                                       f:graphSelector <http://example.org/policy> .
        }}
    "
    );
    let r2 = fluree
        .stage_owned(r1.ledger)
        .upsert_turtle(&trig)
        .execute()
        .await
        .expect("config write");
    let ledger = r2.ledger;

    let opts = GovernanceOptions::default();
    let err = fluree_db_api::build_policy_context(
        &ledger.snapshot,
        ledger.novelty.as_ref(),
        Some(ledger.novelty.as_ref()),
        ledger.t(),
        &opts,
    )
    .await
    .expect_err("cross-ledger f:policySource must fail closed");

    let msg = err.to_string();
    assert!(
        msg.contains("cross-ledger") || msg.contains("f:ledger"),
        "expected cross-ledger rejection, got: {msg}"
    );
}

// =============================================================================
// f:constraintsSource fail-closed behavior
//
// The previous resolver silently skipped unknown graph selectors (a
// uniqueness constraint would just stop being enforced) and silently ignored
// `f:ledger` / `f:atT` / `f:trustPolicy` / `f:rollbackGuard`. Both are
// security-relevant: an operator who configures a constraint source
// should never get less enforcement than they asked for. Each must now
// surface as a parse error at transact time.
// =============================================================================

#[tokio::test]
async fn constraints_source_unknown_graph_fails_closed() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "it/constraints-source-unknown:main";
    let ledger = genesis_ledger(&fluree, ledger_id).await;

    // Seed annotation + data
    let r1 = fluree
        .insert(
            ledger,
            &json!({
                "@context": {
                    "ex": "http://example.org/",
                    "f": "https://ns.flur.ee/db#"
                },
                "@graph": [
                    {"@id": "ex:email", "f:enforceUnique": true},
                    {"@id": "ex:alice", "ex:email": "alice@example.com"}
                ]
            }),
        )
        .await
        .unwrap();

    // Enable unique and point constraintsSource at a graph that doesn't exist.
    let config_iri = config_graph_iri(ledger_id);
    let trig = format!(
        r"
        @prefix f: <https://ns.flur.ee/db#> .
        @prefix rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .

        GRAPH <{config_iri}> {{
            <urn:config:main> rdf:type f:LedgerConfig .
            <urn:config:main> f:transactDefaults <urn:config:transact> .
            <urn:config:transact> f:uniqueEnabled true .
            <urn:config:transact> f:constraintsSource <urn:config:constraints-ref> .
            <urn:config:constraints-ref> rdf:type f:GraphRef ;
                                         f:graphSource <urn:config:constraints-src> .
            <urn:config:constraints-src> f:graphSelector <http://example.org/missing-constraints> .
        }}
    "
    );
    let r2 = fluree
        .stage_owned(r1.ledger)
        .upsert_turtle(&trig)
        .execute()
        .await
        .expect("config write should succeed");

    let err = fluree
        .insert(
            r2.ledger,
            &json!({
                "@context": {"ex": "http://example.org/"},
                "@id": "ex:bob",
                "ex:email": "alice@example.com"
            }),
        )
        .await
        .expect_err("unknown constraintsSource graph must reject the transaction");

    assert!(
        matches!(
            err,
            fluree_db_api::ApiError::Transact(fluree_db_transact::TransactError::Parse(_))
        ),
        "expected TransactError::Parse, got: {err:?}"
    );
    let msg = err.to_string();
    assert!(
        msg.contains("constraintsSource") && msg.contains("not found"),
        "expected unknown-graph diagnostic, got: {msg}"
    );
}

#[tokio::test]
async fn constraints_source_cross_ledger_fails_closed() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "it/constraints-source-xledger:main";
    let ledger = genesis_ledger(&fluree, ledger_id).await;

    let r1 = fluree
        .insert(
            ledger,
            &json!({
                "@context": {
                    "ex": "http://example.org/",
                    "f": "https://ns.flur.ee/db#"
                },
                "@graph": [{"@id": "ex:email", "f:enforceUnique": true}]
            }),
        )
        .await
        .unwrap();

    let config_iri = config_graph_iri(ledger_id);
    let trig = format!(
        r"
        @prefix f: <https://ns.flur.ee/db#> .
        @prefix rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .

        GRAPH <{config_iri}> {{
            <urn:config:main> rdf:type f:LedgerConfig .
            <urn:config:main> f:transactDefaults <urn:config:transact> .
            <urn:config:transact> f:uniqueEnabled true .
            <urn:config:transact> f:constraintsSource <urn:config:constraints-ref> .
            <urn:config:constraints-ref> rdf:type f:GraphRef ;
                                         f:graphSource <urn:config:constraints-src> .
            <urn:config:constraints-src> f:ledger <urn:fluree:model-ledger:main> ;
                                         f:graphSelector <http://example.org/constraints> .
        }}
    "
    );
    let r2 = fluree
        .stage_owned(r1.ledger)
        .upsert_turtle(&trig)
        .execute()
        .await
        .expect("config write should succeed");

    let err = fluree
        .insert(
            r2.ledger,
            &json!({
                "@context": {"ex": "http://example.org/"},
                "@id": "ex:bob",
                "ex:email": "bob@example.com"
            }),
        )
        .await
        .expect_err("cross-ledger constraintsSource must reject the transaction");

    let msg = err.to_string();
    assert!(
        msg.contains("cross-ledger") || msg.contains("f:ledger"),
        "expected cross-ledger rejection, got: {msg}"
    );
}

// =============================================================================
// reasoningModes value shapes: string literal and RDF collection
// =============================================================================
//
// `f:reasoningModes f:rdfs` (IRI objects) is covered by
// `reasoning_defaults_apply` above. Users also naturally write string
// literals and RDF collections — both previously parsed to *no modes*
// silently, so config-declared reasoning never engaged and queries
// returned non-entailed results with no error. These pin the permissive
// reader.

/// Shared body: seed subProperty ontology + data, write the given
/// `f:reasoningModes` statement(s) into config, query WITHOUT a
/// "reasoning" key, and expect the RDFS expansion to fire.
///
/// `modes_stmts` is one or more full Turtle statements on
/// `<urn:config:reasoning>` (plus any list-node triples they need).
async fn assert_reasoning_modes_shape_engages(ledger_id: &str, modes_stmts: &str) {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger = genesis_ledger(&fluree, ledger_id).await;

    let result = fluree
        .insert(
            ledger,
            &json!({
                "@context": {
                    "ex": "http://example.org/",
                    "rdfs": "http://www.w3.org/2000/01/rdf-schema#"
                },
                "@graph": [
                    {"@id": "ex:childName", "rdfs:subPropertyOf": {"@id": "ex:name"}},
                    {"@id": "ex:alice", "ex:childName": "Alice"}
                ]
            }),
        )
        .await
        .unwrap();

    let config_iri = config_graph_iri(ledger_id);
    let trig = format!(
        r"
        @prefix f: <https://ns.flur.ee/db#> .
        @prefix rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .

        GRAPH <{config_iri}> {{
            <urn:config:main> rdf:type f:LedgerConfig .
            <urn:config:main> f:reasoningDefaults <urn:config:reasoning> .
            {modes_stmts}
        }}
    "
    );
    fluree
        .stage_owned(result.ledger)
        .upsert_turtle(&trig)
        .execute()
        .await
        .expect("config write");

    let query = json!({
        "@context": {"ex": "http://example.org/"},
        "from": ledger_id,
        "select": "?v",
        "where": {"@id": "ex:alice", "ex:name": "?v"}
    });
    let result = fluree.query_connection(&query).await.expect("query");
    let ledger_state = fluree.ledger(ledger_id).await.expect("load ledger");
    let jsonld = result.to_jsonld(&ledger_state.snapshot).expect("to_jsonld");

    assert_eq!(
        jsonld,
        json!(["Alice"]),
        "config `{modes_stmts}` should engage RDFS reasoning"
    );
}

#[tokio::test]
async fn reasoning_modes_string_literal_engages() {
    assert_reasoning_modes_shape_engages(
        "it/config-reasoning-modes-string:main",
        r#"<urn:config:reasoning> f:reasoningModes "rdfs" ."#,
    )
    .await;
}

// The two collection tests write the `rdf:first`/`rdf:rest` structure
// explicitly (a JSON-LD `@list` or any list-producing ingest lands the
// same triples) because the Turtle parser does not support the `( .. )`
// collection shorthand.

#[tokio::test]
async fn reasoning_modes_rdf_collection_engages() {
    assert_reasoning_modes_shape_engages(
        "it/config-reasoning-modes-collection:main",
        r#"<urn:config:reasoning> f:reasoningModes <urn:config:modes-list> .
            <urn:config:modes-list> rdf:first "rdfs" ;
                                    rdf:rest  rdf:nil ."#,
    )
    .await;
}

#[tokio::test]
async fn reasoning_modes_collection_of_iris_engages() {
    assert_reasoning_modes_shape_engages(
        "it/config-reasoning-modes-iri-collection:main",
        r"<urn:config:reasoning> f:reasoningModes <urn:config:modes-list> .
            <urn:config:modes-list> rdf:first f:rdfs ;
                                    rdf:rest  rdf:nil .",
    )
    .await;
}

// =============================================================================
// Test 20: ledger-configured f:defaultAllow reaches identity-carrying requests
// =============================================================================

/// Seed two named subjects and (optionally) a policy config declaring
/// `f:defaultAllow <value>`. Returns the ledger id.
async fn seed_default_allow_ledger(
    fluree: &support::MemoryFluree,
    ledger_id: &str,
    configured_default_allow: Option<bool>,
) {
    seed_default_allow_ledger_with(fluree, ledger_id, configured_default_allow, "").await;
}

/// [`seed_default_allow_ledger`] with extra triples on the policy group.
async fn seed_default_allow_ledger_with(
    fluree: &support::MemoryFluree,
    ledger_id: &str,
    configured_default_allow: Option<bool>,
    policy_group_extra: &str,
) {
    let ledger = genesis_ledger(fluree, ledger_id).await;
    let result = fluree
        .insert(
            ledger,
            &json!({
                "@context": {"ex": "http://example.org/ns/"},
                "@graph": [
                    {"@id": "ex:alice", "@type": "ex:User", "ex:name": "Alice"},
                    {"@id": "ex:bob", "@type": "ex:User", "ex:name": "Bob"}
                ]
            }),
        )
        .await
        .expect("seed");

    let Some(default_allow) = configured_default_allow else {
        return;
    };

    let config_iri = config_graph_iri(ledger_id);
    let trig = format!(
        r"
        @prefix f: <https://ns.flur.ee/db#> .
        @prefix rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .

        GRAPH <{config_iri}> {{
            <urn:config:main> rdf:type f:LedgerConfig .
            <urn:config:main> f:policyDefaults <urn:config:policy> .
            <urn:config:policy> f:defaultAllow {default_allow} .
            {policy_group_extra}
        }}
    "
    );

    fluree
        .stage_owned(result.ledger)
        .upsert_turtle(&trig)
        .execute()
        .await
        .expect("config write");
}

/// Run `SELECT ?name WHERE { ?s ex:name ?name }` with the given `opts` and
/// return the names visible to that request.
async fn visible_names(
    fluree: &support::MemoryFluree,
    ledger_id: &str,
    opts: serde_json::Value,
) -> Vec<String> {
    let mut query = json!({
        "@context": {"ex": "http://example.org/ns/"},
        "from": ledger_id,
        "select": "?name",
        "where": {"@id": "?s", "ex:name": "?name"}
    });
    if !opts.is_null() {
        query["opts"] = opts;
    }

    let result = fluree.query_connection(&query).await.expect("query");
    let ledger_state = fluree.ledger(ledger_id).await.expect("load ledger");
    let jsonld = result.to_jsonld(&ledger_state.snapshot).expect("to_jsonld");

    let mut names: Vec<String> = jsonld
        .as_array()
        .expect("array result")
        .iter()
        .filter_map(|v| v.as_str().map(std::string::ToString::to_string))
        .collect();
    names.sort();
    names
}

/// The operator scenario: a ledger configured `f:defaultAllow true` must apply
/// to a request that carries nothing but an identity.
///
/// Before `GovernanceOptions::default_allow` became tri-state this returned
/// nothing: `merge_policy_opts` treats any request with policy inputs as an
/// override, and a bare `bool` made the derive-default `false` indistinguishable
/// from "the caller never said," so config's `true` was silently discarded and
/// the identity fell through to default-deny.
#[tokio::test]
async fn config_default_allow_true_applies_to_identity_only_request() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "it/config-default-allow-identity:main";
    seed_default_allow_ledger(&fluree, ledger_id, Some(true)).await;

    let names = visible_names(
        &fluree,
        ledger_id,
        json!({"identity": "did:key:z6MkUnknownIdentity"}),
    )
    .await;

    assert_eq!(
        names,
        vec!["Alice".to_string(), "Bob".to_string()],
        "config's f:defaultAllow true must govern an identity-only request"
    );
}

/// A request may always narrow with `default-allow: false`; `default-allow:
/// true` over a configured deny is refused, naming the option, unless the
/// policy group names a control that permits it.
#[tokio::test]
async fn request_default_allow_narrows_freely_and_widens_by_control() {
    let fluree = FlureeBuilder::memory().build_memory();

    // Config says allow; request explicitly says deny → deny wins.
    let open_ledger = "it/config-default-allow-request-false:main";
    seed_default_allow_ledger(&fluree, open_ledger, Some(true)).await;
    let names = visible_names(
        &fluree,
        open_ledger,
        json!({"identity": "did:key:z6MkUnknownIdentity", "default-allow": false}),
    )
    .await;
    assert!(
        names.is_empty(),
        "explicit request default-allow:false must override config true; got: {names:?}"
    );

    // Config says deny and names no control; request says allow → refused.
    let closed_ledger = "it/config-default-allow-request-true:main";
    seed_default_allow_ledger(&fluree, closed_ledger, Some(false)).await;
    let err = fluree
        .query_connection(&json!({
            "@context": {"ex": "http://example.org/ns/"},
            "from": closed_ledger,
            "select": "?name",
            "where": {"@id": "?s", "ex:name": "?name"},
            "opts": {"identity": "did:key:z6MkUnknownIdentity", "default-allow": true}
        }))
        .await
        .expect_err("default-allow:true over config false with no control named");
    assert_eq!(err.status_code(), 400, "{err}");
    assert!(err.to_string().contains("default-allow"), "{err}");

    // The same, with the group naming f:OverrideAll → allow wins.
    let overridable_ledger = "it/config-default-allow-request-true-override-all:main";
    seed_default_allow_ledger_with(
        &fluree,
        overridable_ledger,
        Some(false),
        "<urn:config:policy> f:overrideControl f:OverrideAll .",
    )
    .await;
    let names = visible_names(
        &fluree,
        overridable_ledger,
        json!({"identity": "did:key:z6MkUnknownIdentity", "default-allow": true}),
    )
    .await;
    assert_eq!(
        names,
        vec!["Alice".to_string(), "Bob".to_string()],
        "under f:OverrideAll, request default-allow:true must override config false"
    );
}

/// Unchanged posture: with no ledger config at all, an identity-only request is
/// still fail-closed. This is the same pin as the server-side
/// `identity_without_policy_class_default_allow_false_denies_all`, asserted at
/// the API layer so the tri-state change can't quietly widen the default.
#[tokio::test]
async fn identity_only_without_config_still_denies_all() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "it/config-default-allow-no-config:main";
    seed_default_allow_ledger(&fluree, ledger_id, None).await;

    let names = visible_names(
        &fluree,
        ledger_id,
        json!({"identity": "did:key:z6MkUnknownIdentity"}),
    )
    .await;

    assert!(
        names.is_empty(),
        "no config + identity only must stay fail-closed; got: {names:?}"
    );
}

/// Anonymous connection queries still enforce configured ledger defaults.
#[tokio::test]
async fn anonymous_request_enforces_config_default_allow_false() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "it/config-default-allow-anonymous:main";
    seed_default_allow_ledger(&fluree, ledger_id, Some(false)).await;

    let names = visible_names(&fluree, ledger_id, serde_json::Value::Null).await;

    assert!(
        names.is_empty(),
        "configured deny must apply to anonymous reads"
    );
}

// =============================================================================
// Reasoning defaults: mode spelling, `f:schemaSource`, and the SPARQL path
// =============================================================================
//
// `reasoning_defaults_apply` above covers one config shape on the JSON-LD
// connection path, which resolves config while building its view. These
// cover the path that does not: a view built by `GraphDb::from_ledger_state`
// and queried with `Fluree::query`, which reaches query preparation carrying
// no resolved config. That is the crate-level shape of fluree/db#1577 —
// every test below fails without `complete_config_defaults`.
//
// They also widen the config surface along the three dimensions a real
// config varies in: the mode written as an uppercase IRI (`f:RDFS`), an
// `f:schemaSource` GraphRef naming the default graph, and the SPARQL
// front-end.

/// Seed the subProperty ontology + data, then write a reasoning config.
///
/// `extra_stmts` carries any additional statements on
/// `<urn:config:reasoning>` the caller needs.
async fn seed_reasoning_defaults_with(
    ledger_id: &str,
    modes_stmt: &str,
    extra_stmts: &str,
) -> fluree_db_api::Fluree {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger = genesis_ledger(&fluree, ledger_id).await;

    let result = fluree
        .insert(
            ledger,
            &json!({
                "@context": {
                    "ex": "http://example.org/",
                    "rdfs": "http://www.w3.org/2000/01/rdf-schema#"
                },
                "@graph": [
                    {"@id": "ex:childName", "rdfs:subPropertyOf": {"@id": "ex:name"}},
                    {"@id": "ex:alice", "ex:childName": "Alice"}
                ]
            }),
        )
        .await
        .unwrap();

    let config_iri = config_graph_iri(ledger_id);
    let trig = format!(
        r"
        @prefix f: <https://ns.flur.ee/db#> .
        @prefix rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .

        GRAPH <{config_iri}> {{
            <urn:config:main> rdf:type f:LedgerConfig .
            <urn:config:main> f:reasoningDefaults <urn:config:reasoning> .
            {modes_stmt}
            {extra_stmts}
        }}
    "
    );
    fluree
        .stage_owned(result.ledger)
        .upsert_turtle(&trig)
        .execute()
        .await
        .expect("config write");

    fluree
}

/// An `f:schemaSource` block: a `f:GraphRef` whose nested `f:graphSource`
/// selects the ledger's default graph.
const SCHEMA_SOURCE_DEFAULT_GRAPH: &str = r"
            <urn:config:reasoning> f:schemaSource <urn:config:reasoning:source> .
            <urn:config:reasoning:source> rdf:type f:GraphRef .
            <urn:config:reasoning:source> f:graphSource <urn:config:reasoning:source:graph> .
            <urn:config:reasoning:source:graph> f:graphSelector f:defaultGraph .";

/// Run the JSON-LD query that the RDFS subProperty expansion should answer.
///
/// Deliberately goes through `GraphDb::from_ledger_state` + `Fluree::query`
/// rather than `query_connection`: that pair is the crate's documented
/// quickstart path (see the `lib.rs` module docs), and it is the one that
/// hands query preparation a view with no resolved config — the same shape
/// the ledger-scoped server routes build, and the shape that made
/// fluree/db#1577 reproduce. Routing these through `query_connection`
/// instead would make every assertion below pass with or without the fix.
async fn entailed_names_jsonld(
    fluree: &fluree_db_api::Fluree,
    ledger_id: &str,
) -> serde_json::Value {
    let query = json!({
        "@context": {"ex": "http://example.org/"},
        "select": "?v",
        "where": {"@id": "ex:alice", "ex:name": "?v"}
    });
    let ledger_state = fluree.ledger(ledger_id).await.expect("load ledger");
    let db = fluree_db_api::GraphDb::from_ledger_state(&ledger_state);
    let result = fluree.query(&db, &query).await.expect("query");
    result.to_jsonld(&ledger_state.snapshot).expect("to_jsonld")
}

/// Run the same query as SPARQL, over the same bare view.
async fn entailed_names_sparql(
    fluree: &fluree_db_api::Fluree,
    ledger_id: &str,
    prologue: &str,
) -> Vec<serde_json::Value> {
    let sparql = format!(
        "{prologue}PREFIX ex: <http://example.org/>
         SELECT ?v WHERE {{ ex:alice ex:name ?v }}"
    );
    let ledger_state = fluree.ledger(ledger_id).await.expect("load ledger");
    let db = fluree_db_api::GraphDb::from_ledger_state(&ledger_state);
    let result = fluree.query(&db, &sparql).await.expect("sparql query");
    let json = result
        .to_sparql_json(&ledger_state.snapshot)
        .expect("to_sparql_json");
    support::normalize_sparql_bindings(&json)
}

/// Mode names are matched case-insensitively once the namespace prefix is
/// stripped, so the uppercase IRI `f:RDFS` names the same mode as `f:rdfs`.
#[tokio::test]
async fn reasoning_modes_uppercase_iri_engages() {
    let ledger_id = "it/config-reasoning-uppercase-mode:main";
    let fluree = seed_reasoning_defaults_with(
        ledger_id,
        "<urn:config:reasoning> f:reasoningModes f:RDFS .",
        "",
    )
    .await;

    assert_eq!(
        entailed_names_jsonld(&fluree, ledger_id).await,
        json!(["Alice"]),
        "`f:reasoningModes f:RDFS` should engage RDFS reasoning"
    );
}

/// Config defaults reach the SPARQL front-end, not only JSON-LD.
#[tokio::test]
async fn reasoning_defaults_apply_on_sparql_path() {
    let ledger_id = "it/config-reasoning-sparql:main";
    let fluree = seed_reasoning_defaults_with(
        ledger_id,
        "<urn:config:reasoning> f:reasoningModes f:rdfs .",
        "",
    )
    .await;

    let bindings = entailed_names_sparql(&fluree, ledger_id, "").await;
    assert_eq!(
        bindings.len(),
        1,
        "config RDFS defaults should apply on the SPARQL path, got {bindings:?}"
    );
    assert_eq!(bindings[0]["v"]["value"], json!("Alice"));
}

/// An `f:schemaSource` naming the default graph resolves to the graph the
/// ontology already lives in, so it neither adds nor removes entailments.
#[tokio::test]
async fn reasoning_defaults_with_default_graph_schema_source_engage() {
    let ledger_id = "it/config-reasoning-schema-source:main";
    let fluree = seed_reasoning_defaults_with(
        ledger_id,
        "<urn:config:reasoning> f:reasoningModes f:rdfs .",
        SCHEMA_SOURCE_DEFAULT_GRAPH,
    )
    .await;

    assert_eq!(
        entailed_names_jsonld(&fluree, ledger_id).await,
        json!(["Alice"]),
        "an `f:schemaSource` selecting the default graph should not suppress reasoning"
    );
}

/// All three dimensions at once — uppercase mode IRI, `f:schemaSource`,
/// SPARQL — with a pragma control that leaves the mode source as the only
/// difference between the two queries.
#[tokio::test]
async fn config_reasoning_matches_pragma_reasoning() {
    let ledger_id = "it/config-reasoning-combined:main";
    let fluree = seed_reasoning_defaults_with(
        ledger_id,
        "<urn:config:reasoning> f:reasoningModes f:RDFS .",
        SCHEMA_SOURCE_DEFAULT_GRAPH,
    )
    .await;

    // Control: the same query with the modes supplied per-query instead.
    let with_pragma = entailed_names_sparql(&fluree, ledger_id, "# PRAGMA reasoning: rdfs\n").await;
    assert_eq!(
        with_pragma.len(),
        1,
        "pragma control should entail, got {with_pragma:?}"
    );

    let without_pragma = entailed_names_sparql(&fluree, ledger_id, "").await;
    assert_eq!(
        without_pragma.len(),
        1,
        "config defaults should entail without the pragma, got {without_pragma:?}"
    );
    assert_eq!(without_pragma[0]["v"]["value"], json!("Alice"));
}

// =============================================================================
// Config defaults vs. an explicit view-level reasoning wrapper
// =============================================================================
//
// Config supplies *defaults*. A caller who attaches reasoning to the view has
// made a decision, and `with_reasoning_precedence` overwrites `reasoning`
// outright, so applying config defaults after the caller would discard that
// decision with no way to recover it: `effective_reasoning` arbitrates only
// between the wrapper and the query's own modes, never against a wrapper that
// was already thrown away.
//
// Both directions are pinned, so a guard that simply stops applying config
// cannot pass.

/// Run the entailment query against a caller-built view.
async fn entailed_names_for_view(
    fluree: &fluree_db_api::Fluree,
    ledger_id: &str,
    view: &fluree_db_api::GraphDb,
) -> serde_json::Value {
    let query = json!({
        "@context": {"ex": "http://example.org/"},
        "select": "?v",
        "where": {"@id": "ex:alice", "ex:name": "?v"}
    });
    let ledger_state = fluree.ledger(ledger_id).await.expect("load ledger");
    let result = fluree.query(view, &query).await.expect("query");
    result.to_jsonld(&ledger_state.snapshot).expect("to_jsonld")
}

/// A caller who turns reasoning off keeps it off, even though the ledger
/// configures `f:reasoningModes f:rdfs`.
#[tokio::test]
async fn explicit_view_reasoning_none_survives_config_defaults() {
    let ledger_id = "it/config-reasoning-explicit-none:main";
    let fluree = seed_reasoning_defaults_with(
        ledger_id,
        "<urn:config:reasoning> f:reasoningModes f:rdfs .",
        "",
    )
    .await;

    // The documented quickstart shape: load a view, then attach reasoning.
    let view = fluree
        .db(ledger_id)
        .await
        .expect("db")
        .with_reasoning(fluree_db_query::ir::reasoning::ReasoningModes::none());

    assert_eq!(
        entailed_names_for_view(&fluree, ledger_id, &view).await,
        json!([]),
        "an explicit `with_reasoning(none())` must not be overwritten by config defaults"
    );
}

/// The converse: a caller who turns reasoning on keeps it on, even though the
/// ledger configures `f:reasoningModes f:none`. Without this, a guard that
/// merely stopped applying config would look correct.
#[tokio::test]
async fn explicit_view_reasoning_on_survives_config_none() {
    let ledger_id = "it/config-reasoning-explicit-on:main";
    let fluree = seed_reasoning_defaults_with(
        ledger_id,
        "<urn:config:reasoning> f:reasoningModes f:none .",
        "",
    )
    .await;

    let view = fluree
        .db(ledger_id)
        .await
        .expect("db")
        .with_reasoning(fluree_db_query::ir::reasoning::ReasoningModes::rdfs());

    assert_eq!(
        entailed_names_for_view(&fluree, ledger_id, &view).await,
        json!(["Alice"]),
        "an explicit `with_reasoning(rdfs())` must survive a config default of `f:none`"
    );
}

/// Control: with no wrapper attached, the ledger's config still governs.
/// This is the fluree/db#1577 behavior, and the guard above must not weaken it.
#[tokio::test]
async fn config_defaults_still_apply_without_an_explicit_wrapper() {
    let ledger_id = "it/config-reasoning-no-wrapper:main";
    let fluree = seed_reasoning_defaults_with(
        ledger_id,
        "<urn:config:reasoning> f:reasoningModes f:rdfs .",
        "",
    )
    .await;

    let view = fluree.db(ledger_id).await.expect("db");

    assert_eq!(
        entailed_names_for_view(&fluree, ledger_id, &view).await,
        json!(["Alice"]),
        "config defaults must still apply to a view the caller left alone"
    );
}

// =============================================================================
// Transaction-requested SHACL validation mode (opts.validationMode)
// =============================================================================

/// Shared setup for the validation-mode override tests: a ledger with a
/// minCount shape on ex:Person and a config graph carrying the given SHACL
/// group body (caller supplies the `<urn:config:shacl>` triples).
#[cfg(feature = "shacl")]
async fn seed_shacl_mode_ledger(
    fluree: &fluree_db_api::Fluree,
    ledger_id: &str,
    shacl_group_trig: &str,
) -> fluree_db_api::LedgerState {
    let ledger = genesis_ledger(fluree, ledger_id).await;
    let result = fluree
        .insert(
            ledger,
            &json!({
                "@context": {
                    "sh": "http://www.w3.org/ns/shacl#",
                    "ex": "http://example.org/",
                    "xsd": "http://www.w3.org/2001/XMLSchema#"
                },
                "@graph": [
                    {
                        "@id": "ex:PersonShape",
                        "@type": "sh:NodeShape",
                        "sh:targetClass": {"@id": "ex:Person"},
                        "sh:property": [{
                            "sh:path": {"@id": "ex:name"},
                            "sh:minCount": 1
                        }]
                    },
                    // The allow-listed DID exists as a subject, as a policy
                    // identity would. The pre-fix gate decoded the policy
                    // context's identity, so it only ever matched an IRI the
                    // ledger knew; without this subject that gate denies an
                    // allow-listed policy identity for the wrong reason and
                    // `shacl_txn_validation_mode_ignores_policy_identity`
                    // would pass against the very bug it pins. Untyped, so the
                    // `ex:Person` shape does not target it.
                    {"@id": "did:key:remediator", "ex:name": "Remediator"}
                ]
            }),
        )
        .await
        .expect("shape insert");

    let config_iri = config_graph_iri(ledger_id);
    let trig = format!(
        r"
        @prefix f: <https://ns.flur.ee/db#> .
        @prefix rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .

        GRAPH <{config_iri}> {{
            <urn:config:main> rdf:type f:LedgerConfig .
            <urn:config:main> f:shaclDefaults <urn:config:shacl> .
            {shacl_group_trig}
        }}
    "
    );
    fluree
        .stage_owned(result.ledger)
        .upsert_turtle(&trig)
        .execute()
        .await
        .expect("config write")
        .ledger
}

/// A violating transaction document (ex:Person without ex:name).
#[cfg(feature = "shacl")]
fn violating_person() -> serde_json::Value {
    json!({
        "@context": {"ex": "http://example.org/"},
        "@id": "ex:nameless",
        "@type": "ex:Person"
    })
}

/// A SHACL group that names no override control keeps its `Reject` posture:
/// a transaction-requested warn is denied and the write still rejects.
#[cfg(feature = "shacl")]
#[tokio::test]
async fn shacl_txn_validation_mode_cannot_soften_reject_with_no_control_named() {
    use fluree_db_core::ledger_config::ValidationMode;

    let fluree = FlureeBuilder::memory().build_memory();
    let ledger = seed_shacl_mode_ledger(
        &fluree,
        "it/shacl-mode-no-control:main",
        "<urn:config:shacl> f:shaclEnabled true .",
    )
    .await;

    let opts = fluree_db_transact::TxnOpts {
        validation_mode: Some(ValidationMode::Warn),
        ..Default::default()
    };
    let err = fluree
        .stage_owned(ledger)
        .txn_opts(opts)
        .insert(&violating_person())
        .execute()
        .await
        .unwrap_err();
    assert_softening_refused(
        Err(err),
        "not named",
        "with no control named, the configured reject posture must hold",
    );
}

/// Under `f:OverrideAll`, a transaction may soften a configured `Reject`
/// posture to warn-and-commit for itself only — the standing posture still
/// rejects other writers.
#[cfg(feature = "shacl")]
#[tokio::test]
async fn shacl_txn_validation_mode_softens_reject_under_override_all() {
    use fluree_db_core::ledger_config::ValidationMode;

    let fluree = FlureeBuilder::memory().build_memory();
    let ledger = seed_shacl_mode_ledger(
        &fluree,
        "it/shacl-mode-soften:main",
        r"<urn:config:shacl> f:shaclEnabled true .
          <urn:config:shacl> f:overrideControl f:OverrideAll .",
    )
    .await;

    // Without the opt: configured Reject applies.
    let err = fluree
        .insert(ledger.clone(), &violating_person())
        .await
        .unwrap_err();
    assert!(
        matches!(
            err,
            fluree_db_api::ApiError::Transact(fluree_db_transact::TransactError::ShaclViolation(_))
        ),
        "configured reject posture must reject: {err:?}"
    );

    // With opts.validationMode = warn: commits (findings logged, not fatal).
    let opts = fluree_db_transact::TxnOpts {
        validation_mode: Some(ValidationMode::Warn),
        ..Default::default()
    };
    fluree
        .stage_owned(ledger)
        .txn_opts(opts)
        .insert(&violating_person())
        .execute()
        .await
        .expect("warn-mode request under f:OverrideAll must commit");
}

/// `f:overrideControl f:OverrideNone` pins the configured posture: a
/// transaction-requested warn is denied and the write still rejects.
#[cfg(feature = "shacl")]
#[tokio::test]
async fn shacl_txn_validation_mode_denied_by_override_none() {
    use fluree_db_core::ledger_config::ValidationMode;

    let fluree = FlureeBuilder::memory().build_memory();
    let ledger = seed_shacl_mode_ledger(
        &fluree,
        "it/shacl-mode-pinned:main",
        r"<urn:config:shacl> f:shaclEnabled true .
          <urn:config:shacl> f:overrideControl f:OverrideNone .",
    )
    .await;

    let opts = fluree_db_transact::TxnOpts {
        validation_mode: Some(ValidationMode::Warn),
        ..Default::default()
    };
    let err = fluree
        .stage_owned(ledger)
        .txn_opts(opts)
        .insert(&violating_person())
        .execute()
        .await
        .unwrap_err();
    assert_softening_refused(
        Err(err),
        "f:OverrideNone",
        "OverrideNone must pin the configured reject posture",
    );
}

/// SHACL group: only `did:key:remediator` may soften the posture.
#[cfg(feature = "shacl")]
const SHACL_OVERRIDE_REMEDIATOR_ONLY: &str = r"<urn:config:shacl> f:shaclEnabled true .
          <urn:config:shacl> f:overrideControl <urn:config:oc> .
          <urn:config:oc> f:controlMode f:IdentityRestricted .
          <urn:config:oc> f:allowedIdentities <did:key:remediator> .";

/// A warn-mode write of the violating document by the given verified
/// identity, optionally under a policy context.
#[cfg(feature = "shacl")]
async fn warn_mode_insert_as(
    fluree: &fluree_db_api::Fluree,
    ledger: fluree_db_api::LedgerState,
    server_identity: Option<&str>,
    policy: Option<fluree_db_api::PolicyContext>,
) -> fluree_db_api::Result<()> {
    use fluree_db_core::ledger_config::ValidationMode;

    let opts = fluree_db_transact::TxnOpts {
        validation_mode: Some(ValidationMode::Warn),
        ..Default::default()
    };
    let mut builder = fluree
        .stage_owned(ledger)
        .txn_opts(opts)
        .server_identity(server_identity.map(VerifiedIdentity::new));
    if let Some(ctx) = policy {
        builder = builder.policy(ctx);
    }
    builder
        .insert(&violating_person())
        .execute()
        .await
        .map(|_| ())
}

/// A requested warn the SHACL group's control refuses is refused with the
/// 400 naming the setting and the control, not validated in `reject`.
#[cfg(feature = "shacl")]
fn assert_softening_refused(result: fluree_db_api::Result<()>, control: &str, what: &str) {
    let err = result.expect_err(what);
    assert!(
        matches!(
            &err,
            fluree_db_api::ApiError::Transact(
                fluree_db_transact::TransactError::RequestOverrideRefused { setting, control: c, .. }
            ) if setting.starts_with("SHACL validation mode warn") && c == control
        ),
        "{what}: expected the softening refused under {control}, got {err:?}"
    );
    assert_eq!(err.status_code(), 400, "{what}");
}

/// An identity-restricted SHACL override is gated on the builder-supplied
/// verified identity: the allow-listed one may soften, others and anonymous
/// callers may not.
#[cfg(feature = "shacl")]
#[tokio::test]
async fn shacl_txn_validation_mode_identity_restricted_end_to_end() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger = seed_shacl_mode_ledger(
        &fluree,
        "it/shacl-mode-identity:main",
        SHACL_OVERRIDE_REMEDIATOR_ONLY,
    )
    .await;

    warn_mode_insert_as(&fluree, ledger.clone(), Some("did:key:remediator"), None)
        .await
        .expect("the allow-listed verified identity may soften the posture");
    assert_softening_refused(
        warn_mode_insert_as(&fluree, ledger.clone(), Some("did:key:other"), None).await,
        "f:IdentityRestricted",
        "a verified identity outside the allow-list is denied",
    );
    assert_softening_refused(
        warn_mode_insert_as(&fluree, ledger, None, None).await,
        "f:IdentityRestricted",
        "an anonymous request is denied",
    );
}

/// The gate must read the verified identity, never the policy context's.
/// With no auth layer, the policy identity is whatever the caller wrote into
/// `opts.identity`, so a policy context for the allow-listed DID without a
/// verified identity must not soften the posture.
#[cfg(feature = "shacl")]
#[tokio::test]
async fn shacl_txn_validation_mode_ignores_policy_identity() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger = seed_shacl_mode_ledger(
        &fluree,
        "it/shacl-mode-policy-identity:main",
        SHACL_OVERRIDE_REMEDIATOR_ONLY,
    )
    .await;

    // A policy context whose identity is the allow-listed DID, as the API
    // builds it from caller-supplied governance. `default_allow: true` keeps
    // the write policy from rejecting the flakes, so the only thing that can
    // refuse the write is SHACL.
    let remediator_policy = || async {
        fluree_db_api::build_transact_policy_context(
            &fluree,
            &ledger.snapshot,
            ledger.novelty.as_ref(),
            Some(ledger.novelty.as_ref()),
            ledger.t(),
            &GovernanceOptions {
                identity: Some("did:key:remediator".into()),
                default_allow: Some(true),
                ..Default::default()
            },
        )
        .await
        .expect("build policy context")
        .expect("identity is a policy input")
    };

    assert_softening_refused(
        warn_mode_insert_as(
            &fluree,
            ledger.clone(),
            None,
            Some(remediator_policy().await),
        )
        .await,
        "f:IdentityRestricted",
        "a policy context naming the allow-listed DID must not soften the posture",
    );
    // Control: the same policy context plus the verified identity is permitted,
    // so the rejection above is about provenance, not about the policy.
    warn_mode_insert_as(
        &fluree,
        ledger.clone(),
        Some("did:key:remediator"),
        Some(remediator_policy().await),
    )
    .await
    .expect("the verified identity alongside the same policy context is permitted");
}

/// Strengthening needs no permission: on a warn-mode ledger, a transaction
/// may request reject for itself even under `f:OverrideNone`.
#[cfg(feature = "shacl")]
#[tokio::test]
async fn shacl_txn_validation_mode_reject_strengthens_warn() {
    use fluree_db_core::ledger_config::ValidationMode;

    let fluree = FlureeBuilder::memory().build_memory();
    let ledger = seed_shacl_mode_ledger(
        &fluree,
        "it/shacl-mode-strengthen:main",
        r"<urn:config:shacl> f:shaclEnabled true .
          <urn:config:shacl> f:validationMode f:ValidationWarn .
          <urn:config:shacl> f:overrideControl f:OverrideNone .",
    )
    .await;

    // Configured warn: the violation commits.
    let result = fluree
        .insert(ledger.clone(), &violating_person())
        .await
        .expect("warn posture commits violations");

    // Requested reject: strengthening is always honored.
    let opts = fluree_db_transact::TxnOpts {
        validation_mode: Some(ValidationMode::Reject),
        ..Default::default()
    };
    let err = fluree
        .stage_owned(result.ledger)
        .txn_opts(opts)
        .insert(&json!({
            "@context": {"ex": "http://example.org/"},
            "@id": "ex:nameless2",
            "@type": "ex:Person"
        }))
        .execute()
        .await
        .unwrap_err();
    assert!(
        matches!(
            err,
            fluree_db_api::ApiError::Transact(fluree_db_transact::TransactError::ShaclViolation(_))
        ),
        "requested reject must strengthen a warn posture: {err:?}"
    );
}

// =============================================================================
// Config resolution is cached on the read path; a config change must still win
// =============================================================================

/// Reads resolve config through the marker-keyed cache the write path uses.
/// This pins the invalidation contract from the outside: a commit to the config
/// graph advances `config_write_t`, so the next read over the new state must
/// miss and re-resolve rather than serve the previous config.
///
/// Not a pin for the cache itself, which passes with or without it. It is the
/// guard against a wrong key: anything that kept serving the first config after
/// a config write, keying on the ledger alone, say, fails here.
#[tokio::test]
async fn config_change_is_visible_to_the_next_read() {
    let ledger_id = "it/config-cache-invalidation:main";
    let fluree = seed_reasoning_defaults_with(
        ledger_id,
        "<urn:config:reasoning> f:reasoningModes f:rdfs .",
        "",
    )
    .await;

    assert_eq!(
        entailed_names_jsonld(&fluree, ledger_id).await,
        json!(["Alice"]),
        "first read: the rdfs config governs"
    );

    // Flip the configured default to `none` in a new commit.
    let config_iri = config_graph_iri(ledger_id);
    let trig = format!(
        r"
        @prefix f: <https://ns.flur.ee/db#> .
        GRAPH <{config_iri}> {{
            <urn:config:reasoning> f:reasoningModes f:none .
        }}
    "
    );
    let ledger = fluree.ledger(ledger_id).await.expect("load ledger");
    fluree
        .stage_owned(ledger)
        .upsert_turtle(&trig)
        .execute()
        .await
        .expect("rewrite config");

    assert_eq!(
        entailed_names_jsonld(&fluree, ledger_id).await,
        json!([]),
        "second read: the config write must invalidate what the first read cached"
    );
}

// =============================================================================
// f:IdentityRestricted override control, end to end on the query path
// =============================================================================
//
// The identity `f:overrideControl` gates on is the auth-layer-verified
// `QueryExecutionOptions::server_identity`, threaded from the request boundary
// through query preparation. Nothing a caller writes in the body can stand in
// for it. These drive the whole path: config says `f:reasoningModes f:rdfs`,
// the query says `"reasoning": "none"`, so no row means the override was
// allowed, and a 400 means it was denied (the query asked for something the
// config won't give it; it used to get the config's rdfs without a word).

const REASONING_OVERRIDE_ADMIN_ONLY: &str = r"
            <urn:config:reasoning> f:overrideControl <urn:config:oc> .
            <urn:config:oc> f:controlMode f:IdentityRestricted .
            <urn:config:oc> f:allowedIdentities <did:key:admin> .";

fn reasoning_none_query(
    ledger_id: Option<&str>,
    opts: Option<serde_json::Value>,
) -> serde_json::Value {
    let mut query = json!({
        "@context": {"ex": "http://example.org/"},
        "select": "?v",
        "where": {"@id": "ex:alice", "ex:name": "?v"},
        "reasoning": "none"
    });
    if let Some(ledger_id) = ledger_id {
        query["from"] = json!(ledger_id);
    }
    if let Some(opts) = opts {
        query["opts"] = opts;
    }
    query
}

/// Single-view path: the documented quickstart shape, over a bare view.
async fn entailed_names_as(
    fluree: &fluree_db_api::Fluree,
    ledger_id: &str,
    server_identity: Option<&str>,
) -> Result<serde_json::Value, fluree_db_api::ApiError> {
    let ledger_state = fluree.ledger(ledger_id).await.expect("load ledger");
    let db = fluree_db_api::GraphDb::from_ledger_state(&ledger_state);
    let mut options = QueryExecutionOptions::new();
    if let Some(id) = server_identity {
        options = options.with_server_identity(VerifiedIdentity::new(id));
    }
    let result = fluree
        .query_with_options(&db, &reasoning_none_query(None, None), options)
        .await?;
    Ok(result.to_jsonld(&ledger_state.snapshot).expect("to_jsonld"))
}

/// A denied `"reasoning": "none"` is refused naming what it asked for.
#[track_caller]
fn assert_none_refused(result: Result<serde_json::Value, fluree_db_api::ApiError>, who: &str) {
    let err = result.expect_err(who);
    assert_eq!(err.status_code(), 400, "{who}: {err}");
    assert!(
        err.to_string()
            .contains("so a query cannot turn reasoning off (\"none\")"),
        "{who}: {err}"
    );
}

/// Connection (`from`) path, where the body's `opts` are parsed into
/// `GovernanceOptions` inside the API.
async fn entailed_names_connection_as(
    fluree: &fluree_db_api::Fluree,
    ledger_id: &str,
    opts: Option<serde_json::Value>,
    server_identity: Option<&str>,
) -> Result<serde_json::Value, fluree_db_api::ApiError> {
    let mut options = QueryExecutionOptions::new();
    if let Some(id) = server_identity {
        options = options.with_server_identity(VerifiedIdentity::new(id));
    }
    let result = fluree
        .query_connection_with_options(&reasoning_none_query(Some(ledger_id), opts), options)
        .await?;
    let ledger_state = fluree.ledger(ledger_id).await.expect("load ledger");
    Ok(result.to_jsonld(&ledger_state.snapshot).expect("to_jsonld"))
}

#[tokio::test]
async fn reasoning_override_identity_restricted_end_to_end() {
    let ledger_id = "it/config-reasoning-identity-e2e:main";
    let fluree = seed_reasoning_defaults_with(
        ledger_id,
        "<urn:config:reasoning> f:reasoningModes f:rdfs .",
        REASONING_OVERRIDE_ADMIN_ONLY,
    )
    .await;

    assert_eq!(
        entailed_names_as(&fluree, ledger_id, Some("did:key:admin"))
            .await
            .expect("admin"),
        json!([]),
        "the allow-listed verified identity may turn reasoning off"
    );
    assert_none_refused(
        entailed_names_as(&fluree, ledger_id, Some("did:key:other")).await,
        "a verified identity outside the allow-list is denied",
    );
    assert_none_refused(
        entailed_names_as(&fluree, ledger_id, None).await,
        "an anonymous request is denied",
    );
}

/// The allow-listed DID written into the body as the policy `identity` is not
/// a verified identity and must not unlock the override. `default-allow: true`
/// keeps the policy wrap from hiding the row, so an empty result can only mean
/// the override was permitted.
#[tokio::test]
async fn reasoning_override_ignores_body_identity() {
    let ledger_id = "it/config-reasoning-identity-body:main";
    let fluree = seed_reasoning_defaults_with(
        ledger_id,
        "<urn:config:reasoning> f:reasoningModes f:rdfs .",
        REASONING_OVERRIDE_ADMIN_ONLY,
    )
    .await;
    let body_opts = json!({"identity": "did:key:admin", "default-allow": true});

    assert_none_refused(
        entailed_names_connection_as(&fluree, ledger_id, Some(body_opts.clone()), None).await,
        "opts.identity naming the allow-listed DID must not authorize the override",
    );
    // Control: the same body with the verified identity present is permitted,
    // so the assertion above is about the identity's provenance, not the body.
    assert_eq!(
        entailed_names_connection_as(&fluree, ledger_id, Some(body_opts), Some("did:key:admin"))
            .await
            .expect("admin with body identity"),
        json!([]),
        "the verified identity alongside the same body is permitted"
    );
    assert_eq!(
        entailed_names_connection_as(&fluree, ledger_id, None, Some("did:key:admin"))
            .await
            .expect("admin"),
        json!([]),
        "connection path: the verified identity alone is permitted"
    );
}

/// SPARQL shares the IR with JSON-LD; the pragma is the query-time override.
#[tokio::test]
async fn reasoning_override_identity_restricted_sparql() {
    let ledger_id = "it/config-reasoning-identity-sparql:main";
    let fluree = seed_reasoning_defaults_with(
        ledger_id,
        "<urn:config:reasoning> f:reasoningModes f:rdfs .",
        REASONING_OVERRIDE_ADMIN_ONLY,
    )
    .await;
    let sparql = "# PRAGMA reasoning: none\nPREFIX ex: <http://example.org/>\n\
                  SELECT ?v WHERE { ex:alice ex:name ?v }";
    let ledger_state = fluree.ledger(ledger_id).await.expect("load ledger");
    let db = fluree_db_api::GraphDb::from_ledger_state(&ledger_state);

    let rows = |result: fluree_db_api::QueryResult| {
        let json = result
            .to_sparql_json(&ledger_state.snapshot)
            .expect("to_sparql_json");
        support::normalize_sparql_bindings(&json)
    };

    let admin = fluree
        .query_with_options(
            &db,
            sparql,
            QueryExecutionOptions::new()
                .with_server_identity(VerifiedIdentity::new("did:key:admin")),
        )
        .await
        .expect("sparql as admin");
    assert!(
        rows(admin).is_empty(),
        "the allow-listed verified identity may turn reasoning off (SPARQL)"
    );

    let anon = fluree
        .query_with_options(&db, sparql, QueryExecutionOptions::new())
        .await
        .map(|_| json!("answered"));
    assert_none_refused(anon, "an anonymous SPARQL request is denied");
}

/// An explanation of a derived fact is gated on the request's verified
/// identity, as a query is: the allow-listed identity may turn datalog on for
/// it, and an anonymous request is refused.
#[tokio::test]
async fn reasoning_override_identity_restricted_explain() {
    let ledger_id = "it/config-reasoning-identity-explain:main";
    let fluree = seed_reasoning_defaults_with(
        ledger_id,
        "<urn:config:reasoning> f:reasoningModes f:rdfs .",
        REASONING_OVERRIDE_ADMIN_ONLY,
    )
    .await;
    let ledger_state = fluree.ledger(ledger_id).await.expect("load ledger");
    let db = fluree_db_api::GraphDb::from_ledger_state(&ledger_state);
    let request = json!({
        "@context": {"ex": "http://example.org/"},
        "reasoning": "datalog",
        "explain": {"@id": "ex:alice", "ex:name": "Alice"}
    });
    let explain_as = |identity: Option<&str>| {
        let mut options = QueryExecutionOptions::new();
        if let Some(id) = identity {
            options = options.with_server_identity(VerifiedIdentity::new(id));
        }
        let (fluree, db, request) = (&fluree, &db, &request);
        async move {
            fluree
                .explain_derived_with_options(db, request, &options, None)
                .await
        }
    };

    explain_as(Some("did:key:admin"))
        .await
        .expect("the allow-listed verified identity may turn datalog on");
    let err = explain_as(None)
        .await
        .expect_err("an anonymous request is denied");
    assert_eq!(err.status_code(), 400, "{err}");
    assert!(
        err.to_string()
            .contains("so a query cannot turn on 'datalog'"),
        "{err}"
    );
}

// =============================================================================
// f:IdentityRestricted override control, end to end on the datalog path
// =============================================================================

/// Query-time rules are the datalog override. Config keeps datalog on but
/// forbids query-time rules, so the rule survives only for the allow-listed
/// verified identity, and only it derives the grandparent.
#[tokio::test]
async fn datalog_override_identity_restricted_end_to_end() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "it/config-datalog-identity-e2e:main";
    let ledger = genesis_ledger(&fluree, ledger_id).await;
    let ledger = fluree
        .insert(
            ledger,
            &json!({
                "@context": {"ex": "http://example.org/"},
                "@graph": [
                    {"@id": "ex:alice", "ex:parent": {"@id": "ex:bob"}},
                    {"@id": "ex:bob", "ex:parent": {"@id": "ex:charlie"}}
                ]
            }),
        )
        .await
        .expect("seed")
        .ledger;

    let config_iri = config_graph_iri(ledger_id);
    let trig = format!(
        r"
        @prefix f: <https://ns.flur.ee/db#> .
        @prefix rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .

        GRAPH <{config_iri}> {{
            <urn:config:main> rdf:type f:LedgerConfig .
            <urn:config:main> f:datalogDefaults <urn:config:datalog> .
            <urn:config:datalog> f:datalogEnabled true .
            <urn:config:datalog> f:allowQueryTimeRules false .
            <urn:config:datalog> f:overrideControl <urn:config:oc> .
            <urn:config:oc> f:controlMode f:IdentityRestricted .
            <urn:config:oc> f:allowedIdentities <did:key:admin> .
        }}
    "
    );
    fluree
        .stage_owned(ledger)
        .upsert_turtle(&trig)
        .execute()
        .await
        .expect("config write");

    let query = json!({
        "@context": {"ex": "http://example.org/"},
        "select": "?grandparent",
        "where": {"@id": "ex:alice", "ex:grandparent": "?grandparent"},
        "reasoning": "datalog",
        "rules": [{
            "@context": {"ex": "http://example.org/"},
            "where": {"@id": "?person", "ex:parent": {"ex:parent": "?grandparent"}},
            "insert": {"@id": "?person", "ex:grandparent": {"@id": "?grandparent"}}
        }]
    });
    async fn grandparents_as(
        fluree: &fluree_db_api::Fluree,
        ledger_id: &str,
        query: &serde_json::Value,
        server_identity: Option<&str>,
    ) -> Result<serde_json::Value, fluree_db_api::ApiError> {
        let ledger_state = fluree.ledger(ledger_id).await.expect("load ledger");
        let db = fluree_db_api::GraphDb::from_ledger_state(&ledger_state);
        let mut options = QueryExecutionOptions::new();
        if let Some(id) = server_identity {
            options = options.with_server_identity(VerifiedIdentity::new(id));
        }
        Ok(fluree
            .query_with_options(&db, query, options)
            .await?
            .to_jsonld(&ledger_state.snapshot)
            .expect("to_jsonld"))
    }

    assert_eq!(
        grandparents_as(&fluree, ledger_id, &query, Some("did:key:admin"))
            .await
            .expect("query"),
        json!(["ex:charlie"]),
        "the allow-listed verified identity may inject a query-time rule"
    );
    // Refused rather than dropped: dropped, the query answered `[]`, which
    // reads as "no grandparent".
    for (identity, who) in [
        (
            Some("did:key:other"),
            "a verified identity outside the allow-list",
        ),
        (None, "an anonymous request"),
    ] {
        let err = grandparents_as(&fluree, ledger_id, &query, identity)
            .await
            .expect_err(who);
        assert_eq!(err.status_code(), 400, "{who}: {err}");
        assert!(
            err.to_string()
                .contains("does not allow query-time datalog rules for this request"),
            "{who}: {err}"
        );
    }
}

// =============================================================================
// Reasoning a query asks for that the config won't run is refused
// =============================================================================
//
// Where a reasoning group's `f:overrideControl` does not allow the request,
// the config's setting is what runs. A query that asked for other reasoning
// used to be answered with the config's instead, without a word: a mode it
// named came back as if it had derived nothing, and `"none"` came back with
// derived facts. It is now refused with a 400 naming what it asked for. What
// the config's own defaults turn on is not the query's doing, so a query that
// asks for nothing, or only for what the config runs anyway, runs as before.

const REASONING_OVERRIDE_NONE: &str = "<urn:config:reasoning> f:overrideControl f:OverrideNone .";

/// The entailment query with `extra` (reasoning keys, `from`, `opts`) merged
/// in at the top level.
fn entailment_query(extra: serde_json::Value) -> serde_json::Value {
    let mut query = json!({
        "@context": {"ex": "http://example.org/"},
        "select": "?v",
        "where": {"@id": "ex:alice", "ex:name": "?v"}
    });
    for (key, value) in extra.as_object().expect("an object") {
        query[key] = value.clone();
    }
    query
}

/// JSON-LD over a bare view of `ledger_id`, as an anonymous caller.
async fn answer_jsonld(
    fluree: &fluree_db_api::Fluree,
    ledger_id: &str,
    query: &serde_json::Value,
) -> Result<serde_json::Value, fluree_db_api::ApiError> {
    let ledger_state = fluree.ledger(ledger_id).await.expect("load ledger");
    let db = fluree_db_api::GraphDb::from_ledger_state(&ledger_state);
    let result = fluree.query(&db, query).await?;
    Ok(result.to_jsonld(&ledger_state.snapshot).expect("to_jsonld"))
}

/// SPARQL over a bare view of `ledger_id`: the number of rows.
async fn answer_sparql(
    fluree: &fluree_db_api::Fluree,
    ledger_id: &str,
    prologue: &str,
) -> Result<usize, fluree_db_api::ApiError> {
    let sparql = format!(
        "{prologue}PREFIX ex: <http://example.org/>
         SELECT ?v WHERE {{ ex:alice ex:name ?v }}"
    );
    let ledger_state = fluree.ledger(ledger_id).await.expect("load ledger");
    let db = fluree_db_api::GraphDb::from_ledger_state(&ledger_state);
    let result = fluree.query(&db, &sparql).await?;
    let json = result
        .to_sparql_json(&ledger_state.snapshot)
        .expect("to_sparql_json");
    Ok(support::normalize_sparql_bindings(&json).len())
}

#[track_caller]
fn assert_refused<T: std::fmt::Debug>(
    result: Result<T, fluree_db_api::ApiError>,
    needle: &str,
    what: &str,
) {
    let err = result.expect_err(what);
    assert_eq!(err.status_code(), 400, "{what}: {err}");
    assert_eq!(
        err.error_type(),
        "err:query/ReasoningRefused",
        "{what}: {err}"
    );
    assert!(err.to_string().contains(needle), "{what}: {err}");
}

/// Config runs rdfs and lets no request change it. A mode the query names
/// that rdfs leaves out is refused, naming it; so is `"none"`. Naming rdfs,
/// or nothing, runs rdfs.
#[tokio::test]
async fn a_reasoning_mode_the_config_does_not_run_is_refused() {
    let ledger_id = "it/config-reasoning-refuse-mode:main";
    let fluree = seed_reasoning_defaults_with(
        ledger_id,
        "<urn:config:reasoning> f:reasoningModes f:rdfs .",
        REASONING_OVERRIDE_NONE,
    )
    .await;

    for (extra, what) in [
        (json!({}), "no reasoning asked: the config's rdfs runs"),
        (json!({"reasoning": "rdfs"}), "the mode the config runs"),
    ] {
        assert_eq!(
            answer_jsonld(&fluree, ledger_id, &entailment_query(extra))
                .await
                .expect(what),
            json!(["Alice"]),
            "{what}"
        );
    }

    for (extra, needle, what) in [
        (
            json!({"reasoning": "datalog"}),
            "so a query cannot turn on 'datalog'.",
            "a mode the config leaves out",
        ),
        (
            json!({"opts": {"reasoning": "owl2rl"}}),
            "so a query cannot turn on 'owl2rl'.",
            "the same, from opts",
        ),
        (
            json!({"reasoning": ["rdfs", "datalog"]}),
            "so a query cannot turn on 'datalog'.",
            "beside a mode the config runs, only the other one is named",
        ),
        (
            json!({"reasoning": ["owl2ql", "datalog"]}),
            "so a query cannot turn on 'owl2ql' and 'datalog'.",
            "two",
        ),
        (
            json!({"reasoning": "none"}),
            "so a query cannot turn reasoning off (\"none\")",
            "none",
        ),
    ] {
        let result = answer_jsonld(&fluree, ledger_id, &entailment_query(extra)).await;
        assert_refused(result, needle, what);
    }
    assert_refused(
        answer_jsonld(
            &fluree,
            ledger_id,
            &entailment_query(json!({"reasoning": "datalog"})),
        )
        .await,
        "(f:reasoningModes rdfs, under an f:overrideControl",
        "the refusal names what the config runs",
    );
}

/// SPARQL twin: the reasoning pragma is the request.
#[tokio::test]
async fn a_reasoning_mode_the_config_does_not_run_is_refused_sparql() {
    let ledger_id = "it/config-reasoning-refuse-mode-sparql:main";
    let fluree = seed_reasoning_defaults_with(
        ledger_id,
        "<urn:config:reasoning> f:reasoningModes f:rdfs .",
        REASONING_OVERRIDE_NONE,
    )
    .await;

    assert_eq!(
        answer_sparql(&fluree, ledger_id, "")
            .await
            .expect("no pragma"),
        1
    );
    assert_eq!(
        answer_sparql(&fluree, ledger_id, "# PRAGMA reasoning: rdfs\n")
            .await
            .expect("rdfs"),
        1
    );
    assert_refused(
        answer_sparql(&fluree, ledger_id, "# PRAGMA reasoning: datalog\n").await,
        "so a query cannot turn on 'datalog'.",
        "SPARQL datalog",
    );
    assert_refused(
        answer_sparql(&fluree, ledger_id, "# PRAGMA reasoning: none\n").await,
        "so a query cannot turn reasoning off (\"none\")",
        "SPARQL none",
    );
}

/// The connection path (`from`), a multi-ledger dataset, a streaming plan and
/// an explanation of a derived fact all prepare through the same gate.
#[tokio::test]
async fn every_query_surface_refuses_a_mode_the_config_does_not_run() {
    let ledger_id = "it/config-reasoning-refuse-surfaces:main";
    let fluree = seed_reasoning_defaults_with(
        ledger_id,
        "<urn:config:reasoning> f:reasoningModes f:rdfs .",
        REASONING_OVERRIDE_NONE,
    )
    .await;
    let other_id = "it/config-reasoning-refuse-surfaces-other:main";
    let other = genesis_ledger(&fluree, other_id).await;
    fluree
        .insert(
            other,
            &json!({"@context": {"ex": "http://example.org/"}, "@id": "ex:x", "ex:p": 1}),
        )
        .await
        .expect("seed other ledger");
    let needle = "so a query cannot turn on 'datalog'.";

    let connection = entailment_query(json!({"from": ledger_id, "reasoning": "datalog"}));
    assert_refused(
        fluree.query_connection(&connection).await,
        needle,
        "connection path",
    );

    let dataset = entailment_query(json!({"from": [ledger_id, other_id], "reasoning": "datalog"}));
    assert_refused(fluree.query_connection(&dataset).await, needle, "dataset");
    // Control: the same dataset without the mode answers with config's rdfs.
    let plain_dataset = entailment_query(json!({"from": [ledger_id, other_id]}));
    let ledger_state = fluree.ledger(ledger_id).await.expect("load ledger");
    assert_eq!(
        fluree
            .query_connection(&plain_dataset)
            .await
            .expect("dataset without a mode")
            .to_jsonld(&ledger_state.snapshot)
            .expect("to_jsonld"),
        json!(["Alice"])
    );

    let db = fluree_db_api::GraphDb::from_ledger_state(&ledger_state);
    let stream =
        fluree_db_api::OwnedStreamQuery::JsonLd(entailment_query(json!({"reasoning": "datalog"})));
    assert_refused(
        fluree.plan_stream_query(&db, &stream).await.map(|_| ()),
        needle,
        "streaming",
    );

    let explain = json!({
        "@context": {"ex": "http://example.org/"},
        "reasoning": "datalog",
        "explain": {"@id": "ex:alice", "ex:name": "Alice"}
    });
    assert_refused(
        fluree.explain_derived(&db, &explain).await.map(|_| ()),
        needle,
        "explain",
    );
}

/// Config runs rdfs and datalog and lets no request change them. Rules or
/// axioms a query brings would be replaced by the config's reasoning, so the
/// query is refused rather than answered without them.
#[tokio::test]
async fn query_time_rules_and_ontology_under_a_config_that_sets_reasoning_are_refused() {
    let ledger_id = "it/config-reasoning-refuse-rules:main";
    let fluree = seed_reasoning_defaults_with(
        ledger_id,
        "<urn:config:reasoning> f:reasoningModes f:rdfs, f:datalog .",
        REASONING_OVERRIDE_NONE,
    )
    .await;

    let rules = json!({"rules": [{
        "@context": {"ex": "http://example.org/"},
        "where": {"@id": "?s", "ex:childName": "?n"},
        "insert": {"@id": "?s", "ex:label": "?n"}
    }]});
    assert_refused(
        answer_jsonld(&fluree, ledger_id, &entailment_query(rules)).await,
        "so a query cannot add query-time rules.",
        "query-time rules",
    );

    let ontology = json!({
        "reasoning": "rdfs",
        "ontology": {
            "@context": {
                "ex": "http://example.org/",
                "rdfs": "http://www.w3.org/2000/01/rdf-schema#"
            },
            "@id": "ex:nickname",
            "rdfs:subPropertyOf": {"@id": "ex:name"}
        }
    });
    assert_refused(
        answer_jsonld(&fluree, ledger_id, &entailment_query(ontology)).await,
        "so a query cannot add an inline ontology.",
        "inline ontology",
    );

    assert_eq!(
        answer_jsonld(
            &fluree,
            ledger_id,
            &entailment_query(json!({"reasoning": ["rdfs", "datalog"]}))
        )
        .await
        .expect("the modes the config runs"),
        json!(["Alice"])
    );
}

/// Config sets rdfs as a default a query may override. A query that brings
/// an inline ontology and no `"reasoning"` key runs the default's rdfs over
/// its axioms. The default's modes replace the query's empty selection; they
/// used to replace its ontology too, so a query reading what the axioms
/// entail came back empty.
#[tokio::test]
async fn an_inline_ontology_holds_under_a_configured_default_mode() {
    let ledger_id = "it/config-reasoning-default-ontology:main";
    let fluree = seed_reasoning_defaults_with(
        ledger_id,
        "<urn:config:reasoning> f:reasoningModes f:rdfs .",
        "",
    )
    .await;
    // Only the inline ontology relates `ex:childName` to `ex:label`.
    let label_query = |extra: serde_json::Value| {
        let mut query = json!({
            "@context": {"ex": "http://example.org/"},
            "select": "?v",
            "where": {"@id": "ex:alice", "ex:label": "?v"}
        });
        for (key, value) in extra.as_object().expect("an object") {
            query[key] = value.clone();
        }
        query
    };
    let ontology = json!({
        "@context": {
            "ex": "http://example.org/",
            "rdfs": "http://www.w3.org/2000/01/rdf-schema#"
        },
        "@id": "ex:childName",
        "rdfs:subPropertyOf": {"@id": "ex:label"}
    });

    // Controls: the config's default runs (its own schema entails `ex:name`),
    // nothing entails `ex:label` without the ontology, and the ontology
    // entails it when the query names the mode itself.
    assert_eq!(
        answer_jsonld(&fluree, ledger_id, &entailment_query(json!({})))
            .await
            .expect("the config's default"),
        json!(["Alice"])
    );
    assert_eq!(
        answer_jsonld(&fluree, ledger_id, &label_query(json!({})))
            .await
            .expect("no ontology"),
        json!([])
    );
    assert_eq!(
        answer_jsonld(
            &fluree,
            ledger_id,
            &label_query(json!({"reasoning": "rdfs", "ontology": ontology.clone()}))
        )
        .await
        .expect("the ontology under the query's own mode"),
        json!(["Alice"])
    );

    for (extra, what) in [
        (json!({"ontology": ontology.clone()}), "top level"),
        (json!({"opts": {"ontology": ontology.clone()}}), "in opts"),
    ] {
        assert_eq!(
            answer_jsonld(&fluree, ledger_id, &label_query(extra.clone()))
                .await
                .expect(what),
            json!(["Alice"]),
            "view, ontology {what}"
        );
        let mut connection = label_query(extra);
        connection["from"] = json!(ledger_id);
        let ledger_state = fluree.ledger(ledger_id).await.expect("load ledger");
        assert_eq!(
            fluree
                .query_connection(&connection)
                .await
                .expect(what)
                .to_jsonld(&ledger_state.snapshot)
                .expect("to_jsonld"),
            json!(["Alice"]),
            "connection, ontology {what}"
        );
    }
}

/// Under an application's default reasoning wrapper whose modes carry an
/// ontology, a query's inline ontology replaces it, with the wrapper's modes
/// or the query's own; a query that brings none runs the wrapper's.
#[tokio::test]
async fn a_querys_ontology_replaces_the_default_wrappers() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "it/wrapper-ontology:main";
    let ledger = genesis_ledger(&fluree, ledger_id).await;
    fluree
        .insert(
            ledger,
            &json!({
                "@context": {"ex": "http://example.org/"},
                "@id": "ex:alice",
                "ex:childName": "Al"
            }),
        )
        .await
        .expect("seed");
    let sub_property = |of: &str| {
        json!({
            "@context": {
                "ex": "http://example.org/",
                "rdfs": "http://www.w3.org/2000/01/rdf-schema#"
            },
            "@id": "ex:childName",
            "rdfs:subPropertyOf": {"@id": of}
        })
    };
    let mut modes = fluree_db_query::ir::reasoning::ReasoningModes::rdfs();
    modes.ontology = Some(sub_property("ex:wrapped"));
    let values = |property: &'static str, extra: serde_json::Value| {
        let (fluree, modes) = (&fluree, modes.clone());
        async move {
            let mut query = json!({
                "@context": {"ex": "http://example.org/"},
                "select": "?v",
                "where": {"@id": "ex:alice", property: "?v"}
            });
            for (key, value) in extra.as_object().expect("an object") {
                query[key] = value.clone();
            }
            let default = fluree_db_api::ReasoningModePrecedence::DefaultUnlessQueryOverrides;
            answer_caller_wrapped(fluree, ledger_id, modes, default, None, &query)
                .await
                .expect("query")
        }
    };

    assert_eq!(values("ex:wrapped", json!({})).await, json!(["Al"]));
    for extra in [
        json!({"ontology": sub_property("ex:asked")}),
        json!({"reasoning": "rdfs", "ontology": sub_property("ex:asked")}),
    ] {
        assert_eq!(values("ex:asked", extra.clone()).await, json!(["Al"]));
        assert_eq!(
            values("ex:wrapped", extra.clone()).await,
            json!([]),
            "{extra}"
        );
    }
}

/// `f:datalogEnabled false` under `f:OverrideNone`: datalog the query asks
/// for, by name or with rules, is refused; datalog a reasoning default turns
/// on is switched off without a word, as before.
#[tokio::test]
async fn datalog_the_config_turns_off_is_refused_when_the_query_asks_for_it() {
    let ledger_id = "it/config-datalog-refuse:main";
    let fluree = seed_reasoning_defaults_with(
        ledger_id,
        // A default, which a request may override: it turns datalog on for
        // a query that asks for nothing, and the datalog group turns it off.
        "<urn:config:reasoning> f:reasoningModes f:rdfs, f:datalog .",
        r"
            <urn:config:main> f:datalogDefaults <urn:config:datalog> .
            <urn:config:datalog> f:datalogEnabled false .
            <urn:config:datalog> f:overrideControl f:OverrideNone .",
    )
    .await;

    for (extra, what) in [
        (json!({}), "datalog from a reasoning default"),
        (json!({"reasoning": "rdfs"}), "a mode the config allows"),
    ] {
        assert_eq!(
            answer_jsonld(&fluree, ledger_id, &entailment_query(extra))
                .await
                .expect(what),
            json!(["Alice"]),
            "{what}"
        );
    }

    let needle = "does not allow a query to turn on reasoning mode 'datalog'";
    assert_refused(
        answer_jsonld(
            &fluree,
            ledger_id,
            &entailment_query(json!({"reasoning": ["rdfs", "datalog"]})),
        )
        .await,
        needle,
        "datalog by name",
    );
    let rules = json!({"rules": [{
        "@context": {"ex": "http://example.org/"},
        "where": {"@id": "?s", "ex:childName": "?n"},
        "insert": {"@id": "?s", "ex:label": "?n"}
    }]});
    assert_refused(
        answer_jsonld(&fluree, ledger_id, &entailment_query(rules)).await,
        "'datalog' (query-time rules turn it on)",
        "datalog by rules",
    );
    assert_refused(
        answer_sparql(&fluree, ledger_id, "# PRAGMA reasoning: datalog\n").await,
        needle,
        "SPARQL datalog",
    );
}

/// A view of `ledger_id` under the caller's own reasoning wrapper of `modes`
/// at `precedence` (not the ledger's config), policy-wrapped first under
/// `policy`.
async fn caller_wrapped_view(
    fluree: &fluree_db_api::Fluree,
    ledger_id: &str,
    modes: fluree_db_query::ir::reasoning::ReasoningModes,
    precedence: fluree_db_api::ReasoningModePrecedence,
    policy: Option<&GovernanceOptions>,
) -> (fluree_db_api::GraphDb, fluree_db_api::LedgerState) {
    let ledger_state = fluree.ledger(ledger_id).await.expect("load ledger");
    let mut db = fluree_db_api::GraphDb::from_ledger_state(&ledger_state);
    if let Some(policy) = policy {
        db = fluree.wrap_policy(db, policy).await.expect("wrap policy");
        assert!(!db.is_root(), "a non-root view policy");
    }
    (
        db.with_reasoning_precedence(modes, precedence),
        ledger_state,
    )
}

/// JSON-LD under the caller's own reasoning wrapper (see
/// [`caller_wrapped_view`]).
async fn answer_caller_wrapped(
    fluree: &fluree_db_api::Fluree,
    ledger_id: &str,
    modes: fluree_db_query::ir::reasoning::ReasoningModes,
    precedence: fluree_db_api::ReasoningModePrecedence,
    policy: Option<&GovernanceOptions>,
    query: &serde_json::Value,
) -> Result<serde_json::Value, fluree_db_api::ApiError> {
    let (db, ledger_state) =
        caller_wrapped_view(fluree, ledger_id, modes, precedence, policy).await;
    let result = fluree.query(&db, query).await?;
    Ok(result.to_jsonld(&ledger_state.snapshot).expect("to_jsonld"))
}

/// JSON-LD under the caller's own `Force` wrapper.
async fn answer_caller_forced(
    fluree: &fluree_db_api::Fluree,
    ledger_id: &str,
    modes: fluree_db_query::ir::reasoning::ReasoningModes,
    policy: Option<&GovernanceOptions>,
    query: &serde_json::Value,
) -> Result<serde_json::Value, fluree_db_api::ApiError> {
    let force = fluree_db_api::ReasoningModePrecedence::Force;
    answer_caller_wrapped(fluree, ledger_id, modes, force, policy, query).await
}

/// A 400 that says the caller's `Force` wrapper refused `asked`.
#[track_caller]
fn assert_caller_forced<T: std::fmt::Debug>(
    result: Result<T, fluree_db_api::ApiError>,
    asked: &str,
    what: &str,
) {
    let err = result.expect_err(what);
    assert_eq!(err.status_code(), 400, "{what}: {err}");
    assert_eq!(
        err.error_type(),
        "err:query/ReasoningRefused",
        "{what}: {err}"
    );
    let msg = err.to_string();
    assert!(
        msg.contains(CALLER_FORCED) && msg.contains(asked),
        "{what}: {msg}"
    );
}

/// SPARQL under the caller's own `Force` wrapper: the number of rows.
async fn sparql_caller_forced(
    fluree: &fluree_db_api::Fluree,
    ledger_id: &str,
    modes: fluree_db_query::ir::reasoning::ReasoningModes,
    prologue: &str,
) -> Result<usize, fluree_db_api::ApiError> {
    let sparql = format!(
        "{prologue}PREFIX ex: <http://example.org/>
         SELECT ?v WHERE {{ ex:alice ex:name ?v }}"
    );
    let force = fluree_db_api::ReasoningModePrecedence::Force;
    let (db, ledger_state) = caller_wrapped_view(fluree, ledger_id, modes, force, None).await;
    let result = fluree.query(&db, &sparql).await?;
    let json = result
        .to_sparql_json(&ledger_state.snapshot)
        .expect("to_sparql_json");
    Ok(support::normalize_sparql_bindings(&json).len())
}

/// A rule deriving `ex:label` from `ex:childName`.
fn label_rule() -> serde_json::Value {
    json!({
        "@context": {"ex": "http://example.org/"},
        "where": {"@id": "?s", "ex:childName": "?n"},
        "insert": {"@id": "?s", "ex:label": "?n"}
    })
}

/// What the caller's own `Force` refusal says: the application serving the
/// request fixed its reasoning, not the ledger's config.
const CALLER_FORCED: &str = "the reasoning for this request is fixed by the application serving it";

/// A caller's own `Force` wrapper is not the ledger's config: it keeps its
/// documented behavior and overrides the query's modes without a word,
/// `"none"` and a mode it does not run alike, on JSON-LD and SPARQL.
#[tokio::test]
async fn a_callers_force_wrapper_still_ignores_the_querys_modes() {
    use fluree_db_query::ir::reasoning::ReasoningModes;

    let ledger_id = "it/config-reasoning-caller-force:main";
    let fluree = seed_reasoning_defaults_with(
        ledger_id,
        "<urn:config:reasoning> f:reasoningModes f:rdfs .",
        REASONING_OVERRIDE_NONE,
    )
    .await;
    for reasoning in ["none", "datalog"] {
        assert_eq!(
            answer_caller_forced(
                &fluree,
                ledger_id,
                ReasoningModes::rdfs(),
                None,
                &entailment_query(json!({"reasoning": reasoning}))
            )
            .await
            .unwrap_or_else(|e| panic!("{reasoning}: {e}")),
            json!(["Alice"]),
            "{reasoning}: the caller's forced rdfs runs"
        );
        assert_eq!(
            sparql_caller_forced(
                &fluree,
                ledger_id,
                ReasoningModes::rdfs(),
                &format!("# PRAGMA reasoning: {reasoning}\n")
            )
            .await
            .unwrap_or_else(|e| panic!("SPARQL {reasoning}: {e}")),
            1,
            "SPARQL {reasoning}: the caller's forced rdfs runs"
        );
    }

    // Nor is a mode the query names held against it by the config: where
    // `f:datalogEnabled false` switches the wrapper's datalog off, a query
    // naming datalog is not refused for asking, since its modes do not count.
    let datalog_off = "it/config-reasoning-caller-force-datalog-off:main";
    let fluree = seed_reasoning_defaults_with(
        datalog_off,
        "<urn:config:reasoning> f:reasoningModes f:rdfs .",
        r"
            <urn:config:main> f:datalogDefaults <urn:config:datalog> .
            <urn:config:datalog> f:datalogEnabled false .
            <urn:config:datalog> f:overrideControl f:OverrideNone .",
    )
    .await;
    assert_eq!(
        answer_caller_forced(
            &fluree,
            datalog_off,
            ReasoningModes::rdfs().with_datalog(),
            None,
            &entailment_query(json!({"reasoning": "datalog"}))
        )
        .await
        .expect("the caller's forced modes, datalog switched off by the config"),
        json!(["Alice"])
    );
}

/// Under a caller's own `Force` wrapper, what a query brings besides modes
/// (query-time `rules`, a `rulesFrom`, an inline `ontology`) is refused
/// rather than dropped: dropped, a query reading what they derive came back
/// as if they had derived nothing. It does not matter whether the forced
/// modes run datalog. The refusal is the caller's, not the config's.
#[tokio::test]
async fn a_callers_force_wrapper_refuses_the_querys_rules_rules_from_and_ontology() {
    use fluree_db_query::ir::reasoning::ReasoningModes;

    let ledger_id = "it/config-reasoning-caller-force-refuse:main";
    let fluree = seed_reasoning_defaults_with(
        ledger_id,
        "<urn:config:reasoning> f:reasoningModes f:rdfs .",
        "",
    )
    .await;
    let rules_from = "it/config-reasoning-caller-force-rules:main#http://example.org/rules";
    for forced in [
        ReasoningModes::rdfs(),
        ReasoningModes::default().with_datalog(),
    ] {
        let names = forced.mode_names();
        for (extra, asked) in [
            (
                json!({"rules": [label_rule()]}),
                "so a query cannot add query-time rules.",
            ),
            (
                json!({"rulesFrom": rules_from}),
                "so a query cannot name its own rules with rulesFrom.",
            ),
            (
                json!({"reasoning": "rdfs", "ontology": {
                    "@context": {
                        "ex": "http://example.org/",
                        "rdfs": "http://www.w3.org/2000/01/rdf-schema#"
                    },
                    "@id": "ex:nickname",
                    "rdfs:subPropertyOf": {"@id": "ex:name"}
                }}),
                "so a query cannot add an inline ontology.",
            ),
        ] {
            let what = format!("{names:?}: {asked}");
            let result = answer_caller_forced(
                &fluree,
                ledger_id,
                forced.clone(),
                None,
                &entailment_query(extra),
            )
            .await;
            assert_caller_forced(result, asked, &what);
        }
        let result = sparql_caller_forced(
            &fluree,
            ledger_id,
            forced.clone(),
            &format!("# PRAGMA rules-from: {rules_from}\n"),
        )
        .await;
        assert_caller_forced(
            result,
            "so a query cannot name its own rules with rulesFrom.",
            &format!("{names:?}: SPARQL rules-from"),
        );
    }
}

/// The rules a caller's own wrapper brings are the caller's to bring, not
/// query-time rules: they run on a view under a policy and where the ledger's
/// config denies query-time rules to the request, which a query's own rules
/// may not. They used to be refused there as if the query had sent them.
#[tokio::test]
async fn a_callers_wrapper_runs_its_own_rules() {
    use fluree_db_api::ReasoningModePrecedence;
    use fluree_db_query::ir::reasoning::ReasoningModes;

    let ledger_id = "it/config-reasoning-caller-wrapper-rules:main";
    let fluree = seed_reasoning_defaults_with(
        ledger_id,
        "<urn:config:reasoning> f:reasoningModes f:rdfs .",
        r"
            <urn:config:main> f:datalogDefaults <urn:config:datalog> .
            <urn:config:datalog> f:allowQueryTimeRules false .
            <urn:config:datalog> f:overrideControl f:OverrideNone .",
    )
    .await;
    let policy = GovernanceOptions {
        policy: Some(json!([{"f:action": "f:view", "f:allow": true}])),
        default_allow: Some(true),
        ..Default::default()
    };
    let label = json!({
        "@context": {"ex": "http://example.org/"},
        "select": "?v",
        "where": {"@id": "ex:alice", "ex:label": "?v"}
    });
    let wrapper = ReasoningModes::default().with_rules(vec![label_rule()]);
    for precedence in [
        ReasoningModePrecedence::Force,
        ReasoningModePrecedence::DefaultUnlessQueryOverrides,
    ] {
        for (policy, what) in [
            (None, "config denies query-time rules"),
            (Some(&policy), "and a view policy"),
        ] {
            let what = format!("{precedence:?}, {what}");
            assert_eq!(
                answer_caller_wrapped(
                    &fluree,
                    ledger_id,
                    wrapper.clone(),
                    precedence,
                    policy,
                    &label
                )
                .await
                .unwrap_or_else(|e| panic!("{what}: {e}")),
                json!(["Alice"]),
                "{what}: the wrapper's rule runs"
            );
        }
    }

    // The query's own rules are still refused there, the wrapper's beside them
    // or not.
    let mut own = label.clone();
    own["rules"] = json!([label_rule()]);
    let err = answer_caller_wrapped(
        &fluree,
        ledger_id,
        wrapper,
        ReasoningModePrecedence::DefaultUnlessQueryOverrides,
        Some(&policy),
        &own,
    )
    .await
    .expect_err("a restricted caller's own rules");
    assert_eq!(err.status_code(), 400, "{err}");
    assert!(
        err.to_string()
            .contains("does not allow query-time datalog rules for this request"),
        "{err}"
    );
}

/// A restricted caller's own rules under a `Force` wrapper are refused, not
/// dropped by the wrapper before the policy gate could see them.
#[tokio::test]
async fn a_restricted_callers_rules_under_a_force_wrapper_are_refused() {
    use fluree_db_query::ir::reasoning::ReasoningModes;

    let ledger_id = "it/config-reasoning-caller-force-policy:main";
    let fluree = seed_reasoning_defaults_with(
        ledger_id,
        "<urn:config:reasoning> f:reasoningModes f:rdfs .",
        "",
    )
    .await;
    let policy = GovernanceOptions {
        policy: Some(json!([{"f:action": "f:view", "f:allow": true}])),
        default_allow: Some(true),
        ..Default::default()
    };
    let query = json!({
        "@context": {"ex": "http://example.org/"},
        "select": "?v",
        "where": {"@id": "ex:alice", "ex:label": "?v"},
        "rules": [label_rule()]
    });
    for forced in [
        ReasoningModes::rdfs(),
        ReasoningModes::default().with_datalog(),
    ] {
        let what = format!("{:?}: refused, not dropped", forced.mode_names());
        assert_caller_forced(
            answer_caller_forced(&fluree, ledger_id, forced, Some(&policy), &query).await,
            "so a query cannot add query-time rules.",
            &what,
        );
    }
}

// =============================================================================
// Documented config recipes and examples
// =============================================================================

/// The enable recipes (`docs/ledger-config/writing-config.md#enabling-shacl`):
/// one attaches `f:shaclDefaults` to the ledger's existing config subject, the
/// other writes the conventional one when there is none. Either way the shapes
/// the ledger holds are enforced after it, under one `f:LedgerConfig` subject.
#[cfg(feature = "shacl")]
#[tokio::test]
async fn enable_recipe_enables_shacl_with_or_without_an_existing_config() {
    for existing in [true, false] {
        let fluree = FlureeBuilder::memory().build_memory();
        let ledger_id = format!("it/enable-recipe-{existing}:main");
        let mut ledger = fluree
            .insert(
                genesis_ledger(&fluree, &ledger_id).await,
                &person_name_shape(),
            )
            .await
            .expect("shape insert")
            .ledger;
        if existing {
            ledger = fluree
                .insert(
                    ledger,
                    &json!({
                        "@context": {"f": "https://ns.flur.ee/db#"},
                        "@id": "urn:config:existing",
                        "@type": "f:LedgerConfig",
                        "@graph": "config",
                        "f:policyDefaults": {"f:defaultAllow": true}
                    }),
                )
                .await
                .expect("existing config")
                .ledger;
        }
        let cfg = config_graph_iri(&ledger_id);
        let recipe = if existing {
            format!(
                "PREFIX f: <https://ns.flur.ee/db#>
                 INSERT {{
                   GRAPH <{cfg}> {{
                     ?c f:shaclDefaults <urn:fluree:{ledger_id}:config:shacl> .
                     <urn:fluree:{ledger_id}:config:shacl> f:shaclEnabled true .
                   }}
                 }}
                 WHERE {{
                   GRAPH <{cfg}> {{ ?c a f:LedgerConfig }}
                 }}"
            )
        } else {
            format!(
                "PREFIX f: <https://ns.flur.ee/db#>
                 INSERT DATA {{
                   GRAPH <{cfg}> {{
                     <urn:fluree:{ledger_id}:config:ledger> a f:LedgerConfig ;
                       f:shaclDefaults <urn:fluree:{ledger_id}:config:shacl> .
                     <urn:fluree:{ledger_id}:config:shacl> f:shaclEnabled true .
                   }}
                 }}"
            )
        };
        let ledger = sparql_update(&fluree, ledger, &recipe)
            .await
            .unwrap_or_else(|e| panic!("existing={existing}: the enable recipe commits: {e}"))
            .ledger;

        let err = fluree
            .insert(
                ledger,
                &json!({"@context": {"ex": "http://example.org/"}, "@id": "ex:alice", "@type": "ex:Person"}),
            )
            .await
            .expect_err("SHACL is enabled");
        assert!(
            matches!(
                err,
                fluree_db_api::ApiError::Transact(
                    fluree_db_transact::TransactError::ShaclViolation(_)
                )
            ),
            "existing={existing}: {err:?}"
        );
        assert!(
            config_diagnostic_codes(&fluree, &ledger_id)
                .await
                .is_empty(),
            "existing={existing}: one config subject, SHACL configured"
        );
    }
}

/// Examples in `docs/ledger-config/writing-config.md` and
/// `docs/concepts/reasoning.md`: the JSON-LD named-graph form, the
/// `"graph": "config"` insert, and an update whose `graph` key scopes its
/// WHERE clause and templates to the config graph.
#[tokio::test]
async fn documented_json_ld_config_forms_write_the_config_graph() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "it/config-doc-forms:main";
    let ledger = fluree
        .insert(
            genesis_ledger(&fluree, ledger_id).await,
            &json!({
                "@context": { "f": "https://ns.flur.ee/db#" },
                "@id": config_graph_iri(ledger_id),
                "@graph": [
                    {
                        "@id": format!("urn:fluree:{ledger_id}:config:ledger"),
                        "@type": "f:LedgerConfig",
                        "f:shaclDefaults": { "f:shaclEnabled": false }
                    }
                ]
            }),
        )
        .await
        .expect("named-graph form")
        .ledger;
    let ledger = fluree
        .update(
            ledger,
            &json!({
                "@context": {"f": "https://ns.flur.ee/db#"},
                "graph": "config",
                "insert": {
                    "@id": format!("urn:fluree:{ledger_id}:config:ledger"),
                    "f:reasoningDefaults": {
                        "f:reasoningModes": {"@id": "f:RDFS"},
                        "f:overrideControl": {"@id": "f:OverrideAll"}
                    }
                }
            }),
        )
        .await
        .expect("the reasoning.md insert")
        .ledger;
    fluree
        .update(
            ledger,
            &json!({
                "@context": { "f": "https://ns.flur.ee/db#" },
                "graph": "config",
                "where": {
                    "@id": format!("urn:fluree:{ledger_id}:config:ledger"),
                    "f:shaclDefaults": "?group"
                },
                "delete": { "@id": "?group", "f:shaclEnabled": false },
                "insert": { "@id": "?group", "f:shaclEnabled": true }
            }),
        )
        .await
        .expect("the graph-key update");

    let view = fluree.db(ledger_id).await.unwrap();
    let config = view.ledger_config().expect("config read");
    assert_eq!(
        config.shacl.as_ref().and_then(|s| s.enabled),
        Some(true),
        "the update flipped the setting in the config graph"
    );
    assert!(
        config
            .reasoning
            .as_ref()
            .and_then(|r| r.modes.as_ref())
            .is_some_and(|m| !m.is_empty()),
        "the reasoning defaults landed in the config graph"
    );
}

/// The verification query in `docs/indexing-and-search/fulltext.md`: a
/// node-level `@graph` in `where` scopes the pattern to the config graph.
#[tokio::test]
async fn fulltext_doc_verification_query_reads_the_config_graph() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "it/fulltext-doc:main";
    let cfg = config_graph_iri(ledger_id);
    let ledger = fluree
        .insert(
            genesis_ledger(&fluree, ledger_id).await,
            &json!({
                "@context": { "f": "https://ns.flur.ee/db#", "ex": "http://example.org/" },
                "@graph": [
                    {
                        "@id": format!("urn:fluree:{ledger_id}:config:ledger"),
                        "@type": "f:LedgerConfig",
                        "@graph": cfg,
                        "f:fullTextDefaults": {
                            "@type": "f:FullTextDefaults",
                            "f:defaultLanguage": "en",
                            "f:property": [
                                { "@type": "f:FullTextProperty", "f:target": { "@id": "ex:title" } }
                            ]
                        }
                    }
                ]
            }),
        )
        .await
        .expect("the fulltext.md config")
        .ledger;
    let rows = fluree
        .query_connection(&json!({
            "@context": { "f": "https://ns.flur.ee/db#" },
            "from": ledger_id,
            "from-named": [cfg],
            "where": [{ "@graph": cfg, "@id": "?cfg", "f:fullTextDefaults": "?defaults" }],
            "select": ["?cfg", "?defaults"]
        }))
        .await
        .expect("query")
        .to_jsonld(&ledger.snapshot)
        .expect("jsonld");
    assert_eq!(
        rows.as_array().map(Vec::len),
        Some(1),
        "the config row: {rows}"
    );
}

/// The config switching uniqueness on.
fn uniqueness_on() -> serde_json::Value {
    json!({
        "@context": {"f": "https://ns.flur.ee/db#"},
        "@id": "urn:config:main",
        "@type": "f:LedgerConfig",
        "@graph": "config",
        "f:transactDefaults": {"@id": "urn:config:transact", "f:uniqueEnabled": true}
    })
}

/// `ex:email` unique, and `subject`'s email `a@x`.
fn unique_email(subject: &str) -> serde_json::Value {
    json!({
        "@context": {"ex": "http://example.org/", "f": "https://ns.flur.ee/db#"},
        "@graph": [
            {"@id": "ex:email", "f:enforceUnique": true},
            {"@id": subject, "ex:email": "a@x"}
        ]
    })
}

/// What `ledger_id`'s config says of uniqueness.
async fn unique_enabled(fluree: &fluree_db_api::Fluree, ledger_id: &str) -> Option<bool> {
    fluree
        .db(ledger_id)
        .await
        .unwrap()
        .ledger_config()
        .and_then(|c| c.transact.as_ref())
        .and_then(|t| t.unique_enabled)
}

/// TriG setting uniqueness to `on` in the graph `graph`.
fn uniqueness_in(graph: &str, on: bool) -> String {
    format!(
        "@prefix f: <https://ns.flur.ee/db#> .
         GRAPH <{graph}> {{
             <urn:config:main> a f:LedgerConfig ;
                 f:transactDefaults <urn:config:transact> .
             <urn:config:transact> f:uniqueEnabled {on} .
         }}"
    )
}

/// A branch of a ledger never indexed reads its source's config, before and
/// after the branch is indexed. Replayed from genesis, the source's config
/// commits name the source's config graph, which is the branch's config graph
/// too (#2069).
#[tokio::test]
async fn a_branch_of_an_unindexed_ledger_applies_its_config() {
    let fluree = FlureeBuilder::memory().build_memory();
    let name = "it-config-unindexed-branch";
    let main = fluree.create_ledger(name).await.unwrap();
    let main = fluree.insert(main, &uniqueness_on()).await.unwrap().ledger;
    fluree.insert(main, &unique_email("ex:u1")).await.unwrap();
    fluree.create_branch(name, "dev", None, None).await.unwrap();
    let dev = format!("{name}:dev");
    for indexed in [false, true] {
        if indexed {
            support::rebuild_and_publish_index(&fluree, &dev).await;
            fluree.disconnect_ledger(&dev).await;
        }
        assert_eq!(unique_enabled(&fluree, &dev).await, Some(true), "{indexed}");
        let ledger = fluree.ledger(&dev).await.unwrap();
        fluree
            .insert(ledger, &unique_email("ex:u2"))
            .await
            .expect_err("a second a@x on the branch");
    }
}

/// A copy under another name reads its source's config, restored with the
/// source's index or without: the source's config commits name the source's
/// config graph, which is the copy's too (#2179). The copy changes its config
/// under its own config graph IRI.
#[tokio::test]
async fn a_copy_under_another_name_applies_its_sources_config() {
    for with_index in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let fluree = FlureeBuilder::file(dir.path().to_string_lossy().to_string())
            .without_indexing()
            .build()
            .unwrap();
        let source = "it/config-source:main";
        let ledger = fluree.create_ledger("it/config-source").await.unwrap();
        let ledger = fluree
            .insert(ledger, &uniqueness_on())
            .await
            .unwrap()
            .ledger;
        fluree.insert(ledger, &unique_email("ex:u1")).await.unwrap();
        if with_index {
            fluree
                .reindex(source, fluree_db_api::ReindexOptions::default())
                .await
                .unwrap();
        }
        let mut archive = Vec::new();
        fluree
            .archive_ledger(source, with_index, &mut archive)
            .await
            .unwrap();
        let copy = fluree
            .restore_ledger("it/config-copy", &mut archive.as_slice())
            .await
            .unwrap()
            .ledger_id;

        assert_eq!(
            unique_enabled(&fluree, &copy).await,
            Some(true),
            "{with_index}"
        );
        let ledger = fluree.ledger(&copy).await.unwrap();
        fluree
            .insert(ledger, &unique_email("ex:u2"))
            .await
            .expect_err("a second a@x on the copy");

        fluree
            .graph(&copy)
            .transact()
            .upsert_turtle(&uniqueness_in(&config_graph_iri(&copy), false))
            .commit()
            .await
            .unwrap();
        assert_eq!(
            unique_enabled(&fluree, &copy).await,
            Some(false),
            "{with_index}"
        );
    }
}

/// A merge carrying config written under two config graph IRIs, a branch's
/// own and its parent's, commits it under one: the grandchild reads both
/// settings, also reloaded from its commits.
#[tokio::test]
async fn a_merge_of_config_under_two_config_graph_iris_commits_one() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_string_lossy().to_string();
    let fluree = FlureeBuilder::file(path.clone())
        .without_indexing()
        .build()
        .unwrap();
    let name = "it-config-two-iris";
    let main_cfg = config_graph_iri(&format!("{name}:main"));
    // Main's config graph is written before the fork too: a merge is refused
    // when both sides allocated a namespace since it.
    let ledger = fluree.create_ledger(name).await.unwrap();
    let main = fluree
        .stage_owned(ledger)
        .upsert_turtle(&format!(
            "@prefix f: <https://ns.flur.ee/db#> . @prefix ex: <http://example.org/> .
             ex:seed ex:p 1 . GRAPH <{main_cfg}> {{ <urn:config:main> a f:LedgerConfig . }}"
        ))
        .execute()
        .await
        .expect("main's first config")
        .ledger;
    fluree.create_branch(name, "dev", None, None).await.unwrap();
    fluree
        .create_branch(name, "dev2", Some("dev"), None)
        .await
        .unwrap();
    let (dev, dev2) = (format!("{name}:dev"), format!("{name}:dev2"));
    fluree
        .graph(&dev)
        .transact()
        .upsert_turtle(&uniqueness_in(&config_graph_iri(&dev), true))
        .commit()
        .await
        .expect("dev's config");
    fluree
        .stage_owned(main)
        .upsert_turtle(&format!(
            "@prefix f: <https://ns.flur.ee/db#> .
             GRAPH <{main_cfg}> {{ <urn:config:main> f:shaclDefaults <urn:config:shacl> .
               <urn:config:shacl> f:shaclEnabled true . }}"
        ))
        .execute()
        .await
        .expect("main's config");
    fluree
        .merge_branch(
            name,
            "main",
            Some("dev"),
            fluree_db_api::ConflictStrategy::default(),
        )
        .await
        .expect("main merges into dev");
    let ledger = fluree.ledger(&dev2).await.unwrap();
    fluree
        .insert(
            ledger,
            &json!({"@context": {"ex": "http://example.org/"}, "@id": "ex:d2", "ex:p": 1}),
        )
        .await
        .unwrap();
    fluree
        .merge_branch(
            name,
            "dev",
            Some("dev2"),
            fluree_db_api::ConflictStrategy::default(),
        )
        .await
        .expect("dev merges into dev2");

    async fn reads_both(fluree: &fluree_db_api::Fluree, ledger_id: &str) {
        let view = fluree.db(ledger_id).await.expect("loads");
        let config = view.ledger_config();
        assert_eq!(
            config
                .and_then(|c| c.shacl.as_ref())
                .and_then(|s| s.enabled),
            Some(true)
        );
        assert_eq!(
            config
                .and_then(|c| c.transact.as_ref())
                .and_then(|t| t.unique_enabled),
            Some(true)
        );
    }
    reads_both(&fluree, &dev2).await;
    drop(fluree);
    let reloaded = FlureeBuilder::file(path)
        .without_indexing()
        .build()
        .unwrap();
    reads_both(&reloaded, &dev2).await;
}

/// A write naming the system graph IRI of another ledger, or of another branch
/// of its own, is refused (400), also wrapped as one of this ledger's graphs
/// (`L#<g>`): each branch has its own config and txn-meta graphs. A config
/// graph IRI, in TriG, JSON-LD and SPARQL, sets no config, and the refusal
/// names the branch's own; a txn-meta graph IRI registers no graph by that
/// name.
#[tokio::test]
async fn a_write_to_another_ledgers_system_graph_iri_is_refused() {
    let fluree = FlureeBuilder::memory().build_memory();
    let name = "it-config-alias";
    let main = format!("{name}:main");
    let ledger = fluree.create_ledger(name).await.unwrap();
    fluree
        .insert(ledger, &json!({"@id": "urn:seed", "urn:p": 1}))
        .await
        .unwrap();
    fluree.create_branch(name, "dev", None, None).await.unwrap();
    let dev = format!("{name}:dev");

    for (ledger_id, other) in [
        (main.as_str(), config_graph_iri("elsewhere:main")),
        (dev.as_str(), config_graph_iri(&main)),
    ] {
        let trig = fluree
            .graph(ledger_id)
            .transact()
            .upsert_turtle(&uniqueness_in(&other, true))
            .commit()
            .await
            .map(|_| ());
        let jsonld = fluree
            .graph(ledger_id)
            .transact()
            .upsert(&json!({
                "@context": {"f": "https://ns.flur.ee/db#"},
                "@id": "urn:config:main",
                "@type": "f:LedgerConfig",
                "@graph": other,
                "f:transactDefaults": {"@id": "urn:config:transact", "f:uniqueEnabled": true}
            }))
            .commit()
            .await
            .map(|_| ());
        let sparql = multi_op(
            &fluree,
            ledger_id,
            &format!(
                "PREFIX f: <https://ns.flur.ee/db#>
                 INSERT DATA {{ GRAPH <{other}> {{
                     <urn:config:main> a f:LedgerConfig ;
                         f:transactDefaults <urn:config:transact> .
                     <urn:config:transact> f:uniqueEnabled true .
                 }} }}"
            ),
        )
        .await
        .map(|_| ());
        // Wrapped as one of this ledger's graphs: `L#<g>` names the graph `<g>`.
        let wrapped = multi_op(
            &fluree,
            ledger_id,
            &format!(
                "PREFIX f: <https://ns.flur.ee/db#>
                 INSERT DATA {{ GRAPH <{ledger_id}#{other}> {{
                     <urn:config:transact> f:uniqueEnabled true .
                 }} }}"
            ),
        )
        .await
        .map(|_| ());
        for (syntax, written) in [
            ("TriG", trig),
            ("JSON-LD", jsonld),
            ("SPARQL", sparql),
            ("SPARQL, as L#<g>", wrapped),
        ] {
            let err = written.expect_err(syntax);
            assert_eq!(err.status_code(), 400, "{ledger_id} {syntax}: {err}");
            assert!(
                err.to_string().contains(&other)
                    && err.to_string().contains(&config_graph_iri(ledger_id)),
                "{ledger_id} {syntax}: {err}"
            );
        }
        assert_eq!(
            unique_enabled(&fluree, ledger_id).await,
            None,
            "{ledger_id}"
        );
        let ledger = fluree.ledger(ledger_id).await.unwrap();
        assert!(
            ledger
                .snapshot
                .graph_registry
                .iter_entries()
                .all(|(_, iri)| iri != other),
            "{ledger_id}"
        );
    }

    // Another ledger's or branch's txn-meta graph IRI, as written and wrapped:
    // no write names it, so none registers a graph under it.
    for (ledger_id, other) in [
        (
            main.as_str(),
            fluree_db_core::graph_registry::txn_meta_graph_iri("elsewhere:main"),
        ),
        (
            dev.as_str(),
            fluree_db_core::graph_registry::txn_meta_graph_iri(&main),
        ),
    ] {
        for graph in [other.clone(), format!("{ledger_id}#{other}")] {
            let err = multi_op(
                &fluree,
                ledger_id,
                &format!(
                    "PREFIX ex: <http://example.org/>
                     INSERT DATA {{ GRAPH <{graph}> {{ ex:a ex:b \"c\" }} }}"
                ),
            )
            .await
            .map(|_| ())
            .expect_err(&graph);
            assert_eq!(err.status_code(), 400, "{ledger_id} {graph}: {err}");
            assert!(
                err.to_string()
                    .contains(&format!("<{other}> is the txn-meta graph of")),
                "{ledger_id} {graph}: {err}"
            );
        }
        let ledger = fluree.ledger(ledger_id).await.unwrap();
        assert!(
            ledger
                .snapshot
                .graph_registry
                .iter_entries()
                .all(|(_, iri)| iri != other),
            "{ledger_id}"
        );
    }
}

/// An update's WHERE reads the config graph IRI of another branch as no graph,
/// though the registry reads it as the ledger's own config graph: `GRAPH <…>`
/// over it binds nothing, while the branch's own config graph IRI reads its
/// config. On main naming dev's, and on dev naming main's.
#[tokio::test]
async fn an_updates_where_reads_another_branchs_config_graph_iri_as_no_graph() {
    let fluree = FlureeBuilder::memory().build_memory();
    let name = "it-config-where";
    let main = format!("{name}:main");
    let ledger = fluree.create_ledger(name).await.unwrap();
    fluree.insert(ledger, &uniqueness_on()).await.unwrap();
    fluree.create_branch(name, "dev", None, None).await.unwrap();
    let dev = format!("{name}:dev");

    for (ledger_id, other) in [
        (&main, config_graph_iri(&dev)),
        (&dev, config_graph_iri(&main)),
    ] {
        let own = config_graph_iri(ledger_id);
        sparql_update(
            &fluree,
            fluree.ledger(ledger_id).await.unwrap(),
            &format!(
                "PREFIX f: <https://ns.flur.ee/db#> PREFIX ex: <http://example.org/>
                 INSERT {{ ex:copy ex:fromOther ?o . ex:copy ex:fromOwn ?n }}
                 WHERE {{ {{ GRAPH <{other}> {{ ?s f:uniqueEnabled ?o }} }}
                          UNION {{ GRAPH <{own}> {{ ?s f:uniqueEnabled ?n }} }} }}"
            ),
        )
        .await
        .unwrap_or_else(|e| panic!("{ledger_id}: {e}"));
        let ledger = fluree.ledger(ledger_id).await.unwrap();
        for (property, expected) in [("ex:fromOwn", json!([true])), ("ex:fromOther", json!([]))] {
            let rows = fluree
                .query_connection(&json!({
                    "@context": {"ex": "http://example.org/"},
                    "from": ledger_id,
                    "select": "?v",
                    "where": {"@id": "ex:copy", property: "?v"}
                }))
                .await
                .expect("query")
                .to_jsonld(&ledger.snapshot)
                .expect("to_jsonld");
            assert_eq!(rows, expected, "{ledger_id}: {property}");
        }
    }
}

/// On a branch of an indexed ledger, whose txn-meta slot holds its source's
/// txn-meta graph IRI until a build relabels it, an update's WHERE reads that
/// IRI as no graph: `GRAPH <…main#txn-meta>` binds nothing.
#[tokio::test]
async fn an_updates_where_reads_the_sources_txn_meta_graph_iri_as_no_graph() {
    let fluree = FlureeBuilder::memory().build_memory();
    let name = "it-txn-meta-where";
    let main = format!("{name}:main");
    let main_txn_meta = fluree_db_core::graph_registry::txn_meta_graph_iri(&main);
    let ledger = fluree.create_ledger(name).await.unwrap();
    fluree
        .insert(ledger, &json!({"@id": "urn:seed", "urn:p": 1}))
        .await
        .unwrap();
    support::rebuild_and_publish_index(&fluree, &main).await;
    fluree.create_branch(name, "dev", None, None).await.unwrap();
    let dev = format!("{name}:dev");
    let ledger = fluree.ledger(&dev).await.unwrap();
    assert_eq!(
        ledger
            .snapshot
            .graph_registry
            .iri_for_graph_id(fluree_db_core::graph_registry::TXN_META_GRAPH_ID),
        Some(main_txn_meta.as_str()),
        "the branch holds main's txn-meta graph IRI at its slot"
    );
    sparql_update(
        &fluree,
        ledger,
        &format!(
            "PREFIX ex: <http://example.org/>
             INSERT {{ ex:copy ex:ran true . ex:copy ex:fromSource ?o }}
             WHERE {{ OPTIONAL {{ GRAPH <{main_txn_meta}> {{ ?c ?p ?o }} }} }}"
        ),
    )
    .await
    .expect("update");
    let ledger = fluree.ledger(&dev).await.unwrap();
    for (property, expected) in [("ex:ran", json!([true])), ("ex:fromSource", json!([]))] {
        let rows = fluree
            .query_connection(&json!({
                "@context": {"ex": "http://example.org/"},
                "from": dev,
                "select": "?v",
                "where": {"@id": "ex:copy", property: "?v"}
            }))
            .await
            .expect("query")
            .to_jsonld(&ledger.snapshot)
            .expect("to_jsonld");
        assert_eq!(rows, expected, "{property}");
    }
}

/// A ledger `name` whose main's config sets reasoning `setting`, written
/// before its branch `dev` is made.
async fn reasoning_ledger(fluree: &fluree_db_api::Fluree, name: &str, setting: &str) {
    let ledger = fluree.create_ledger(name).await.unwrap();
    fluree
        .stage_owned(ledger)
        .upsert_turtle(&format!(
            "@prefix f: <https://ns.flur.ee/db#> . @prefix ex: <http://example.org/> .
             ex:seed ex:p 1 .
             GRAPH <{}> {{ <urn:config:main> a f:LedgerConfig ;
               f:reasoningDefaults <urn:config:r> . <urn:config:r> {setting} . }}",
            config_graph_iri(&format!("{name}:main"))
        ))
        .execute()
        .await
        .expect("main's config");
    fluree.create_branch(name, "dev", None, None).await.unwrap();
}

/// `ledger_id` sets reasoning `setting` in its own config graph.
async fn set_reasoning(fluree: &fluree_db_api::Fluree, ledger_id: &str, setting: &str) {
    fluree
        .graph(ledger_id)
        .transact()
        .upsert_turtle(&format!(
            "@prefix f: <https://ns.flur.ee/db#> .
             GRAPH <{}> {{ <urn:config:r> {setting} . }}",
            config_graph_iri(ledger_id)
        ))
        .commit()
        .await
        .expect("a reasoning setting");
}

/// `ledger_id`'s reasoning config.
async fn reasoning_of(
    fluree: &fluree_db_api::Fluree,
    ledger_id: &str,
) -> Option<fluree_db_core::ledger_config::ReasoningDefaults> {
    fluree
        .db(ledger_id)
        .await
        .unwrap()
        .ledger_config()
        .and_then(|c| c.reasoning.clone())
}

/// A setting a branch and its parent both changed since the fork, each in
/// its own config graph IRI, is one setting: a merge from the parent (and
/// its preview) and a rebase onto it resolve the conflict by the strategy.
#[tokio::test]
async fn a_setting_both_branches_changed_follows_the_strategy() {
    use fluree_db_api::ConflictStrategy;
    for (strategy, kept) in [
        (ConflictStrategy::TakeSource, 300),
        (ConflictStrategy::TakeBranch, 200),
    ] {
        for rebase in [false, true] {
            let fluree = FlureeBuilder::memory().build_memory();
            let name = format!("it-config-both-{kept}-{rebase}");
            reasoning_ledger(&fluree, &name, "f:reasoningMaxFacts 100").await;
            let dev = format!("{name}:dev");
            set_reasoning(&fluree, &dev, "f:reasoningMaxFacts 200").await;
            set_reasoning(&fluree, &format!("{name}:main"), "f:reasoningMaxFacts 300").await;
            if rebase {
                fluree
                    .rebase_branch(&name, "dev", strategy)
                    .await
                    .expect("rebase");
            } else {
                let preview = fluree
                    .merge_preview_with(
                        &name,
                        "main",
                        Some("dev"),
                        fluree_db_api::MergePreviewOpts {
                            conflict_strategy: strategy,
                            ..Default::default()
                        },
                    )
                    .await
                    .unwrap();
                assert!(preview.mergeable, "{strategy:?}: the preview accepts");
                fluree
                    .merge_branch(&name, "main", Some("dev"), strategy)
                    .await
                    .expect("merge");
            }
            assert_eq!(
                reasoning_of(&fluree, &dev).await.and_then(|r| r.max_facts),
                Some(kept),
                "{strategy:?}, rebase {rebase}"
            );
        }
    }
}

/// Reverting a branch's commits that changed a setting under two config
/// graph IRIs (its parent's, merged in, then its own) puts the setting back:
/// the undo is one change to one setting, not a retraction under one IRI and
/// an assertion under the other at one `t`, where the retraction would win.
#[tokio::test]
async fn a_revert_across_two_config_graph_iris_restores_the_setting() {
    use fluree_db_api::{CommitRef, ConflictStrategy};
    let fluree = FlureeBuilder::memory().build_memory();
    let name = "it-config-revert-two-iris";
    reasoning_ledger(&fluree, name, "f:reasoningModes \"rdfs\"").await;
    let dev = format!("{name}:dev");
    set_reasoning(
        &fluree,
        &format!("{name}:main"),
        "f:reasoningModes \"owl2rl\"",
    )
    .await;
    fluree
        .merge_branch(name, "main", Some("dev"), ConflictStrategy::default())
        .await
        .expect("main merges into dev");
    let merged = fluree.ledger(&dev).await.unwrap().t();
    set_reasoning(&fluree, &dev, "f:reasoningModes \"rdfs\"").await;
    let own = fluree.ledger(&dev).await.unwrap().t();

    fluree
        .revert_commits(
            name,
            "dev",
            vec![CommitRef::T(merged), CommitRef::T(own)],
            ConflictStrategy::Abort,
        )
        .await
        .expect("revert");
    assert_eq!(
        reasoning_of(&fluree, &dev).await.and_then(|r| r.modes),
        Some(vec!["rdfs".to_string()])
    );
}

/// A copy whose index holds its source's config graph as an ordinary graph,
/// as an index from before every ledger's config graph IRI named the config
/// graph can: the source's config commits name the source's config graph,
/// and the copy's root lists it at an ordinary graph's slot, over the rows of
/// `urn:legacy:holder` (`ex:a ex:p 1`). The config sets uniqueness and names
/// `ex:title` a full-text property, which `ex:doc1`'s title scores under.
/// Returns the copy, the source's config graph IRI and that slot.
#[cfg(feature = "native")]
async fn a_copy_indexed_with_its_sources_config_as_an_ordinary_graph(
    fluree: &fluree_db_api::Fluree,
) -> (String, String, usize) {
    use fluree_db_binary_index::format::index_root::IndexRoot;
    use fluree_db_core::ContentKind;

    let source = "it/legacy-source:main";
    let source_config = config_graph_iri(source);
    fluree.create_ledger("it/legacy-source").await.unwrap();
    fluree
        .graph(source)
        .transact()
        .upsert_turtle(
            "@prefix ex: <http://example.org/> . ex:seed ex:p 1 .
             GRAPH <urn:legacy:holder> { ex:a ex:p 1 . }",
        )
        .commit()
        .await
        .unwrap();
    fluree
        .reindex(source, fluree_db_api::ReindexOptions::default())
        .await
        .unwrap();
    for trig in [
        uniqueness_in(&source_config, true),
        full_text_title_in(&source_config),
        r#"@prefix ex: <http://example.org/> . ex:doc1 ex:title "Advanced Rust systems" ."#
            .to_string(),
    ] {
        fluree
            .graph(source)
            .transact()
            .upsert_turtle(&trig)
            .commit()
            .await
            .unwrap();
    }
    let mut archive = Vec::new();
    fluree
        .archive_ledger(source, true, &mut archive)
        .await
        .unwrap();
    let id = fluree
        .restore_ledger("it/legacy-copy", &mut archive.as_slice())
        .await
        .unwrap()
        .ledger_id;

    let store = fluree.content_store(&fluree.storage_namespace(&id).await.unwrap());
    let record = fluree.nameservice().lookup(&id).await.unwrap().unwrap();
    let bytes = store
        .get(record.index_head_id.as_ref().unwrap())
        .await
        .unwrap();
    let mut root = IndexRoot::decode(&bytes).unwrap();
    let slot = root
        .graph_iris
        .iter()
        .position(|iri| iri == "urn:legacy:holder")
        .unwrap();
    assert!(slot >= 2, "{:?}", root.graph_iris);
    root.graph_iris[1] = config_graph_iri(&id);
    root.graph_iris[slot] = source_config.clone();
    let root_id = store
        .put(ContentKind::IndexRoot, &root.encode())
        .await
        .unwrap();
    support::publish_built_index(fluree, &id, record.index_t, &root_id).await;
    fluree.disconnect_ledger(&id).await;
    (id, source_config, slot)
}

/// An index from before every ledger's config graph IRI named the config
/// graph can hold one as an ordinary graph, its rows under that graph's id: a
/// copy whose source's config commits named the source's config graph, indexed
/// before this change. The copy is served as that index reads it, with no
/// config, and an incremental build keeps it so. A reindex rebuilds the index
/// from the commits, which name the config graph: its settings apply, its
/// full-text property among them.
#[cfg(feature = "native")]
#[tokio::test]
async fn an_index_holding_a_config_graph_as_an_ordinary_graph_keeps_it_until_reindexed() {
    use fluree_db_binary_index::format::index_root::IndexRoot;

    let dir = tempfile::tempdir().unwrap();
    let fluree = FlureeBuilder::file(dir.path().to_string_lossy().to_string())
        .without_indexing()
        .build()
        .unwrap();
    let (id, source_config, slot) =
        a_copy_indexed_with_its_sources_config_as_an_ordinary_graph(&fluree).await;

    let store = fluree.content_store(&fluree.storage_namespace(&id).await.unwrap());
    let root_iris = || async {
        let record = fluree.nameservice().lookup(&id).await.unwrap().unwrap();
        let bytes = store
            .get(record.index_head_id.as_ref().unwrap())
            .await
            .unwrap();
        IndexRoot::decode(&bytes).unwrap().graph_iris
    };

    let a_in_source_config = || async {
        let result = fluree
            .graph(&id)
            .query()
            .sparql(&format!(
                "SELECT ?o WHERE {{ GRAPH <{source_config}> {{ <http://example.org/a> <http://example.org/p> ?o }} }}"
            ))
            .execute_formatted()
            .await
            .expect("query the graph");
        result["results"]["bindings"].as_array().map(Vec::len)
    };
    for build in ["as published", "built incrementally"] {
        if build == "built incrementally" {
            support::build_incrementally_and_publish_index(&fluree, &id).await;
            fluree.disconnect_ledger(&id).await;
            assert_eq!(root_iris().await[slot], source_config);
        }
        assert_eq!(a_in_source_config().await, Some(1), "{build}");
        assert_eq!(unique_enabled(&fluree, &id).await, None, "{build}");
        assert!(title_hits(&fluree, &id, "Rust").await.is_empty(), "{build}");
    }

    fluree
        .reindex(&id, fluree_db_api::ReindexOptions::default())
        .await
        .unwrap();
    assert_eq!(unique_enabled(&fluree, &id).await, Some(true));
    assert_eq!(title_hits(&fluree, &id, "Rust").await, ["ex:doc1"]);
}

/// A drop of a config graph an index holds as an ordinary graph takes that
/// graph as the index reads it. A reindex reads the IRI the drop names as the
/// config graph, which a drop never takes: the settings apply as they would
/// without the drop, in the head the reindex refreshes and in a fresh load.
#[cfg(feature = "native")]
#[tokio::test]
async fn a_reindex_does_not_drop_the_config_graph_a_drop_named_as_an_ordinary_graph() {
    let dir = tempfile::tempdir().unwrap();
    let fluree = FlureeBuilder::file(dir.path().to_string_lossy().to_string())
        .without_indexing()
        .build()
        .unwrap();
    let (id, source_config, _) =
        a_copy_indexed_with_its_sources_config_as_an_ordinary_graph(&fluree).await;
    let a_in_source_config = || async {
        let result = fluree
            .graph(&id)
            .query()
            .sparql(&format!(
                "SELECT ?o WHERE {{ GRAPH <{source_config}> {{ <http://example.org/a> <http://example.org/p> ?o }} }}"
            ))
            .execute_formatted()
            .await
            .expect("query the graph");
        result["results"]["bindings"].as_array().map(Vec::len)
    };
    assert_eq!(a_in_source_config().await, Some(1));

    let handle = fluree.ledger_cached(&id).await.unwrap();
    fluree
        .stage(&handle)
        .sparql_update(&format!("DROP GRAPH <{source_config}>"))
        .execute()
        .await
        .expect("drop the ordinary graph");
    assert_eq!(a_in_source_config().await, Some(0));
    assert_eq!(unique_enabled(&fluree, &id).await, None);

    fluree
        .reindex(&id, fluree_db_api::ReindexOptions::default())
        .await
        .unwrap();
    for load in ["refreshed", "fresh"] {
        if load == "fresh" {
            fluree.disconnect_ledger(&id).await;
        }
        let ledger = fluree.ledger(&id).await.unwrap();
        assert_eq!(
            ledger
                .snapshot
                .graph_registry
                .graph_drop(fluree_db_core::CONFIG_GRAPH_ID),
            None,
            "{load}"
        );
        assert_eq!(unique_enabled(&fluree, &id).await, Some(true), "{load}");
        assert_eq!(
            title_hits(&fluree, &id, "Rust").await,
            ["ex:doc1"],
            "{load}"
        );
    }
}

/// A branch whose index holds its source's config graph as an ordinary graph
/// (made before its source's first index build, indexed before this change)
/// takes a merge from its source as that index reads it: the source's config
/// changes land in that ordinary graph, not as the branch's config. A rebuild
/// from the commits reads them as config.
#[tokio::test]
async fn a_merge_into_an_index_holding_a_config_graph_as_an_ordinary_graph_keeps_it() {
    use fluree_db_binary_index::format::index_root::IndexRoot;
    use fluree_db_core::ContentKind;

    let fluree = FlureeBuilder::memory().without_indexing().build_memory();
    let name = "it/legacy-merge";
    let main = format!("{name}:main");
    let main_config = config_graph_iri(&main);
    fluree.create_ledger(name).await.unwrap();
    // The source writes its config graph before the fork, as the history of
    // such a branch does, which registers that graph's namespace. Its later
    // config names no namespace new since the fork, which a merge would
    // refuse as a conflict with the branch's.
    fluree
        .graph(&main)
        .transact()
        .upsert_turtle(&format!(
            "@prefix ex: <http://example.org/> .
             GRAPH <urn:legacy:holder> {{ ex:a ex:p 1 . <urn:config:seed> ex:p 1 . }}
             GRAPH <{main_config}> {{ ex:note ex:p 1 . }}"
        ))
        .commit()
        .await
        .unwrap();
    fluree.create_branch(name, "dev", None, None).await.unwrap();
    let dev = format!("{name}:dev");
    support::rebuild_and_publish_index(&fluree, &dev).await;

    // The root as such an index lists the graph: under the source's config
    // graph IRI.
    let store = fluree.branched_content_store(&dev).await.unwrap();
    let record = fluree.nameservice().lookup(&dev).await.unwrap().unwrap();
    let bytes = store
        .get(record.index_head_id.as_ref().unwrap())
        .await
        .unwrap();
    let mut root = IndexRoot::decode(&bytes).unwrap();
    let slot = root
        .graph_iris
        .iter()
        .position(|iri| iri == "urn:legacy:holder")
        .unwrap();
    assert!(slot >= 2, "{:?}", root.graph_iris);
    root.graph_iris[slot] = main_config.clone();
    let root_id = store
        .put(ContentKind::IndexRoot, &root.encode())
        .await
        .unwrap();
    support::publish_built_index(&fluree, &dev, record.index_t, &root_id).await;
    fluree.disconnect_ledger(&dev).await;

    let main_ledger = fluree.ledger(&main).await.unwrap();
    fluree.insert(main_ledger, &uniqueness_on()).await.unwrap();
    // The branch writes its own config graph.
    fluree
        .graph(&dev)
        .transact()
        .upsert_turtle(&format!(
            "@prefix ex: <http://example.org/> . GRAPH <{}> {{ ex:note ex:p 2 . }}",
            config_graph_iri(&dev)
        ))
        .commit()
        .await
        .unwrap();
    fluree
        .merge_branch(
            name,
            "main",
            Some("dev"),
            fluree_db_api::ConflictStrategy::default(),
        )
        .await
        .expect("merge main into dev");

    assert_eq!(unique_enabled(&fluree, &dev).await, None);
    let rows = fluree
        .graph(&dev)
        .query()
        .sparql(&format!(
            "SELECT ?on WHERE {{ GRAPH <{main_config}> {{ <urn:config:transact> <https://ns.flur.ee/db#uniqueEnabled> ?on }} }}"
        ))
        .execute_formatted()
        .await
        .expect("query the graph");
    assert_eq!(
        rows["results"]["bindings"].as_array().map(Vec::len),
        Some(1),
        "{rows}"
    );

    support::rebuild_and_publish_index(&fluree, &dev).await;
    fluree.disconnect_ledger(&dev).await;
    assert_eq!(unique_enabled(&fluree, &dev).await, Some(true));
}

/// TriG naming `ex:title` a full-text property, in the graph `graph`.
fn full_text_title_in(graph: &str) -> String {
    format!(
        "@prefix f: <https://ns.flur.ee/db#> .
         @prefix ex: <http://example.org/> .
         GRAPH <{graph}> {{
             <urn:config:main> a f:LedgerConfig ;
                 f:fullTextDefaults <urn:config:ft> .
             <urn:config:ft> a f:FullTextDefaults ;
                 f:property <urn:config:ft:title> .
             <urn:config:ft:title> a f:FullTextProperty ;
                 f:target ex:title .
         }}"
    )
}

/// The subjects whose `ex:title` scores for `text` in `ledger_id`, sorted.
async fn title_hits(fluree: &fluree_db_api::Fluree, ledger_id: &str, text: &str) -> Vec<String> {
    let query = json!({
        "@context": {"ex": "http://example.org/"},
        "from": ledger_id,
        "select": "?id",
        "where": [
            {"@id": "?id", "ex:title": "?title"},
            ["bind", "?score", format!("(fulltext ?title \"{text}\")")],
            ["filter", "(> ?score 0)"]
        ]
    });
    let result = fluree
        .query_connection(&query)
        .await
        .expect("full-text query");
    let ledger = fluree.ledger(ledger_id).await.expect("load ledger");
    let mut hits: Vec<String> = result
        .to_jsonld(&ledger.snapshot)
        .expect("to_jsonld")
        .as_array()
        .expect("rows")
        .iter()
        .filter_map(|v| v.as_str().map(str::to_string))
        .collect();
    hits.sort();
    hits
}

/// Build `ledger_id`'s index as the background indexer does, its full-text
/// properties read from the ledger's config at the build.
async fn build_with_full_text_config(fluree: &fluree_db_api::Fluree, ledger_id: &str) {
    let result = fluree_db_indexer::build_index_for_ledger(
        fluree.branched_content_store(ledger_id).await.unwrap(),
        fluree.nameservice(),
        ledger_id,
        fluree_db_indexer::IndexerConfig::default()
            .with_ledger_config_provider(fluree.ledger_config_provider()),
    )
    .await
    .expect("index build");
    support::publish_built_index(fluree, ledger_id, result.index_t, &result.root_id).await;
    fluree.disconnect_ledger(ledger_id).await;
}

/// A branch, or a copy under another name, indexes the full-text property its
/// source's config names: the indexer reads the config under the source's
/// config graph IRI, at the first build and at the builds after it.
#[tokio::test]
async fn a_branch_or_copy_indexes_its_sources_full_text_property() {
    let dir = tempfile::tempdir().unwrap();
    let fluree = FlureeBuilder::file(dir.path().to_string_lossy().to_string())
        .without_indexing()
        .build()
        .unwrap();
    let source = "it/ft-source:main";
    fluree.create_ledger("it/ft-source").await.unwrap();
    for trig in [
        full_text_title_in(&config_graph_iri(source)),
        r#"@prefix ex: <http://example.org/> . ex:doc1 ex:title "Advanced Rust systems" ."#
            .to_string(),
    ] {
        fluree
            .graph(source)
            .transact()
            .upsert_turtle(&trig)
            .commit()
            .await
            .unwrap();
    }
    fluree
        .create_branch("it/ft-source", "dev", None, None)
        .await
        .unwrap();
    let mut archive = Vec::new();
    fluree
        .archive_ledger(source, false, &mut archive)
        .await
        .unwrap();
    let copy = fluree
        .restore_ledger("it/ft-copy", &mut archive.as_slice())
        .await
        .unwrap()
        .ledger_id;

    for ledger_id in ["it/ft-source:dev".to_string(), copy] {
        build_with_full_text_config(&fluree, &ledger_id).await;
        assert_eq!(
            title_hits(&fluree, &ledger_id, "Rust").await,
            ["ex:doc1"],
            "{ledger_id}"
        );
        fluree
            .graph(&ledger_id)
            .transact()
            .upsert_turtle(
                r#"@prefix ex: <http://example.org/> . ex:doc2 ex:title "Rust in production" ."#,
            )
            .commit()
            .await
            .unwrap();
        build_with_full_text_config(&fluree, &ledger_id).await;
        assert_eq!(
            title_hits(&fluree, &ledger_id, "Rust").await,
            ["ex:doc1", "ex:doc2"],
            "{ledger_id}"
        );
    }
}

/// A push carrying config under two config graph IRIs, a branch's history with
/// its source's config from before the fork and its own after, applies both
/// to the config graph: a ledger of another name receiving it reads the config
/// the branch does, as pushed and once reloaded.
#[tokio::test]
async fn a_push_carrying_config_under_two_iris_applies_both() {
    let source = FlureeBuilder::memory().without_indexing().build_memory();
    let name = "it/push-two-configs";
    let main = source.create_ledger(name).await.unwrap();
    let main = source.insert(main, &uniqueness_on()).await.unwrap().ledger;
    source.insert(main, &unique_email("ex:u1")).await.unwrap();
    source.create_branch(name, "dev", None, None).await.unwrap();
    let dev = format!("{name}:dev");
    let dev_config = config_graph_iri(&dev);
    sparql_update(
        &source,
        source.ledger(&dev).await.unwrap(),
        &format!(
            "PREFIX f: <https://ns.flur.ee/db#> \
             DELETE {{ GRAPH <{dev_config}> {{ <urn:config:transact> f:uniqueEnabled ?on }} }} \
             INSERT {{ GRAPH <{dev_config}> {{ <urn:config:transact> f:uniqueEnabled false }} }} \
             WHERE {{ GRAPH <{dev_config}> {{ <urn:config:transact> f:uniqueEnabled ?on }} }}"
        ),
    )
    .await
    .expect("turn uniqueness off on the branch");
    assert_eq!(unique_enabled(&source, &dev).await, Some(false));

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_string_lossy().to_string();
    let target = FlureeBuilder::file(path.clone())
        .without_indexing()
        .build()
        .unwrap();
    let remote = "it/push-two-configs-remote:main";
    target.create_ledger(remote).await.unwrap();
    let pushed = target
        .push_commits(
            remote,
            newest_commits(&source, &dev, 100).await,
            &GovernanceOptions::default(),
            &target.default_index_config(),
        )
        .await
        .expect("push");
    assert_eq!(pushed.accepted, 3);
    assert_eq!(unique_enabled(&target, remote).await, Some(false));
    drop(target);
    let reloaded = FlureeBuilder::file(path)
        .without_indexing()
        .build()
        .unwrap();
    assert_eq!(unique_enabled(&reloaded, remote).await, Some(false));
}

/// The policy a source's config sets governs a request carrying no policy of
/// its own on a branch of the source, or on a copy under another name, as on
/// the source: it sees what the policy allows and nothing else, and can change
/// neither the config nor the policy rules, so it cannot grant itself access.
/// A branch of an unindexed source, before and after the branch is indexed,
/// and a copy.
#[tokio::test]
async fn a_sources_policy_governs_its_branch_and_copy() {
    let dir = tempfile::tempdir().unwrap();
    let fluree = FlureeBuilder::file(dir.path().to_string_lossy().to_string())
        .without_indexing()
        .build()
        .unwrap();
    let name = "it/policy-source";
    let source = format!("{name}:main");
    fluree.create_ledger(name).await.unwrap();
    fluree
        .graph(&source)
        .transact()
        .insert(&json!({
            "@context": {"ex": "http://example.org/", "f": "https://ns.flur.ee/db#"},
            "@graph": [
                {"@id": "ex:alice", "ex:name": "Alice", "ex:ssn": "111-11-1111"},
                {
                    "@id": "ex:viewNames",
                    "@type": ["f:AccessPolicy", "ex:UserPolicy"],
                    "f:action": {"@id": "f:view"},
                    "f:onProperty": [{"@id": "ex:name"}],
                    "f:allow": true
                },
                {
                    "@id": "ex:modifyNames",
                    "@type": ["f:AccessPolicy", "ex:UserPolicy"],
                    "f:action": {"@id": "f:modify"},
                    "f:onProperty": [{"@id": "ex:name"}],
                    "f:allow": true
                }
            ]
        }))
        .commit()
        .await
        .unwrap();
    fluree
        .graph(&source)
        .transact()
        .upsert_turtle(&format!(
            "@prefix f: <https://ns.flur.ee/db#> .
             @prefix ex: <http://example.org/> .
             GRAPH <{}> {{
                 <urn:config:main> a f:LedgerConfig ;
                     f:policyDefaults <urn:config:policy> .
                 <urn:config:policy> f:defaultAllow false ;
                     f:policyClass ex:UserPolicy .
             }}",
            config_graph_iri(&source)
        ))
        .commit()
        .await
        .unwrap();
    assert_policy_confines(&fluree, &source).await;

    fluree.create_branch(name, "dev", None, None).await.unwrap();
    let dev = format!("{name}:dev");
    assert_policy_confines(&fluree, &dev).await;
    support::rebuild_and_publish_index(&fluree, &dev).await;
    fluree.disconnect_ledger(&dev).await;
    assert_policy_confines(&fluree, &dev).await;

    let mut archive = Vec::new();
    fluree
        .archive_ledger(&source, false, &mut archive)
        .await
        .unwrap();
    let copy = fluree
        .restore_ledger("it/policy-copy", &mut archive.as_slice())
        .await
        .unwrap()
        .ledger_id;
    assert_policy_confines(&fluree, &copy).await;
}

/// Under `ledger_id`'s config policy, a request with no policy of its own
/// reads `ex:alice`'s name but not her SSN, and writes a name but not the
/// config, by keyword or by its IRI, nor the policy rules.
async fn assert_policy_confines(fluree: &fluree_db_api::Fluree, ledger_id: &str) {
    let alice = |property: &str| {
        let mut query = json!({
            "@context": {"ex": "http://example.org/"},
            "from": ledger_id,
            "select": "?v",
            "where": {"@id": "ex:alice"}
        });
        query["where"][property] = json!("?v");
        query
    };
    let ledger = fluree.ledger(ledger_id).await.unwrap();
    for (property, expected) in [("ex:name", json!(["Alice"])), ("ex:ssn", json!([]))] {
        let rows = fluree
            .query_connection(&alice(property))
            .await
            .expect("query")
            .to_jsonld(&ledger.snapshot)
            .expect("to_jsonld");
        assert_eq!(rows, expected, "{ledger_id}: {property}");
    }

    let policy = fluree_db_api::build_transact_policy_context(
        fluree,
        &ledger.snapshot,
        ledger.novelty.as_ref(),
        Some(ledger.novelty.as_ref()),
        ledger.t(),
        &GovernanceOptions::default(),
    )
    .await
    .unwrap()
    .expect("the config's policy governs writes");
    // The policy lets the request modify `ex:name`, so the refusals below are
    // of the config and the rules, not of every write.
    fluree
        .stage_owned(ledger.clone())
        .insert(&json!({
            "@context": {"ex": "http://example.org/"},
            "@id": "ex:bob",
            "ex:name": "Bob"
        }))
        .policy(policy.clone())
        .stage()
        .await
        .unwrap_or_else(|e| panic!("{ledger_id}: write a name: {e}"));
    let open_config = |graph: &str| {
        json!({
            "@context": {"f": "https://ns.flur.ee/db#"},
            "@id": "urn:config:policy",
            "@graph": graph,
            "f:defaultAllow": true
        })
    };
    for (what, doc) in [
        ("open the config", open_config("config")),
        (
            "open the config by its IRI",
            open_config(&config_graph_iri(ledger_id)),
        ),
        (
            "grant itself access",
            json!({
                "@context": {"ex": "http://example.org/", "f": "https://ns.flur.ee/db#"},
                "@id": "ex:viewAll",
                "@type": ["f:AccessPolicy", "ex:UserPolicy"],
                "f:action": {"@id": "f:view"},
                "f:allow": true
            }),
        ),
    ] {
        let err = fluree
            .stage_owned(ledger.clone())
            .insert(&doc)
            .policy(policy.clone())
            .stage()
            .await
            .map(|_| ())
            .expect_err(what);
        assert_eq!(err.status_code(), 403, "{ledger_id}: {what}: {err}");
    }
}
