//! End-to-end cross-ledger SHACL shape enforcement.
//!
//! Data ledger D's `#config` declares `f:shapesSource` with
//! `f:ledger` pointing at model ledger M's shapes graph. The SHACL
//! pass (`apply_shacl_policy_to_staged_view`) resolves M's shapes to
//! an IRI-form wire artifact once a graph the transaction writes has
//! SHACL enabled, then compiles the wire against the *staged*
//! `NamespaceRegistry` (which has D's snapshot namespaces plus any
//! IRIs the in-flight transaction introduced).

#![cfg(all(feature = "native", feature = "shacl"))]

use crate::support::{genesis_ledger, instances_sharing_storage};
use fluree_db_api::FlureeBuilder;
use serde_json::json;

fn config_graph_iri(ledger_id: &str) -> String {
    format!("urn:fluree:{ledger_id}#config")
}

#[tokio::test]
async fn data_ledger_tx_rejected_by_cross_ledger_shape() {
    let fluree = FlureeBuilder::memory().build_memory();

    let model_id = "test/cross-ledger-shapes/model:main";
    let model = genesis_ledger(&fluree, model_id).await;

    let shapes_graph_iri = "http://example.org/governance/shapes";
    let m_trig = format!(
        r"
        @prefix sh:   <http://www.w3.org/ns/shacl#> .
        @prefix rdf:  <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .
        @prefix xsd:  <http://www.w3.org/2001/XMLSchema#> .
        @prefix ex:   <http://example.org/ns/> .

        GRAPH <{shapes_graph_iri}> {{
            ex:PersonShape
                rdf:type        sh:NodeShape ;
                sh:targetClass  ex:Person ;
                sh:property     ex:pshape_name .
            ex:pshape_name
                sh:path     ex:name ;
                sh:minCount 1 ;
                sh:datatype xsd:string .
        }}
    "
    );
    fluree
        .stage_owned(model)
        .upsert_turtle(&m_trig)
        .execute()
        .await
        .expect("seed M shapes");

    let data_id = "test/cross-ledger-shapes/data:main";
    let data = genesis_ledger(&fluree, data_id).await;

    let config_iri = config_graph_iri(data_id);
    let r1 = fluree
        .stage_owned(data)
        .upsert_turtle(&format!(
            r"
            @prefix f:   <https://ns.flur.ee/db#> .
            @prefix rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .

            GRAPH <{config_iri}> {{
                <urn:cfg:main> rdf:type f:LedgerConfig .
                <urn:cfg:main> f:shaclDefaults <urn:cfg:shacl> .
                <urn:cfg:shacl> f:shaclEnabled true .
                <urn:cfg:shacl> f:shapesSource <urn:cfg:shapes-ref> .
                <urn:cfg:shapes-ref> rdf:type f:GraphRef ;
                                     f:graphSource <urn:cfg:shapes-src> .
                <urn:cfg:shapes-src> f:ledger <{model_id}> ;
                                     f:graphSelector <{shapes_graph_iri}> .
            }}
        "
        ))
        .execute()
        .await
        .expect("seed D cross-ledger SHACL config");
    let data = r1.ledger;

    // ex:Person without ex:name → must be rejected by M's shape.
    // This is the load-bearing assertion: the cross-ledger wire
    // must compile against the staged namespace registry (where
    // ex:Person is registered by the in-flight tx), not against
    // D's pre-stage snapshot (where ex: hasn't been allocated).
    let err = fluree
        .insert(
            data,
            &json!({
                "@context": {"ex": "http://example.org/ns/"},
                "@id": "ex:alice",
                "@type": "ex:Person"
            }),
        )
        .await
        .expect_err("violating Person under cross-ledger shape must be rejected");

    assert!(
        matches!(
            err,
            fluree_db_api::ApiError::Transact(fluree_db_transact::TransactError::ShaclViolation(_))
        ),
        "expected ShaclViolation from M's cross-ledger shape, got: {err:?}"
    );
}

/// A model ledger's shape with `INF` and `-INF` bounds reaches the data
/// ledger in the datatype's own lexical form, and is enforced there.
#[tokio::test]
async fn cross_ledger_shape_with_infinite_values_is_enforced() {
    let fluree = FlureeBuilder::memory().build_memory();
    let model_id = "test/cross-ledger-shapes/model-inf:main";
    let shapes_graph_iri = "http://example.org/governance/shapes";
    fluree
        .stage_owned(genesis_ledger(&fluree, model_id).await)
        .upsert_turtle(&format!(
            r#"
            @prefix sh:   <http://www.w3.org/ns/shacl#> .
            @prefix rdf:  <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .
            @prefix xsd:  <http://www.w3.org/2001/XMLSchema#> .
            @prefix ex:   <http://example.org/ns/> .

            GRAPH <{shapes_graph_iri}> {{
                ex:ReadingShape
                    rdf:type        sh:NodeShape ;
                    sh:targetClass  ex:Reading ;
                    sh:property     ex:rshape_score , ex:rshape_level .
                ex:rshape_score
                    sh:path         ex:score ;
                    sh:maxInclusive "INF"^^xsd:double ;
                    sh:minExclusive "-INF"^^xsd:double .
                ex:rshape_level
                    sh:path ex:level ;
                    sh:in   ( "-INF"^^xsd:double "1.5"^^xsd:double ) .
            }}
        "#
        ))
        .execute()
        .await
        .expect("seed M shapes");

    let data_id = "test/cross-ledger-shapes/data-inf:main";
    let config_iri = config_graph_iri(data_id);
    let data = fluree
        .stage_owned(genesis_ledger(&fluree, data_id).await)
        .upsert_turtle(&format!(
            r"
            @prefix f:   <https://ns.flur.ee/db#> .
            @prefix rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .

            GRAPH <{config_iri}> {{
                <urn:cfg:main> rdf:type f:LedgerConfig .
                <urn:cfg:main> f:shaclDefaults <urn:cfg:shacl> .
                <urn:cfg:shacl> f:shaclEnabled true .
                <urn:cfg:shacl> f:shapesSource <urn:cfg:shapes-ref> .
                <urn:cfg:shapes-ref> rdf:type f:GraphRef ;
                                     f:graphSource <urn:cfg:shapes-src> .
                <urn:cfg:shapes-src> f:ledger <{model_id}> ;
                                     f:graphSelector <{shapes_graph_iri}> .
            }}
        "
        ))
        .execute()
        .await
        .expect("seed D cross-ledger SHACL config")
        .ledger;

    let reading = |id: &str, score: &str, level: &str| {
        json!({
            "@context": {
                "ex": "http://example.org/ns/",
                "xsd": "http://www.w3.org/2001/XMLSchema#"
            },
            "@id": id,
            "@type": "ex:Reading",
            "ex:score": {"@value": score, "@type": "xsd:double"},
            "ex:level": {"@value": level, "@type": "xsd:double"}
        })
    };
    let data = fluree
        .insert(data, &reading("ex:r1", "INF", "-INF"))
        .await
        .expect("INF is within [.., INF] and -INF is in the list")
        .ledger;
    let err = fluree
        .insert(data.clone(), &reading("ex:r2", "1.0", "2.5"))
        .await
        .expect_err("2.5 is not in the list");
    assert_shacl_violation(err, "sh:in with -INF");
    let err = fluree
        .insert(data, &reading("ex:r3", "-INF", "1.5"))
        .await
        .expect_err("-INF is not above -INF");
    assert_shacl_violation(err, "sh:minExclusive -INF");
}

#[tokio::test]
async fn data_ledger_tx_passes_when_cross_ledger_shape_satisfied() {
    let fluree = FlureeBuilder::memory().build_memory();

    let model_id = "test/cross-ledger-shapes/valid-model:main";
    let model = genesis_ledger(&fluree, model_id).await;

    let shapes_graph_iri = "http://example.org/governance/shapes";
    fluree
        .stage_owned(model)
        .upsert_turtle(&format!(
            r"
            @prefix sh:   <http://www.w3.org/ns/shacl#> .
            @prefix rdf:  <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .
            @prefix xsd:  <http://www.w3.org/2001/XMLSchema#> .
            @prefix ex:   <http://example.org/ns/> .

            GRAPH <{shapes_graph_iri}> {{
                ex:PersonShape
                    rdf:type        sh:NodeShape ;
                    sh:targetClass  ex:Person ;
                    sh:property     ex:pshape_name .
                ex:pshape_name
                    sh:path     ex:name ;
                    sh:minCount 1 ;
                    sh:datatype xsd:string .
            }}
        "
        ))
        .execute()
        .await
        .expect("seed M shapes");

    let data_id = "test/cross-ledger-shapes/valid-data:main";
    let data = genesis_ledger(&fluree, data_id).await;

    let config_iri = config_graph_iri(data_id);
    let r1 = fluree
        .stage_owned(data)
        .upsert_turtle(&format!(
            r"
            @prefix f:   <https://ns.flur.ee/db#> .
            @prefix rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .

            GRAPH <{config_iri}> {{
                <urn:cfg:main> rdf:type f:LedgerConfig .
                <urn:cfg:main> f:shaclDefaults <urn:cfg:shacl> .
                <urn:cfg:shacl> f:shaclEnabled true .
                <urn:cfg:shacl> f:shapesSource <urn:cfg:shapes-ref> .
                <urn:cfg:shapes-ref> rdf:type f:GraphRef ;
                                     f:graphSource <urn:cfg:shapes-src> .
                <urn:cfg:shapes-src> f:ledger <{model_id}> ;
                                     f:graphSelector <{shapes_graph_iri}> .
            }}
        "
        ))
        .execute()
        .await
        .expect("seed D config");
    let data = r1.ledger;

    // ex:bob has the required ex:name. Shape should accept.
    fluree
        .insert(
            data,
            &json!({
                "@context": {"ex": "http://example.org/ns/"},
                "@id": "ex:bob",
                "@type": "ex:Person",
                "ex:name": "Bob"
            }),
        )
        .await
        .expect("valid Person under cross-ledger shape must be accepted");
}

/// Cross-ledger `sh:class` value-set: model ledger M holds both the shape
/// (`sh:class ex:USState`) and the controlled vocabulary (`ex:illinois a
/// ex:USState`). Data ledger D references those value-set members. The shape is
/// enforced cross-ledger (via the wire); membership is resolved by querying M
/// live — the vocabulary is ABox and is NOT carried in the shapes wire.
#[tokio::test]
async fn cross_ledger_sh_class_value_set_resolved_against_model_ledger() {
    let fluree = FlureeBuilder::memory().build_memory();

    let model_id = "test/cross-ledger-shapes/vocab-model:main";
    let model = genesis_ledger(&fluree, model_id).await;

    let shapes_graph_iri = "http://example.org/governance/shapes";
    fluree
        .stage_owned(model)
        .upsert_turtle(&format!(
            r"
            @prefix sh:   <http://www.w3.org/ns/shacl#> .
            @prefix rdf:  <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .
            @prefix ex:   <http://example.org/ns/> .

            GRAPH <{shapes_graph_iri}> {{
                ex:PersonShape
                    rdf:type        sh:NodeShape ;
                    sh:targetClass  ex:Person ;
                    sh:property     ex:pshape_state .
                ex:pshape_state
                    sh:path  ex:homeState ;
                    sh:class ex:USState .

                ex:illinois rdf:type ex:USState .
                ex:iowa     rdf:type ex:USState .
            }}
        "
        ))
        .execute()
        .await
        .expect("seed M shapes + controlled vocabulary");

    let data_id = "test/cross-ledger-shapes/vocab-data:main";
    let data = genesis_ledger(&fluree, data_id).await;

    let config_iri = config_graph_iri(data_id);
    let r1 = fluree
        .stage_owned(data)
        .upsert_turtle(&format!(
            r"
            @prefix f:   <https://ns.flur.ee/db#> .
            @prefix rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .

            GRAPH <{config_iri}> {{
                <urn:cfg:main> rdf:type f:LedgerConfig .
                <urn:cfg:main> f:shaclDefaults <urn:cfg:shacl> .
                <urn:cfg:shacl> f:shaclEnabled true .
                <urn:cfg:shacl> f:shapesSource <urn:cfg:shapes-ref> .
                <urn:cfg:shapes-ref> rdf:type f:GraphRef ;
                                     f:graphSource <urn:cfg:shapes-src> .
                <urn:cfg:shapes-src> f:ledger <{model_id}> ;
                                     f:graphSelector <{shapes_graph_iri}> .
            }}
        "
        ))
        .execute()
        .await
        .expect("seed D cross-ledger SHACL config");
    let data = r1.ledger;

    // ex:alice references ex:illinois — a value-set member defined ONLY in M.
    // Membership must resolve against M's live vocabulary.
    let ok = fluree
        .insert(
            data,
            &json!({
                "@context": {"ex": "http://example.org/ns/"},
                "@id": "ex:alice",
                "@type": "ex:Person",
                "ex:homeState": {"@id": "ex:illinois"}
            }),
        )
        .await
        .expect("value-set member defined in the model ledger must satisfy sh:class");
    let data = ok.ledger;

    // ex:bob references ex:atlantis — not a member of the value-set in M.
    let err = fluree
        .insert(
            data,
            &json!({
                "@context": {"ex": "http://example.org/ns/"},
                "@id": "ex:bob",
                "@type": "ex:Person",
                "ex:homeState": {"@id": "ex:atlantis"}
            }),
        )
        .await
        .expect_err("non-member value must be rejected by cross-ledger sh:class");
    assert!(
        matches!(
            err,
            fluree_db_api::ApiError::Transact(fluree_db_transact::TransactError::ShaclViolation(_))
        ),
        "expected ShaclViolation for non-member, got: {err:?}"
    );
}

/// With shapes from a model ledger, the data ledger's own
/// `f:additionalDataSource` graphs are still read with the validated graph:
/// the states are typed in a graph of D, not in M.
#[tokio::test]
async fn cross_ledger_shapes_read_local_additional_data_sources() {
    let fluree = FlureeBuilder::memory().build_memory();

    let model_id = "test/cross-ledger-shapes/membership-model:main";
    let model = genesis_ledger(&fluree, model_id).await;
    let shapes_graph_iri = "http://example.org/governance/shapes";
    fluree
        .stage_owned(model)
        .upsert_turtle(&format!(
            r"
            @prefix sh:   <http://www.w3.org/ns/shacl#> .
            @prefix rdf:  <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .
            @prefix ex:   <http://example.org/ns/> .

            GRAPH <{shapes_graph_iri}> {{
                ex:PersonShape rdf:type sh:NodeShape ;
                               sh:targetClass ex:Person ;
                               sh:property ex:pshape_state .
                ex:pshape_state sh:path ex:homeState ;
                                sh:class ex:USState .
            }}
        "
        ))
        .execute()
        .await
        .expect("seed M shapes");

    let data_id = "test/cross-ledger-shapes/membership-data:main";
    let data = genesis_ledger(&fluree, data_id).await;
    let config_iri = config_graph_iri(data_id);
    let data = fluree
        .stage_owned(data)
        .upsert_turtle(&format!(
            r"
            @prefix f:   <https://ns.flur.ee/db#> .
            @prefix rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .
            @prefix ex:  <http://example.org/ns/> .

            GRAPH <http://example.org/states> {{
                ex:illinois rdf:type ex:USState .
            }}
            GRAPH <{config_iri}> {{
                <urn:cfg:main> rdf:type f:LedgerConfig .
                <urn:cfg:main> f:shaclDefaults <urn:cfg:shacl> .
                <urn:cfg:shacl> f:shaclEnabled true .
                <urn:cfg:shacl> f:shapesSource <urn:cfg:shapes-ref> .
                <urn:cfg:shapes-ref> rdf:type f:GraphRef ;
                                     f:graphSource <urn:cfg:shapes-src> .
                <urn:cfg:shapes-src> f:ledger <{model_id}> ;
                                     f:graphSelector <{shapes_graph_iri}> .
                <urn:cfg:shacl> f:additionalDataSource <urn:cfg:states-ref> .
                <urn:cfg:states-ref> rdf:type f:GraphRef ;
                                     f:graphSource <urn:cfg:states-src> .
                <urn:cfg:states-src> f:graphSelector <http://example.org/states> .
            }}
        "
        ))
        .execute()
        .await
        .expect("seed D cross-ledger SHACL config with a local data source")
        .ledger;

    let data = fluree
        .insert(
            data,
            &json!({
                "@context": {"ex": "http://example.org/ns/"},
                "@id": "ex:alice",
                "@type": "ex:Person",
                "ex:homeState": {"@id": "ex:illinois"}
            }),
        )
        .await
        .expect("a state typed in D's states graph satisfies M's sh:class")
        .ledger;

    let err = fluree
        .insert(
            data,
            &json!({
                "@context": {"ex": "http://example.org/ns/"},
                "@id": "ex:bob",
                "@type": "ex:Person",
                "ex:homeState": {"@id": "ex:narnia"}
            }),
        )
        .await
        .expect_err("a state typed nowhere is not a member");
    assert!(
        matches!(
            err,
            fluree_db_api::ApiError::Transact(fluree_db_transact::TransactError::ShaclViolation(_))
        ),
        "expected a SHACL violation, got: {err:?}"
    );
}

/// Cross-ledger RDFS entailment for enforcement: the class hierarchy lives
/// in model ledger M (`f:reasoningDefaults` / `f:schemaSource` with
/// `f:ledger`), while the shape lives locally in D. A Manager-typed record
/// must be governed by D's Employee-targeting shape because
/// `Manager rdfs:subClassOf Employee` is declared in M.
#[tokio::test]
async fn cross_ledger_schema_feeds_shacl_subclass_targeting() {
    let fluree = FlureeBuilder::memory().build_memory();

    let model_id = "test/cross-ledger-schema/model:main";
    let model = genesis_ledger(&fluree, model_id).await;
    let ontology_graph_iri = "http://example.org/governance/ontology";
    let m_trig = format!(
        r"
        @prefix rdfs: <http://www.w3.org/2000/01/rdf-schema#> .
        @prefix ex:   <http://example.org/ns/> .

        GRAPH <{ontology_graph_iri}> {{
            ex:Manager rdfs:subClassOf ex:Employee .
        }}
    "
    );
    fluree
        .stage_owned(model)
        .upsert_turtle(&m_trig)
        .execute()
        .await
        .expect("seed M ontology");

    let data_id = "test/cross-ledger-schema/data:main";
    let data = genesis_ledger(&fluree, data_id).await;

    // D: local Employee shape + config pointing the schema source at M.
    let config_iri = config_graph_iri(data_id);
    let r1 = fluree
        .stage_owned(data)
        .upsert_turtle(&format!(
            r"
            @prefix f:    <https://ns.flur.ee/db#> .
            @prefix rdf:  <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .
            @prefix sh:   <http://www.w3.org/ns/shacl#> .
            @prefix ex:   <http://example.org/ns/> .

            ex:EmployeeShape rdf:type sh:NodeShape ;
                sh:targetClass ex:Employee ;
                sh:property ex:EmployeeShape-name .
            ex:EmployeeShape-name sh:path ex:name ;
                sh:minCount 1 .

            GRAPH <{config_iri}> {{
                <urn:cfg:main> rdf:type f:LedgerConfig ;
                               f:shaclDefaults <urn:cfg:shacl> ;
                               f:reasoningDefaults <urn:cfg:reason> .
                <urn:cfg:shacl> f:shaclEnabled true .
                <urn:cfg:reason> f:schemaSource <urn:cfg:schema-ref> .
                <urn:cfg:schema-ref> rdf:type f:GraphRef ;
                                     f:graphSource <urn:cfg:schema-src> .
                <urn:cfg:schema-src> f:ledger <{model_id}> ;
                                     f:graphSelector <{ontology_graph_iri}> .
            }}
        "
        ))
        .execute()
        .await
        .expect("seed D shape + cross-ledger schema config");
    let data = r1.ledger;

    // Manager without ex:name → rejected via M's subclass edge.
    let err = fluree
        .insert(
            data.clone(),
            &json!({
                "@context": {"ex": "http://example.org/ns/"},
                "@id": "ex:grace",
                "@type": "ex:Manager"
            }),
        )
        .await
        .expect_err("Manager must be governed by the Employee shape via M's hierarchy");
    assert!(
        matches!(
            err,
            fluree_db_api::ApiError::Transact(fluree_db_transact::TransactError::ShaclViolation(_))
        ),
        "expected ShaclViolation, got: {err:?}"
    );

    // Conforming Manager passes.
    fluree
        .insert(
            data,
            &json!({
                "@context": {"ex": "http://example.org/ns/"},
                "@id": "ex:hana",
                "@type": "ex:Manager",
                "ex:name": "Hana"
            }),
        )
        .await
        .expect("conforming Manager must pass");
}

/// Shared seed: model ledger M with a `minCount 1` Person shape, data ledger D
/// whose `#config` points `f:shapesSource` at M. Returns D's post-config
/// `LedgerState`.
async fn seed_cross_ledger_person_shape(
    fluree: &fluree_db_api::Fluree,
    model_id: &str,
    data_id: &str,
    extra_shacl_config: &str,
) -> fluree_db_api::LedgerState {
    let model = genesis_ledger(fluree, model_id).await;
    let shapes_graph_iri = "http://example.org/governance/shapes";
    fluree
        .stage_owned(model)
        .upsert_turtle(&format!(
            r"
            @prefix sh:   <http://www.w3.org/ns/shacl#> .
            @prefix rdf:  <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .
            @prefix xsd:  <http://www.w3.org/2001/XMLSchema#> .
            @prefix ex:   <http://example.org/ns/> .

            GRAPH <{shapes_graph_iri}> {{
                ex:PersonShape
                    rdf:type        sh:NodeShape ;
                    sh:targetClass  ex:Person ;
                    sh:property     ex:pshape_name .
                ex:pshape_name
                    sh:path     ex:name ;
                    sh:minCount 1 ;
                    sh:datatype xsd:string .
            }}
        "
        ))
        .execute()
        .await
        .expect("seed M shapes");
    seed_shapes_source_config(fluree, data_id, model_id, extra_shacl_config).await
}

/// Data ledger D's `#config`: SHACL on, with `f:shapesSource` pointing at
/// model ledger M's shapes graph. Returns D's post-config `LedgerState`.
async fn seed_shapes_source_config(
    fluree: &fluree_db_api::Fluree,
    data_id: &str,
    model_id: &str,
    extra_shacl_config: &str,
) -> fluree_db_api::LedgerState {
    let shapes_graph_iri = "http://example.org/governance/shapes";
    let config_iri = config_graph_iri(data_id);
    let r = fluree
        .stage_owned(genesis_ledger(fluree, data_id).await)
        .upsert_turtle(&format!(
            r"
            @prefix f:   <https://ns.flur.ee/db#> .
            @prefix rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .

            GRAPH <{config_iri}> {{
                <urn:cfg:main> rdf:type f:LedgerConfig .
                <urn:cfg:main> f:shaclDefaults <urn:cfg:shacl> .
                <urn:cfg:shacl> f:shaclEnabled true .
                {extra_shacl_config}
                <urn:cfg:shacl> f:shapesSource <urn:cfg:shapes-ref> .
                <urn:cfg:shapes-ref> rdf:type f:GraphRef ;
                                     f:graphSource <urn:cfg:shapes-src> .
                <urn:cfg:shapes-src> f:ledger <{model_id}> ;
                                     f:graphSelector <{shapes_graph_iri}> .
            }}
        "
        ))
        .execute()
        .await
        .expect("seed D cross-ledger SHACL config");
    r.ledger
}

fn assert_shacl_violation(err: fluree_db_api::ApiError, context: &str) {
    assert!(
        matches!(
            err,
            fluree_db_api::ApiError::Transact(fluree_db_transact::TransactError::ShaclViolation(_))
        ),
        "{context}: expected ShaclViolation, got: {err:?}"
    );
}

/// The direct-flake Turtle insert path resolves and enforces a cross-ledger
/// `f:shapesSource` just like the JSON-LD staging path.
#[tokio::test]
async fn turtle_insert_rejected_by_cross_ledger_shape() {
    let fluree = FlureeBuilder::memory().build_memory();
    let data = seed_cross_ledger_person_shape(
        &fluree,
        "test/cross-ledger-shapes/ttl-model:main",
        "test/cross-ledger-shapes/ttl-data:main",
        "",
    )
    .await;

    let err = fluree
        .insert_turtle(
            data,
            r"
            @prefix ex: <http://example.org/ns/> .
            @prefix rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .
            ex:alice rdf:type ex:Person .
        ",
        )
        .await
        .expect_err("violating Turtle insert under cross-ledger shape must be rejected");
    assert_shacl_violation(err, "turtle insert");

    // A conforming Turtle insert passes on the same path.
    let data_id = "test/cross-ledger-shapes/ttl-data:main";
    fluree
        .graph(data_id)
        .transact()
        .insert_turtle(
            r#"
            @prefix ex: <http://example.org/ns/> .
            @prefix rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .
            ex:bob rdf:type ex:Person ;
                   ex:name "Bob" .
        "#,
        )
        .commit()
        .await
        .expect("conforming Turtle insert must pass");
}

/// `Fluree::validate_ledger` resolves a cross-ledger `f:shapesSource` and
/// reports violations of M's shapes against D's committed state.
#[tokio::test]
async fn validate_ledger_reports_cross_ledger_shape_violations() {
    let fluree = FlureeBuilder::memory().build_memory();
    let data_id = "test/cross-ledger-shapes/validate-data:main";
    let data = seed_cross_ledger_person_shape(
        &fluree,
        "test/cross-ledger-shapes/validate-model:main",
        data_id,
        "<urn:cfg:shacl> f:validationMode f:ValidationWarn .",
    )
    .await;

    // Warn mode: the violating Person commits (with a logged warning) so
    // there is non-conforming state for the report to find.
    fluree
        .insert(
            data,
            &serde_json::json!({
                "@context": {"ex": "http://example.org/ns/"},
                "@id": "ex:alice",
                "@type": "ex:Person"
            }),
        )
        .await
        .expect("warn mode must admit the violating write");

    let report = fluree
        .validate_ledger(
            data_id,
            &fluree_db_api::validate::ValidateOptions::default(),
        )
        .await
        .expect("validate_ledger must resolve the cross-ledger shapes source");
    assert!(
        !report.conforms,
        "report must flag the missing ex:name (results: {:?})",
        report.results
    );
    // The cross-ledger path pins the data ledger's t, not the model's.
    let data_handle = fluree
        .ledger_cached(data_id)
        .await
        .expect("data ledger handle");
    assert_eq!(report.t, data_handle.t().await);
    assert!(
        report
            .results
            .iter()
            .any(|r| r.constraint_component.contains("MinCount")),
        "expected a MinCount violation, got: {:?}",
        report.results
    );
}

/// sh:sparql constraints survive the cross-ledger wire: the SPARQL text,
/// parsed at compile time on D, enforces against staged writes.
#[tokio::test]
async fn sh_sparql_constraint_enforced_across_ledgers() {
    let fluree = FlureeBuilder::memory().build_memory();

    let model_id = "test/cross-ledger-shapes/sparql-model:main";
    let model = genesis_ledger(&fluree, model_id).await;
    let shapes_graph_iri = "http://example.org/governance/shapes";
    fluree
        .stage_owned(model)
        .upsert_turtle(&format!(
            r#"
            @prefix sh:   <http://www.w3.org/ns/shacl#> .
            @prefix rdf:  <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .
            @prefix ex:   <http://example.org/ns/> .

            GRAPH <{shapes_graph_iri}> {{
                ex:PersonShape
                    rdf:type        sh:NodeShape ;
                    sh:targetClass  ex:Person ;
                    sh:sparql       ex:shortNameConstraint .
                ex:shortNameConstraint
                    sh:message "name shorter than 3 characters" ;
                    sh:select "SELECT $this ?value WHERE {{ $this <http://example.org/ns/name> ?value . FILTER(STRLEN(?value) < 3) }}" .
            }}
        "#
        ))
        .execute()
        .await
        .expect("seed M sh:sparql shape");

    let data_id = "test/cross-ledger-shapes/sparql-data:main";
    let data = genesis_ledger(&fluree, data_id).await;
    let config_iri = config_graph_iri(data_id);
    let r = fluree
        .stage_owned(data)
        .upsert_turtle(&format!(
            r"
            @prefix f:   <https://ns.flur.ee/db#> .
            @prefix rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .

            GRAPH <{config_iri}> {{
                <urn:cfg:main> rdf:type f:LedgerConfig .
                <urn:cfg:main> f:shaclDefaults <urn:cfg:shacl> .
                <urn:cfg:shacl> f:shaclEnabled true .
                <urn:cfg:shacl> f:shapesSource <urn:cfg:shapes-ref> .
                <urn:cfg:shapes-ref> rdf:type f:GraphRef ;
                                     f:graphSource <urn:cfg:shapes-src> .
                <urn:cfg:shapes-src> f:ledger <{model_id}> ;
                                     f:graphSelector <{shapes_graph_iri}> .
            }}
        "
        ))
        .execute()
        .await
        .expect("seed D config");
    let data = r.ledger;

    // The very first write on D mints the `ex:` namespace — sh:sparql
    // lowering runs against the STAGED registry, so the constraint must
    // already see the in-flight transaction's data.
    let err = fluree
        .insert(
            data,
            &json!({
                "@context": {"ex": "http://example.org/ns/"},
                "@id": "ex:al",
                "@type": "ex:Person",
                "ex:name": "Al"
            }),
        )
        .await
        .expect_err("2-char name must violate the sh:sparql constraint");
    assert_shacl_violation(err, "sh:sparql over the wire (first-mint namespace)");

    fluree
        .graph(data_id)
        .transact()
        .insert(&json!({
            "@context": {"ex": "http://example.org/ns/"},
            "@id": "ex:alice",
            "@type": "ex:Person",
            "ex:name": "Alice"
        }))
        .commit()
        .await
        .expect("3+-char name must conform");
}

/// A constraint over vocabulary the data ledger has never seen is silently
/// inert — never an error and never a spurious violation. The query's
/// unknown IRI lowers to a never-matching Sid, so it yields no rows.
#[tokio::test]
async fn sh_sparql_over_unknown_vocabulary_is_inert() {
    let fluree = FlureeBuilder::memory().build_memory();

    let model_id = "test/cross-ledger-shapes/unknown-vocab-model:main";
    let model = genesis_ledger(&fluree, model_id).await;
    let shapes_graph_iri = "http://example.org/governance/shapes";
    fluree
        .stage_owned(model)
        .upsert_turtle(&format!(
            r#"
            @prefix sh:   <http://www.w3.org/ns/shacl#> .
            @prefix rdf:  <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .
            @prefix ex:   <http://example.org/ns/> .

            GRAPH <{shapes_graph_iri}> {{
                ex:PersonShape
                    rdf:type        sh:NodeShape ;
                    sh:targetClass  ex:Person ;
                    sh:sparql       ex:futureConstraint .
                ex:futureConstraint
                    sh:message "future-vocab rule" ;
                    sh:select "SELECT $this ?value WHERE {{ $this <http://not-yet.example/anywhere#p> ?value }}" .
            }}
        "#
        ))
        .execute()
        .await
        .expect("seed M shape over unknown vocabulary");

    let data_id = "test/cross-ledger-shapes/unknown-vocab-data:main";
    let data = genesis_ledger(&fluree, data_id).await;
    let config_iri = config_graph_iri(data_id);
    let r = fluree
        .stage_owned(data)
        .upsert_turtle(&format!(
            r"
            @prefix f:   <https://ns.flur.ee/db#> .
            @prefix rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .

            GRAPH <{config_iri}> {{
                <urn:cfg:main> rdf:type f:LedgerConfig .
                <urn:cfg:main> f:shaclDefaults <urn:cfg:shacl> .
                <urn:cfg:shacl> f:shaclEnabled true .
                <urn:cfg:shacl> f:shapesSource <urn:cfg:shapes-ref> .
                <urn:cfg:shapes-ref> rdf:type f:GraphRef ;
                                     f:graphSource <urn:cfg:shapes-src> .
                <urn:cfg:shapes-src> f:ledger <{model_id}> ;
                                     f:graphSelector <{shapes_graph_iri}> .
            }}
        "
        ))
        .execute()
        .await
        .expect("seed D config");
    let data = r.ledger;

    fluree
        .insert(
            data,
            &json!({
                "@context": {"ex": "http://example.org/ns/"},
                "@id": "ex:alice",
                "@type": "ex:Person",
                "ex:name": "Alice"
            }),
        )
        .await
        .expect("constraint over never-seen vocabulary must be inert, not an error");
}

/// Compiled-shape reuse stays sound across model-ledger updates: repeated
/// transactions reuse the compiled shapes while M's head is unchanged, and a
/// shape change on M (here: `sh:deactivated true`, which must also survive
/// the wire) takes effect on the very next transaction.
#[tokio::test]
async fn model_head_advance_recompiles_shapes() {
    let fluree = FlureeBuilder::memory().build_memory();
    let model_id = "test/cross-ledger-shapes/cache-model:main";
    let data_id = "test/cross-ledger-shapes/cache-data:main";
    let data = seed_cross_ledger_person_shape(&fluree, model_id, data_id, "").await;

    // Conforming write first: registers D's `ex:` namespace so later
    // transactions have an empty namespace delta (the compile-cache
    // eligibility condition for cross-ledger sources).
    fluree
        .insert(
            data,
            &json!({
                "@context": {"ex": "http://example.org/ns/"},
                "@id": "ex:alice",
                "@type": "ex:Person",
                "ex:name": "Alice"
            }),
        )
        .await
        .expect("conforming Person must pass");

    // Two violating writes in a row: the first compiles + caches, the second
    // runs on the cached compile. Both must reject identically.
    for attempt in ["compile-and-store", "cache-hit"] {
        let err = fluree
            .graph(data_id)
            .transact()
            .insert(&json!({
                "@context": {"ex": "http://example.org/ns/"},
                "@id": "ex:bob",
                "@type": "ex:Person"
            }))
            .commit()
            .await
            .err()
            .unwrap_or_else(|| panic!("{attempt}: violating Person must be rejected"));
        assert!(
            err.to_string().contains("SHACL") || format!("{err:?}").contains("ShaclViolation"),
            "{attempt}: expected ShaclViolation, got: {err:?}"
        );
    }

    // Deactivate the shape on M — the head advance must invalidate the
    // cached compile, and sh:deactivated must survive the wire.
    fluree
        .graph(model_id)
        .transact()
        .upsert_turtle(
            r"
            @prefix sh: <http://www.w3.org/ns/shacl#> .
            @prefix ex: <http://example.org/ns/> .
            GRAPH <http://example.org/governance/shapes> {
                ex:PersonShape sh:deactivated true .
            }
        ",
        )
        .commit()
        .await
        .expect("deactivate shape on M");

    fluree
        .graph(data_id)
        .transact()
        .insert(&json!({
            "@context": {"ex": "http://example.org/ns/"},
            "@id": "ex:bob",
            "@type": "ex:Person"
        }))
        .commit()
        .await
        .expect("deactivated shape must no longer reject");
}

/// A model ledger dropped and created again under its name restarts at the
/// same `t`. D's compiled shapes are cached by the wire's origin, so a
/// recreated M with other shapes must still recompile.
#[tokio::test]
async fn recreated_model_ledger_shapes_replace_the_cached_compile() {
    let fluree = FlureeBuilder::memory().build_memory();
    let model_id = "test/cross-ledger-shapes/recreate-model:main";
    let data_id = "test/cross-ledger-shapes/recreate-data:main";
    let data = seed_cross_ledger_person_shape(&fluree, model_id, data_id, "").await;

    // Conforming write first: an empty namespace delta afterwards makes the
    // next transactions eligible for the compile cache.
    fluree
        .insert(
            data,
            &json!({
                "@context": {"ex": "http://example.org/ns/"},
                "@id": "ex:alice",
                "@type": "ex:Person",
                "ex:name": "Alice"
            }),
        )
        .await
        .expect("conforming Person must pass");
    let nameless_bob = || async {
        fluree
            .graph(data_id)
            .transact()
            .insert(&json!({
                "@context": {"ex": "http://example.org/ns/"},
                "@id": "ex:bob",
                "@type": "ex:Person"
            }))
            .commit()
            .await
    };
    let err = nameless_bob()
        .await
        .expect_err("M requires a name: compiled and cached");
    assert!(
        err.to_string().contains("SHACL") || format!("{err:?}").contains("ShaclViolation"),
        "expected ShaclViolation, got: {err:?}"
    );

    // The new M, at the dropped M's t, deactivates the shape.
    fluree
        .drop_ledger(
            "test/cross-ledger-shapes/recreate-model",
            fluree_db_api::DropMode::Hard,
        )
        .await
        .expect("drop M");
    seed_person_name_shape(&fluree, model_id, false).await;

    nameless_bob()
        .await
        .expect("the new M's deactivated shape must no longer reject");
}

/// Commit model ledger M: a Person shape requiring a name, active or not.
async fn seed_person_name_shape(fluree: &fluree_db_api::Fluree, model_id: &str, active: bool) {
    let deactivated = !active;
    fluree
        .stage_owned(genesis_ledger(fluree, model_id).await)
        .upsert_turtle(&format!(
            r"
            @prefix sh:   <http://www.w3.org/ns/shacl#> .
            @prefix rdf:  <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .
            @prefix ex:   <http://example.org/ns/> .
            GRAPH <http://example.org/governance/shapes> {{
                ex:PersonShape rdf:type sh:NodeShape ;
                               sh:targetClass ex:Person ;
                               sh:property ex:pshape_name ;
                               sh:deactivated {deactivated} .
                ex:pshape_name sh:path ex:name ; sh:minCount 1 .
            }}
        "
        ))
        .execute()
        .await
        .expect("seed M");
}

/// The reverse: a recreated M that rejects what the dropped one let through.
/// The compiled shapes cached from the dropped M must not keep passing it.
#[tokio::test]
async fn recreated_model_ledger_shapes_reject_what_the_cached_compile_passed() {
    let fluree = FlureeBuilder::memory().build_memory();
    let model_id = "test/cross-ledger-shapes/recreate-strict-model:main";
    let data_id = "test/cross-ledger-shapes/recreate-strict-data:main";
    seed_person_name_shape(&fluree, model_id, false).await;
    let data = seed_shapes_source_config(&fluree, data_id, model_id, "").await;

    // Conforming write first: an empty namespace delta afterwards makes the
    // next transactions eligible for the compile cache.
    fluree
        .insert(
            data,
            &json!({
                "@context": {"ex": "http://example.org/ns/"},
                "@id": "ex:alice",
                "@type": "ex:Person",
                "ex:name": "Alice"
            }),
        )
        .await
        .expect("conforming Person must pass");
    let nameless = |person: &'static str| {
        let fluree = &fluree;
        async move {
            fluree
                .graph(data_id)
                .transact()
                .insert(&json!({
                    "@context": {"ex": "http://example.org/ns/"},
                    "@id": person,
                    "@type": "ex:Person"
                }))
                .commit()
                .await
        }
    };
    nameless("ex:bob")
        .await
        .expect("M's shape is deactivated: compiled and cached");

    fluree
        .drop_ledger(
            "test/cross-ledger-shapes/recreate-strict-model",
            fluree_db_api::DropMode::Hard,
        )
        .await
        .expect("drop M");
    seed_person_name_shape(&fluree, model_id, true).await;

    let err = nameless("ex:carol")
        .await
        .expect_err("the new M, at the dropped M's t, requires a name");
    assert!(
        err.to_string().contains("SHACL") || format!("{err:?}").contains("ShaclViolation"),
        "expected ShaclViolation, got: {err:?}"
    );
}

/// A transaction reads a model ledger at the head its first cross-ledger
/// lookup found, for every operation it stages, as it reads its own ledger's
/// governance from the state it began on: a shape the model activates while
/// the transaction is open does not apply to the transaction's later
/// operations, also after a rollback stages the earlier ones again. A
/// transaction begun after that enforces it.
#[tokio::test]
async fn a_transaction_reads_a_model_ledger_at_one_head() {
    use fluree_db_api::{CommitOpts, TransactionOptions, TxnOperation};
    let fluree = FlureeBuilder::memory().build_memory();
    let model_id = "test/cross-ledger-shapes/txn-head-model:main";
    let data_id = "test/cross-ledger-shapes/txn-head-data:main";
    seed_person_name_shape(&fluree, model_id, false).await;
    seed_shapes_source_config(&fluree, data_id, model_id, "").await;
    let person = |id: &str, name: Option<&str>| {
        let mut node = json!({
            "@context": {"ex": "http://example.org/ns/"},
            "@id": id,
            "@type": "ex:Person"
        });
        if let Some(name) = name {
            node["ex:name"] = json!(name);
        }
        TxnOperation::Insert(node)
    };

    let mut txn = fluree
        .begin_transaction(data_id, TransactionOptions::default())
        .await
        .expect("begin");
    txn.stage(person("ex:alice", Some("Alice")))
        .await
        .expect("the first operation reads M, whose shape is deactivated");
    fluree
        .graph(model_id)
        .transact()
        .upsert_turtle(
            r"
            @prefix sh: <http://www.w3.org/ns/shacl#> .
            @prefix ex: <http://example.org/ns/> .
            GRAPH <http://example.org/governance/shapes> {
                ex:PersonShape sh:deactivated false .
            }
        ",
        )
        .commit()
        .await
        .expect("M activates its shape");
    let savepoint = txn.savepoint();
    txn.stage(person("ex:dave", Some("Dave")))
        .await
        .expect("a named Person conforms under either head");
    txn.rollback_to(savepoint)
        .await
        .expect("rolling back stages the first operation again");
    txn.stage(person("ex:bob", None))
        .await
        .expect("a later operation reads M at the head the first one read");
    txn.commit(CommitOpts::default())
        .await
        .expect("the transaction commits");

    let mut txn = fluree
        .begin_transaction(data_id, TransactionOptions::default())
        .await
        .expect("begin");
    let err = match txn.stage(person("ex:carol", None)).await {
        Err(err) => err,
        Ok(()) => txn
            .commit(CommitOpts::default())
            .await
            .expect_err("a new transaction reads M's new head"),
    };
    assert_shacl_violation(err, "a transaction begun after M's change");
}

const US_STATE_SHAPES_GRAPH: &str = "http://example.org/governance/shapes";

/// Commit model ledger `model`: a shape whose `ex:homeState` must be an
/// `ex:USState`, and the vocabulary of `states`, in one graph.
async fn seed_us_state_model(fluree: &fluree_db_api::Fluree, model: &str, states: &[&str]) {
    let members: String = states
        .iter()
        .map(|state| format!("ex:{state} rdf:type ex:USState .\n"))
        .collect();
    fluree
        .stage_owned(genesis_ledger(fluree, &format!("{model}:main")).await)
        .upsert_turtle(&format!(
            r"
            @prefix sh:   <http://www.w3.org/ns/shacl#> .
            @prefix rdf:  <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .
            @prefix ex:   <http://example.org/ns/> .

            GRAPH <{US_STATE_SHAPES_GRAPH}> {{
                ex:PersonShape rdf:type sh:NodeShape ;
                               sh:targetClass ex:Person ;
                               sh:property ex:pshape_state .
                ex:pshape_state sh:path ex:homeState ; sh:class ex:USState .
                {members}
            }}
        "
        ))
        .execute()
        .await
        .expect("seed M");
}

/// `sh:class` membership is read from M itself, not from the shapes wire.
/// With M recreated by another instance sharing the storage and nameservice,
/// nothing clears this instance's cached handle of the dropped M, which sits
/// at the `t` the new M reaches. Membership still comes from the new M.
#[tokio::test]
async fn sh_class_membership_follows_a_model_recreated_by_another_instance() {
    let (writer, reader) = instances_sharing_storage();
    let model = "test/cross-ledger-shapes/recreate-vocab-model";
    let data_id = "test/cross-ledger-shapes/recreate-vocab-data:main";
    seed_us_state_model(&writer, model, &["illinois", "iowa"]).await;
    seed_shapes_source_config(&writer, data_id, &format!("{model}:main"), "").await;

    let from_illinois = |person: &'static str| {
        let reader = &reader;
        async move {
            reader
                .graph(data_id)
                .transact()
                .insert(&json!({
                    "@context": {"ex": "http://example.org/ns/"},
                    "@id": person,
                    "@type": "ex:Person",
                    "ex:homeState": {"@id": "ex:illinois"}
                }))
                .commit()
                .await
        }
    };
    from_illinois("ex:alice")
        .await
        .expect("M lists Illinois, and the reader caches M");

    writer
        .drop_ledger(model, fluree_db_api::DropMode::Hard)
        .await
        .expect("drop M");
    seed_us_state_model(&writer, model, &["iowa"]).await;

    let err = from_illinois("ex:bob")
        .await
        .expect_err("the new M does not list Illinois");
    assert!(
        matches!(
            err,
            fluree_db_api::ApiError::Transact(fluree_db_transact::TransactError::ShaclViolation(_))
        ),
        "expected ShaclViolation, got: {err:?}"
    );
}

/// A `f:shapesSource` whose `f:ledger` names the data ledger itself is a
/// same-ledger reference in cross-ledger clothing. A write that stages under
/// the ledger's write lock (a SPARQL update always does) then opened the
/// "model" ledger through the ledger cache, whose read of that same lock
/// waited forever. The self-reference is now served from the state staging
/// already holds.
#[tokio::test]
async fn self_referencing_shapes_source_does_not_deadlock_a_locked_write() {
    use std::time::Duration;

    let fluree = FlureeBuilder::memory().build_memory();
    let data_id = "test/cross-ledger-shapes/self-ref:main";
    fluree.create_ledger(data_id).await.expect("create");
    let handle = fluree.ledger_cached(data_id).await.expect("cache");

    let shapes_graph_iri = "http://example.org/governance/shapes";
    let config_iri = config_graph_iri(data_id);
    let seed = format!(
        r"
        @prefix sh:   <http://www.w3.org/ns/shacl#> .
        @prefix rdf:  <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .
        @prefix xsd:  <http://www.w3.org/2001/XMLSchema#> .
        @prefix ex:   <http://example.org/ns/> .
        @prefix f:    <https://ns.flur.ee/db#> .

        GRAPH <{shapes_graph_iri}> {{
            ex:PersonShape
                rdf:type        sh:NodeShape ;
                sh:targetClass  ex:Person ;
                sh:property     ex:pshape_name .
            ex:pshape_name
                sh:path     ex:name ;
                sh:minCount 1 ;
                sh:datatype xsd:string .
        }}
        GRAPH <{config_iri}> {{
            <urn:cfg:main> rdf:type f:LedgerConfig .
            <urn:cfg:main> f:shaclDefaults <urn:cfg:shacl> .
            <urn:cfg:shacl> f:shaclEnabled true .
            <urn:cfg:shacl> f:shapesSource <urn:cfg:shapes-ref> .
            <urn:cfg:shapes-ref> rdf:type f:GraphRef ;
                                 f:graphSource <urn:cfg:shapes-src> .
            <urn:cfg:shapes-src> f:ledger <{data_id}> ;
                                 f:graphSelector <{shapes_graph_iri}> .
        }}
    "
    );
    fluree
        .stage(&handle)
        .upsert_turtle(&seed)
        .execute()
        .await
        .expect("seed shapes and a self-referencing config");

    let wait = Duration::from_secs(20);
    let ok = "PREFIX ex: <http://example.org/ns/> \
              INSERT DATA { ex:alice a ex:Person ; ex:name \"Alice\" }";
    tokio::time::timeout(wait, fluree.stage(&handle).sparql_update(ok).execute())
        .await
        .expect("the write completed instead of waiting on its own ledger lock")
        .expect("a conforming Person passes the self-referenced shape");

    let bad = "PREFIX ex: <http://example.org/ns/> INSERT DATA { ex:bob a ex:Person }";
    let err = tokio::time::timeout(wait, fluree.stage(&handle).sparql_update(bad).execute())
        .await
        .expect("the write completed instead of waiting on its own ledger lock")
        .expect_err("a Person without a name is rejected by the self-referenced shape");
    assert_shacl_violation(err, "self-referencing shapes source");
}

// =============================================================================
// A model ledger that goes away: validation artifacts resolve only where SHACL
// is enabled, and a config-only write never needs them
// =============================================================================

/// Model ledger M with the `ex:PersonShape` shapes graph, and data ledger D
/// whose config points `f:shapesSource` at it with `f:shaclEnabled` set to
/// `enabled`; then M is dropped. Returns D's id and M's name.
async fn seed_then_drop_shapes_model(
    fluree: &fluree_db_api::Fluree,
    tag: &str,
    enabled: bool,
) -> (String, String) {
    let model_name = format!("test/xl-dropped/{tag}-model");
    let model_id = format!("{model_name}:main");
    let data_id = format!("test/xl-dropped/{tag}-data:main");
    let shapes_graph_iri = "http://example.org/governance/shapes";
    fluree
        .stage_owned(genesis_ledger(fluree, &model_id).await)
        .upsert_turtle(&format!(
            r"
            @prefix sh:  <http://www.w3.org/ns/shacl#> .
            @prefix rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .
            @prefix ex:  <http://example.org/ns/> .

            GRAPH <{shapes_graph_iri}> {{
                ex:PersonShape rdf:type sh:NodeShape ;
                               sh:targetClass ex:Person ;
                               sh:property ex:pshape_name .
                ex:pshape_name sh:path ex:name ;
                               sh:minCount 1 .
            }}
        "
        ))
        .execute()
        .await
        .expect("seed M shapes");
    fluree
        .stage_owned(genesis_ledger(fluree, &data_id).await)
        .upsert_turtle(&format!(
            r"
            @prefix f:   <https://ns.flur.ee/db#> .
            @prefix rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .

            GRAPH <{config_iri}> {{
                <urn:cfg:main> rdf:type f:LedgerConfig .
                <urn:cfg:main> f:shaclDefaults <urn:cfg:shacl> .
                <urn:cfg:shacl> f:shaclEnabled {enabled} .
                <urn:cfg:shacl> f:shapesSource <urn:cfg:shapes-ref> .
                <urn:cfg:shapes-ref> rdf:type f:GraphRef ;
                                     f:graphSource <urn:cfg:shapes-src> .
                <urn:cfg:shapes-src> f:ledger <{model_id}> ;
                                     f:graphSelector <{shapes_graph_iri}> .
            }}
        ",
            config_iri = config_graph_iri(&data_id),
        ))
        .execute()
        .await
        .expect("seed D cross-ledger SHACL config");
    fluree
        .drop_ledger(&model_name, fluree_db_api::DropMode::Soft)
        .await
        .expect("drop M");
    (data_id, model_name)
}

fn nameless_person(id: &str) -> serde_json::Value {
    json!({"@context": {"ex": "http://example.org/ns/"}, "@id": id, "@type": "ex:Person"})
}

/// The dropped-model brick: with SHACL disabled, the configured shapes source
/// is never resolved, so dropping the model ledger it names blocks nothing.
/// A data write and a config write both commit.
#[tokio::test]
async fn dropped_shapes_model_does_not_block_writes_where_shacl_is_off() {
    let fluree = FlureeBuilder::memory().build_memory();
    let (data_id, _) = seed_then_drop_shapes_model(&fluree, "off", false).await;

    fluree
        .graph(&data_id)
        .transact()
        .insert(&nameless_person("ex:alice"))
        .commit()
        .await
        .expect("SHACL is off: the data write never resolves the dropped model");
    fluree
        .graph(&data_id)
        .transact()
        .sparql_update(&format!(
            "PREFIX f: <https://ns.flur.ee/db#> \
             INSERT DATA {{ GRAPH <{}> {{ <urn:cfg:shacl> f:validationMode f:ValidationWarn }} }}",
            config_graph_iri(&data_id)
        ))
        .commit()
        .await
        .expect("a config write never resolves the dropped model");
}

/// Where SHACL is enabled, a data write whose shapes model is gone fails
/// closed and names the model. The config repair that disables SHACL commits
/// (a config-only write is never validated), through JSON-LD and through
/// SPARQL alike, and data writes commit after it.
#[tokio::test]
async fn dropped_shapes_model_fails_closed_and_the_config_repair_commits() {
    for surface in ["json-ld", "sparql"] {
        let fluree = FlureeBuilder::memory().build_memory();
        let (data_id, model_name) =
            seed_then_drop_shapes_model(&fluree, &format!("on-{surface}"), true).await;

        let err = fluree
            .graph(&data_id)
            .transact()
            .insert(&nameless_person("ex:alice"))
            .commit()
            .await
            .expect_err("SHACL is on and its shapes source is gone: fail closed");
        assert!(
            err.to_string().contains(&model_name),
            "{surface}: the refusal names the missing model ledger: {err}"
        );

        match surface {
            "json-ld" => fluree
                .graph(&data_id)
                .transact()
                .upsert(&json!({
                    "@context": {"f": "https://ns.flur.ee/db#"},
                    "@id": "urn:cfg:shacl",
                    "@graph": "config",
                    "f:shaclEnabled": false
                }))
                .commit()
                .await
                .expect("json-ld: the config repair commits"),
            _ => fluree
                .graph(&data_id)
                .transact()
                .sparql_update(&format!(
                    "PREFIX f: <https://ns.flur.ee/db#> \
                     DELETE {{ GRAPH <{cfg}> {{ <urn:cfg:shacl> f:shaclEnabled ?on }} }} \
                     INSERT {{ GRAPH <{cfg}> {{ <urn:cfg:shacl> f:shaclEnabled false }} }} \
                     WHERE {{ GRAPH <{cfg}> {{ <urn:cfg:shacl> f:shaclEnabled ?on }} }}",
                    cfg = config_graph_iri(&data_id)
                ))
                .commit()
                .await
                .expect("sparql: the config repair commits"),
        };

        fluree
            .graph(&data_id)
            .transact()
            .insert(&nameless_person("ex:bob"))
            .commit()
            .await
            .unwrap_or_else(|e| panic!("{surface}: after the repair data writes commit: {e}"));
    }
}

/// A cross-ledger `f:schemaSource` (the ontology SHACL targeting reads) whose
/// model ledger is gone blocks nothing while SHACL is off: the transaction
/// path resolves it only for SHACL, and a policy context that would read it
/// is built only where policy applies.
#[tokio::test]
async fn dropped_schema_model_does_not_block_writes_where_shacl_is_off() {
    let fluree = FlureeBuilder::memory().build_memory();
    let model_name = "test/xl-dropped/schema-model";
    let model_id = format!("{model_name}:main");
    let data_id = "test/xl-dropped/schema-data:main";
    let ontology_graph_iri = "http://example.org/governance/ontology";
    fluree
        .stage_owned(genesis_ledger(&fluree, &model_id).await)
        .upsert_turtle(&format!(
            r"
            @prefix rdfs: <http://www.w3.org/2000/01/rdf-schema#> .
            @prefix ex:   <http://example.org/ns/> .

            GRAPH <{ontology_graph_iri}> {{ ex:Manager rdfs:subClassOf ex:Employee . }}
        "
        ))
        .execute()
        .await
        .expect("seed M ontology");
    let data = fluree
        .stage_owned(genesis_ledger(&fluree, data_id).await)
        .upsert_turtle(&format!(
            r"
            @prefix f:   <https://ns.flur.ee/db#> .
            @prefix rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .

            GRAPH <{config_iri}> {{
                <urn:cfg:main> rdf:type f:LedgerConfig ;
                               f:reasoningDefaults <urn:cfg:reason> .
                <urn:cfg:reason> f:schemaSource <urn:cfg:schema-ref> .
                <urn:cfg:schema-ref> rdf:type f:GraphRef ;
                                     f:graphSource <urn:cfg:schema-src> .
                <urn:cfg:schema-src> f:ledger <{model_id}> ;
                                     f:graphSelector <{ontology_graph_iri}> .
            }}
        ",
            config_iri = config_graph_iri(data_id),
        ))
        .execute()
        .await
        .expect("seed D cross-ledger schema config")
        .ledger;
    fluree
        .drop_ledger(model_name, fluree_db_api::DropMode::Soft)
        .await
        .expect("drop M");

    // No policy input: no policy context, so nothing reads the schema.
    let policy = fluree_db_api::build_transact_policy_context(
        &fluree,
        &data.snapshot,
        data.novelty.as_ref(),
        Some(data.novelty.as_ref()),
        data.t(),
        &fluree_db_api::GovernanceOptions::default(),
    )
    .await
    .expect("a write without policy does not resolve the schema source");
    assert!(policy.is_none());

    fluree
        .graph(data_id)
        .transact()
        .insert(&json!({
            "@context": {"ex": "http://example.org/ns/"},
            "@id": "ex:grace",
            "@type": "ex:Manager"
        }))
        .commit()
        .await
        .expect("SHACL is off: the data write never resolves the dropped ontology model");
}

/// Model ledger M holding `shapes` (Turtle statements, placed in the shapes
/// graph) and data ledger D whose `f:shapesSource` points at it. `m:` is a
/// namespace only M uses. Returns D's post-config `LedgerState`.
async fn seed_model_namespace_shapes(
    fluree: &fluree_db_api::Fluree,
    model_id: &str,
    data_id: &str,
    shapes: &str,
    extra_shacl_config: &str,
) -> fluree_db_api::LedgerState {
    let shapes_graph_iri = "http://example.org/governance/shapes";
    fluree
        .stage_owned(genesis_ledger(fluree, model_id).await)
        .upsert_turtle(&format!(
            r"
            @prefix sh:   <http://www.w3.org/ns/shacl#> .
            @prefix rdf:  <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .
            @prefix xsd:  <http://www.w3.org/2001/XMLSchema#> .
            @prefix ex:   <http://example.org/ns/> .
            @prefix m:    <http://model.example/shapes/> .

            GRAPH <{shapes_graph_iri}> {{
                {shapes}
            }}
        "
        ))
        .execute()
        .await
        .expect("seed M shapes");
    seed_shapes_source_config(fluree, data_id, model_id, extra_shacl_config).await
}

fn model_namespace_doc(body: serde_json::Value) -> serde_json::Value {
    let mut doc = json!({
        "@context": {
            "ex": "http://example.org/ns/",
            "m": "http://model.example/shapes/"
        },
        "@type": "ex:Person"
    });
    doc.as_object_mut()
        .expect("object")
        .extend(body.as_object().expect("object").clone());
    doc
}

/// Shapes whose own IRIs, or whose constraint terms, sit in the model
/// ledger's namespace.
#[tokio::test]
async fn cross_ledger_shapes_with_model_namespace_terms() {
    // (label, M's shapes, a Person the shapes refuse, a Person they accept)
    let cases = [
        (
            "node shape IRI",
            r"m:PersonShape sh:targetClass ex:Person ; sh:property ex:pshape_name .
              ex:pshape_name sh:path ex:name ; sh:minCount 1 .",
            json!({"@id": "ex:alice"}),
            json!({"@id": "ex:bob", "ex:name": "Bob"}),
        ),
        (
            "property shape IRI",
            r"ex:PersonShape sh:targetClass ex:Person ; sh:property m:pshape_name .
              m:pshape_name sh:path ex:name ; sh:minCount 1 .",
            json!({"@id": "ex:alice"}),
            json!({"@id": "ex:bob", "ex:name": "Bob"}),
        ),
        (
            "urn shape IRIs",
            r"<urn:shape:Person> sh:targetClass ex:Person ; sh:property <urn:shape:Person-name> .
              <urn:shape:Person-name> sh:path ex:name ; sh:minCount 1 .",
            json!({"@id": "ex:alice"}),
            json!({"@id": "ex:bob", "ex:name": "Bob"}),
        ),
        (
            "sh:node shape IRI",
            r"ex:PersonShape sh:targetClass ex:Person ; sh:node m:NamedShape .
              m:NamedShape sh:property [ sh:path ex:name ; sh:minCount 1 ] .",
            json!({"@id": "ex:alice"}),
            json!({"@id": "ex:bob", "ex:name": "Bob"}),
        ),
        (
            "sh:path property",
            r"ex:PersonShape sh:targetClass ex:Person ; sh:property ex:pshape_name .
              ex:pshape_name sh:path m:name ; sh:minCount 1 .",
            json!({"@id": "ex:alice"}),
            json!({"@id": "ex:bob", "m:name": "Bob"}),
        ),
        (
            "sh:hasValue IRI",
            r"ex:PersonShape sh:targetClass ex:Person ; sh:property ex:pshape_state .
              ex:pshape_state sh:path ex:state ; sh:hasValue m:Active .",
            json!({"@id": "ex:alice", "ex:state": {"@id": "ex:Other"}}),
            json!({"@id": "ex:bob", "ex:state": {"@id": "m:Active"}}),
        ),
        (
            "sh:in IRIs",
            r"ex:PersonShape sh:targetClass ex:Person ; sh:property ex:pshape_state .
              ex:pshape_state sh:path ex:state ; sh:in ( m:Active m:Closed ) .",
            json!({"@id": "ex:alice", "ex:state": {"@id": "ex:Other"}}),
            json!({"@id": "ex:bob", "ex:state": {"@id": "m:Active"}}),
        ),
        (
            "sh:class IRI",
            r"ex:PersonShape sh:targetClass ex:Person ; sh:property ex:pshape_state .
              ex:pshape_state sh:path ex:state ; sh:class m:State .",
            json!({"@id": "ex:alice", "ex:state": {"@id": "ex:Other"}}),
            json!({"@id": "ex:bob", "ex:state": {"@id": "ex:Open", "@type": "m:State"}}),
        ),
    ];

    // Every case runs, so one failure does not hide the others.
    let mut failures = Vec::new();
    for (i, (label, shapes, refused, accepted)) in cases.into_iter().enumerate() {
        let fluree = FlureeBuilder::memory().build_memory();
        let data_id = format!("test/cross-ledger-shapes/model-ns-data-{i}:main");
        let data = seed_model_namespace_shapes(
            &fluree,
            &format!("test/cross-ledger-shapes/model-ns-model-{i}:main"),
            &data_id,
            shapes,
            "",
        )
        .await;

        match fluree.insert(data, &model_namespace_doc(refused)).await {
            Err(fluree_db_api::ApiError::Transact(
                fluree_db_transact::TransactError::ShaclViolation(_),
            )) => {}
            Err(e) => failures.push(format!("{label}: expected a ShaclViolation, got: {e:?}")),
            Ok(_) => failures.push(format!("{label}: the refused Person committed")),
        }

        if let Err(e) = fluree
            .graph(&data_id)
            .transact()
            .insert(&model_namespace_doc(accepted))
            .commit()
            .await
        {
            failures.push(format!("{label}: the accepted Person was refused: {e:?}"));
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

/// `validate_ledger` reads the same shapes as the transaction path, and its
/// results name the model ledger's shape IRIs.
#[tokio::test]
async fn validate_ledger_names_model_namespace_shapes() {
    let fluree = FlureeBuilder::memory().build_memory();
    let data_id = "test/cross-ledger-shapes/model-ns-validate-data:main";
    let data = seed_model_namespace_shapes(
        &fluree,
        "test/cross-ledger-shapes/model-ns-validate-model:main",
        data_id,
        r"m:PersonShape sh:targetClass ex:Person ; sh:property m:pshape_name .
          m:pshape_name sh:path ex:name ; sh:minCount 1 .",
        "<urn:cfg:shacl> f:validationMode f:ValidationWarn .",
    )
    .await;

    fluree
        .insert(data, &model_namespace_doc(json!({"@id": "ex:alice"})))
        .await
        .expect("warn mode must admit the violating write");

    let report = fluree
        .validate_ledger(
            data_id,
            &fluree_db_api::validate::ValidateOptions::default(),
        )
        .await
        .expect("validate_ledger must resolve the cross-ledger shapes source");
    assert!(
        report
            .results
            .iter()
            .any(|r| r.constraint_component.contains("MinCount")),
        "expected a MinCount violation, got: {:?}",
        report.results
    );
    assert!(
        report.results.iter().any(|r| {
            r.source_shape == "http://model.example/shapes/PersonShape"
                && r.source_constraint.as_deref() == Some("http://model.example/shapes/pshape_name")
        }),
        "the result names the model's shape IRIs, got: {:?}",
        report.results
    );
}

/// Shapes are compiled again when the data ledger registers a namespace: the
/// property a shape names is then the one the data carries.
#[tokio::test]
async fn compiled_shapes_follow_the_data_ledgers_namespace_table() {
    let fluree = FlureeBuilder::memory().build_memory();
    let data_id = "test/cross-ledger-shapes/model-ns-late-data:main";
    let data = seed_model_namespace_shapes(
        &fluree,
        "test/cross-ledger-shapes/model-ns-late-model:main",
        data_id,
        r"ex:PersonShape sh:targetClass ex:Person ; sh:property ex:pshape_name .
          ex:pshape_name sh:path m:name ; sh:minCount 1 .",
        "",
    )
    .await;
    let insert = |doc: serde_json::Value| {
        let fluree = &fluree;
        async move {
            fluree
                .graph(data_id)
                .transact()
                .insert(&model_namespace_doc(doc))
                .commit()
                .await
        }
    };

    // Registers `ex:`, so the next transaction adds no namespace and its
    // compile is the one kept for reuse.
    fluree
        .insert(
            data,
            &json!({"@id": "http://example.org/ns/thing", "http://example.org/ns/label": "x"}),
        )
        .await
        .expect("seed the ex: namespace");
    let err = insert(json!({"@id": "ex:alice"}))
        .await
        .expect_err("a Person without m:name is refused before D uses m:");
    assert_shacl_violation(err, "before D uses m:");

    // Registers `m:`.
    insert(json!({"@id": "ex:bob", "m:name": "Bob"}))
        .await
        .expect("the first m:name commits");

    insert(json!({"@id": "ex:carol", "m:name": "Carol"}))
        .await
        .expect("m:name satisfies the shape once D uses m:");
    let err = insert(json!({"@id": "ex:dave"}))
        .await
        .expect_err("a Person without m:name is still refused");
    assert_shacl_violation(err, "after D uses m:");
}

/// A subclass edge from the model ledger whose subclass sits in a namespace
/// the data ledger first registers in the transaction being validated.
#[tokio::test]
async fn cross_ledger_schema_subclass_in_a_new_namespace() {
    let fluree = FlureeBuilder::memory().build_memory();
    let model_id = "test/cross-ledger-schema/new-ns-model:main";
    let ontology_graph_iri = "http://example.org/governance/ontology";
    fluree
        .stage_owned(genesis_ledger(&fluree, model_id).await)
        .upsert_turtle(&format!(
            r"
            @prefix rdfs: <http://www.w3.org/2000/01/rdf-schema#> .
            @prefix ex:   <http://example.org/ns/> .

            GRAPH <{ontology_graph_iri}> {{
                <http://org.example/Manager> rdfs:subClassOf ex:Employee .
            }}
        "
        ))
        .execute()
        .await
        .expect("seed M ontology");

    let data_id = "test/cross-ledger-schema/new-ns-data:main";
    let config_iri = config_graph_iri(data_id);
    let data = fluree
        .stage_owned(genesis_ledger(&fluree, data_id).await)
        .upsert_turtle(&format!(
            r"
            @prefix f:    <https://ns.flur.ee/db#> .
            @prefix rdf:  <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .
            @prefix sh:   <http://www.w3.org/ns/shacl#> .
            @prefix ex:   <http://example.org/ns/> .

            ex:EmployeeShape rdf:type sh:NodeShape ;
                sh:targetClass ex:Employee ;
                sh:property ex:EmployeeShape-name .
            ex:EmployeeShape-name sh:path ex:name ;
                sh:minCount 1 .

            GRAPH <{config_iri}> {{
                <urn:cfg:main> rdf:type f:LedgerConfig ;
                               f:shaclDefaults <urn:cfg:shacl> ;
                               f:reasoningDefaults <urn:cfg:reason> .
                <urn:cfg:shacl> f:shaclEnabled true .
                <urn:cfg:reason> f:schemaSource <urn:cfg:schema-ref> .
                <urn:cfg:schema-ref> rdf:type f:GraphRef ;
                                     f:graphSource <urn:cfg:schema-src> .
                <urn:cfg:schema-src> f:ledger <{model_id}> ;
                                     f:graphSelector <{ontology_graph_iri}> .
            }}
        "
        ))
        .execute()
        .await
        .expect("seed D shape + cross-ledger schema config")
        .ledger;

    let err = fluree
        .insert(
            data,
            &json!({
                "@id": "http://example.org/ns/grace",
                "@type": "http://org.example/Manager"
            }),
        )
        .await
        .expect_err("a Manager is an Employee, and this one has no name");
    assert_shacl_violation(err, "first Manager");

    fluree
        .graph(data_id)
        .transact()
        .insert(&json!({
            "@id": "http://example.org/ns/hana",
            "@type": "http://org.example/Manager",
            "http://example.org/ns/name": "Hana"
        }))
        .commit()
        .await
        .expect("a named Manager commits");
}

/// A compile made for an operation inside a multi-operation request is never
/// reused by a later write. The request's earlier operations may have
/// registered namespaces it never commits, and a later commit can then give
/// those codes to other namespaces.
#[tokio::test]
async fn an_uncommitted_transactions_compile_is_not_reused() {
    use fluree_db_api::{TransactionOptions, TxnOperation};
    let fluree = FlureeBuilder::memory().build_memory();
    let data_id = "test/cross-ledger-shapes/model-ns-txn-data:main";
    let data = seed_model_namespace_shapes(
        &fluree,
        "test/cross-ledger-shapes/model-ns-txn-model:main",
        data_id,
        r"ex:PersonShape sh:targetClass ex:Person ; sh:property ex:pshape_name .
          ex:pshape_name sh:path m:name ; sh:minCount 1 .",
        "",
    )
    .await;
    fluree
        .insert(
            data,
            &json!({"@id": "http://example.org/ns/thing", "http://example.org/ns/label": "x"}),
        )
        .await
        .expect("seed the ex: namespace");

    let mut txn = fluree
        .begin_transaction(data_id, TransactionOptions::default())
        .await
        .expect("begin");
    txn.stage(TxnOperation::Insert(json!({
        "@id": "http://example.org/ns/seed",
        "http://model.example/shapes/other": 1
    })))
    .await
    .expect("the first operation registers m:");
    txn.stage(TxnOperation::Insert(model_namespace_doc(
        json!({"@id": "ex:carol", "m:name": "Carol"}),
    )))
    .await
    .expect("a Person with m:name conforms");
    drop(txn);

    // Takes the code the dropped request gave `m:`.
    fluree
        .graph(data_id)
        .transact()
        .insert(&json!({"@id": "http://example.org/ns/q", "http://q.example/label": "q"}))
        .commit()
        .await
        .expect("register q:");

    let err = fluree
        .graph(data_id)
        .transact()
        .insert(&json!({
            "@id": "http://example.org/ns/bob",
            "@type": "http://example.org/ns/Person",
            "http://q.example/name": "Bob"
        }))
        .commit()
        .await
        .expect_err("a Person without m:name is refused");
    assert_shacl_violation(err, "after a dropped transaction");
}

/// A shape literal whose datatype the data ledger has never written matches
/// nothing there until it does, and does not stop writes the shape is not
/// about.
#[tokio::test]
async fn shape_literal_in_an_unseen_datatype_namespace() {
    let fluree = FlureeBuilder::memory().build_memory();
    let data_id = "test/cross-ledger-shapes/model-dt-data:main";
    let data = seed_model_namespace_shapes(
        &fluree,
        "test/cross-ledger-shapes/model-dt-model:main",
        data_id,
        r#"ex:PersonShape sh:targetClass ex:Person ; sh:property ex:pshape_code .
          ex:pshape_code sh:path ex:code ; sh:in ( "A"^^<http://model.example/dt#Code> ) ."#,
        "",
    )
    .await;
    fluree
        .insert(
            data,
            &json!({"@id": "http://example.org/ns/thing", "http://example.org/ns/label": "x"}),
        )
        .await
        .expect("a write the shape is not about commits");

    let code = |id: &str, value: &str| {
        json!({
            "@id": format!("http://example.org/ns/{id}"),
            "@type": "http://example.org/ns/Person",
            "http://example.org/ns/code": {"@value": value, "@type": "http://model.example/dt#Code"}
        })
    };
    let err = fluree
        .graph(data_id)
        .transact()
        .insert(&code("bob", "B"))
        .commit()
        .await
        .expect_err("a code outside sh:in is refused");
    assert_shacl_violation(err, "a code outside sh:in");
    fluree
        .graph(data_id)
        .transact()
        .insert(&code("alice", "A"))
        .commit()
        .await
        .expect("the code sh:in lists conforms");
}

/// Model ledger M holds the shapes and the vocabulary, all under `skos:`, a
/// namespace data ledger D has never registered. M's shape triples naming
/// `skos:` terms still constrain D: a concept of another vocabulary and an
/// IRI that is no concept are both rejected.
#[tokio::test]
async fn shape_terms_in_a_namespace_the_data_ledger_lacks_are_enforced() {
    let fluree = FlureeBuilder::memory().build_memory();
    let model_id = "test/cross-ledger-shapes/skos-model:main";
    let data_id = "test/cross-ledger-shapes/skos-data:main";
    let shapes_graph_iri = "http://example.org/governance/shapes";
    fluree
        .stage_owned(genesis_ledger(&fluree, model_id).await)
        .upsert_turtle(&format!(
            r"
            @prefix sh:   <http://www.w3.org/ns/shacl#> .
            @prefix skos: <http://www.w3.org/2004/02/skos/core#> .
            @prefix ex:   <http://example.org/ns/> .

            GRAPH <{shapes_graph_iri}> {{
                ex:WidgetShape a sh:NodeShape ;
                    sh:targetClass ex:Widget ;
                    sh:property ex:WidgetShape-status .
                ex:WidgetShape-status sh:path ex:status ;
                    sh:class skos:Concept ;
                    sh:node ex:WidgetShape-status-scheme .
                ex:WidgetShape-status-scheme a sh:NodeShape ;
                    sh:property [ sh:path skos:inScheme ; sh:hasValue ex:Status ; sh:minCount 1 ] .

                <http://example.org/ns/status/active> a skos:Concept ; skos:inScheme ex:Status .
                <http://example.org/ns/other/x>       a skos:Concept ; skos:inScheme ex:Other .
            }}
        "
        ))
        .execute()
        .await
        .expect("seed M shapes + vocabulary");
    let data = seed_shapes_source_config(&fluree, data_id, model_id, "").await;

    let widget = |id: &str, status: &str| {
        json!({
            "@context": {"ex": "http://example.org/ns/"},
            "@id": id,
            "@type": "ex:Widget",
            "ex:status": {"@id": status}
        })
    };
    let err = fluree
        .insert(
            data.clone(),
            &widget("ex:w1", "http://example.org/ns/other/x"),
        )
        .await
        .expect_err("a concept of another vocabulary must be rejected");
    assert_shacl_violation(err, "concept of ex:Other");
    let err = fluree
        .insert(
            data.clone(),
            &widget("ex:w2", "http://example.org/ns/nowhere"),
        )
        .await
        .expect_err("an IRI that is no skos:Concept must be rejected");
    assert_shacl_violation(err, "not a concept");

    // The vocabulary check itself, with the concept's scheme in D.
    fluree
        .insert(
            data,
            &json!({
                "@context": {
                    "ex": "http://example.org/ns/",
                    "skos": "http://www.w3.org/2004/02/skos/core#"
                },
                "@id": "ex:w3",
                "@type": "ex:Widget",
                "ex:status": {
                    "@id": "http://example.org/ns/status/active",
                    "skos:inScheme": {"@id": "ex:Status"}
                }
            }),
        )
        .await
        .expect("a concept of ex:Status conforms");
}

/// A compile of M's shapes made before D registered a namespace is not
/// reused after a commit registers it: the shape names the namespace's
/// terms the way D now stores them.
#[tokio::test]
async fn shapes_compiled_before_a_namespace_is_registered_are_not_reused() {
    let fluree = FlureeBuilder::memory().build_memory();
    let model_id = "test/cross-ledger-shapes/ns-cache-model:main";
    let data_id = "test/cross-ledger-shapes/ns-cache-data:main";
    let shapes_graph_iri = "http://example.org/governance/shapes";
    fluree
        .stage_owned(genesis_ledger(&fluree, model_id).await)
        .upsert_turtle(&format!(
            r"
            @prefix sh:   <http://www.w3.org/ns/shacl#> .
            @prefix skos: <http://www.w3.org/2004/02/skos/core#> .
            @prefix ex:   <http://example.org/ns/> .

            GRAPH <{shapes_graph_iri}> {{
                ex:ThingShape a sh:NodeShape ;
                    sh:targetClass ex:Thing ;
                    sh:property [ sh:path skos:prefLabel ; sh:minCount 1 ] .
            }}
        "
        ))
        .execute()
        .await
        .expect("seed M shapes");
    let data = seed_shapes_source_config(&fluree, data_id, model_id, "").await;
    // Register `ex:` so the writes below introduce no namespace but `skos:`.
    let data = fluree
        .insert(
            data,
            &json!({"@id": "http://example.org/ns/seed", "http://example.org/ns/p": "x"}),
        )
        .await
        .expect("seed ex: namespace")
        .ledger;

    let thing = |id: &str, label: Option<&str>| {
        let mut doc = json!({
            "@context": {
                "ex": "http://example.org/ns/",
                "skos": "http://www.w3.org/2004/02/skos/core#"
            },
            "@id": id,
            "@type": "ex:Thing"
        });
        if let Some(label) = label {
            doc["skos:prefLabel"] = json!(label);
        }
        doc
    };
    let err = fluree
        .insert(data.clone(), &thing("ex:t1", None))
        .await
        .expect_err("a Thing without skos:prefLabel must be rejected");
    assert_shacl_violation(err, "before skos: is registered");
    let data = fluree
        .insert(data, &thing("ex:t2", Some("Two")))
        .await
        .expect("registers skos:")
        .ledger;
    let data = fluree
        .insert(data, &thing("ex:t3", Some("Three")))
        .await
        .expect("a labelled Thing conforms once skos: is registered")
        .ledger;
    let err = fluree
        .insert(data, &thing("ex:t4", None))
        .await
        .expect_err("a Thing without skos:prefLabel must still be rejected");
    assert_shacl_violation(err, "after skos: is registered");
}

/// Model ledger M requires `skos:prefLabel` on every `ex:Thing`; data ledger D
/// has `ex:` registered but not `skos:`. Returns D's id.
async fn seed_savepoint_ledgers(fluree: &fluree_db_api::Fluree) -> &'static str {
    let model_id = "test/cross-ledger-shapes/savepoint-model:main";
    let data_id = "test/cross-ledger-shapes/savepoint-data:main";
    let shapes_graph_iri = "http://example.org/governance/shapes";
    fluree
        .stage_owned(genesis_ledger(fluree, model_id).await)
        .upsert_turtle(&format!(
            r"
            @prefix sh:   <http://www.w3.org/ns/shacl#> .
            @prefix skos: <http://www.w3.org/2004/02/skos/core#> .
            @prefix ex:   <http://example.org/ns/> .

            GRAPH <{shapes_graph_iri}> {{
                ex:ThingShape a sh:NodeShape ;
                    sh:targetClass ex:Thing ;
                    sh:property [ sh:path skos:prefLabel ; sh:minCount 1 ] .
            }}
        "
        ))
        .execute()
        .await
        .expect("seed M shapes");
    let data = seed_shapes_source_config(fluree, data_id, model_id, "").await;
    fluree
        .insert(
            data,
            &json!({"@id": "http://example.org/ns/seed", "http://example.org/ns/tag": "seed"}),
        )
        .await
        .expect("seed ex: namespace");
    data_id
}

/// A compile made inside a transaction is not reused after a rollback to a
/// savepoint lets a later operation register a different namespace under the
/// same code.
#[tokio::test]
async fn shapes_compiled_before_a_savepoint_rollback_are_not_reused() {
    use fluree_db_api::{TransactionOptions, TxnOperation};

    let fluree = FlureeBuilder::memory().build_memory();
    let data_id = seed_savepoint_ledgers(&fluree).await;
    let mut tx = fluree
        .begin_transaction(data_id, TransactionOptions::default())
        .await
        .expect("begin");
    let savepoint = tx.savepoint();
    // Registers a namespace, then compiles M's shapes with `skos:` unknown.
    for (id, key) in [
        ("first", "https://colors.example/ns#color"),
        ("second", "http://example.org/ns/tag"),
    ] {
        tx.stage(TxnOperation::Insert(
            json!({"@id": format!("http://example.org/ns/{id}"), key: "tag"}),
        ))
        .await
        .expect("stage");
    }
    tx.rollback_to(savepoint).await.expect("rollback");
    // `skos:` takes the code the rolled-back namespace had.
    tx.stage(TxnOperation::Insert(json!({
        "@id": "http://example.org/ns/seedLabel",
        "http://www.w3.org/2004/02/skos/core#prefLabel": "seed"
    })))
    .await
    .expect("registers skos:");
    tx.stage(TxnOperation::Insert(json!({
        "@id": "http://example.org/ns/valid",
        "@type": "http://example.org/ns/Thing",
        "http://www.w3.org/2004/02/skos/core#prefLabel": "Valid"
    })))
    .await
    .expect("a Thing with its required label conforms after the rollback");
}

/// The mirror of the test above: a compile that names `skos:prefLabel` by a
/// code a rollback hands to another namespace would accept a Thing carrying
/// only that namespace's `prefLabel`.
#[tokio::test]
async fn shapes_compiled_before_a_savepoint_rollback_do_not_accept_a_recoded_path() {
    use fluree_db_api::{TransactionOptions, TxnOperation};

    let fluree = FlureeBuilder::memory().build_memory();
    let data_id = seed_savepoint_ledgers(&fluree).await;
    let mut tx = fluree
        .begin_transaction(data_id, TransactionOptions::default())
        .await
        .expect("begin");
    let savepoint = tx.savepoint();
    // Registers `skos:`, then compiles M's shapes with `skos:prefLabel` coded.
    tx.stage(TxnOperation::Insert(json!({
        "@id": "http://example.org/ns/first",
        "http://www.w3.org/2004/02/skos/core#prefLabel": "first"
    })))
    .await
    .expect("registers skos:");
    tx.stage(TxnOperation::Insert(json!({
        "@id": "http://example.org/ns/labelled",
        "@type": "http://example.org/ns/Thing",
        "http://www.w3.org/2004/02/skos/core#prefLabel": "L"
    })))
    .await
    .expect("a labelled Thing conforms");
    tx.rollback_to(savepoint).await.expect("rollback");
    // Another namespace takes the code `skos:` had, with a `prefLabel` of its own.
    tx.stage(TxnOperation::Insert(json!({
        "@id": "http://example.org/ns/seedColor",
        "https://colors.example/ns#prefLabel": "c"
    })))
    .await
    .expect("registers colors:");
    let err = tx
        .stage(TxnOperation::Insert(json!({
            "@id": "http://example.org/ns/unlabelled",
            "@type": "http://example.org/ns/Thing",
            "https://colors.example/ns#prefLabel": "not a skos label"
        })))
        .await
        .expect_err("a Thing without skos:prefLabel is refused after the rollback");
    assert_shacl_violation(err, "after the rollback");
}

/// The recommended way to restrict values to a vocabulary kept only in the
/// model ledger: `sh:class` plus an `sh:in` list of the scheme's concepts,
/// under namespaces data ledger D has never registered. A concept of the
/// scheme is accepted; a concept of another scheme, a concept of none, and an
/// IRI that is no concept are rejected.
#[tokio::test]
async fn model_only_vocabulary_enumerated_with_sh_in_is_enforced() {
    let fluree = FlureeBuilder::memory().build_memory();
    let model_id = "test/cross-ledger-shapes/sh-in-model:main";
    let data_id = "test/cross-ledger-shapes/sh-in-data:main";
    let shapes_graph_iri = "http://example.org/governance/shapes";
    fluree
        .stage_owned(genesis_ledger(&fluree, model_id).await)
        .upsert_turtle(&format!(
            r"
            @prefix sh:     <http://www.w3.org/ns/shacl#> .
            @prefix skos:   <http://www.w3.org/2004/02/skos/core#> .
            @prefix ex:     <http://example.org/ns/> .
            @prefix status: <https://status.example/values/> .
            @prefix other:  <https://other.example/values/> .

            GRAPH <{shapes_graph_iri}> {{
                ex:WidgetShape a sh:NodeShape ;
                    sh:targetClass ex:Widget ;
                    sh:property [
                        sh:path ex:status ;
                        sh:minCount 1 ;
                        sh:class skos:Concept ;
                        sh:in ( status:active )
                    ] .

                status:active a skos:Concept ; skos:inScheme ex:Status .
                other:x       a skos:Concept ; skos:inScheme ex:Other .
                other:orphan  a skos:Concept .
            }}
        "
        ))
        .execute()
        .await
        .expect("seed M shapes + vocabulary");
    let data = seed_shapes_source_config(&fluree, data_id, model_id, "").await;

    let widget = |id: &str, status: &str| {
        json!({
            "@context": {"ex": "http://example.org/ns/"},
            "@id": id,
            "@type": "ex:Widget",
            "ex:status": {"@id": status}
        })
    };
    let data = fluree
        .insert(
            data,
            &widget("ex:w1", "https://status.example/values/active"),
        )
        .await
        .expect("a concept of the scheme conforms")
        .ledger;
    for (id, status, context) in [
        (
            "ex:w2",
            "https://other.example/values/x",
            "concept of ex:Other",
        ),
        (
            "ex:w3",
            "https://other.example/values/orphan",
            "concept of no scheme",
        ),
        (
            "ex:w4",
            "https://other.example/values/nowhere",
            "not a concept",
        ),
    ] {
        let err = fluree
            .insert(data.clone(), &widget(id, status))
            .await
            .expect_err(context);
        assert_shacl_violation(err, context);
    }
}
