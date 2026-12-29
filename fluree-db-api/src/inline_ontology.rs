//! Inline ontology (RDFS / OWL) axioms parsing for queries.
//!
//! Parses a JSON-LD document carrying schema axioms
//! (rdfs:subClassOf, rdfs:subPropertyOf, owl:inverseOf,
//! owl:equivalentClass / equivalentProperty, owl:imports,
//! rdf:type for owl:Class / owl:TransitiveProperty / …) into a
//! [`SchemaBundleFlakes`] suitable for layering onto
//! `ReasoningConfig.schema_bundle` at query preparation time.
//!
//! Mirrors [`crate::inline_shapes::parse_inline_shapes_to_bundle`]
//! but names its terms by the live snapshot's namespace table instead
//! of a staged-tx registry, because reasoning happens at query time
//! and the query names its own terms by that table.

use fluree_db_core::{Flake, FlakeValue, LedgerSnapshot, NamespaceTable, Sid};
use fluree_db_query::schema_bundle::SchemaBundleFlakes;
use fluree_db_transact::flake_sink::FlakeSink;
use fluree_db_transact::namespace::NamespaceRegistry;
use serde_json::Value as JsonValue;
use std::sync::Arc;

/// Parse a JSON-LD ontology document into a `SchemaBundleFlakes`.
///
/// Each term is the snapshot's term for its IRI, as the query's are:
/// an IRI in a namespace the snapshot has no code for is
/// `Sid(EMPTY, iri)`, so an axiom and a pattern that name the same
/// unregistered class name it alike.
///
/// Returns `Ok(None)` for a no-triple document so callers can
/// skip overlay construction. Parse / event errors return
/// [`ApiError::config`] — the inline ontology is admin-supplied
/// for *this query*, so silently dropping it is the wrong
/// failure mode.
pub(crate) fn parse_inline_ontology_to_bundle(
    ontology_json: &JsonValue,
    snapshot: &LedgerSnapshot,
) -> crate::Result<Option<Arc<SchemaBundleFlakes>>> {
    let mut ns_registry = NamespaceRegistry::from_db(snapshot);
    let txn_id = format!("inline-ontology-{}", snapshot.ledger_id);
    let mut sink = FlakeSink::new(&mut ns_registry, 0, txn_id);

    let expanded = fluree_graph_json_ld::root_context_for_sink(ontology_json, &mut sink)
        .and_then(|ctx| fluree_graph_json_ld::expand_with_root_context(ontology_json, &ctx, false))
        .map_err(|e| {
            crate::ApiError::config(format!("inline ontology JSON-LD expand error: {e}"))
        })?;
    fluree_graph_json_ld::adapter::to_graph_events(&expanded, &mut sink).map_err(|e| {
        crate::ApiError::config(format!(
            "inline ontology JSON-LD event conversion error: {e}"
        ))
    })?;

    let mut flakes: Vec<Flake> = sink
        .into_flakes()
        .map_err(|e| crate::ApiError::config(format!("inline ontology flake build failed: {e}")))?;
    if flakes.is_empty() {
        return Ok(None);
    }
    name_by_snapshot(&mut flakes, ns_registry.delta(), snapshot.namespaces());
    let bundle = SchemaBundleFlakes::from_collected_schema_triples(flakes).map_err(|e| {
        crate::ApiError::config(format!("inline ontology bundle construction failed: {e}"))
    })?;
    Ok(Some(Arc::new(bundle)))
}

/// Rename each term the parse registered a namespace for (`registered`,
/// code → prefix) to `table`'s term for its IRI. The parse runs through a
/// registry, which gives an unseen namespace a code only that parse knows.
fn name_by_snapshot(
    flakes: &mut [Flake],
    registered: &std::collections::HashMap<u16, String>,
    table: &NamespaceTable,
) {
    if registered.is_empty() {
        return;
    }
    let rename = |sid: &mut Sid| {
        if let Some(prefix) = registered.get(&sid.namespace_code) {
            *sid = table.encode_iri(&format!("{prefix}{}", sid.name));
        }
    };
    for flake in flakes {
        rename(&mut flake.s);
        rename(&mut flake.p);
        rename(&mut flake.dt);
        if let FlakeValue::Ref(o) = &mut flake.o {
            rename(o);
        }
        if let Some(g) = &mut flake.g {
            rename(g);
        }
    }
}

/// Build a single `SchemaBundleFlakes` by concatenating the flakes
/// from two bundles. `from_collected_schema_triples` dedupes,
/// sorts each index ordering, and recomputes the epoch — so an
/// inline ontology that repeats axioms already in the configured
/// bundle costs nothing extra at reasoning time.
pub(crate) fn merge_bundles(
    a: Arc<SchemaBundleFlakes>,
    b: Arc<SchemaBundleFlakes>,
) -> crate::Result<Arc<SchemaBundleFlakes>> {
    let mut combined = a.flakes_for_merge();
    combined.extend(b.flakes_for_merge());
    let bundle = SchemaBundleFlakes::from_collected_schema_triples(combined).map_err(|e| {
        crate::ApiError::config(format!("inline ontology bundle merge failed: {e}"))
    })?;
    Ok(Arc::new(bundle))
}
