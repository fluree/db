//! Cross-ledger resolver entry point.
//!
//! The single helper shared by every subsystem (policy / shapes /
//! schema / rules / constraints). Materialization is dispatched per
//! [`ArtifactKind`]; only `PolicyRules` is implemented in Phase 1a
//! and dispatches into `policy_materializer`. Other kinds will return
//! `CrossLedgerError::TranslationFailed` until their projector lands
//! in a later phase.
//!
//! See `docs/design/cross-ledger-model-enforcement.md`.

use super::types::{
    check_cycle, memo_hit, reject_if_reserved_graph, ArtifactKind, GovernanceArtifact, ModelHead,
    ResolutionKey, ResolveCtx, ResolvedGraph,
};
use super::CrossLedgerError;
use fluree_db_core::ledger_config::GraphSourceRef;
use fluree_db_core::{InstanceId, LedgerId};
use std::sync::Arc;

/// Resolve a cross-ledger `GraphSourceRef` to a term-neutral artifact.
///
/// Performs, in order:
///
/// 1. Reject Phase-3 and Phase-4 fields (`f:atT`, `f:trustPolicy`,
///    `f:rollbackGuard`) with [`CrossLedgerError::UnsupportedFeature`];
///    validate this is a cross-ledger ref (`f:ledger` and
///    `f:graphSelector` both set).
/// 2. Canonicalize the model ledger id via the nameservice
///    (`nameservice.live_head`); fail with `ModelLedgerMissing` if the
///    ledger is absent or retracted on this instance.
/// 3. Reject `#config` / `#txn-meta` selectors before any storage
///    round-trip on M.
/// 4. Capture M's head lazily: read `ctx.resolved_heads[model_id]`
///    on hit, else read M's head `commit_t` and commit id once and
///    store. Pinned `f:atT` is rejected at step (1) until Phase 3.
/// 5. Form the resolution key
///    `(ArtifactKind, canonical_model_ledger_id, graph_iri, head)`
///    and check, in order: (a) `ctx.memo` (per-request
///    de-dup); (b) `fluree.governance_cache()` (per-instance, shared
///    across requests and across every data ledger that references
///    the same (M, graph, head)). On hit at either layer, return —
///    cross-subsystem de-dup runs before cycle detection, and a
///    governance-cache hit is also folded into `ctx.memo` so later
///    calls in the same request short-circuit at (a).
/// 6. Check `ctx.active` for cycles. On miss, push and call into
///    the per-kind materializer.
/// 7. On materializer success, pop `active`, insert into both
///    `ctx.memo` and `fluree.governance_cache()`, and return. On
///    failure, pop `active` so a deeper failure doesn't poison
///    subsequent calls.
pub async fn resolve_graph_ref(
    graph_ref: &GraphSourceRef,
    kind: ArtifactKind,
    ctx: &mut ResolveCtx<'_>,
) -> Result<Arc<ResolvedGraph>, CrossLedgerError> {
    // (0) `resolve_graph_ref` is the cross-ledger dispatcher. A
    // same-ledger ref hitting this path is a caller bug — fail with
    // `TranslationFailed` carrying the offending selector so the
    // error names the actual problem, rather than degrading into a
    // downstream `UnsupportedFeature` error whose `ledger_id` would
    // be empty.
    let raw_ledger_ref =
        graph_ref
            .ledger
            .as_deref()
            .ok_or_else(|| CrossLedgerError::TranslationFailed {
                ledger_id: String::new(),
                graph_iri: graph_ref.graph_selector.clone().unwrap_or_default(),
                detail: "resolve_graph_ref called without f:ledger; same-ledger refs \
                    must use the local resolver"
                    .into(),
            })?;

    // (1) Phase 3 / Phase 4 fields are parsed but not yet honored. Fail
    // closed — partial behavior (e.g., accepting f:atT and opening M
    // at that t with no retention check) would silently degrade the
    // contract operators think they're getting. `raw_ledger_ref` is
    // now guaranteed Some, so the error messages carry a real ledger
    // id.
    if graph_ref.at_t.is_some() {
        return Err(CrossLedgerError::UnsupportedFeature {
            feature: "f:atT",
            phase: "Phase 3",
            ledger_id: raw_ledger_ref.to_string(),
        });
    }
    if graph_ref.trust_policy.is_some() {
        return Err(CrossLedgerError::UnsupportedFeature {
            feature: "f:trustPolicy",
            phase: "Phase 4",
            ledger_id: raw_ledger_ref.to_string(),
        });
    }
    if graph_ref.rollback_guard.is_some() {
        return Err(CrossLedgerError::UnsupportedFeature {
            feature: "f:rollbackGuard",
            phase: "Phase 4",
            ledger_id: raw_ledger_ref.to_string(),
        });
    }

    let graph_iri =
        graph_ref
            .graph_selector
            .as_deref()
            .ok_or_else(|| CrossLedgerError::TranslationFailed {
                ledger_id: raw_ledger_ref.to_string(),
                graph_iri: String::new(),
                detail: "cross-ledger references require an explicit f:graphSelector".into(),
            })?;

    // (2) + (4) Canonicalize via the nameservice and capture M's head.
    let (canonical_ledger_id, head, instance) =
        capture_model_head(raw_ledger_ref, graph_iri, ctx).await?;

    // (3) Reserved-graph guard against the *canonical* id so an alias
    // can't slip a #config selector through by typing it for a
    // different alias spelling.
    reject_if_reserved_graph(&canonical_ledger_id, graph_iri)?;

    let key: ResolutionKey = (
        kind,
        canonical_ledger_id.clone().to_string(),
        graph_iri.to_string(),
        head.clone(),
    );

    // (5a) Memo hit — short-circuit cross-subsystem de-dup before
    // entering `active`, so two subsystems referencing the same
    // (kind, M, graph, t) never look like a cycle to each other.
    // ArtifactKind is part of the key: a memoized PolicyRules entry
    // never short-circuits a Shapes lookup for the same graph.
    if let Some(hit) = memo_hit(&ctx.memo, &key) {
        return Ok(hit);
    }

    // (5b) Per-instance governance cache hit — shareable across
    // requests and across every data ledger on this instance that
    // references the same (M, graph, t). Writeback below on miss.
    // The per-request memo is populated alongside so subsequent
    // resolutions in this same request short-circuit at (5a).
    let cache_key = (instance, key.clone());
    if let Some(hit) = ctx.fluree.governance_cache().get(&cache_key) {
        ctx.memo.insert(key.clone(), hit.clone());
        return Ok(hit);
    }

    // (6) Cycle check.
    check_cycle(&ctx.active, &key)?;

    ctx.active.push(key.clone());

    // Materialize. Slice 3 provides the dispatch shape; the actual
    // projector lands in slice 4.
    let materialize_result = materialize(kind, &canonical_ledger_id, graph_iri, &head, ctx).await;

    // Always pop active, even on error, so a failure deeper in the
    // chain doesn't leave stale entries that trip cycle detection
    // for unrelated subsequent calls.
    ctx.active.pop();

    let resolved = materialize_result?;
    let arc = Arc::new(resolved);
    // Write back to both the per-request memo and the per-instance
    // cache. Subsequent calls in this same request hit the memo;
    // subsequent calls in *other* requests on this instance hit
    // the governance cache.
    //
    // Benign read/write race: two concurrent requests can both
    // miss at (5b), each materialize independently, and each
    // write its own `Arc`. The cache ends up holding whichever
    // write completed last; the loser's `Arc` is dropped when
    // its request finishes. Wire artifacts are pure functions of
    // `(kind, model_ledger, graph, head)`, so the two
    // materialized values are structurally identical — duplicate
    // work, not duplicate semantics. Single-flight is a possible
    // future optimization but not a correctness requirement.
    ctx.memo.insert(key.clone(), arc.clone());
    ctx.fluree.governance_cache().insert(cache_key, arc.clone());
    Ok(arc)
}

/// The canonical id of the model ledger `model` names, its instance, and the
/// head this request reads it at: the one already captured in `ctx`, or the one the
/// nameservice holds, captured now for every later read of the model. The
/// nameservice is asked once per context, seeded heads or not, so a model
/// dropped since it was pinned is refused.
///
/// Same-instance is enforced implicitly: a ledger outside this nameservice
/// cannot be looked up. (Cross-instance federation would be a separate
/// resolver path.) `f:atT` pins are rejected before this is reached.
/// `graph_iri` is the graph the caller is after, for its errors.
pub(crate) async fn capture_model_head(
    model: &str,
    graph_iri: &str,
    ctx: &mut ResolveCtx<'_>,
) -> Result<(LedgerId, ModelHead, Option<InstanceId>), CrossLedgerError> {
    if let Some((id, instance)) = ctx.looked_up.get(model) {
        if let Some(head) = ctx.resolved_heads.get(id) {
            return Ok((id.clone(), head.clone(), instance.clone()));
        }
    }
    let live = match ctx.fluree.nameservice().live_head(model).await {
        Ok(Some(live)) => live,
        Ok(None) => {
            return Err(CrossLedgerError::ModelLedgerMissing {
                ledger_id: model.to_string(),
            });
        }
        Err(e) => {
            return Err(CrossLedgerError::TranslationFailed {
                ledger_id: model.to_string(),
                graph_iri: graph_iri.to_string(),
                detail: format!("nameservice lookup failed: {e}"),
            });
        }
    };
    let head = ctx
        .resolved_heads
        .entry(live.ledger_id.clone())
        .or_insert_with(|| live.commit.into())
        .clone();
    ctx.looked_up.insert(
        model.to_string(),
        (live.ledger_id.clone(), live.instance.clone()),
    );
    Ok((live.ledger_id, head, live.instance))
}

/// Dispatch per `ArtifactKind` to the subsystem-specific projector.
///
/// Phase 1a implements `PolicyRules`; other kinds land in later
/// phases per the design doc's phasing table.
async fn materialize(
    kind: ArtifactKind,
    canonical_ledger_id: &str,
    graph_iri: &str,
    head: &ModelHead,
    ctx: &mut ResolveCtx<'_>,
) -> Result<ResolvedGraph, CrossLedgerError> {
    match kind {
        ArtifactKind::PolicyRules => {
            let wire = super::policy_materializer::materialize_policy_rules(
                canonical_ledger_id,
                graph_iri,
                head,
                ctx,
            )
            .await?;
            Ok(ResolvedGraph {
                model_ledger_id: canonical_ledger_id.to_string(),
                graph_iri: graph_iri.to_string(),
                resolved_t: head.t,
                commit_id: head.commit_id.clone(),
                artifact: GovernanceArtifact::PolicyRules(wire),
            })
        }
        ArtifactKind::Constraints => {
            let wire = super::constraints_materializer::materialize_constraints(
                canonical_ledger_id,
                graph_iri,
                head,
                ctx,
            )
            .await?;
            Ok(ResolvedGraph {
                model_ledger_id: canonical_ledger_id.to_string(),
                graph_iri: graph_iri.to_string(),
                resolved_t: head.t,
                commit_id: head.commit_id.clone(),
                artifact: GovernanceArtifact::Constraints(wire),
            })
        }
        ArtifactKind::SchemaClosure => {
            let wire = super::schema_materializer::materialize_schema(
                canonical_ledger_id,
                graph_iri,
                head,
                ctx,
            )
            .await?;
            Ok(ResolvedGraph {
                model_ledger_id: canonical_ledger_id.to_string(),
                graph_iri: graph_iri.to_string(),
                resolved_t: head.t,
                commit_id: head.commit_id.clone(),
                artifact: GovernanceArtifact::SchemaClosure(wire),
            })
        }
        ArtifactKind::Shapes => {
            let wire = super::shapes_materializer::materialize_shapes(
                canonical_ledger_id,
                graph_iri,
                head,
                ctx,
            )
            .await?;
            Ok(ResolvedGraph {
                model_ledger_id: canonical_ledger_id.to_string(),
                graph_iri: graph_iri.to_string(),
                resolved_t: head.t,
                commit_id: head.commit_id.clone(),
                artifact: GovernanceArtifact::Shapes(wire),
            })
        }
        ArtifactKind::Rules => {
            let wire = super::rules_materializer::materialize_rules(
                canonical_ledger_id,
                graph_iri,
                head,
                ctx,
            )
            .await?;
            Ok(ResolvedGraph {
                model_ledger_id: canonical_ledger_id.to_string(),
                graph_iri: graph_iri.to_string(),
                resolved_t: head.t,
                commit_id: head.commit_id.clone(),
                artifact: GovernanceArtifact::Rules(wire),
            })
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn id(s: &str) -> fluree_db_core::LedgerId {
        fluree_db_core::LedgerId::parse(s).unwrap()
    }
    use crate::cross_ledger::ResolveCtx;
    use crate::FlureeBuilder;
    use fluree_db_core::ledger_config::GraphSourceRef;

    fn local_ref(graph: &str) -> GraphSourceRef {
        GraphSourceRef {
            ledger: None,
            graph_selector: Some(graph.into()),
            at_t: None,
            trust_policy: None,
            rollback_guard: None,
        }
    }

    fn cross_ref(ledger: &str, graph: &str) -> GraphSourceRef {
        GraphSourceRef {
            ledger: Some(ledger.into()),
            graph_selector: Some(graph.into()),
            at_t: None,
            trust_policy: None,
            rollback_guard: None,
        }
    }

    #[tokio::test]
    async fn missing_ledger_field_is_a_call_site_bug() {
        let fluree = FlureeBuilder::memory().build_memory();
        let data_id = id("d:main");
        let mut ctx = ResolveCtx::new(&data_id, &fluree);

        let err = resolve_graph_ref(
            &local_ref("http://example.org/policy"),
            ArtifactKind::PolicyRules,
            &mut ctx,
        )
        .await
        .unwrap_err();

        match err {
            CrossLedgerError::TranslationFailed { detail, .. } => {
                assert!(detail.contains("same-ledger refs"));
            }
            other => panic!("expected TranslationFailed, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn unknown_model_ledger_returns_model_ledger_missing() {
        let fluree = FlureeBuilder::memory().build_memory();
        let data_id = id("d:main");
        let mut ctx = ResolveCtx::new(&data_id, &fluree);

        let err = resolve_graph_ref(
            &cross_ref("nope:main", "http://example.org/policy"),
            ArtifactKind::PolicyRules,
            &mut ctx,
        )
        .await
        .unwrap_err();

        assert!(
            matches!(err, CrossLedgerError::ModelLedgerMissing { ref ledger_id } if ledger_id == "nope:main"),
            "expected ModelLedgerMissing(nope:main), got {err:?}"
        );
    }

    #[tokio::test]
    async fn at_t_pin_is_rejected_until_phase_3() {
        // f:atT is parsed by the config layer but Phase 3 hasn't
        // landed the retention/pinning semantics yet. Accepting the
        // pin and using it as the resolved_t would silently bypass
        // the "no fallback to nearest-available" retention guard
        // the design doc requires, so resolve_graph_ref must reject.
        let fluree = FlureeBuilder::memory().build_memory();
        let data_id = id("d:main");
        let mut ctx = ResolveCtx::new(&data_id, &fluree);

        let mut pinned = cross_ref("m:main", "http://example.org/policy");
        pinned.at_t = Some(5);

        let err = resolve_graph_ref(&pinned, ArtifactKind::PolicyRules, &mut ctx)
            .await
            .unwrap_err();
        match err {
            CrossLedgerError::UnsupportedFeature { feature, phase, .. } => {
                assert_eq!(feature, "f:atT");
                assert_eq!(phase, "Phase 3");
            }
            other => panic!("expected UnsupportedFeature for f:atT, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn trust_policy_field_is_rejected_until_phase_4() {
        let fluree = FlureeBuilder::memory().build_memory();
        let data_id = id("d:main");
        let mut ctx = ResolveCtx::new(&data_id, &fluree);

        let mut ref_with_trust = cross_ref("m:main", "http://example.org/policy");
        ref_with_trust.trust_policy = Some(fluree_db_core::ledger_config::TrustPolicy {
            trust_mode: fluree_db_core::ledger_config::TrustMode::Trusted,
        });

        let err = resolve_graph_ref(&ref_with_trust, ArtifactKind::PolicyRules, &mut ctx)
            .await
            .unwrap_err();
        match err {
            CrossLedgerError::UnsupportedFeature { feature, phase, .. } => {
                assert_eq!(feature, "f:trustPolicy");
                assert_eq!(phase, "Phase 4");
            }
            other => panic!("expected UnsupportedFeature for f:trustPolicy, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn rollback_guard_field_is_rejected_until_phase_4() {
        let fluree = FlureeBuilder::memory().build_memory();
        let data_id = id("d:main");
        let mut ctx = ResolveCtx::new(&data_id, &fluree);

        let mut ref_with_guard = cross_ref("m:main", "http://example.org/policy");
        ref_with_guard.rollback_guard =
            Some(fluree_db_core::ledger_config::RollbackGuard { min_t: Some(100) });

        let err = resolve_graph_ref(&ref_with_guard, ArtifactKind::PolicyRules, &mut ctx)
            .await
            .unwrap_err();
        match err {
            CrossLedgerError::UnsupportedFeature { feature, phase, .. } => {
                assert_eq!(feature, "f:rollbackGuard");
                assert_eq!(phase, "Phase 4");
            }
            other => panic!("expected UnsupportedFeature for f:rollbackGuard, got {other:?}"),
        }
    }
}
