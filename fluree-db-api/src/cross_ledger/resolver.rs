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
use fluree_db_core::{GraphId, InstanceId, LedgerId, TimeSpec};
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

    resolve_at(
        kind,
        canonical_ledger_id.as_str(),
        instance,
        graph_iri,
        head,
        true,
        ctx,
    )
    .await
}

/// Resolve the graph a query's `rulesFrom` names, in the ledger it names,
/// at its pin (the head when it has none), to the rules stored there.
///
/// It takes the path a configured cross-ledger `f:rulesSource` takes, with
/// the query's pin: the ledger is canonicalized through the nameservice, a
/// system graph is refused, and the read is memoized and cached under the
/// head it resolved to. An unpinned read takes the request's head of that
/// ledger ([`capture_model_head`]), so policy, its schema and the rules read
/// one version of it. A pinned read resolves its own head ([`pinned_head`]),
/// against the ledger as published where this instance's copy of it is
/// behind, and neither reads nor sets the request's.
///
/// What it names is the request's, not the config's, so a ledger or graph
/// that is not there is reported as the same mistake in a query's own `from`
/// is ([`rules_from_error`]), not as a missing upstream.
#[cfg(test)]
pub(crate) async fn resolve_rules_from(
    rules_from: &fluree_db_query::ir::RulesFrom,
    ctx: &mut ResolveCtx<'_>,
) -> crate::error::Result<Arc<ResolvedGraph>> {
    let at = rules_from_head(rules_from, ctx).await?;
    read_rules_from(rules_from, at, ctx).await
}

/// Where a `rulesFrom` reads its rules, settled before they are read: the
/// rules ledger's canonical id and the head the pin (or the request)
/// resolves to. [`read_rules_from`] reads them there; between the two, the
/// caller decides whether this request may read that ledger at all.
pub(crate) struct RulesFromHead {
    pub(crate) ledger_id: LedgerId,
    pub(crate) head: ModelHead,
    instance: Option<InstanceId>,
    /// The pin resolved to a commit before the ledger's head, so what is read
    /// is its history.
    pub(crate) before_head: bool,
    /// The graphs of the ledger dropped since the head read, each with the
    /// `t` of its latest drop: a drop takes what a graph held as of every
    /// earlier `t`, so what anything read there as of the head may have
    /// changed, though the commit did not. Empty for the request's head.
    pub(crate) later_drops: Vec<(GraphId, i64)>,
    cacheable: bool,
}

/// The first half of [`resolve_rules_from`]: canonicalize the ledger a
/// `rulesFrom` names, refuse a system graph, and resolve its pin (or take
/// the request's head of it), reading none of its graphs.
pub(crate) async fn rules_from_head(
    rules_from: &fluree_db_query::ir::RulesFrom,
    ctx: &mut ResolveCtx<'_>,
) -> crate::error::Result<RulesFromHead> {
    let model = rules_from.ledger().as_str();
    let graph_iri = rules_from.graph_iri();
    let (ledger_id, head, instance, before_head, later_drops, cacheable) = match rules_from.at() {
        None | Some(TimeSpec::Latest) => {
            let (id, head, instance) = capture_model_head(model, graph_iri, ctx)
                .await
                .map_err(rules_from_error)?;
            reject_if_reserved_graph(&id, graph_iri).map_err(rules_from_error)?;
            (id, head, instance, false, Vec::new(), true)
        }
        Some(spec) => {
            let published = live_model_head(model, graph_iri, ctx)
                .await
                .map_err(rules_from_error)?;
            // Before the pin reads the ledger's storage.
            reject_if_reserved_graph(&published.ledger_id, graph_iri).map_err(rules_from_error)?;
            let PinnedHead {
                head,
                drops_after,
                later_drops,
            } = pinned_head(ctx, &published, graph_iri, spec).await?;
            // Without a commit the key names a `t` alone, which a later
            // rebase can give other contents: read it, but don't keep it
            // past this request. The graph dropped since the pin holds
            // nothing as of it any more, whatever was read there (and kept)
            // before.
            let cacheable = head.commit_id.is_some() && !drops_after;
            let before_head = head.t < published.commit.t;
            (
                published.ledger_id,
                head,
                published.instance,
                before_head,
                later_drops,
                cacheable,
            )
        }
    };
    Ok(RulesFromHead {
        ledger_id,
        head,
        instance,
        before_head,
        later_drops,
        cacheable,
    })
}

/// The second half of [`resolve_rules_from`]: read the rules of the graph a
/// `rulesFrom` names at the head [`rules_from_head`] settled.
pub(crate) async fn read_rules_from(
    rules_from: &fluree_db_query::ir::RulesFrom,
    at: RulesFromHead,
    ctx: &mut ResolveCtx<'_>,
) -> crate::error::Result<Arc<ResolvedGraph>> {
    resolve_at(
        ArtifactKind::Rules,
        at.ledger_id.as_str(),
        at.instance,
        rules_from.graph_iri(),
        at.head,
        at.cacheable,
        ctx,
    )
    .await
    .map_err(rules_from_error)
}

/// A resolution failure of a `rulesFrom`, reported as the caller's mistake
/// where it is one, as a query's own `from` reports it: a ledger that is not
/// on this instance is `NotFound` (404, `LedgerNotFound`), a graph it does
/// not hold at the state read is `GraphNotFound` (404), and a system graph
/// named by its IRI is refused as the `#config` / `#txn-meta` keywords are
/// (400). A configured `f:rulesSource` names its upstream in the ledger's
/// config, so the same failures stay 502s there. Any other failure (a rule
/// value of another datatype, a cycle, a read that fails) is the rules
/// ledger's, not the request's, and stays a cross-ledger failure.
fn rules_from_error(e: CrossLedgerError) -> crate::error::ApiError {
    use crate::error::ApiError;
    match e {
        CrossLedgerError::ModelLedgerMissing { ledger_id } => {
            ApiError::NotFound(format!("{ledger_id} (the ledger rulesFrom names)"))
        }
        CrossLedgerError::GraphMissingAtT {
            ledger_id,
            graph_iri,
            resolved_t,
        } => ApiError::GraphNotFound(format!(
            "{graph_iri} in ledger '{ledger_id}' at t={resolved_t} (the graph rulesFrom names)"
        )),
        CrossLedgerError::ReservedGraphSelected { graph_iri } => ApiError::invalid_query(format!(
            "rulesFrom names the system graph <{graph_iri}>, which holds no rules; name \
                 the graph that holds the f:rule values"
        )),
        other => ApiError::CrossLedger(other),
    }
}

/// What a pin resolved to ([`pinned_head`]).
struct PinnedHead {
    head: ModelHead,
    /// The graph the pin names has been dropped since: what it held as of the
    /// pin is gone.
    drops_after: bool,
    /// See [`RulesFromHead::later_drops`].
    later_drops: Vec<(GraphId, i64)>,
}

/// The head a pin names on a model ledger: the `t` it resolves to (`@t:` as
/// given, `@commit:` its commit's `t`, `@time:` / `@recorded:` the last
/// commit at or before that time), the commit at that `t`, and whether the
/// graph the pin names (`graph_iri`) has been dropped since.
///
/// The pin resolves against this instance's cached copy of the ledger while
/// that copy is at `published`, the head the nameservice holds. Once another
/// instance sharing the storage commits to the ledger, the copy is behind,
/// and answers no pin: a later commit can name a `t`, commit or time the copy
/// cannot, and it can drop the graph the pin names, which takes what that
/// graph held as of every earlier `t`, though the copy still holds it. Such a
/// pin is resolved against the ledger as published, and refused only when
/// that does not hold it either. `published` is the head the caller read to
/// find the ledger, so this reads no more of the nameservice to decide, and
/// nothing at all while the copy is current.
///
/// To read it as published, the copy is brought up to the published record
/// ([`LedgerManager::catch_up_to`](crate::ledger_manager::LedgerManager::catch_up_to):
/// one request per ledger at a time, the rest wait for it), so the next pin
/// reads the copy, and so does the materializer this one goes on to. Where
/// that cannot be done (no ledger cache, a catch-up that failed, a copy on a
/// history the published head is not in), the published ledger is loaded for
/// this request. A copy of a ledger since dropped and created again under its
/// name is one such: its `t`s are another ledger's, so it answers no pin.
async fn pinned_head(
    ctx: &ResolveCtx<'_>,
    published: &fluree_db_nameservice::LiveHead,
    graph_iri: &str,
    spec: &TimeSpec,
) -> crate::error::Result<PinnedHead> {
    let id = &published.ledger_id;
    let handle = ctx.fluree.ledger_cached(id.as_str()).await?;
    let cached = handle.snapshot().await.to_ledger_state();
    if same_instance(&cached, published) && published.commit.t <= cached.t() {
        let t = crate::time_resolve::resolve_time_spec(&cached, spec).await?;
        return head_at(&cached, id, graph_iri, t).await;
    }
    tracing::debug!(
        ledger = %id,
        cached_t = cached.t(),
        published_t = published.commit.t,
        "rulesFrom pin on a cached copy behind the published ledger; resolving it there"
    );
    let state = match caught_up(ctx, published).await? {
        Some(state) => state,
        None => ctx.fluree.load_ledger_uncached(id.as_str()).await?,
    };
    let t = crate::time_resolve::resolve_time_spec(&state, spec).await?;
    head_at(&state, id, graph_iri, t).await
}

/// The cached copy of the ledger `published` is the head of, brought up to
/// its nameservice record; `None` where the copy does not reach it.
async fn caught_up(
    ctx: &ResolveCtx<'_>,
    published: &fluree_db_nameservice::LiveHead,
) -> crate::error::Result<Option<crate::LedgerState>> {
    let id = &published.ledger_id;
    let Some(manager) = ctx.fluree.ledger_manager() else {
        return Ok(None);
    };
    if let Err(error) = Box::pin(manager.catch_up_to(id, published.commit.t)).await {
        tracing::warn!(
            ledger = %id,
            %error,
            "could not bring the cached rules ledger up to its nameservice record"
        );
        return Ok(None);
    }
    let handle = ctx.fluree.ledger_handle(id).await?;
    let state = handle.snapshot().await.to_ledger_state();
    let reached = same_instance(&state, published)
        && (state.t() > published.commit.t
            || (state.t() == published.commit.t && state.head_commit_id == published.commit.id));
    Ok(reached.then_some(state))
}

/// Whether `state` is the ledger `published` heads, not one dropped before it
/// under the same name. A state or a head with no instance to compare is
/// taken for it.
fn same_instance(state: &crate::LedgerState, published: &fluree_db_nameservice::LiveHead) -> bool {
    let held = state
        .ns_record
        .as_ref()
        .and_then(fluree_db_nameservice::NsRecord::instance);
    match (held, &published.instance) {
        (Some(held), Some(published)) => held == *published,
        _ => true,
    }
}

/// The head at `t` of the ledger `state` holds at its head: a `t` past that
/// head is refused, as reading a ledger there is. The commit is left out,
/// rather than guessed, where the history does not name one commit at that
/// `t` (a rebased ledger can hold two). Whether the graph `graph_iri` names
/// was dropped since is read from `state` ([`dropped_since`]).
async fn head_at(
    state: &crate::LedgerState,
    canonical_ledger_id: &LedgerId,
    graph_iri: &str,
    t: i64,
) -> crate::error::Result<PinnedHead> {
    let head_t = state.t();
    if t > head_t {
        return Err(crate::error::ApiError::Ledger(
            fluree_db_ledger::LedgerError::future_time(canonical_ledger_id.as_str(), t, head_t),
        ));
    }
    if t < 1 {
        return Err(crate::error::ApiError::invalid_query(format!(
            "rulesFrom pins ledger '{canonical_ledger_id}' at t={t}; a ledger's first commit \
             is t=1"
        )));
    }
    let registry = &state.snapshot.graph_registry;
    let pinned = |commit_id| PinnedHead {
        head: ModelHead { t, commit_id },
        drops_after: dropped_since(registry, graph_iri, t),
        later_drops: registry
            .graph_drops()
            .filter(|(_, drop)| drop.floor > t)
            .map(|(g_id, drop)| (g_id, drop.floor))
            .collect(),
    };
    if t == head_t {
        return Ok(pinned(state.head_commit_id.clone()));
    }
    let commit_id =
        crate::ledger_view::resolve_t_to_commit_id(&state.snapshot, &*state.novelty, t, head_t)
            .await
            .map_err(|e| tracing::debug!(t, error = %e, "rulesFrom pin names no single commit"))
            .ok();
    Ok(pinned(commit_id))
}

/// Whether a drop after `t` took what the graph `graph_iri` names (a graph
/// selector: the `f:defaultGraph` IRI names the default graph) held as of
/// `t`. Only that graph's drops count: a drop of another graph of the ledger
/// leaves what this one held, and what was read of it at `t` stands. An IRI
/// the registry does not number names no graph of the ledger, and a read of
/// it finds none; for it, any drop after `t` counts.
fn dropped_since(registry: &fluree_db_core::GraphRegistry, graph_iri: &str, t: i64) -> bool {
    let g_id = if graph_iri == fluree_vocab::config_iris::DEFAULT_GRAPH {
        Some(fluree_db_core::DEFAULT_GRAPH_ID)
    } else {
        registry.assigned_graph_id(graph_iri)
    };
    match g_id {
        Some(g_id) => registry.drop_after(g_id, t).is_some(),
        None => !registry.dropped_after(t).is_empty(),
    }
}

/// Resolve `graph_iri` of the canonical model ledger at `head` to a `kind`
/// artifact: memo, governance cache, cycle check, materializer. `cacheable`
/// false keeps the result out of the per-instance governance cache (it is
/// still memoized for the request).
async fn resolve_at(
    kind: ArtifactKind,
    canonical_ledger_id: &str,
    instance: Option<InstanceId>,
    graph_iri: &str,
    head: ModelHead,
    cacheable: bool,
    ctx: &mut ResolveCtx<'_>,
) -> Result<Arc<ResolvedGraph>, CrossLedgerError> {
    let key: ResolutionKey = (
        kind,
        canonical_ledger_id.to_string(),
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
    if let Some(hit) = cacheable
        .then(|| ctx.fluree.governance_cache().get(&cache_key))
        .flatten()
    {
        ctx.memo.insert(key.clone(), hit.clone());
        return Ok(hit);
    }

    // (6) Cycle check.
    check_cycle(&ctx.active, &key)?;

    ctx.active.push(key.clone());

    // Materialize. Slice 3 provides the dispatch shape; the actual
    // projector lands in slice 4.
    let materialize_result = materialize(kind, canonical_ledger_id, graph_iri, &head, ctx).await;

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
    if cacheable {
        ctx.fluree.governance_cache().insert(cache_key, arc.clone());
    }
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
    let live = live_model_head(model, graph_iri, ctx).await?;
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

/// The nameservice's live head of the model ledger `model` names: one read,
/// refused as missing when the ledger is unknown, retracted or a graph
/// source. [`capture_model_head`] keeps it as the request's head of the
/// model; a pinned `rulesFrom` takes the canonical id from it, and the head
/// only to resolve a pin its cached copy of the ledger cannot
/// ([`pinned_head`]), neither reading nor setting the request's head.
async fn live_model_head(
    model: &str,
    graph_iri: &str,
    ctx: &ResolveCtx<'_>,
) -> Result<fluree_db_nameservice::LiveHead, CrossLedgerError> {
    match ctx.fluree.nameservice().live_head(model).await {
        Ok(Some(live)) => Ok(live),
        Ok(None) => Err(CrossLedgerError::ModelLedgerMissing {
            ledger_id: model.to_string(),
        }),
        Err(e) => Err(CrossLedgerError::TranslationFailed {
            ledger_id: model.to_string(),
            graph_iri: graph_iri.to_string(),
            detail: format!("nameservice lookup failed: {e}"),
        }),
    }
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

    /// Commit one stored rule, `ex:<name>`, to the rules graph of `ledger`,
    /// and return the head that commit made.
    async fn commit_rule(
        fluree: &crate::Fluree,
        ledger: crate::LedgerState,
        name: &str,
    ) -> (crate::LedgerState, ModelHead) {
        let result = fluree
            .update(
                ledger,
                &serde_json::json!({
                    "@context": {"ex": "http://example.org/", "f": "https://ns.flur.ee/db#"},
                    "insert": [["graph", RULES_GRAPH, {
                        "@id": format!("ex:{name}"),
                        "f:rule": {"@type": "@json", "@value": {
                            "@context": {"ex": "http://example.org/"},
                            "where": {"@id": "?a", "ex:score": "?s"},
                            "insert": {"@id": "?a", "@type": "ex:Scored"}
                        }}
                    }]]
                }),
            )
            .await
            .expect("store a rule");
        let head = ModelHead {
            t: result.receipt.t,
            commit_id: Some(result.receipt.commit_id),
        };
        (result.ledger, head)
    }

    const RULES_GRAPH: &str = "http://example.org/rules";

    fn rules_from(text: &str) -> fluree_db_query::ir::RulesFrom {
        fluree_db_query::ir::RulesFrom::parse(text).expect("a rulesFrom address")
    }

    /// An unpinned `rulesFrom` reads the rules ledger at the request's head
    /// of it, the one an earlier stage (a policy wrap) captured, or else the
    /// live head, which it then captures for the rest of the request. A
    /// pinned one reads its pin and neither reads nor sets the request's
    /// heads. A ledger that is not there is a 404 either way.
    #[tokio::test]
    async fn rules_from_reads_the_requests_head_unless_pinned() {
        let fluree = FlureeBuilder::memory().build_memory();
        let ledger = fluree.create_ledger("rules").await.unwrap();
        let (ledger, first) = commit_rule(&fluree, ledger, "r1").await;
        let (_, second) = commit_rule(&fluree, ledger, "r2").await;
        let rules = id("rules:main");
        let data = id("d:main");
        let unpinned = rules_from(&format!("rules:main#{RULES_GRAPH}"));
        let read_at = |resolved: &ResolvedGraph| ModelHead {
            t: resolved.resolved_t,
            commit_id: resolved.commit_id.clone(),
        };

        // The request already reads the rules ledger at its first commit.
        let mut ctx = ResolveCtx::with_resolved_heads(
            &data,
            &fluree,
            [(rules.clone(), first.clone())].into(),
        );
        let resolved = resolve_rules_from(&unpinned, &mut ctx).await.unwrap();
        assert_eq!(read_at(&resolved), first, "the request's head");
        assert_eq!(ctx.resolved_heads.get(&rules), Some(&first));
        assert_eq!(
            ctx.looked_up.get("rules:main").map(|(id, _)| id),
            Some(&rules)
        );

        // A fresh request captures the live head.
        let mut ctx = ResolveCtx::new(&data, &fluree);
        let resolved = resolve_rules_from(&unpinned, &mut ctx).await.unwrap();
        assert_eq!(read_at(&resolved), second, "the live head");
        assert_eq!(ctx.resolved_heads.get(&rules), Some(&second));

        // A pin reads its own head, beside a captured one or none.
        let pinned = rules_from(&format!("rules:main@t:{}#{RULES_GRAPH}", first.t));
        let mut ctx = ResolveCtx::with_resolved_heads(
            &data,
            &fluree,
            [(rules.clone(), second.clone())].into(),
        );
        let resolved = resolve_rules_from(&pinned, &mut ctx).await.unwrap();
        assert_eq!(read_at(&resolved), first, "the pin");
        assert_eq!(ctx.resolved_heads.get(&rules), Some(&second));
        assert!(ctx.looked_up.is_empty());
        let mut ctx = ResolveCtx::new(&data, &fluree);
        let resolved = resolve_rules_from(&pinned, &mut ctx).await.unwrap();
        assert_eq!(read_at(&resolved), first, "the pin");
        assert!(ctx.resolved_heads.is_empty() && ctx.looked_up.is_empty());

        for missing in [
            format!("nope:main#{RULES_GRAPH}"),
            format!("nope:main@t:1#{RULES_GRAPH}"),
        ] {
            let mut ctx = ResolveCtx::new(&data, &fluree);
            let err = resolve_rules_from(&rules_from(&missing), &mut ctx)
                .await
                .unwrap_err();
            assert_eq!(err.status_code(), 404, "{missing}: {err}");
        }
    }

    /// A pin read in a request of its own, as a later request reads it.
    async fn read_pin(
        fluree: &crate::Fluree,
        pin: &fluree_db_query::ir::RulesFrom,
    ) -> crate::error::Result<Arc<ResolvedGraph>> {
        let data = id("d:main");
        let mut ctx = ResolveCtx::new(&data, fluree);
        resolve_rules_from(pin, &mut ctx).await
    }

    /// Drop `graph` (`DEFAULT` for the default graph) of `ledger`.
    async fn drop_graph(fluree: &crate::Fluree, ledger: &str, graph: &str) {
        let target = match graph {
            "DEFAULT" => "DEFAULT".to_string(),
            iri => format!("GRAPH <{iri}>"),
        };
        fluree
            .graph(ledger)
            .transact()
            .sparql_update(&format!("DROP {target}"))
            .commit()
            .await
            .unwrap_or_else(|e| panic!("drop {graph}: {e}"));
    }

    /// A pin's rules are kept for later requests unless the graph it names
    /// was dropped since, which takes what the graph held as of the pin. A
    /// drop of another graph of the rules ledger takes nothing the pin read:
    /// a later request is answered from what was kept, for a named graph and
    /// for the default graph. A drop of the graph the pin names keeps it out:
    /// that graph is read again, and is not found.
    #[tokio::test]
    async fn a_pin_is_kept_unless_its_own_graph_was_dropped() {
        let fluree = FlureeBuilder::memory().build_memory();
        let ledger = fluree.create_ledger("rules").await.unwrap();
        let (ledger, _) = commit_rule(&fluree, ledger, "r1").await;
        let other = "http://example.org/other";
        let at = fluree
            .update(
                ledger,
                &serde_json::json!({
                    "@context": {"ex": "http://example.org/", "f": "https://ns.flur.ee/db#"},
                    "insert": [
                        {"@id": "ex:inDefault", "f:rule": {"@type": "@json", "@value": {
                            "@context": {"ex": "http://example.org/"},
                            "where": {"@id": "?a", "ex:score": "?s"},
                            "insert": {"@id": "?a", "@type": "ex:Scored"}
                        }}},
                        ["graph", other, {"@id": "ex:doc", "ex:note": "n"}]
                    ]
                }),
            )
            .await
            .expect("a rule in the default graph and a note in another")
            .receipt
            .t;
        let named = rules_from(&format!("rules:main@t:{at}#{RULES_GRAPH}"));
        let default = rules_from(&format!("rules:main@t:{at}"));
        let mut kept = Vec::new();
        for pin in [&named, &default] {
            let first = read_pin(&fluree, pin).await.expect("the pin");
            let again = read_pin(&fluree, pin).await.expect("the pin again");
            assert!(Arc::ptr_eq(&first, &again), "kept: {}", pin.as_str());
            assert_eq!(first.resolved_t, at);
            kept.push(first);
        }

        drop_graph(&fluree, "rules:main", other).await;
        for (pin, kept) in [&named, &default].into_iter().zip(&kept) {
            let read = read_pin(&fluree, pin).await.expect("another graph dropped");
            assert!(
                Arc::ptr_eq(kept, &read),
                "a drop of another graph keeps {}",
                pin.as_str()
            );
        }

        drop_graph(&fluree, "rules:main", RULES_GRAPH).await;
        let err = read_pin(&fluree, &named)
            .await
            .expect_err("the pin's own graph was dropped");
        assert_eq!(err.status_code(), 404, "{err}");
        let read = read_pin(&fluree, &default)
            .await
            .expect("the default graph");
        assert!(
            Arc::ptr_eq(&kept[1], &read),
            "a named graph's drop keeps it"
        );

        drop_graph(&fluree, "rules:main", "DEFAULT").await;
        let data = id("d:main");
        let mut ctx = ResolveCtx::new(&data, &fluree);
        let head = rules_from_head(&default, &mut ctx).await.expect("the pin");
        assert!(!head.cacheable, "the default graph's own drop");
    }
}
