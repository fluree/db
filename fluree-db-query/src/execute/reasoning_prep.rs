//! Reasoning preparation helpers
//!
//! Handles effective reasoning mode determination and derived facts
//! computation for OWL2-RL and datalog rules.

use super::runner::QueryRequest;
use crate::ir::{ReasoningConfig, ReasoningModes};
use crate::reasoning::{global_reasoning_cache, reason_owl2rl, ReasoningOverlay};
use crate::Result;
use fluree_db_binary_index::BinaryIndexStore;
use fluree_db_core::{overlay::OverlayProvider, GraphDbRef};
use fluree_db_reasoner::{
    DerivedFactsBuilder, DerivedFactsOverlay, FrozenSameAs, ReasoningOptions,
};
use fluree_db_reasoner::{ReasoningCacheKey, ReasoningResult};
use std::sync::Arc;

/// Build the OWL2-RL materialization budget for this query.
///
/// Layered, lowest to highest precedence:
/// 1. built-in default (1M facts / 30s / a memory ceiling derived from the
///    fact cap),
/// 2. server env (`FLUREE_REASONING_MAX_FACTS` / `FLUREE_REASONING_MAX_SECONDS`
///    / `FLUREE_REASONING_MAX_MEMORY_MB`) — operator-wide override,
/// 3. `modes.max_facts` / `modes.max_seconds` / `modes.max_memory_mb` — the
///    merged ledger-config / per-query budget (override control is enforced
///    upstream at the view layer, so by the time it reaches here the value is
///    authoritative).
///
/// The memory ceiling is resolved LAST and, when nothing sets it explicitly,
/// is derived from the fact ceiling that won. A flat default made memory bind
/// before facts on ordinary data, so raising `maxFacts` could not actually buy
/// a larger closure.
///
/// Datasets whose closure exceeds the budget get a CAPPED (incomplete)
/// materialization — see the warning in [`compute_derived_facts`].
fn reasoning_budget(modes: &ReasoningModes) -> fluree_db_reasoner::ReasoningBudget {
    let mut budget = fluree_db_reasoner::ReasoningBudget::default();
    // The env vars are re-read on every call deliberately: they are a live
    // operator tuning knob (no restart needed), and two getenv calls per
    // reasoning query are negligible next to materialization itself.
    if let Some(max_facts) = budget_env_var::<usize>("FLUREE_REASONING_MAX_FACTS") {
        budget.max_facts = max_facts;
    }
    if let Some(max_secs) = budget_env_var::<u64>("FLUREE_REASONING_MAX_SECONDS") {
        budget.max_duration = std::time::Duration::from_secs(max_secs);
    }
    if let Some(max_facts) = modes.max_facts {
        // Saturating, for the same reason as the memory conversion below: on a
        // 32-bit target a value past `usize::MAX` wraps, turning a ceiling the
        // caller raised into a tiny one. `"maxFacts": 4294967297` became 1.
        budget.max_facts = usize::try_from(max_facts).unwrap_or(usize::MAX);
    }
    if let Some(max_secs) = modes.max_seconds {
        budget.max_duration = std::time::Duration::from_secs(max_secs);
    }

    let explicit_memory_mb = modes
        .max_memory_mb
        .or_else(|| budget_env_var::<u64>("FLUREE_REASONING_MAX_MEMORY_MB"));
    budget.max_memory_bytes = match explicit_memory_mb {
        // Saturating rather than `as`: on a 32-bit target (wasm32) a value
        // past `usize::MAX` would wrap to something tiny, turning a request
        // for a huge ceiling into a request for a small one.
        Some(mb) => usize::try_from(mb)
            .unwrap_or(usize::MAX)
            .saturating_mul(1024 * 1024),
        None => fluree_db_reasoner::ReasoningBudget::memory_for_facts(budget.max_facts),
    };
    budget
}

/// Read and parse a reasoning-budget env var, warning (instead of silently
/// ignoring) when a set value doesn't parse.
fn budget_env_var<T: std::str::FromStr>(name: &str) -> Option<T> {
    let raw = std::env::var(name).ok()?;
    match raw.parse::<T>() {
        Ok(v) => Some(v),
        Err(_) => {
            tracing::warn!(
                name,
                value = %raw,
                "ignoring unparseable reasoning budget env var"
            );
            None
        }
    }
}

/// Result of [`compute_derived_facts`]: the overlay plus the OWL2-RL
/// materialization diagnostics (when OWL2-RL ran), so callers can surface a
/// capped (incomplete) closure in response metadata instead of only logging.
#[derive(Default)]
pub struct DerivedFactsOutcome {
    /// Combined derived-facts overlay (OWL2-RL and/or datalog), if any.
    pub overlay: Option<Arc<DerivedFactsOverlay>>,
    /// Materialization diagnostics — OWL 2 RL, datalog, or the two merged.
    /// `None` only when neither ran, or when the OWL pass failed and no rules
    /// were configured. Datalog-only reasoning reports its own tally here;
    /// also f:reasoningMaxMemoryMb, which the ledger-config list below omits.
    pub diagnostics: Option<fluree_db_reasoner::ReasoningDiagnostics>,
    /// Why a requested materialization did not complete, when reasoning
    /// went on without it: an OWL 2 RL pass that failed under a positive
    /// datalog program, which still derives what it can, or alone.
    pub failed: Option<String>,
    /// The reasoning memory budget the overlay was materialized under. What
    /// queries keep beside it (`crate::reasoning_ops`) counts toward it too.
    pub memory_limit_bytes: usize,
}

/// `rdfs` and `owl2ql` widen the query's own patterns, and rule bodies run
/// without them, so a rule that negates or counts would read an entailment
/// the query sees as absent and conclude what the query's answer contradicts.
/// OWL 2 RL materializes those entailments where rules and query both read
/// them, and the rewrite steps aside for it.
fn refuse_non_monotone_rules_under_rewrites(
    reasoning: &ReasoningModes,
    rule_set: &crate::datalog_rules::DatalogRuleSet,
) -> Result<()> {
    if reasoning.owl2rl || !(reasoning.rdfs || reasoning.owl2ql) {
        return Ok(());
    }
    let Some((rule, construct)) = rule_set.non_monotone_rules().first().copied() else {
        return Ok(());
    };
    let mode = if reasoning.owl2ql { "owl2ql" } else { "rdfs" };
    Err(crate::error::QueryError::InvalidQuery(format!(
        "datalog rule {rule} uses {construct}, but {mode} reasoning is on without owl2rl. \
         {mode} widens the query's patterns but not rule bodies, so the rule would read an \
         entailed fact as absent and contradict the query's answer. Add \"owl2rl\" to the \
         reasoning modes, which materializes those entailments for rules and query alike \
         ({mode} may come from the ledger's f:reasoningDefaults)"
    )))
}

/// Compute derived facts from OWL2-RL reasoning and/or user-defined datalog rules.
///
/// - OWL2-RL materializes ontology entailments (cached by `reason_owl2rl`).
/// - Datalog executes the stored `f:rule` rules plus any query-time rules
///   through the query executor (`crate::datalog_rules`).
///
/// When datalog runs, the combined overlay (OWL2-RL plus datalog) is cached
/// under a key that extends the OWL key with the datalog inputs — the rule
/// sources by content, the rules graph, the budget — so a repeated query is
/// served from the LRU exactly like an OWL-only query. Stored rules are
/// hashed by content rather than trusted to the ledger epoch because a
/// cross-ledger `f:rulesSource` can change without this ledger moving.
///
/// A rule that fails to parse or validate is an error: reasoning over an
/// incomplete rule set answers silently wrong, which is worse than a query
/// that fails naming the rule. So is a rule set that would read something
/// its bodies cannot see, under `inputs`
/// ([`refuse_unreadable_inputs`](crate::datalog_rules::refuse_unreadable_inputs)).
///
/// `config` carries every source of rules: the query's own, this ledger's
/// (its query graph, or `rules_source_g_id`), and another ledger's
/// (`imported_rules`). The diagnostics name the rule set that ran
/// ([`ReasoningDiagnostics::rule_set`](fluree_db_reasoner::ReasoningDiagnostics::rule_set)).
pub async fn compute_derived_facts(
    base_db: GraphDbRef<'_>,
    config: &ReasoningConfig,
    binary_store: Option<&Arc<BinaryIndexStore>>,
    request: QueryRequest<'_>,
    inputs: crate::datalog_rules::RuleInputScope<'_>,
) -> crate::error::Result<DerivedFactsOutcome> {
    compute_derived_facts_with_cache(
        base_db,
        config,
        binary_store,
        request,
        inputs,
        Some(global_reasoning_cache()),
    )
    .await
}

/// Compute maintenance output without reading or retaining OWL or Datalog
/// closures in the process-wide query cache. Budget precedence matches queries.
/// It runs over the ledger alone, a default graph of one graph with no
/// dataset, so of [`refuse_unreadable_inputs`](crate::datalog_rules::refuse_unreadable_inputs)
/// only the body-graph check applies: a rule reading a graph it cannot see
/// fails the build, as a rule that does not validate does.
pub async fn compute_derived_facts_uncached(
    base_db: GraphDbRef<'_>,
    config: &ReasoningConfig,
    binary_store: Option<&Arc<BinaryIndexStore>>,
    request: QueryRequest<'_>,
) -> crate::error::Result<DerivedFactsOutcome> {
    compute_derived_facts_with_cache(
        base_db,
        config,
        binary_store,
        request,
        crate::datalog_rules::RuleInputScope::default(),
        None,
    )
    .await
}

async fn compute_derived_facts_with_cache(
    base_db: GraphDbRef<'_>,
    config: &ReasoningConfig,
    binary_store: Option<&Arc<BinaryIndexStore>>,
    request: QueryRequest<'_>,
    inputs: crate::datalog_rules::RuleInputScope<'_>,
    cache: Option<&fluree_db_reasoner::ReasoningCache>,
) -> crate::error::Result<DerivedFactsOutcome> {
    use crate::datalog_rules::{
        load_rule_set, refuse_unreadable_inputs, run_fixpoint, RuleExecutionEnv,
    };
    use std::collections::hash_map::DefaultHasher;
    use std::hash::{Hash, Hasher};

    let reasoning = &config.modes;
    let rules_source_g_id = config.rules_source_g_id;

    // One budget for both reasoning mechanisms — datalog reuses it rather than
    // standing up a second cap.
    let budget = reasoning_budget(reasoning);
    let GraphDbRef {
        snapshot,
        g_id,
        overlay,
        t: to_t,
        ..
    } = base_db;

    // Datalog: load the rule set first so its content can key the cache.
    let (rule_set, datalog_key) = if reasoning.datalog {
        let rule_set = load_rule_set(
            base_db,
            &reasoning.rules,
            rules_source_g_id,
            config.imported_rules.as_deref(),
        )
        .await?;
        // Before the cache: its key leaves out rdfs and owl2ql, and how many
        // graphs the query's default graph merges.
        refuse_non_monotone_rules_under_rewrites(reasoning, &rule_set)?;
        refuse_unreadable_inputs(&rule_set, base_db, inputs).await?;
        let key = fluree_db_core::ReadState::of(base_db).ok().map(|state| {
            let mut h = DefaultHasher::new();
            "datalog-v3".hash(&mut h);
            budget.config_hash().hash(&mut h);
            // A defaulted evaluation time is the commit time at the state's
            // `t`; a requested one is part of the key.
            reasoning.evaluation_time.hash(&mut h);
            reasoning.owl2rl.hash(&mut h);
            rules_source_g_id.hash(&mut h);
            rule_set.content_hash().hash(&mut h);
            ReasoningCacheKey {
                ledger_id: snapshot.ledger_id.as_str().into(),
                state,
                ontology_epoch: snapshot.schema_epoch().unwrap_or(0),
                rule_config_hash: h.finish(),
            }
        });
        if let Some(cached) = key.as_ref().and_then(|k| cache.and_then(|c| c.get(k))) {
            tracing::debug!("derived facts served from the reasoning cache");
            return Ok(DerivedFactsOutcome {
                overlay: (!cached.overlay.is_empty()).then(|| cached.overlay.clone()),
                diagnostics: Some(cached.diagnostics.clone()),
                failed: None,
                memory_limit_bytes: budget.max_memory_bytes,
            });
        }
        (Some(rule_set), key)
    } else {
        (None, None)
    };

    let mut all_flakes: Vec<fluree_db_core::Flake> = Vec::new();
    let mut same_as = FrozenSameAs::empty();
    // The OWL overlay itself, kept so datalog can read through it directly.
    // Its flakes are still collected into `all_flakes`, which the final
    // combined overlay needs, but the *intermediate* overlay datalog reads
    // does not have to be rebuilt from them.
    let mut owl_overlay: Option<Arc<fluree_db_reasoner::DerivedFactsOverlay>> = None;
    // Set when an OWL pass was requested and failed; the combined cache entry
    // is keyed as if OWL had run, so it must not be written in that case.
    let mut owl_failed = None;
    let mut diagnostics = None;

    // OWL2-RL materialization
    if reasoning.owl2rl {
        tracing::debug!("computing OWL2-RL derived facts");
        let reasoning_opts = ReasoningOptions {
            budget: budget.clone(),
            cancellation: request.cancellation.cloned().unwrap_or_default(),
            tracker: request.tracker.cloned().unwrap_or_default(),
            ..Default::default()
        };
        let owl = match cache {
            Some(cache) => reason_owl2rl(base_db, &reasoning_opts, cache).await,
            None => fluree_db_reasoner::reason_owl2rl_uncached(base_db, &reasoning_opts).await,
        };
        match owl {
            Ok(result) => {
                if result.diagnostics.capped {
                    // A capped materialization is an INCOMPLETE closure:
                    // reasoning queries will silently miss entailments. Make
                    // this loud — it is a correctness event, not a perf detail.
                    tracing::warn!(
                        derived_facts = result.diagnostics.facts_derived,
                        capped_reason = result.diagnostics.capped_reason.as_deref(),
                        iterations = result.diagnostics.iterations,
                        duration_ms = result.diagnostics.duration.as_millis() as u64,
                        "OWL2-RL materialization hit its budget before reaching \
                         fixpoint; query results may be missing entailments. \
                         Raise the budget via f:reasoningMaxFacts/f:reasoningMaxSeconds \
                         (ledger config), \"reasoningBudget\" (query), or \
                         FLUREE_REASONING_MAX_FACTS/FLUREE_REASONING_MAX_SECONDS/\
                         FLUREE_REASONING_MAX_MEMORY_MB (server)."
                    );
                } else {
                    tracing::debug!(
                        derived_facts = result.diagnostics.facts_derived,
                        iterations = result.diagnostics.iterations,
                        duration_ms = result.diagnostics.duration.as_millis() as u64,
                        "OWL2-RL reasoning completed"
                    );
                }
                diagnostics = Some(result.diagnostics.clone());

                // Datalog reads the OWL closure as a finished input. A rule
                // that negates or counts over it would treat entailments the
                // cap cut off as absent and derive conclusions that are
                // false, not merely missing.
                if result.diagnostics.capped {
                    if let Some((rule, construct)) = rule_set
                        .as_ref()
                        .and_then(|rules| rules.non_monotone_rules().first().copied())
                    {
                        return Err(crate::error::QueryError::ResourceLimit(format!(
                            "OWL 2 RL materialization hit its budget ({}) before datalog rule \
                             {rule}, which uses {construct}, could read a complete closure. \
                             Raise the budget via f:reasoningMaxFacts / f:reasoningMaxSeconds / \
                             f:reasoningMaxMemoryMb (ledger config) or \"reasoningBudget\" \
                             (query)",
                            result
                                .diagnostics
                                .capped_reason
                                .as_deref()
                                .unwrap_or("budget")
                        )));
                    }
                }

                // Without datalog there is nothing to combine: hand the
                // prebuilt (cached, pre-sorted) overlay straight to
                // execution instead of re-collecting and re-sorting its
                // flakes on every query.
                if !reasoning.datalog {
                    return Ok(DerivedFactsOutcome {
                        overlay: (!result.overlay.is_empty()).then(|| result.overlay.clone()),
                        diagnostics,
                        failed: None,
                        memory_limit_bytes: budget.max_memory_bytes,
                    });
                }

                // Datalog chains off OWL entailments — collect flakes so
                // both rule sets land in one combined overlay below.
                result.overlay.for_each_overlay_flake(
                    0, // derived facts are default-graph only
                    fluree_db_core::IndexType::Spot,
                    None,
                    None,
                    true,
                    i64::MAX,
                    &mut |flake| {
                        all_flakes.push(flake.clone());
                    },
                );
                // Preserve sameAs from OWL2-RL
                same_as = result.overlay.same_as().clone();
                owl_overlay = Some(result.overlay.clone());
            }
            // The request ended: it was cancelled or ran out of fuel.
            Err(fluree_db_reasoner::ReasonerError::Cancelled(reason)) => {
                return Err(crate::error::QueryError::Cancelled { reason });
            }
            Err(fluree_db_reasoner::ReasonerError::FuelExceeded(e)) => {
                return Err(crate::error::QueryError::FuelLimitExceeded(e));
            }
            Err(e) => {
                // A positive program over a missing closure only derives
                // less; one that negates or counts would read the missing
                // entailments as absent.
                if let Some((rule, construct)) = rule_set
                    .as_ref()
                    .and_then(|rules| rules.non_monotone_rules().first().copied())
                {
                    return Err(crate::error::QueryError::Internal(format!(
                        "OWL 2 RL materialization failed ({e}), and datalog rule {rule} uses \
                         {construct}, which needs a complete closure"
                    )));
                }
                tracing::warn!(error = %e, "OWL2-RL reasoning failed, continuing without OWL derived facts");
                // The combined entry is keyed as owl2rl+datalog. Caching a
                // datalog-only overlay under it would serve every later
                // identical query results with no OWL entailments, with no
                // signal, until the next commit or an eviction — so one
                // transient storage error during ontology extraction would
                // persist as quiet under-derivation.
                owl_failed = Some(format!("OWL 2 RL materialization failed: {e}"));
            }
        }
    }

    // User-defined datalog rules (from database and/or query-time)
    if let Some(rule_set) = rule_set.as_ref() {
        tracing::debug!(
            query_time_rules = reasoning.rules.len(),
            rules_source_g_id = ?rules_source_g_id,
            rule_count = rule_set.len(),
            "executing user-defined datalog rules"
        );
        const MAX_DATALOG_ITERATIONS: usize = 100;
        let env = RuleExecutionEnv {
            binary_store,
            evaluation_time: reasoning.evaluation_time.as_ref(),
            request,
        };

        // If OWL2-RL produced derived facts, run the rules over base + OWL
        // entailments so datalog can chain off them.
        let datalog_result = if let Some(owl) = owl_overlay.clone() {
            // Read straight through the overlay OWL already built rather than
            // re-sorting and re-permuting every OWL flake into an identical
            // one. It carries the same facts, the same `sameAs` and the same
            // epoch: `fluree_db_reasoner` builds it against this base
            // overlay's epoch, and `same_as` above is a clone of its own.
            let combined = ReasoningOverlay::new(overlay, owl);
            let combined_db = GraphDbRef::new(snapshot, g_id, &combined, to_t);
            run_fixpoint(combined_db, rule_set, MAX_DATALOG_ITERATIONS, &budget, env).await?
        } else {
            run_fixpoint(base_db, rule_set, MAX_DATALOG_ITERATIONS, &budget, env).await?
        };

        let dl_diag = datalog_result.diagnostics;
        if dl_diag.capped {
            // A capped fixpoint is an INCOMPLETE derivation: reasoning
            // queries silently miss facts. Loud, like OWL2-RL — a
            // correctness event, not a perf detail.
            tracing::warn!(
                derived_facts = dl_diag.facts_derived,
                capped_reason = dl_diag.capped_reason.as_deref(),
                iterations = dl_diag.iterations,
                duration_ms = dl_diag.duration.as_millis() as u64,
                "datalog rule materialization hit its budget before reaching \
                 fixpoint; query results may be missing derived facts. \
                 Raise the budget via f:reasoningMaxFacts/f:reasoningMaxSeconds/\
                 f:reasoningMaxMemoryMb (ledger config), \"reasoningBudget\" (query), or \
                 FLUREE_REASONING_MAX_FACTS/FLUREE_REASONING_MAX_SECONDS/\
                 FLUREE_REASONING_MAX_MEMORY_MB (server)."
            );
        } else {
            tracing::debug!(
                datalog_facts = datalog_result.derived_flakes.len(),
                "datalog rules completed"
            );
        }
        // Fold datalog diagnostics into the outcome; if OWL2-RL also ran, OR
        // the capped flags and combine the counts so one tally reflects both.
        diagnostics = Some(match diagnostics.take() {
            None => dl_diag,
            Some(owl) => fluree_db_reasoner::ReasoningDiagnostics {
                iterations: owl.iterations + dl_diag.iterations,
                facts_derived: owl.facts_derived + dl_diag.facts_derived,
                capped: owl.capped || dl_diag.capped,
                capped_reason: owl.capped_reason.or(dl_diag.capped_reason),
                duration: owl.duration + dl_diag.duration,
                rules_fired: {
                    let mut fired = owl.rules_fired;
                    for (rule, n) in dl_diag.rules_fired {
                        *fired.entry(rule).or_insert(0) += n;
                    }
                    fired
                },
                capped_rules: dl_diag.capped_rules,
                pending_rules: dl_diag.pending_rules,
                evaluation_time: dl_diag.evaluation_time,
                rule_set: None,
                rule_digests: Vec::new(),
            },
        });
        // Name the rule set before the result is cached, so a cached run
        // reports it as this one does.
        if let Some(diagnostics) = diagnostics.as_mut() {
            diagnostics.rule_set = Some(rule_set.digest());
            diagnostics.rule_digests = rule_set.rule_digests();
        }
        all_flakes.extend(datalog_result.derived_flakes);
    }

    // Build the combined overlay (possibly empty) and, when datalog ran,
    // cache it so the next identical query is served from the LRU.
    let mut builder = DerivedFactsBuilder::with_capacity(all_flakes.len());
    builder.extend(all_flakes);
    // A rule can derive into a named graph; everything else belongs to the
    // graph the reasoning ran against.
    let derived_overlay = Arc::new(builder.build_routed(
        same_as,
        overlay.epoch(),
        crate::datalog_rules::derived_fact_graph(snapshot, g_id),
    ));
    // A time cap depends on machine load — a GC pause, a noisy neighbour, a
    // cold cache — not on the inputs, so the same query could be served a
    // different closure depending on what else the box was doing when it first
    // ran. Fact, memory and iteration caps are deterministic functions of the
    // inputs, so those are safe to cache.
    let capped_by_clock = diagnostics
        .as_ref()
        .is_some_and(|d| d.capped_reason.as_deref() == Some("time"));
    if let Some((cache, key)) = cache
        .zip(datalog_key)
        .filter(|_| owl_failed.is_none() && !capped_by_clock)
    {
        cache.insert(
            key,
            Arc::new(ReasoningResult {
                overlay: derived_overlay.clone(),
                diagnostics: diagnostics.clone().unwrap_or_default(),
            }),
        );
    }
    Ok(DerivedFactsOutcome {
        overlay: (!derived_overlay.is_empty()).then(|| derived_overlay.clone()),
        diagnostics,
        failed: owl_failed,
        memory_limit_bytes: budget.max_memory_bytes,
    })
}

/// Where a query's stored datalog rules come from, when not the graph it
/// reads: another ledger's graph at the `t` the request resolved it to, or
/// this ledger's own `f:rulesSource` graph at the query's `t`. `None` when no
/// datalog runs, or the rules live in the graph the query reads.
///
/// The default graph has no IRI of its own. Rules read from it by a query
/// over a named graph are named by the `f:defaultGraph` selector IRI
/// ([`fluree_vocab::config_iris::DEFAULT_GRAPH`]), as another ledger's
/// default graph is named (an `f:rulesSource` selecting it, or a `rulesFrom`
/// naming no graph): leaving the source out would say the rules are in the
/// graph the query reads.
pub fn rules_source_tally(
    config: &ReasoningConfig,
    db: GraphDbRef<'_>,
) -> Option<fluree_db_core::RulesSourceTally> {
    if !config.modes.datalog {
        return None;
    }
    if let Some(imported) = &config.imported_rules {
        return Some(fluree_db_core::RulesSourceTally {
            ledger: imported.ledger.clone(),
            graph: imported.graph.clone(),
            t: imported.t,
            commit_id: imported.commit_id.clone(),
        });
    }
    let g_id = config.rules_source_g_id.filter(|g| *g != db.g_id)?;
    let graph = if g_id == fluree_db_core::DEFAULT_GRAPH_ID {
        fluree_vocab::config_iris::DEFAULT_GRAPH
    } else {
        db.snapshot.graph_registry.iri_for_graph_id(g_id)?
    };
    Some(fluree_db_core::RulesSourceTally {
        ledger: db.snapshot.ledger_id.to_string(),
        graph: graph.to_string(),
        t: db.t,
        commit_id: None,
    })
}

/// What the OWL 2 RL closure of `base_db` gains when `base_db` holds a
/// closed state (a previous closure's asserted and derived facts) plus
/// `inserted`, the facts asserted since. Rule definitions come from `asserted`,
/// the assertion-only view at the same commit: the incremental counterpart of
/// [`compute_derived_facts`] for a program that is OWL 2 RL alone.
///
/// `None` when the program cannot be maintained this way: other modes or
/// rules, the identity rules, or `owl:sameAs`. The caller computes the closure
/// in full instead.
pub async fn compute_derived_facts_incremental(
    base_db: GraphDbRef<'_>,
    asserted: GraphDbRef<'_>,
    reasoning: &ReasoningModes,
    inserted: &[fluree_db_core::Flake],
    maintenance: fluree_db_reasoner::MaintenanceBounds,
    request: QueryRequest<'_>,
) -> crate::error::Result<Option<DerivedFactsOutcome>> {
    if !reasoning.owl2rl || reasoning.datalog || reasoning.owl_datalog || reasoning.has_rules() {
        return Ok(None);
    }
    let budget = reasoning_budget(reasoning);
    let memory_limit_bytes = budget.max_memory_bytes;
    let opts = ReasoningOptions {
        budget,
        cancellation: request.cancellation.cloned().unwrap_or_default(),
        tracker: request.tracker.cloned().unwrap_or_default(),
        maintenance,
        ..Default::default()
    };
    match fluree_db_reasoner::reason_owl2rl_incremental(base_db, asserted, inserted, &opts).await {
        Ok(None) => Ok(None),
        Ok(Some(result)) => Ok(Some(DerivedFactsOutcome {
            overlay: (!result.overlay.is_empty()).then(|| result.overlay.clone()),
            diagnostics: Some(result.diagnostics.clone()),
            failed: None,
            memory_limit_bytes,
        })),
        Err(fluree_db_reasoner::ReasonerError::Cancelled(reason)) => {
            Err(crate::error::QueryError::Cancelled { reason })
        }
        Err(fluree_db_reasoner::ReasonerError::FuelExceeded(e)) => {
            Err(crate::error::QueryError::FuelLimitExceeded(e))
        }
        Err(e) => Ok(Some(DerivedFactsOutcome {
            overlay: None,
            diagnostics: None,
            failed: Some(format!("OWL 2 RL materialization failed: {e}")),
            memory_limit_bytes,
        })),
    }
}

/// Explain the derived facts `target` names. Materializes as a query with
/// these reasoning modes would (served from the reasoning cache when it can),
/// then re-runs each rule that can derive the facts over the result and
/// reports the rows that do.
///
/// The explanation exposes every premise, whatever a policy would hide, so
/// callers must only offer it to unrestricted readers.
pub async fn explain_derived_facts(
    base_db: GraphDbRef<'_>,
    config: &ReasoningConfig,
    binary_store: Option<&Arc<BinaryIndexStore>>,
    request: QueryRequest<'_>,
    inputs: crate::datalog_rules::RuleInputScope<'_>,
    target: &crate::datalog_rules::ExplainTarget,
) -> crate::error::Result<crate::datalog_rules::Explanation> {
    use crate::datalog_rules::{
        explain_facts, load_rule_set, materialized_facts, Explanation, RuleExecutionEnv,
    };

    let reasoning = &config.modes;
    if !reasoning.datalog {
        return Err(crate::error::QueryError::InvalidQuery(
            "explaining derived facts needs datalog reasoning: set \"reasoning\" to \
             include \"datalog\""
                .to_string(),
        ));
    }
    // The whole explanation runs under the reasoning budget's time limit:
    // what materializing leaves of it bounds the replays.
    let deadline =
        fluree_db_core::clock::Instant::now().checked_add(reasoning_budget(reasoning).max_duration);
    let outcome = compute_derived_facts(base_db, config, binary_store, request, inputs).await?;
    let rule_set = load_rule_set(
        base_db,
        &reasoning.rules,
        config.rules_source_g_id,
        config.imported_rules.as_deref(),
    )
    .await?;
    let diagnostics = outcome.diagnostics.unwrap_or_default();
    let evaluation_time = diagnostics
        .evaluation_time
        .as_deref()
        .map(fluree_db_core::temporal::DateTime::parse)
        .transpose()
        .map_err(crate::error::QueryError::Internal)?;

    let materialized = outcome.overlay.as_deref().map_or_else(Vec::new, |derived| {
        materialized_facts(derived, base_db.snapshot, base_db.g_id, target)
    });
    let combined = outcome
        .overlay
        .map(|derived| ReasoningOverlay::new(base_db.overlay, derived));
    let mut view = GraphDbRef::new(
        base_db.snapshot,
        base_db.g_id,
        combined.as_ref().map_or(base_db.overlay, |o| {
            o as &dyn fluree_db_core::OverlayProvider
        }),
        base_db.t,
    );
    view.eager = true;
    let env = RuleExecutionEnv {
        binary_store,
        evaluation_time: evaluation_time.as_ref(),
        request,
    };
    let (facts, not_replayed, replayed) = explain_facts(
        view,
        base_db,
        &rule_set,
        env,
        target,
        &materialized,
        deadline,
    )
    .await?;
    Ok(Explanation {
        t: base_db.t,
        rule_set: rule_set.digest(),
        evaluation_time: diagnostics.evaluation_time,
        complete: !diagnostics.capped && replayed,
        facts,
        not_replayed,
    })
}

#[cfg(test)]
mod maintenance_tests {
    use super::*;
    use fluree_db_core::{Flake, FlakeValue, LedgerSnapshot, Sid};
    use fluree_db_reasoner::{ReasoningCacheKey, ReasoningDiagnostics};
    use std::hash::{Hash, Hasher};

    #[tokio::test]
    async fn maintenance_bypasses_and_does_not_replace_owl_or_datalog_cache_entries() {
        for datalog in [false, true] {
            let mut snapshot =
                LedgerSnapshot::genesis(&format!("uncached-maintenance-{datalog}:main"));
            for (code, iri) in [
                (3, "http://www.w3.org/1999/02/22-rdf-syntax-ns#"),
                (4, "http://www.w3.org/2000/01/rdf-schema#"),
                (100, "http://example.org/"),
            ] {
                snapshot
                    .insert_namespace_code(code, iri.to_string())
                    .unwrap();
            }
            let fact =
                |s, p, o| Flake::new(s, p, FlakeValue::Ref(o), Sid::new(1, "id"), 1, true, None);
            let mut builder = DerivedFactsBuilder::new();
            builder.push(fact(
                Sid::new(100, "Student"),
                Sid::new(4, "subClassOf"),
                Sid::new(100, "Person"),
            ));
            builder.push(fact(
                Sid::new(100, "alice"),
                Sid::new(3, "type"),
                Sid::new(100, "Student"),
            ));
            let overlay = builder.build(FrozenSameAs::empty(), 1);
            let db = GraphDbRef::new(&snapshot, 0, &overlay, 1);
            let mut modes = ReasoningModes {
                owl2rl: !datalog,
                datalog,
                ..Default::default()
            };
            if datalog {
                modes.rules.push(serde_json::json!({
                    "@context": {"ex": "http://example.org/"},
                    "where": {"@id": "?s", "@type": "ex:Student"},
                    "insert": {"@id": "?s", "@type": "ex:Person"}
                }));
            }
            let budget = reasoning_budget(&modes);
            let rule_config_hash = if datalog {
                let rules = crate::datalog_rules::load_rule_set(db, &modes.rules, None, None)
                    .await
                    .unwrap();
                let mut h = std::collections::hash_map::DefaultHasher::new();
                "datalog-v3".hash(&mut h);
                budget.config_hash().hash(&mut h);
                modes.evaluation_time.hash(&mut h);
                modes.owl2rl.hash(&mut h);
                Option::<fluree_db_core::GraphId>::None.hash(&mut h);
                rules.content_hash().hash(&mut h);
                h.finish()
            } else {
                ReasoningOptions {
                    budget,
                    ..Default::default()
                }
                .config_hash()
            };
            let key = ReasoningCacheKey {
                ledger_id: snapshot.ledger_id.as_str().into(),
                state: fluree_db_core::ReadState::of(db).unwrap(),
                ontology_epoch: snapshot.schema_epoch().unwrap_or(0),
                rule_config_hash,
            };
            // Seed an intentionally empty cached result. Maintenance must
            // compute the real Person fact and leave this query entry alone.
            let sentinel = Arc::new(ReasoningResult::new(
                DerivedFactsOverlay::empty(),
                ReasoningDiagnostics::default(),
            ));
            global_reasoning_cache().insert(key.clone(), sentinel.clone());
            let config = ReasoningConfig {
                modes: modes.clone(),
                ..Default::default()
            };
            let outcome = compute_derived_facts_uncached(
                db,
                &config,
                None,
                QueryRequest {
                    tracker: None,
                    cancellation: None,
                },
            )
            .await
            .unwrap();
            assert!(
                outcome.overlay.is_some_and(|o| !o.is_empty()),
                "datalog={datalog}"
            );
            assert!(
                Arc::ptr_eq(&global_reasoning_cache().peek(&key).unwrap(), &sentinel),
                "datalog={datalog}"
            );
        }
    }
}
