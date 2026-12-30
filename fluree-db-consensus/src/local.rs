//! [`Committer`] implementation that drives the per-operation execution
//! pipeline against a local [`Fluree`] instance.
//!
//! Translates each typed request into the corresponding `Fluree::*`
//! call and lifts the result back into the umbrella receipt type.
//! Holds no admission, idempotency, or replication state.
//!
//! [`Committer`]: crate::Committer

use crate::{
    Committer, IdempotencyKey, MergeReceipt, MergeRequest, PushReceipt, PushRequest, RebaseReceipt,
    RebaseRequest, RevertReceipt, RevertRequest, RevertSelection, SubmissionError,
    SubmissionLookup, SubmissionState, TransactionBody, TransactionReceipt, TransactionRequest,
};
use async_trait::async_trait;
use fluree_db_api::{
    ApiError, Base64Bytes, Fluree, GovernanceOptions, GraphDb, LedgerHandle, LedgerManager,
    PolicyContext, PushCommitsRequest, RefreshOpts, TransactError,
};
use fluree_db_ledger::IndexConfig;
use std::sync::Arc;

/// Upper bound on stage + commit attempts when a retryable
/// inter-writer conflict surfaces. Mirrors the prior monolithic
/// retry budget; sized high enough that a contended ledger with
/// several concurrent writers still converges within one HTTP
/// timeout, low enough to bound the worst-case latency added by a
/// pathological writer.
const MAX_TXN_RETRIES: usize = 16;

/// Conflicts that heal by reconciling the cached writer state to
/// the durable nameservice head and re-staging against the fresh
/// state.
///
/// Unreachable for a single instance with no external writers — the
/// per-ledger write lock plus atomic cache replace after publish
/// keep `verify_sequencing` consistent, the head-record CAS
/// uncontended, and namespace allocations process-serialized. They
/// become reachable when something outside this committer's lock
/// writes to the same durable backend (multiple processes sharing a
/// nameservice + storage, out-of-band cache invalidation).
///
/// `tx_builder` deliberately excludes `NamespaceConflict` from its
/// internal retry — re-staging would consume the already-built
/// `stage_result`. The consensus layer (this loop) preserves the
/// request body across attempts, so it's the right altitude. For the
/// same reason it retries a builder whose own attempts all conflicted.
fn is_retryable_txn_conflict(e: &ApiError) -> bool {
    matches!(
        e,
        ApiError::Transact(
            TransactError::CommitConflict { .. }
                | TransactError::PublishLostRace { .. }
                | TransactError::NamespaceConflict(_)
        ) | ApiError::CommitContention { .. }
    )
}

/// Per-operation execution path against a local [`Fluree`] instance.
///
/// Translates each typed request into the corresponding `Fluree::*`
/// call and lifts the result back into the umbrella receipt type.
pub struct LocalCommitter {
    fluree: Arc<Fluree>,
    index_config: IndexConfig,
}

impl LocalCommitter {
    pub fn new(fluree: Arc<Fluree>, index_config: IndexConfig) -> Self {
        Self {
            fluree,
            index_config,
        }
    }

    fn ledger_manager(&self) -> Result<&Arc<LedgerManager>, SubmissionError> {
        self.fluree
            .ledger_manager()
            .ok_or_else(|| SubmissionError::Execution {
                status: 500,
                message: "LedgerManager is not configured on the Fluree instance".into(),
            })
    }
}

#[async_trait]
impl Committer for LocalCommitter {
    /// From the ledger's cached state, which the operation loads anyway.
    /// Without a ledger cache that would be a load per call, so it is not
    /// answered.
    async fn ledger_instance(&self, ledger_id: &str) -> Option<u128> {
        if !self.fluree.is_caching_enabled() {
            return None;
        }
        let handle = self.fluree.ledger_cached(ledger_id).await.ok()?;
        Some(handle.instance_bits().await)
    }

    async fn transact(
        &self,
        request: TransactionRequest,
    ) -> Result<TransactionReceipt, SubmissionError> {
        let TransactionRequest {
            idempotency_key,
            ledger_id,
            body,
            txn_opts,
            commit_opts,
            tracking,
            governance,
        } = request;

        let ledger_id = fluree_db_core::LedgerId::expect_canonical(&ledger_id, "LocalTransactor")
            .map_err(|e| execution_failure(e.into()))?;
        let ledger_handle = self
            .ledger_manager()?
            .get_or_load(&ledger_id)
            .await
            .map_err(execution_failure)?;

        // A retention batch is exact retractions against one head: it commits
        // or reports the head moved, and is never re-staged.
        if let TransactionBody::Retention { batch } = &body {
            let batch = decode_retention_batch(batch)?;
            let receipt = self
                .fluree
                .commit_retention_batch(ledger_id.as_str(), batch)
                .await
                .map_err(execution_failure)?;
            return Ok(TransactionReceipt {
                idempotency_key,
                commit: receipt,
                tally: None,
                cypher_return: None,
            });
        }

        // Bounded reconcile-and-retry around stage + commit. See
        // [`is_retryable_txn_conflict`] for the conflict variants that
        // heal via `refresh()` + re-stage. Each attempt rebuilds the
        // policy context (against the post-refresh snapshot) and the
        // builder from scratch — the body is borrowed, so the
        // per-iteration cost is one extra clone of `TxnOpts` /
        // `CommitOpts` / `TrackingOptions`.
        let mut attempt = 0;
        loop {
            attempt += 1;
            let policy_ctx =
                build_policy_context(&self.fluree, &ledger_handle, &governance).await?;

            // Cypher lowers to a `Txn` here — under the write lock and re-resolved
            // each retry attempt — rather than pre-lock in the route. A conditional
            // `MERGE … ON MATCH/ON CREATE` therefore chooses its branch against the
            // same state the commit's head-check guards: if a concurrent writer
            // commits first, the head-check fails, `refresh()` reconciles, and the
            // branch is re-chosen on the next attempt. (Other bodies lower inside
            // `stage`, so only Cypher needs this explicit pre-stage resolution.)
            let cypher_txn = match &body {
                TransactionBody::Cypher { query, params } => Some(
                    resolve_cypher_under_lock(
                        &self.fluree,
                        &ledger_handle,
                        &ledger_id,
                        query,
                        params.as_ref(),
                        &governance,
                        txn_opts.skolem_txn_id.clone(),
                    )
                    .await
                    .map_err(execution_failure)?,
                ),
                _ => None,
            };

            // The builder API holds the ledger write lock and replaces the cached
            // state internally for the duration of stage + commit — no manual
            // lock/clone/replace dance is needed here. Each body variant fixes
            // both the parser path and the insert/upsert/update semantics.
            let staged = self.fluree.stage(&ledger_handle);
            let staged = crate::local::stage_body(staged, &body, cypher_txn);
            let mut builder = staged
                .txn_opts(txn_opts.clone())
                .commit_opts(commit_opts.clone())
                .index_config(self.index_config.clone());
            if let Some(tracking) = tracking.clone() {
                builder = builder.tracking(tracking);
            }
            if let Some(policy) = policy_ctx {
                builder = builder.policy(policy);
            }
            // The verified identity rides governance from the route; the
            // SHACL override gate reads it from here, not from the policy.
            builder = builder.server_identity(governance.server_identity.clone());

            match builder.execute().await {
                Ok(result) => {
                    return Ok(TransactionReceipt {
                        idempotency_key,
                        commit: result.receipt,
                        tally: result.tally,
                        cypher_return: result.cypher_return,
                    });
                }
                Err(e) if is_retryable_txn_conflict(&e) => {
                    if attempt == MAX_TXN_RETRIES {
                        return Err(execution_failure(ApiError::commit_contention(
                            MAX_TXN_RETRIES,
                            e,
                        )));
                    }
                    tracing::warn!(
                        attempt,
                        max_attempts = MAX_TXN_RETRIES,
                        error = %e,
                        "transaction commit conflict; reconciling cached state and retrying"
                    );
                    if let Err(refresh_err) = self
                        .fluree
                        .refresh(&ledger_id, RefreshOpts::default())
                        .await
                    {
                        tracing::warn!(
                            attempt,
                            error = %refresh_err,
                            "refresh during commit-conflict retry failed; retrying anyway"
                        );
                    }
                }
                Err(e) => return Err(execution_failure(e)),
            }
        }
    }

    async fn revert(&self, request: RevertRequest) -> Result<RevertReceipt, SubmissionError> {
        let RevertRequest {
            idempotency_key,
            ledger_name,
            branch,
            selection,
            strategy,
            ..
        } = request;

        let result = match selection {
            RevertSelection::Commits(commits) => {
                self.fluree
                    .revert_commits(&ledger_name, &branch, commits.into_vec(), strategy)
                    .await
            }
            RevertSelection::Range { from, to } => {
                self.fluree
                    .revert_range(&ledger_name, &branch, from, to, strategy)
                    .await
            }
        };

        let outcome = result.map_err(execution_failure)?;
        Ok(RevertReceipt {
            idempotency_key,
            branch,
            reverted_commits: outcome.reverted_commits,
            conflict_count: outcome.conflict_count,
            strategy,
            new_head_t: outcome.new_head_t,
            new_head_id: outcome.new_head_id,
        })
    }

    async fn merge(&self, request: MergeRequest) -> Result<MergeReceipt, SubmissionError> {
        let MergeRequest {
            idempotency_key,
            ledger_name,
            source_branch,
            target_branch,
            strategy,
            ..
        } = request;

        let report = self
            .fluree
            .merge_branch(
                &ledger_name,
                &source_branch,
                target_branch.as_deref(),
                strategy,
            )
            .await
            .map_err(execution_failure)?;

        Ok(MergeReceipt {
            idempotency_key,
            source: report.source,
            target: report.target,
            fast_forward: report.fast_forward,
            new_head_t: report.new_head_t,
            new_head_id: report.new_head_id,
            commits_copied: report.commits_copied,
            conflict_count: report.conflict_count,
            strategy,
        })
    }

    async fn rebase(&self, request: RebaseRequest) -> Result<RebaseReceipt, SubmissionError> {
        let RebaseRequest {
            idempotency_key,
            ledger_name,
            branch,
            strategy,
            ..
        } = request;

        let report = self
            .fluree
            .rebase_branch(&ledger_name, &branch, strategy)
            .await
            .map_err(execution_failure)?;

        Ok(RebaseReceipt {
            idempotency_key,
            branch,
            fast_forward: report.fast_forward,
            replayed: report.replayed,
            skipped: report.skipped,
            conflicts: report.conflicts.len(),
            failures: report.failures.len(),
            total_commits: report.total_commits,
            source_head_t: report.source_head_t,
            source_head_id: report.source_head_id,
            strategy,
        })
    }

    async fn push(&self, request: PushRequest) -> Result<PushReceipt, SubmissionError> {
        let PushRequest {
            idempotency_key,
            ledger_id,
            commits,
            blobs,
            merged_commits,
            commit_ids,
            merged_commit_ids,
            governance,
            erasure_frames,
            base_erasures,
            retention,
            authority,
        } = request;

        let payload = PushCommitsRequest {
            commits: commits.into_iter().map(Base64Bytes).collect(),
            blobs: blobs
                .into_iter()
                .map(|(k, v)| (k, Base64Bytes(v)))
                .collect(),
            // The staged bundle carries every blob it resolved; a gap it
            // could not resolve is not distinguished here yet.
            missing_blobs: Vec::new(),
            merged_commits: merged_commits.into_iter().map(Base64Bytes).collect(),
            commit_ids,
            merged_commit_ids,
            erasure_frames: erasure_frames.into_iter().map(Base64Bytes).collect(),
            base_erasures,
            retention,
        };

        let response = self
            .fluree
            .push_commits_with(
                &ledger_id,
                payload,
                &governance,
                &self.index_config,
                authority,
            )
            .await
            .map_err(execution_failure)?;

        Ok(PushReceipt {
            idempotency_key,
            ledger: response.ledger,
            accepted: response.accepted,
            head_t: response.head.t,
            head_id: response.head.commit_id,
            indexing: response.indexing,
        })
    }
}

/// `LocalCommitter` doesn't maintain its own idempotency state — the
/// caching is wrapped around it by [`CachingCommitter`]. So the
/// status lookup here is always `Unknown`: the wrapping layer
/// consults its moka cache first, and only falls through here when
/// the cache misses. For the Raft path the inner committer is
/// [`QueuedTransactor`](crate::raft::queued_transactor::QueuedTransactor),
/// which surfaces a [`SubmissionState::Committed`] from replicated
/// idempotency state — see its `SubmissionLookup` impl.
#[async_trait]
impl SubmissionLookup for LocalCommitter {
    async fn status(&self, _ledger_id: &str, _key: &IdempotencyKey) -> SubmissionState {
        SubmissionState::Unknown
    }
}

/// Map a transaction-pipeline error into a [`SubmissionError`], preserving
/// the HTTP status so the caller can render an accurate response.
///
/// Novelty refusals keep their identity through the flattening — the server
/// needs to tell them apart from other failures (and from each other) to
/// answer 503 + `err:db/NoveltyAtMax` + `Retry-After` for the drainable
/// cases and 413 + `err:db/NoveltyDeltaTooLarge` for a delta that can never
/// fit. The split mirrors the commit check (`current + delta >= max`): a
/// delta at or above the ceiling fails even against drained novelty. The
/// datatype limit keeps its identity for the same reason: 422 +
/// `err:db/DatatypeLimitExceeded`, a commit reference that names no commit
/// (404 + `err:db/CommitNotFound`), and commit contention (503 +
/// `err:db/CommitContention`, which an `Execution` status would leave
/// unsettled). A stale writer and a lifecycle conflict keep theirs too,
/// rather than reading as a retryable commit conflict: 409 + `err:db/Fenced`
/// or `err:db/LifecycleConflict`.
/// A [`TransactionBody::Retention`] payload.
pub(crate) fn decode_retention_batch(
    hex_batch: &str,
) -> Result<fluree_db_api::retention::RetentionBatch, SubmissionError> {
    let malformed = |message: String| SubmissionError::Execution {
        status: 400,
        message,
    };
    let bytes = hex::decode(hex_batch).map_err(|e| malformed(format!("retention batch: {e}")))?;
    fluree_db_api::retention::RetentionBatch::decode(&bytes)
        .map_err(|e| malformed(format!("retention batch: {e}")))
}

/// How a commit's novelty check refused a transaction.
pub(crate) enum NoveltyRefusal {
    /// Novelty is too full for this transaction now; an index build that
    /// drains it makes room.
    Drainable,
    /// The transaction alone reaches the ceiling, so no drain makes room.
    TooLarge,
}

/// The novelty refusal `err` is, if it is one. The split mirrors the
/// commit check (`current + delta >= max`): a delta at or above the
/// ceiling fails even against drained novelty.
pub(crate) fn novelty_refusal(err: &ApiError) -> Option<NoveltyRefusal> {
    match err {
        ApiError::Transact(fluree_db_api::TransactError::NoveltyWouldExceed {
            delta_bytes,
            max_bytes,
            ..
        }) if delta_bytes >= max_bytes => Some(NoveltyRefusal::TooLarge),
        ApiError::Transact(
            fluree_db_api::TransactError::NoveltyAtMax
            | fluree_db_api::TransactError::NoveltyWouldExceed { .. },
        ) => Some(NoveltyRefusal::Drainable),
        _ => None,
    }
}

pub(crate) fn execution_failure(err: ApiError) -> SubmissionError {
    use fluree_db_nameservice::NameServiceError;
    match novelty_refusal(&err) {
        Some(NoveltyRefusal::TooLarge) => {
            return SubmissionError::NoveltyDeltaTooLarge {
                message: err.to_string(),
            }
        }
        Some(NoveltyRefusal::Drainable) => {
            return SubmissionError::NoveltyBackpressure {
                message: err.to_string(),
            }
        }
        None => {}
    }
    match &err {
        ApiError::Transact(fluree_db_api::TransactError::DatatypeLimitExceeded { .. }) => {
            SubmissionError::DatatypeLimitExceeded {
                message: err.to_string(),
            }
        }
        ApiError::CommitNotFound(message) => SubmissionError::CommitNotFound {
            message: message.clone(),
        },
        ApiError::NameService(NameServiceError::Fenced(id))
        | ApiError::Transact(fluree_db_api::TransactError::Nameservice(
            NameServiceError::Fenced(id),
        )) => SubmissionError::Fenced {
            message: id.clone(),
        },
        ApiError::NameService(NameServiceError::Conflict(message))
        | ApiError::Transact(fluree_db_api::TransactError::Nameservice(
            NameServiceError::Conflict(message),
        )) => SubmissionError::LifecycleConflict {
            message: message.clone(),
        },
        ApiError::ConfigUnavailable(_)
        | ApiError::Transact(fluree_db_api::TransactError::ConfigUnavailable(_)) => {
            SubmissionError::ConfigUnavailable {
                message: err.to_string(),
            }
        }
        ApiError::CommitContention { .. } => SubmissionError::CommitContention {
            message: err.to_string(),
        },
        ApiError::Transact(fluree_db_api::TransactError::IndexNotLoaded(_)) => {
            SubmissionError::IndexNotLoaded {
                message: err.to_string(),
            }
        }
        _ => SubmissionError::Execution {
            status: err.status_code(),
            message: err.to_string(),
        },
    }
}

/// Build a [`PolicyContext`] from the request's policy inputs merged with
/// the ledger's `#config` policy defaults.
///
/// Returns `Ok(None)` when neither the request nor the ledger config
/// supplies any policy input — the transaction runs under root. The
/// context is built from a snapshot of the ledger this node is about to
/// stage against, so policy enforcement reflects the same state the
/// transaction commits onto. Building it here, rather than having the
/// caller pre-build and pass a context, keeps the policy context bound to
/// the executing node's state — the shape a replicated implementation
/// needs.
///
/// Delegates to `fluree_db_api::build_transact_policy_context`, which
/// resolves `f:policySource` (same-ledger named graphs AND cross-ledger
/// model references) and applies config `f:policyClass` / `f:defaultAllow`
/// defaults — so writes are governed by the same config the read path
/// enforces via `wrap_policy`.
pub(crate) async fn build_policy_context(
    fluree: &Fluree,
    ledger_handle: &LedgerHandle,
    governance: &GovernanceOptions,
) -> Result<Option<PolicyContext>, SubmissionError> {
    let snap = ledger_handle.snapshot().await;
    fluree_db_api::build_transact_policy_context(
        fluree,
        &snap.snapshot,
        snap.novelty.as_ref(),
        Some(snap.novelty.as_ref()),
        snap.t,
        governance,
    )
    .await
    .map_err(execution_failure)
}

/// Point `staged` at `body`'s write. Both commit workers (local and Raft)
/// stage through this, so a body cannot stage one way on a single node and
/// another under Raft.
pub(crate) fn stage_body<'a>(
    staged: fluree_db_api::RefTransactBuilder<'a>,
    body: &'a TransactionBody,
    cypher_txn: Option<CypherWriteUnderLock>,
) -> fluree_db_api::RefTransactBuilder<'a> {
    use fluree_db_api::{GraphPayload, RdfInput, RdfSyntax};
    match body {
        TransactionBody::JsonLdInsert(json) => staged.insert(json),
        TransactionBody::JsonLdUpsert(json) => staged.upsert(json),
        TransactionBody::JsonLdUpdate(json) => staged.update(json),
        TransactionBody::JsonLdGraphSync { graph_iri, body } => staged.sync_graph_payload(
            crate::graph_sel(graph_iri),
            GraphPayload::JsonLd(body),
            false,
        ),
        TransactionBody::RdfGraphSync {
            graph_iri,
            text,
            allow_empty,
        } => staged.sync_graph_payload(
            crate::graph_sel(graph_iri),
            GraphPayload::turtle(text),
            *allow_empty,
        ),
        TransactionBody::GraphInsert { graph_iri, payload } => {
            let payload = match payload {
                crate::GraphBody::JsonLd(json) => GraphPayload::JsonLd(json),
                crate::GraphBody::Rdf(text) => GraphPayload::turtle(text),
            };
            staged.insert_graph_payload(crate::graph_sel(graph_iri), payload)
        }
        TransactionBody::TurtleInsert(text) => staged.insert_turtle(text),
        TransactionBody::TurtleUpsert(text) | TransactionBody::TrigUpsert(text) => {
            staged.upsert_turtle(text)
        }
        TransactionBody::RdfDocument {
            syntax,
            write,
            text,
        } => {
            let input = RdfInput::new(
                text,
                match syntax {
                    crate::RdfDocumentSyntax::RdfXml => RdfSyntax::RdfXml,
                },
            );
            match write {
                crate::RdfWrite::Insert => staged.insert_rdf(input),
                crate::RdfWrite::Upsert => staged.upsert_rdf(input),
                crate::RdfWrite::GraphSync {
                    graph_iri,
                    allow_empty,
                } => staged.sync_graph_payload(
                    crate::graph_sel(graph_iri),
                    GraphPayload::Rdf(input),
                    *allow_empty,
                ),
                crate::RdfWrite::GraphInsert { graph_iri } => staged
                    .insert_graph_payload(crate::graph_sel(graph_iri), GraphPayload::Rdf(input)),
            }
        }
        TransactionBody::Sparql(query) => staged.sparql_update(query.as_str()),
        TransactionBody::Retention { .. } => {
            unreachable!("a retention batch commits without the builder")
        }
        TransactionBody::Cypher { .. } => {
            match cypher_txn.expect("cypher_txn is Some for a Cypher body") {
                CypherWriteUnderLock::Resolved(resolved) => {
                    let staged = staged.txn(resolved.primary);
                    match resolved.followup {
                        Some(followup) => staged.txn_followup(followup),
                        None => staged,
                    }
                }
                // Multi-clause plan: the sequential driver stages it
                // clause-by-clause inside the builder against the locked
                // state (the worker is the single serialized writer, so the
                // under-lock contract holds). Under Raft a trailing RETURN
                // was rejected at submission: the receipt path has no
                // channel for it.
                CypherWriteUnderLock::Sequential(input) => staged.cypher_sequential(*input),
            }
        }
    }
}

/// A Cypher write statement resolved under the serialized commit path:
/// either concrete `Txn`s ready to stage, or a multi-clause plan the
/// sequential driver executes inside the builder (under the write lock).
pub(crate) enum CypherWriteUnderLock {
    Resolved(Box<fluree_db_api::cypher_write::ResolvedConditional>),
    Sequential(Box<fluree_db_api::cypher_seq::CypherSeqInput>),
}

/// Lower a Cypher write statement to a `Txn` against the ledger's
/// current (locked) state, resolving a conditional `MERGE` plan with a
/// policy-wrapped probe.
///
/// Called from inside the serialized commit path — the local
/// committer's stage+commit retry loop (under the ledger write lock)
/// and the Raft commit worker (single serialized writer per ledger) —
/// so a conditional `MERGE … ON MATCH/ON CREATE` chooses its branch
/// against the same state the commit lands on (no pre-lock TOCTOU). The
/// policy wrap mirrors the Cypher read / SPARQL surfaces so a
/// restricted writer's branch selection sees only policy-visible data.
///
/// Returns the resolved write (a primary `Txn` plus an optional follow-up
/// that must commit atomically with it) or a sequential multi-clause plan
/// (its probes run inside the builder, against the locked state, so the
/// under-lock contract holds identically); the caller maps [`ApiError`] into
/// its own failure type.
pub(crate) async fn resolve_cypher_under_lock(
    fluree: &Fluree,
    ledger_handle: &LedgerHandle,
    ledger_id: &str,
    query: &str,
    params: Option<&serde_json::Map<String, serde_json::Value>>,
    governance: &GovernanceOptions,
    skolem_txn_id: Option<String>,
) -> Result<CypherWriteUnderLock, ApiError> {
    use fluree_db_api::cypher_write::ResolvedConditional;
    let snap = ledger_handle.snapshot().await;
    let plan = fluree
        .cypher_write_plan_with_skolem(
            query,
            params,
            ledger_id,
            &snap.snapshot,
            skolem_txn_id.clone(),
        )
        .await?;
    match plan {
        fluree_db_api::cypher_write::WritePlan::Single(txn) => Ok(CypherWriteUnderLock::Resolved(
            Box::new(ResolvedConditional::single(*txn)),
        )),
        fluree_db_api::cypher_write::WritePlan::Conditional(cw) => {
            // Fresh owned state for the branch-choosing probe (cheap — the
            // snapshot is Arc-shared); `snap` stays borrowed for the resolve.
            let probe_state = ledger_handle.snapshot().await.to_ledger_state();
            let probe = GraphDb::from_ledger_state(&probe_state);
            let probe = if governance.has_any_policy_inputs() {
                fluree.wrap_policy(probe, governance).await?
            } else {
                probe
            };
            fluree
                .resolve_conditional_cypher(&cw, probe, ledger_id, &snap.snapshot)
                .await
                .map(|r| CypherWriteUnderLock::Resolved(Box::new(r)))
        }
        fluree_db_api::cypher_write::WritePlan::Sequential(sq) => Ok(
            CypherWriteUnderLock::Sequential(Box::new(fluree_db_api::cypher_seq::CypherSeqInput {
                plan: *sq,
                governance: governance.clone(),
                skolem_txn_id,
            })),
        ),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn retryable_includes_the_three_inter_writer_conflicts() {
        assert!(is_retryable_txn_conflict(&ApiError::Transact(
            TransactError::CommitConflict {
                expected_t: 5,
                head_t: 6,
            },
        )));
        assert!(is_retryable_txn_conflict(&ApiError::Transact(
            TransactError::PublishLostRace {
                ledger_id: "db:main".into(),
                attempted_t: 5,
                attempted_commit_id: "a".into(),
                published_t: 5,
                published_commit_id: "b".into(),
            },
        )));
        assert!(is_retryable_txn_conflict(&ApiError::Transact(
            TransactError::NamespaceConflict("ex".into()),
        )));
    }

    #[test]
    fn retryable_excludes_non_inter_writer_conflicts() {
        // EmptyTransaction is a client-side error — retrying with the
        // same body produces the same result. Must NOT loop.
        assert!(!is_retryable_txn_conflict(&ApiError::Transact(
            TransactError::EmptyTransaction,
        )));
        // CommitIdMismatch indicates the head was rewritten under us in
        // a way refresh can't reconcile (snapshot taken at the wrong
        // moment); a retry would hit the same mismatch.
        assert!(!is_retryable_txn_conflict(&ApiError::Transact(
            TransactError::CommitIdMismatch {
                expected: "a".into(),
                found: "b".into(),
            },
        )));
    }

    /// A stale writer and a lifecycle conflict keep their identity through
    /// the committer, in either shape the API raises them, rather than
    /// flattening to a 409 the server reads as a retryable commit conflict.
    #[test]
    fn a_stale_writer_and_a_lifecycle_conflict_keep_their_identity() {
        use fluree_db_api::TransactError;
        use fluree_db_nameservice::NameServiceError;
        for err in [
            ApiError::NameService(NameServiceError::fenced("mydb:main")),
            ApiError::Transact(TransactError::Nameservice(NameServiceError::fenced(
                "mydb:main",
            ))),
        ] {
            assert!(
                matches!(execution_failure(err), SubmissionError::Fenced { ref message } if message == "mydb:main")
            );
        }
        for err in [
            ApiError::NameService(NameServiceError::conflict("restoring")),
            ApiError::Transact(TransactError::Nameservice(NameServiceError::conflict(
                "restoring",
            ))),
        ] {
            assert!(
                matches!(execution_failure(err), SubmissionError::LifecycleConflict { ref message } if message == "restoring")
            );
        }
    }
}
