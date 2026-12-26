//! Policy evaluation logic
//!
//! This module implements the core policy evaluation:
//! - **Deny Overrides** combining: if any matching policy denies, access is denied
//! - Required subset filtering AFTER class-applicability filter
//! - Schema flake bypass on view only (writing one is judged like any other)
//! - Identity grounding via random never-match IRI
//! - Targeted `f:query` policies: if query returns false, deny (don't fall through)

use crate::query_eval::PolicyQueryExecutor;
use crate::schema::is_schema_flake;
use crate::types::{
    FlakePolicyEntry, PolicyDecision, PolicyRestriction, PolicySet, PolicyValue, PolicyWrapper,
    TargetMode, WriteFlakeInfo,
};
use crate::Result;
use fluree_db_core::{FlakeValue, GraphDbRef, ReadState, Sid, Tracker};
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, PoisonError, RwLock};
use uuid::Uuid;

/// Parameters for flake policy evaluation.
///
/// Bundles the flake-related parameters to reduce argument count in evaluation methods.
#[derive(Debug, Clone, Copy)]
struct FlakeEvalParams<'a> {
    /// The flake's subject SID
    subject: &'a Sid,
    /// The flake's property SID
    property: &'a Sid,
    /// The flake's object value
    object: &'a FlakeValue,
    /// The flake's operation (true = assert). View flakes are always
    /// asserted facts; only the write path sees retracts.
    op: bool,
    /// Classes the subject belongs to (for class policy checks)
    subject_classes: &'a [Sid],
}

impl<'a> FlakeEvalParams<'a> {
    /// Create new flake evaluation parameters.
    fn new(
        subject: &'a Sid,
        property: &'a Sid,
        object: &'a FlakeValue,
        op: bool,
        subject_classes: &'a [Sid],
    ) -> Self {
        Self {
            subject,
            property,
            object,
            op,
            subject_classes,
        }
    }
}

/// The state a class lookup read.
///
/// One context can read several states at one `t`. A plain query and a
/// reasoning query on the same view read the same graph through different
/// overlays, and only the reasoning one sees derived memberships; a reasoning
/// generation shares its base's `t` and an empty overlay but reads another
/// index. Classes resolved in one state must not answer for another.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct ClassState(Named);

/// A state with no name ([`ReadState::of`]) gets an identity of its own each
/// time one is taken, shared with nothing. It answers only for the value it
/// was taken as, so a caller populates and reads with the same `ClassState`.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
enum Named {
    Shared(ReadState),
    Unshared(u64),
}

static NEXT_UNSHARED: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

impl ClassState {
    /// The state `db` reads.
    pub fn of(db: GraphDbRef<'_>) -> Self {
        Self(match ReadState::of(db) {
            Ok(state) => Named::Shared(state),
            Err(_) => {
                Named::Unshared(NEXT_UNSHARED.fetch_add(1, std::sync::atomic::Ordering::Relaxed))
            }
        })
    }

    /// Whether another lookup can take this state: false when its index root
    /// or its overlay is shared with nothing, so the state matches only
    /// itself.
    pub fn is_shared(&self) -> bool {
        matches!(self.0, Named::Shared(_))
    }
}

/// Shared state -> subject -> classes cache for runtime class-membership
/// checks. See the `class_cache` field docs for what the state holds.
type ClassCache = Arc<RwLock<HashMap<ClassState, HashMap<Sid, Vec<Sid>>>>>;

/// A version of a model ledger a policy was read from: its `t` and head
/// commit.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct PolicyModelHead {
    pub t: i64,
    pub commit_id: Option<fluree_db_core::ContentId>,
}

/// Policy context for evaluation
///
/// Holds the policy wrapper, grounded identity, and class cache.
/// Designed to be shareable across concurrent query executions.
#[derive(Debug, Clone)]
pub struct PolicyContext {
    /// The policy wrapper containing view and modify policy sets
    pub wrapper: PolicyWrapper,
    /// The grounded identity (always has a value, even if random)
    pub identity: Sid,
    /// Whether this context judges a query that reads reasoned facts, which
    /// selects [`PolicyWrapper::reasoned_view`].
    reasoned: bool,
    /// Cache of (state, subject) -> classes for runtime class membership
    /// checks.
    ///
    /// Keyed on the graph as well as the subject: the same subject IRI can carry
    /// different `rdf:type` values in different named graphs, and an `f:onClass`
    /// decision made against another graph's classes is simply wrong. Keying on
    /// `Sid` alone made the result depend on which graph populated the entry first.
    ///
    /// Keyed on `t` because entries are written once and never refreshed
    /// (`populate_class_cache` skips subjects already present) while one
    /// context can legitimately span several states: the sequential stager
    /// hands the same context to every op of a `;`-separated update and
    /// advances `t` between them, so an op that re-types a subject must not
    /// let the next op read the previous classes. A stale entry does not
    /// miss — it answers, and an `f:onClass` decision made from it is
    /// silently wrong.
    ///
    /// Keyed on the overlay because a view's queries share this context: a
    /// reasoning query reads derived memberships a plain query at the same
    /// `t` does not ([`ClassState`]). Keyed on the index root because a
    /// reasoning generation holds them in its index at its base's `t`.
    ///
    /// What the key does not cover: a context must never span two ledgers.
    /// `GraphId` is ledger-local and `Sid` namespaces are per-ledger, so an
    /// entry borrowed from another ledger collides rather than misses.
    class_cache: ClassCache,
    /// The version of each model ledger its policies, or the class hierarchy
    /// they are expanded over, were read from. A write's other checks read
    /// those models at these versions too. Empty for a policy read from no
    /// other ledger.
    model_heads: Arc<std::collections::HashMap<fluree_db_core::LedgerId, PolicyModelHead>>,
    /// The namespace table the rules' terms were encoded against, when known.
    /// A term in a namespace that table lacks is held whole, as
    /// `Sid(EMPTY, iri)`; another table may encode it.
    terms_table: Option<fluree_db_core::NamespaceTableId>,
}

impl PolicyContext {
    /// Create a policy context for a request.
    ///
    /// `identity` is the identity the request names. Without one, the context
    /// takes the `?$identity` the wrapper's policy values bind, so the two
    /// never disagree. With neither, the request is anonymous and a random
    /// never-match IRI stands in.
    pub fn new(wrapper: PolicyWrapper, identity: Option<Sid>) -> Self {
        let identity = identity.or_else(|| wrapper.policy_values().get("?$identity").cloned());
        let grounded_identity = ensure_ground_identity(identity);
        Self {
            wrapper,
            identity: grounded_identity,
            reasoned: false,
            class_cache: Arc::new(RwLock::new(HashMap::new())),
            model_heads: Arc::default(),
            terms_table: None,
        }
    }

    /// This context, recording the namespace table its rules' terms were
    /// encoded against.
    pub fn with_terms_table(mut self, table: fluree_db_core::NamespaceTableId) -> Self {
        self.terms_table = Some(table);
        self
    }

    /// The namespace table the rules' terms were encoded against, when
    /// recorded.
    pub fn terms_table(&self) -> Option<fluree_db_core::NamespaceTableId> {
        self.terms_table
    }

    /// This context, recording the model ledger versions it was read from.
    pub fn with_model_heads(
        mut self,
        heads: std::collections::HashMap<fluree_db_core::LedgerId, PolicyModelHead>,
    ) -> Self {
        self.model_heads = Arc::new(heads);
        self
    }

    /// The model ledger versions this context was read from.
    pub fn model_heads(
        &self,
    ) -> &std::collections::HashMap<fluree_db_core::LedgerId, PolicyModelHead> {
        &self.model_heads
    }

    /// This context, for a query that reads reasoned facts. It shares the
    /// class cache, which keys entries by the state they read.
    pub fn for_reasoned_query(&self) -> Self {
        Self {
            reasoned: true,
            ..self.clone()
        }
    }

    /// This context with its modify rules' terms replaced as `term` gives
    /// ([`PolicySet::with_terms`]), or `None` when none is. It shares the
    /// class cache, which keys entries by the state they read.
    pub fn with_modify_terms(&self, term: &dyn Fn(&Sid) -> Option<Sid>) -> Option<Self> {
        Some(Self {
            wrapper: self.wrapper.with_modify_terms(term)?,
            ..self.clone()
        })
    }

    /// The view policy set this context judges reads by.
    pub fn view_set(&self) -> &PolicySet {
        if self.reasoned {
            self.wrapper.reasoned_view()
        } else {
            self.wrapper.view()
        }
    }

    /// Get the policy wrapper
    pub fn wrapper(&self) -> &PolicyWrapper {
        &self.wrapper
    }

    /// Hash what decides which data a query under this context sees, for
    /// keying a query-result cache.
    ///
    /// The restrictions are built from the ledger state, so the caller's key
    /// must cover that state too. Returns `false` when the answer also
    /// depends on something else: an `f:query` restriction runs a query of
    /// its own, which can call `NOW()` or `RAND()`.
    pub fn hash_view_policy<H: std::hash::Hasher>(&self, h: &mut H) -> bool {
        use std::hash::Hash;
        let wrapper = &self.wrapper;
        wrapper.is_root().hash(h);
        if wrapper.is_root() {
            return true;
        }
        wrapper.default_allow().hash(h);
        // Not the requester: `?$identity` and the policy values are read only
        // by `f:query` restrictions, which make the answer uncacheable (below),
        // so requests under the same rules share an entry, whoever makes them.
        for restriction in &wrapper.view().restrictions {
            let PolicyRestriction {
                id,
                target_mode,
                targets,
                for_subjects,
                action,
                verbs,
                value,
                required,
                message,
                class_policy,
                for_classes,
                class_check_needed,
            } = restriction;
            match value {
                PolicyValue::Allow => 0u8.hash(h),
                PolicyValue::Deny => 1u8.hash(h),
                PolicyValue::Query(_) => return false,
            }
            id.hash(h);
            std::mem::discriminant(target_mode).hash(h);
            sorted_sids(targets).hash(h);
            for_subjects.as_ref().map(sorted_sids).hash(h);
            std::mem::discriminant(action).hash(h);
            verbs.map(|v| (v.create, v.update, v.delete)).hash(h);
            required.hash(h);
            message.hash(h);
            class_policy.hash(h);
            sorted_sids(for_classes).hash(h);
            class_check_needed.hash(h);
        }
        true
    }

    /// Check if a view flake is allowed by policy
    ///
    /// This method uses the NoOp evaluator for f:query policies, which cannot
    /// execute async queries. For full f:query support, use the async method
    /// `allow_view_flake_async` or `allow_view_flake_with_evaluator`.
    ///
    /// # Arguments
    ///
    /// * `subject` - The flake's subject SID
    /// * `property` - The flake's property SID
    /// * `object` - The flake's object value
    /// * `subject_classes` - Classes the subject belongs to (for class policy checks)
    ///
    /// # Returns
    ///
    /// `Ok(true)` if allowed, `Ok(false)` if denied
    pub fn allow_view_flake(
        &self,
        subject: &Sid,
        property: &Sid,
        object: &FlakeValue,
        subject_classes: &[Sid],
    ) -> Result<bool> {
        if is_schema_flake(property, object) {
            return Ok(true);
        }
        let tracker = Tracker::disabled();
        self.evaluate_flake(
            self.view_set(),
            subject,
            property,
            subject_classes,
            &tracker,
        )
    }

    /// Check if a view flake is allowed by policy, with execution tracking.
    pub fn allow_view_flake_tracked(
        &self,
        subject: &Sid,
        property: &Sid,
        object: &FlakeValue,
        subject_classes: &[Sid],
        tracker: &Tracker,
    ) -> Result<bool> {
        if is_schema_flake(property, object) {
            return Ok(true);
        }
        self.evaluate_flake(self.view_set(), subject, property, subject_classes, tracker)
    }

    // Note: The old allow_view_flake_with_evaluator methods have been removed.
    // Use allow_view_flake_async for full f:query support.
    // The sync methods (allow_view_flake, allow_view_flake_tracked) only support Allow/Deny.

    /// Check if a view flake is allowed by policy (async with full f:query support)
    ///
    /// This is the primary method for policy evaluation in async contexts.
    /// It supports `f:query` policies by using the provided `PolicyQueryExecutor`.
    ///
    /// # Arguments
    ///
    /// * `subject` - The flake's subject SID
    /// * `property` - The flake's property SID
    /// * `object` - The flake's object value
    /// * `subject_classes` - Classes the subject belongs to (for class policy checks)
    /// * `executor` - Async query executor for f:query policies
    /// * `tracker` - Execution tracker
    ///
    /// # Returns
    ///
    /// `Ok(true)` if allowed, `Ok(false)` if denied
    pub async fn allow_view_flake_async(
        &self,
        subject: &Sid,
        property: &Sid,
        object: &FlakeValue,
        subject_classes: &[Sid],
        executor: &dyn PolicyQueryExecutor,
        tracker: &Tracker,
    ) -> Result<bool> {
        if is_schema_flake(property, object) {
            return Ok(true);
        }
        let flake = FlakeEvalParams::new(subject, property, object, true, subject_classes);
        self.evaluate_flake_async(self.view_set(), flake, executor, tracker)
            .await
    }

    /// Check if a modify flake is allowed by policy (async with full f:query support)
    pub async fn allow_modify_flake_async(
        &self,
        subject: &Sid,
        property: &Sid,
        object: &FlakeValue,
        subject_classes: &[Sid],
        executor: &dyn PolicyQueryExecutor,
        tracker: &Tracker,
    ) -> Result<bool> {
        let flake = FlakeEvalParams::new(subject, property, object, true, subject_classes);
        self.evaluate_flake_async(self.wrapper.modify(), flake, executor, tracker)
            .await
    }

    /// Check if a modify flake is allowed by policy with detailed result
    ///
    /// Returns `PolicyDecision` which includes either the winning restriction on allow,
    /// or the candidate restrictions on denial (for error message extraction).
    pub async fn allow_modify_flake_async_detailed<'a>(
        &'a self,
        subject: &Sid,
        property: &Sid,
        object: &FlakeValue,
        subject_classes: &[Sid],
        executor: &dyn PolicyQueryExecutor,
        tracker: &Tracker,
    ) -> Result<PolicyDecision<'a>> {
        let flake = FlakeEvalParams::new(subject, property, object, true, subject_classes);
        self.evaluate_flake_async_detailed(self.wrapper.modify(), flake, executor, tracker)
            .await
    }

    /// Check if a view flake is allowed by policy with detailed result
    ///
    /// Returns `PolicyDecision` which includes either the winning restriction on allow,
    /// or the candidate restrictions on denial.
    pub async fn allow_view_flake_async_detailed<'a>(
        &'a self,
        subject: &Sid,
        property: &Sid,
        object: &FlakeValue,
        subject_classes: &[Sid],
        executor: &dyn PolicyQueryExecutor,
        tracker: &Tracker,
    ) -> Result<PolicyDecision<'a>> {
        if is_schema_flake(property, object) {
            return Ok(PolicyDecision::Allowed { restriction: None });
        }
        let flake = FlakeEvalParams::new(subject, property, object, true, subject_classes);
        self.evaluate_flake_async_detailed(self.view_set(), flake, executor, tracker)
            .await
    }

    /// Check if a modify flake is allowed by policy
    ///
    /// This method uses the NoOp evaluator for f:query policies, which cannot
    /// execute async queries. For full f:query support, use the async method
    /// `allow_modify_flake_async` or `allow_modify_flake_with_evaluator`.
    ///
    /// # Arguments
    ///
    /// * `subject` - The flake's subject SID
    /// * `property` - The flake's property SID
    /// * `object` - The flake's object value
    /// * `subject_classes` - Classes the subject belongs to
    ///
    /// # Returns
    ///
    /// `Ok(true)` if allowed, `Ok(false)` if denied
    pub fn allow_modify_flake(
        &self,
        subject: &Sid,
        property: &Sid,
        _object: &FlakeValue,
        subject_classes: &[Sid],
    ) -> Result<bool> {
        let tracker = Tracker::disabled();
        self.evaluate_flake(
            self.wrapper.modify(),
            subject,
            property,
            subject_classes,
            &tracker,
        )
    }

    // Note: allow_modify_flake_with_evaluator has been removed.
    // Use allow_modify_flake_async for full f:query support.

    /// Evaluate a flake against a policy set (sync, no f:query support)
    ///
    /// NOTE: This sync version does NOT support f:query policies - they are
    /// treated as "continue to next policy". Use the async methods
    /// (allow_view_flake_async, allow_modify_flake_async) for full f:query support.
    ///
    /// Implements policy evaluation semantics:
    /// 1. Collect candidates in order (property -> subject -> default)
    /// 2. Filter by class applicability
    /// 3. Apply required subset filtering
    /// 4. Evaluate in order - return true on first allow
    /// 5. Return default_allow if no policy allowed
    ///
    /// The view entry points let every schema flake through first
    /// ([`is_schema_flake`]); writing one is judged like any other.
    fn evaluate_flake(
        &self,
        policy_set: &PolicySet,
        subject: &Sid,
        property: &Sid,
        subject_classes: &[Sid],
        tracker: &Tracker,
    ) -> Result<bool> {
        // Root policy bypasses all checks
        if self.wrapper.is_root() {
            return Ok(true);
        }

        // 1. Collect all candidate policy entries (property -> subject -> default order)
        let candidate_entries =
            policy_set.policy_entries_for_flake(subject, property, subject_classes);

        // Convert subject_classes to HashSet for efficient lookup
        let subject_class_set: HashSet<&Sid> = subject_classes.iter().collect();

        // 2. Filter by class applicability
        let applicable_entries: Vec<FlakePolicyEntry> = candidate_entries
            .into_iter()
            .filter(|entry| {
                let r = &policy_set.restrictions[entry.idx];
                if r.class_policy && entry.class_check_needed {
                    r.for_classes.iter().any(|c| subject_class_set.contains(c))
                } else {
                    true
                }
            })
            .collect();

        // 3. Apply required subset filtering (AFTER class filtering)
        let has_required = applicable_entries
            .iter()
            .any(|entry| policy_set.restrictions[entry.idx].required);
        let filtered_entries: Vec<FlakePolicyEntry> = if has_required {
            applicable_entries
                .into_iter()
                .filter(|entry| policy_set.restrictions[entry.idx].required)
                .collect()
        } else {
            applicable_entries
        };

        // IMPORTANT parity: default_allow applies only when no policies apply.
        if filtered_entries.is_empty() {
            return Ok(self.wrapper.default_allow());
        }

        // 4. Evaluate with "Deny Overrides" semantics:
        //    If ANY applicable policy explicitly denies (f:allow: false), access is denied.
        //    Otherwise, if any policy allows (f:allow: true), access is granted.
        //
        // First pass: check for explicit Deny
        for entry in &filtered_entries {
            let restriction = &policy_set.restrictions[entry.idx];
            if matches!(restriction.value, PolicyValue::Deny) {
                tracker.policy_executed(&restriction.id);
                // Deny overrides - this policy denies access
                return Ok(false);
            }
        }

        // Second pass: no explicit Deny — apply the per-subset combining rule.
        if has_required {
            // Required policies are AND gates: every required entry must grant.
            // This sync evaluator cannot run f:query, so a required f:query gate
            // cannot be confirmed and is treated as not-granting (fail closed).
            // Use the async evaluator for full f:query support.
            for entry in &filtered_entries {
                let restriction = &policy_set.restrictions[entry.idx];
                tracker.policy_executed(&restriction.id);
                match &restriction.value {
                    PolicyValue::Allow => tracker.policy_allowed(&restriction.id),
                    PolicyValue::Deny => unreachable!(), // handled in the deny pass
                    PolicyValue::Query(_) => return Ok(false),
                }
            }
            return Ok(true);
        }

        // No required policies: allow-overrides — first allow wins (f:query skipped).
        for entry in filtered_entries {
            let restriction = &policy_set.restrictions[entry.idx];
            tracker.policy_executed(&restriction.id);
            match &restriction.value {
                PolicyValue::Allow => {
                    tracker.policy_allowed(&restriction.id);
                    return Ok(true);
                }
                PolicyValue::Deny => unreachable!(), // Already handled above
                PolicyValue::Query(_) => {
                    // Sync method cannot execute async f:query - skip to next policy
                    // Use allow_view_flake_async for f:query support
                    continue;
                }
            }
        }

        // 5. Policies applied, but none allowed -> deny
        Ok(false)
    }

    /// Async version of evaluate_flake that properly awaits f:query evaluation
    ///
    /// This is the core async policy evaluation method. It uses the same
    /// evaluation semantics as the sync version but awaits query execution.
    async fn evaluate_flake_async(
        &self,
        policy_set: &PolicySet,
        flake: FlakeEvalParams<'_>,
        executor: &dyn PolicyQueryExecutor,
        tracker: &Tracker,
    ) -> Result<bool> {
        // Root policy bypasses all checks
        if self.wrapper.is_root() {
            return Ok(true);
        }

        // 1. Collect all candidate policy entries (property -> subject -> default order)
        let candidate_entries = policy_set.policy_entries_for_flake(
            flake.subject,
            flake.property,
            flake.subject_classes,
        );

        // Convert subject_classes to HashSet for efficient lookup
        let subject_class_set: HashSet<&Sid> = flake.subject_classes.iter().collect();

        // 2. Filter by class applicability
        let applicable_entries: Vec<FlakePolicyEntry> = candidate_entries
            .into_iter()
            .filter(|entry| {
                let r = &policy_set.restrictions[entry.idx];
                if r.class_policy && entry.class_check_needed {
                    r.for_classes.iter().any(|c| subject_class_set.contains(c))
                } else {
                    true
                }
            })
            .collect();

        // 3. Apply required subset filtering (AFTER class filtering)
        let has_required = applicable_entries
            .iter()
            .any(|entry| policy_set.restrictions[entry.idx].required);
        let filtered_entries: Vec<FlakePolicyEntry> = if has_required {
            applicable_entries
                .into_iter()
                .filter(|entry| policy_set.restrictions[entry.idx].required)
                .collect()
        } else {
            applicable_entries
        };

        // IMPORTANT parity: default_allow applies only when no policies apply.
        if filtered_entries.is_empty() {
            return Ok(self.wrapper.default_allow());
        }

        // 4. Evaluate with "Deny Overrides" semantics:
        //    If ANY applicable policy explicitly denies (f:allow: false), access is denied.
        //    Otherwise, if any policy allows (f:allow: true or f:query succeeds), access is granted.
        //
        // First pass: check for explicit Deny
        for entry in &filtered_entries {
            let restriction = &policy_set.restrictions[entry.idx];
            if matches!(restriction.value, PolicyValue::Deny) {
                tracker.policy_executed(&restriction.id);
                // Deny overrides - this policy denies access
                return Ok(false);
            }
        }

        // Second pass: no explicit Deny — apply the per-subset combining rule.
        if has_required {
            // Required policies are AND gates: EVERY required entry must grant,
            // and none can be overridden by another allow. A required f:query
            // returning no rows is a gate that did not permit, so it denies.
            for entry in &filtered_entries {
                let restriction = &policy_set.restrictions[entry.idx];
                tracker.policy_executed(&restriction.id);
                match &restriction.value {
                    PolicyValue::Allow => tracker.policy_allowed(&restriction.id),
                    PolicyValue::Deny => unreachable!(), // handled in the deny pass
                    PolicyValue::Query(q) => {
                        let bindings = build_policy_values_clause(
                            flake.subject,
                            flake.object,
                            flake.op,
                            &self.identity,
                            self.wrapper.policy_values(),
                        );
                        if executor.evaluate_policy_query(q, &bindings).await? {
                            tracker.policy_allowed(&restriction.id);
                        } else {
                            return Ok(false);
                        }
                    }
                }
            }
            // Every required gate granted.
            return Ok(true);
        }

        // No required policies: allow-overrides — any allow (or passing
        // f:query) grants. Every targeted entry is tried before the decision
        // so the outcome cannot depend on restriction order; a targeted
        // f:query that fails still blocks fall-through to Default policies.
        let targets = |e: &FlakePolicyEntry| {
            policy_set.restrictions[e.idx].target_mode != TargetMode::Default
        };
        let mut targeted_query_failed = false;
        for entry in filtered_entries
            .iter()
            .filter(|e| targets(e))
            .chain(filtered_entries.iter().filter(|e| !targets(e)))
        {
            let restriction = &policy_set.restrictions[entry.idx];
            let is_targeted = restriction.target_mode != TargetMode::Default;
            if !is_targeted && targeted_query_failed {
                break;
            }
            tracker.policy_executed(&restriction.id);
            match &restriction.value {
                PolicyValue::Allow => {
                    tracker.policy_allowed(&restriction.id);
                    return Ok(true);
                }
                PolicyValue::Deny => unreachable!(), // Already handled above
                PolicyValue::Query(q) => {
                    // Build bindings for special variables + wrapper's policy_values
                    let bindings = build_policy_values_clause(
                        flake.subject,
                        flake.object,
                        flake.op,
                        &self.identity,
                        self.wrapper.policy_values(),
                    );
                    // Await the async query evaluation
                    if executor.evaluate_policy_query(q, &bindings).await? {
                        tracker.policy_allowed(&restriction.id);
                        return Ok(true);
                    }
                    targeted_query_failed |= is_targeted;
                }
            }
        }

        // 5. Policies applied, but none allowed -> deny
        Ok(false)
    }

    /// Async policy evaluation with detailed result (returns PolicyDecision)
    ///
    /// This is the core async policy evaluation method that returns the winning restriction
    /// on allow, or the candidate restrictions on denial.
    async fn evaluate_flake_async_detailed<'a>(
        &'a self,
        policy_set: &'a PolicySet,
        flake: FlakeEvalParams<'_>,
        executor: &dyn PolicyQueryExecutor,
        tracker: &Tracker,
    ) -> Result<PolicyDecision<'a>> {
        // Root policy bypasses all checks
        if self.wrapper.is_root() {
            return Ok(PolicyDecision::Allowed { restriction: None });
        }

        // 1. Collect all candidate policy entries (property -> subject -> default order)
        let candidate_entries = policy_set.policy_entries_for_flake(
            flake.subject,
            flake.property,
            flake.subject_classes,
        );

        // Convert subject_classes to HashSet for efficient lookup
        let subject_class_set: HashSet<&Sid> = flake.subject_classes.iter().collect();

        // 2. Filter by class applicability
        let applicable_entries: Vec<FlakePolicyEntry> = candidate_entries
            .into_iter()
            .filter(|entry| {
                let r = &policy_set.restrictions[entry.idx];
                if r.class_policy && entry.class_check_needed {
                    r.for_classes.iter().any(|c| subject_class_set.contains(c))
                } else {
                    true
                }
            })
            .collect();

        self.combine_applicable_async_detailed(
            policy_set,
            applicable_entries,
            flake.subject,
            flake.object,
            flake.op,
            executor,
            tracker,
        )
        .await
    }

    /// Check if a staged write flake is allowed, with write-verb semantics
    /// and full f:query support.
    ///
    /// This is the write-path counterpart of
    /// [`allow_modify_flake_async_detailed`](Self::allow_modify_flake_async_detailed):
    /// candidates are selected against the superset of classes that could
    /// make any policy applicable, then each candidate is filtered by its
    /// own semantics — legacy bare-`f:modify` policies match the subject's
    /// pre-state classes and govern all operations; verb policies match the
    /// subject's lifecycle, its pre∪post classes, and (for `rdf:type`
    /// flakes) the class being asserted or retracted. See [`WriteFlakeInfo`].
    pub async fn allow_modify_flake_write_async_detailed<'a>(
        &'a self,
        subject: &Sid,
        property: &Sid,
        object: &FlakeValue,
        write: WriteFlakeInfo<'_>,
        executor: &dyn PolicyQueryExecutor,
        tracker: &Tracker,
    ) -> Result<PolicyDecision<'a>> {
        // Root policy bypasses all checks
        if self.wrapper.is_root() {
            return Ok(PolicyDecision::Allowed { restriction: None });
        }

        let policy_set = self.wrapper.modify();

        // Select candidates against the superset of classes that could make
        // any policy applicable (union classes already contain pre-state
        // classes; add the rdf:type object class so policies targeting a
        // minted class are found). write_applicable() then applies each
        // restriction's exact semantics.
        let mut selection_classes: Vec<Sid> = write.union_classes.to_vec();
        if let Some(obj_class) = write.type_object_class {
            if !selection_classes.contains(obj_class) {
                selection_classes.push(obj_class.clone());
            }
        }
        let candidate_entries =
            policy_set.policy_entries_for_flake(subject, property, &selection_classes);

        let applicable_entries: Vec<FlakePolicyEntry> = candidate_entries
            .into_iter()
            .filter(|entry| write_applicable(&policy_set.restrictions[entry.idx], &write))
            .collect();

        self.combine_applicable_async_detailed(
            policy_set,
            applicable_entries,
            subject,
            object,
            write.op,
            executor,
            tracker,
        )
        .await
    }

    /// Shared tail of detailed async evaluation: required-subset filtering,
    /// deny-overrides, then required-AND or allow-overrides combining with
    /// f:query execution. `applicable_entries` must already be filtered for
    /// per-restriction applicability (class / verb semantics).
    #[allow(clippy::too_many_arguments)]
    async fn combine_applicable_async_detailed<'a>(
        &'a self,
        policy_set: &'a PolicySet,
        applicable_entries: Vec<FlakePolicyEntry>,
        subject: &Sid,
        object: &FlakeValue,
        op: bool,
        executor: &dyn PolicyQueryExecutor,
        tracker: &Tracker,
    ) -> Result<PolicyDecision<'a>> {
        // Apply required subset filtering (AFTER applicability filtering)
        let has_required = applicable_entries
            .iter()
            .any(|entry| policy_set.restrictions[entry.idx].required);
        let filtered_entries: Vec<FlakePolicyEntry> = if has_required {
            applicable_entries
                .into_iter()
                .filter(|entry| policy_set.restrictions[entry.idx].required)
                .collect()
        } else {
            applicable_entries
        };

        // IMPORTANT parity: default_allow applies only when no policies apply.
        if filtered_entries.is_empty() {
            return if self.wrapper.default_allow() {
                Ok(PolicyDecision::Allowed { restriction: None })
            } else {
                Ok(PolicyDecision::Denied { candidates: vec![] })
            };
        }

        // Collect candidate restrictions for potential denial message
        let candidate_restrictions: Vec<&'a PolicyRestriction> = filtered_entries
            .iter()
            .map(|entry| &policy_set.restrictions[entry.idx])
            .collect();

        // Evaluate with "Deny Overrides" semantics
        //
        // First pass: check for explicit Deny
        for entry in &filtered_entries {
            let restriction = &policy_set.restrictions[entry.idx];
            if matches!(restriction.value, PolicyValue::Deny) {
                tracker.policy_executed(&restriction.id);
                // Deny overrides - return with the denying restriction as candidate
                return Ok(PolicyDecision::Denied {
                    candidates: vec![restriction],
                });
            }
        }

        // Second pass: no explicit Deny — apply the per-subset combining rule.
        if has_required {
            // Required policies are AND gates: every required entry must grant.
            // A required f:query returning no rows denies (a gate that did not
            // permit) and cannot be overridden by another required allow.
            for entry in &filtered_entries {
                let restriction = &policy_set.restrictions[entry.idx];
                tracker.policy_executed(&restriction.id);
                if let PolicyValue::Query(q) = &restriction.value {
                    let bindings = build_policy_values_clause(
                        subject,
                        object,
                        op,
                        &self.identity,
                        self.wrapper.policy_values(),
                    );
                    if executor.evaluate_policy_query(q, &bindings).await? {
                        tracker.policy_allowed(&restriction.id);
                    } else {
                        return Ok(PolicyDecision::Denied {
                            candidates: vec![restriction],
                        });
                    }
                } else {
                    // Allow (Deny already handled in the deny pass).
                    tracker.policy_allowed(&restriction.id);
                }
            }
            // Every required gate granted; report the first as the representative.
            return Ok(PolicyDecision::Allowed {
                restriction: candidate_restrictions.first().copied(),
            });
        }

        // No required policies: allow-overrides — any allow (or passing
        // f:query) grants. Every targeted entry is tried before the decision
        // so the outcome cannot depend on restriction order; a targeted
        // f:query that fails still blocks fall-through to Default policies.
        let targets = |e: &FlakePolicyEntry| {
            policy_set.restrictions[e.idx].target_mode != TargetMode::Default
        };
        let mut failed_targeted: Vec<&'a PolicyRestriction> = Vec::new();
        for entry in filtered_entries
            .iter()
            .filter(|e| targets(e))
            .chain(filtered_entries.iter().filter(|e| !targets(e)))
        {
            let restriction = &policy_set.restrictions[entry.idx];
            let is_targeted = restriction.target_mode != TargetMode::Default;
            if !is_targeted && !failed_targeted.is_empty() {
                break;
            }
            tracker.policy_executed(&restriction.id);
            match &restriction.value {
                PolicyValue::Allow => {
                    tracker.policy_allowed(&restriction.id);
                    return Ok(PolicyDecision::Allowed {
                        restriction: Some(restriction),
                    });
                }
                PolicyValue::Deny => unreachable!(), // Already handled above
                PolicyValue::Query(q) => {
                    // Build bindings for special variables + wrapper's policy_values
                    let bindings = build_policy_values_clause(
                        subject,
                        object,
                        op,
                        &self.identity,
                        self.wrapper.policy_values(),
                    );
                    // Await the async query evaluation
                    if executor.evaluate_policy_query(q, &bindings).await? {
                        tracker.policy_allowed(&restriction.id);
                        return Ok(PolicyDecision::Allowed {
                            restriction: Some(restriction),
                        });
                    }
                    if is_targeted {
                        failed_targeted.push(restriction);
                    }
                }
            }
        }

        // Policies applied, but none allowed -> deny with candidates
        Ok(PolicyDecision::Denied {
            candidates: if failed_targeted.is_empty() {
                candidate_restrictions
            } else {
                failed_targeted
            },
        })
    }

    /// Evaluate a modify flake and return both the result and evaluated restrictions
    ///
    /// Used for modify enforcement where we need the restrictions for error messages.
    /// Evaluate a modify flake and return both the result and evaluated restrictions (sync, no f:query)
    ///
    /// Used for modify enforcement where we need the restrictions for error messages.
    /// NOTE: f:query policies are skipped - use async version for full support.
    pub fn evaluate_modify_flake_with_candidates<'a>(
        &'a self,
        subject: &Sid,
        property: &Sid,
        subject_classes: &[Sid],
    ) -> Result<(bool, Vec<&'a PolicyRestriction>)> {
        // Root policy bypasses all checks
        if self.wrapper.is_root() {
            return Ok((true, vec![]));
        }

        let policy_set = self.wrapper.modify();
        let candidate_entries =
            policy_set.policy_entries_for_flake(subject, property, subject_classes);
        let subject_class_set: HashSet<&Sid> = subject_classes.iter().collect();

        // Filter by class applicability using per-property class_check_needed
        let applicable_entries: Vec<FlakePolicyEntry> = candidate_entries
            .into_iter()
            .filter(|entry| {
                let r = &policy_set.restrictions[entry.idx];
                // Use per-property class_check_needed for the optimization
                if r.class_policy && entry.class_check_needed {
                    r.for_classes.iter().any(|c| subject_class_set.contains(c))
                } else {
                    true
                }
            })
            .collect();

        let has_required = applicable_entries
            .iter()
            .any(|entry| policy_set.restrictions[entry.idx].required);
        let filtered_entries: Vec<FlakePolicyEntry> = if has_required {
            applicable_entries
                .into_iter()
                .filter(|entry| policy_set.restrictions[entry.idx].required)
                .collect()
        } else {
            applicable_entries
        };

        // If no policies apply, fall back to default_allow.
        if filtered_entries.is_empty() {
            return Ok((self.wrapper.default_allow(), vec![]));
        }

        // Evaluate with "Deny Overrides" semantics
        //
        // First pass: check for explicit Deny
        for entry in &filtered_entries {
            let restriction = &policy_set.restrictions[entry.idx];
            if matches!(restriction.value, PolicyValue::Deny) {
                // Deny overrides - return with the denying restriction
                return Ok((false, vec![restriction]));
            }
        }

        // Second pass: no explicit Deny — apply the per-subset combining rule.
        // NOTE: f:query policies cannot be evaluated in this sync version.
        if has_required {
            // Required policies are AND gates: every required entry must grant.
            // A required f:query gate can't be confirmed here, so it fails closed
            // (deny). Use the async detailed evaluator for full f:query support.
            for entry in &filtered_entries {
                let restriction = &policy_set.restrictions[entry.idx];
                match &restriction.value {
                    PolicyValue::Allow => {}
                    PolicyValue::Deny => unreachable!(), // handled in the deny pass
                    PolicyValue::Query(_) => return Ok((false, vec![restriction])),
                }
            }
            return Ok((true, vec![]));
        }

        // No required policies: allow-overrides — first allow grants (f:query skipped).
        for entry in &filtered_entries {
            let restriction = &policy_set.restrictions[entry.idx];
            match &restriction.value {
                PolicyValue::Allow => return Ok((true, vec![])),
                PolicyValue::Deny => unreachable!(), // Already handled above
                PolicyValue::Query(_) => {
                    // Sync method cannot execute async f:query - skip to next policy
                    continue;
                }
            }
        }

        // Policies applied, but none allowed -> deny. Return evaluated candidates for message.
        let evaluated: Vec<&PolicyRestriction> = filtered_entries
            .into_iter()
            .map(|entry| &policy_set.restrictions[entry.idx])
            .collect();
        Ok((false, evaluated))
    }

    /// Cache subject classes for repeated lookups, within one state.
    ///
    /// Every accessor of the cache reads through a poisoned lock. A class
    /// restriction finds its subject's classes here, so a cache that answered
    /// nothing once poisoned would read every subject as classless, and a
    /// class-targeted deny would stop applying.
    ///
    /// Recovering is sound because nothing done under the write lock can
    /// panic: hashing or comparing a `ClassState` or a `Sid` cannot, and an
    /// allocation failure aborts rather than unwinding. An insert by itself is
    /// not all-or-nothing (a hash that panicked during an in-place rehash would
    /// drop entries already in the map), so anything added under this lock
    /// must keep that property.
    pub fn cache_subject_classes(&self, state: &ClassState, subject: Sid, classes: Vec<Sid>) {
        self.class_cache
            .write()
            .unwrap_or_else(PoisonError::into_inner)
            .entry(state.clone())
            .or_default()
            .insert(subject, classes);
    }

    /// Whether this context already resolved classes for `subject` in `state`.
    pub fn has_cached_subject_classes(&self, state: &ClassState, subject: &Sid) -> bool {
        self.class_cache
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .get(state)
            .is_some_and(|s| s.contains_key(subject))
    }

    /// Filter `subjects` down to those this context has not resolved in
    /// `state`, taking the cache lock once rather than per subject.
    pub fn retain_uncached(&self, state: &ClassState, subjects: &[Sid]) -> Vec<Sid> {
        self.retain_uncached_iter(state, subjects.iter())
    }

    /// Inspect borrowed subjects under one cache lock, cloning only misses.
    pub fn retain_uncached_iter<'a>(
        &self,
        state: &ClassState,
        subjects: impl Iterator<Item = &'a Sid>,
    ) -> Vec<Sid> {
        let cache = self
            .class_cache
            .read()
            .unwrap_or_else(PoisonError::into_inner);
        match cache.get(state) {
            Some(resolved) => subjects
                .filter(|s| !resolved.contains_key(*s))
                .cloned()
                .collect(),
            None => subjects.cloned().collect(),
        }
    }

    /// Get cached subject classes for a subject in a specific state.
    pub fn get_cached_subject_classes(
        &self,
        state: &ClassState,
        subject: &Sid,
    ) -> Option<Vec<Sid>> {
        self.class_cache
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .get(state)?
            .get(subject)
            .cloned()
    }
}

/// Marker prefix for unbound identity SIDs.
///
/// This prefix is used to identify identity SIDs that were auto-generated because
/// no identity was provided. The policy_eval code can check for this prefix
/// to handle unbound identities specially.
pub const UNBOUND_IDENTITY_PREFIX: &str = "urn:fluree:unbound:identity:";

fn sorted_sids(set: &HashSet<Sid>) -> Vec<&Sid> {
    let mut sids: Vec<&Sid> = set.iter().collect();
    sids.sort();
    sids
}

/// Ensure identity is always ground (bound) in policy queries.
///
/// If no identity is provided, generates a random IRI that can never exist in real data.
/// Uses UUID to guarantee uniqueness across queries.
///
/// The generated IRI uses a URN format (`urn:fluree:unbound:identity:UUID`) that:
/// 1. Is a valid IRI (so it can be encoded/decoded properly)
/// 2. Will never match real data in the database
/// 3. Can be detected by the UNBOUND_IDENTITY_PREFIX constant
fn ensure_ground_identity(identity: Option<Sid>) -> Sid {
    identity.unwrap_or_else(|| {
        // Generate a random URN that can never exist in real data
        // Using URN format ensures it's a valid IRI
        let random_iri = format!("{}{}", UNBOUND_IDENTITY_PREFIX, Uuid::new_v4());
        // Use namespace code 0 with the full URN as the local name
        Sid::new(0, random_iri)
    })
}

/// Per-restriction applicability of a candidate policy to a staged write
/// flake.
///
/// Legacy bare-`f:modify` policies (`verbs: None`) keep pre-state semantics:
/// class targeting matches the subject's pre-transaction classes and every
/// operation is governed. Verb policies (`verbs: Some`) use exact lifecycle
/// semantics: the subject's lifecycle must be one of the policy's verbs,
/// class targeting matches the subject's pre∪post classes, and `rdf:type`
/// flakes match by the class they assert or retract (minting or removing
/// membership in C is an operation ON C).
///
/// Class-targeted candidates are ALWAYS checked precisely here — candidate
/// selection may over-select via the superset classes.
fn write_applicable(r: &PolicyRestriction, write: &WriteFlakeInfo<'_>) -> bool {
    match r.verbs {
        None => {
            if r.class_policy {
                r.for_classes.iter().any(|c| write.pre_classes.contains(c))
            } else {
                true
            }
        }
        Some(verbs) => {
            if !verbs.contains(write.lifecycle) {
                return false;
            }
            if r.class_policy {
                match write.type_object_class {
                    Some(obj_class) => r.for_classes.contains(obj_class),
                    None => r
                        .for_classes
                        .iter()
                        .any(|c| write.union_classes.contains(c)),
                }
            } else {
                true
            }
        }
    }
}

/// Build values clause for policy query execution.
///
/// ALWAYS includes ?$identity binding to ensure it's ground.
/// Also includes any user-provided policy_values from the wrapper, the
/// authorized flake's object as `?$value`, and its operation as `?$op`
/// (`"assert"` / `"retract"`).
pub fn build_policy_values_clause(
    subject: &Sid,
    object: &FlakeValue,
    op: bool,
    identity: &Sid,
    wrapper_policy_values: &std::collections::HashMap<String, Sid>,
) -> std::collections::HashMap<String, FlakeValue> {
    // Start with wrapper's policy values (user-provided bindings)
    let mut values: std::collections::HashMap<String, FlakeValue> = wrapper_policy_values
        .iter()
        .map(|(k, sid)| (k.clone(), FlakeValue::Ref(sid.clone())))
        .collect();
    // Special variables always override/supplement wrapper values
    values.insert("?$this".to_string(), FlakeValue::Ref(subject.clone()));
    values.insert(
        "?$identity".to_string(),
        FlakeValue::Ref(identity.clone()), // ALWAYS ground
    );
    values.insert("?$value".to_string(), object.clone());
    values.insert(
        "?$op".to_string(),
        FlakeValue::String(if op { "assert" } else { "retract" }.to_string()),
    );
    values
}

/// Filter restrictions by required flag.
///
/// If ANY required candidate exists, ignore ALL non-required candidates.
/// Preserves insertion order of the remaining candidates.
pub fn filter_by_required(candidates: Vec<&PolicyRestriction>) -> Vec<&PolicyRestriction> {
    let has_required = candidates.iter().any(|c| c.required);
    if has_required {
        candidates.into_iter().filter(|c| c.required).collect()
    } else {
        candidates
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::{PolicyAction, PolicySet, PropertyPolicyEntry, TargetMode};
    use fluree_db_core::{
        ContentId, ContentKind, GraphId, LedgerSnapshot, NoOverlay, OverlayProvider,
    };
    use fluree_vocab::namespaces::RDFS;

    fn make_sid(ns: u16, name: &str) -> Sid {
        Sid::new(ns, name)
    }

    fn make_allow_restriction(id: &str, property: Sid) -> PolicyRestriction {
        PolicyRestriction {
            id: id.to_string(),
            target_mode: TargetMode::OnProperty,
            targets: [property].into_iter().collect(),
            action: PolicyAction::View,
            verbs: None,
            value: PolicyValue::Allow,
            required: false,
            message: None,
            for_subjects: None,
            class_policy: false,
            for_classes: HashSet::new(),
            class_check_needed: false,
        }
    }

    fn make_deny_restriction(id: &str, property: Sid) -> PolicyRestriction {
        let mut r = make_allow_restriction(id, property);
        r.value = PolicyValue::Deny;
        r
    }

    fn make_query_restriction(id: &str, property: Sid, source: &str) -> PolicyRestriction {
        let mut r = make_allow_restriction(id, property);
        r.value = PolicyValue::Query(crate::types::PolicyQuery {
            source: source.to_string(),
            language: Default::default(),
            state: Default::default(),
        });
        r
    }

    /// Answers a policy query from its source text: "pass" grants, anything
    /// else returns no rows.
    struct SourceExecutor;

    impl crate::query_eval::PolicyQueryExecutor for SourceExecutor {
        fn evaluate_policy_query<'a>(
            &'a self,
            query: &'a crate::types::PolicyQuery,
            _bindings: &'a std::collections::HashMap<String, FlakeValue>,
        ) -> crate::query_eval::PolicyQueryFut<'a> {
            Box::pin(async move { Ok(query.source == "pass") })
        }
    }

    fn view_ctx(restrictions: Vec<PolicyRestriction>, property: Sid) -> PolicyContext {
        let mut set = PolicySet::new();
        for (idx, r) in restrictions.into_iter().enumerate() {
            let default = r.target_mode == TargetMode::Default;
            set.restrictions.push(r);
            if default {
                set.defaults.push(idx);
            } else {
                set.by_property
                    .entry(property.clone())
                    .or_default()
                    .push(PropertyPolicyEntry {
                        idx,
                        class_check_needed: false,
                    });
            }
        }
        let wrapper = PolicyWrapper::new(
            set,
            PolicySet::new(),
            false,
            false,
            std::collections::HashMap::new(),
        );
        PolicyContext::new(wrapper, None)
    }

    /// Two targeted f:query policies on the same target: the outcome must be
    /// the same whichever is loaded first (allow-overrides across the whole
    /// targeted set, not first-match-wins).
    #[tokio::test]
    async fn targeted_query_policies_are_order_independent() {
        let prop = make_sid(100, "name");
        let failing = || make_query_restriction("fail", prop.clone(), "fail");
        let passing = || make_query_restriction("pass", prop.clone(), "pass");
        for restrictions in [vec![failing(), passing()], vec![passing(), failing()]] {
            let ctx = view_ctx(restrictions, prop.clone());
            let tracker = Tracker::disabled();
            let allowed = ctx
                .allow_view_flake_async(
                    &make_sid(100, "alice"),
                    &prop,
                    &FlakeValue::String("Alice".into()),
                    &[],
                    &SourceExecutor,
                    &tracker,
                )
                .await
                .unwrap();
            assert!(
                allowed,
                "a passing targeted f:query must grant regardless of order"
            );
            let detailed = ctx
                .allow_view_flake_async_detailed(
                    &make_sid(100, "alice"),
                    &prop,
                    &FlakeValue::String("Alice".into()),
                    &[],
                    &SourceExecutor,
                    &tracker,
                )
                .await
                .unwrap();
            assert!(matches!(
                detailed,
                PolicyDecision::Allowed {
                    restriction: Some(r)
                } if r.id == "pass"
            ));
        }
    }

    /// A failing targeted f:query still blocks fall-through to a Default
    /// allow, and the denial reports the targeted policies that did not
    /// permit.
    #[tokio::test]
    async fn failing_targeted_query_blocks_default_fallthrough() {
        let prop = make_sid(100, "name");
        let mut default_allow = make_allow_restriction("default", prop.clone());
        default_allow.target_mode = TargetMode::Default;
        default_allow.targets = HashSet::new();
        let ctx = view_ctx(
            vec![
                make_query_restriction("fail", prop.clone(), "fail"),
                default_allow,
            ],
            prop.clone(),
        );
        let tracker = Tracker::disabled();
        let detailed = ctx
            .allow_view_flake_async_detailed(
                &make_sid(100, "alice"),
                &prop,
                &FlakeValue::String("Alice".into()),
                &[],
                &SourceExecutor,
                &tracker,
            )
            .await
            .unwrap();
        match detailed {
            PolicyDecision::Denied { candidates } => {
                assert_eq!(candidates.len(), 1);
                assert_eq!(candidates[0].id, "fail");
            }
            other => panic!("expected Denied, got {other:?}"),
        }
    }

    #[test]
    fn test_ensure_ground_identity_with_identity() {
        let identity = make_sid(100, "alice");
        let result = ensure_ground_identity(Some(identity.clone()));
        assert_eq!(result, identity);
    }

    #[test]
    fn test_ensure_ground_identity_without_identity() {
        let result = ensure_ground_identity(None);
        // Should have namespace code 0 and random UUID-based name
        assert_eq!(result.namespace_code, 0);
        assert!(result.name.as_ref().starts_with(UNBOUND_IDENTITY_PREFIX));
    }

    /// The result-cache key covers what decides the answer, not who asks:
    /// `?$identity` and the policy values are read only by `f:query`
    /// restrictions, and those make a context uncacheable.
    #[test]
    fn view_policy_key_ignores_the_requester() {
        use std::hash::Hasher;
        let key = |ctx: &PolicyContext| {
            let mut h = std::collections::hash_map::DefaultHasher::new();
            ctx.hash_view_policy(&mut h).then(|| h.finish())
        };
        let property = make_sid(100, "name");
        let allow = view_ctx(
            vec![make_allow_restriction("r1", property.clone())],
            property.clone(),
        );
        let with = |identity: Option<Sid>| PolicyContext::new(allow.wrapper.clone(), identity);
        let anonymous = key(&with(None));
        assert!(anonymous.is_some());
        assert_eq!(anonymous, key(&with(None)));
        assert_eq!(anonymous, key(&with(Some(make_sid(0, "urn:a")))));
        assert_eq!(anonymous, key(&with(Some(make_sid(0, "urn:b")))));

        let conditional = view_ctx(
            vec![make_query_restriction("q1", property.clone(), "{}")],
            property,
        );
        assert_eq!(key(&conditional), None);
    }

    /// Rules that differ only in the subjects they are narrowed to decide
    /// differently, so they never share a cache entry.
    #[test]
    fn view_policy_key_covers_the_subjects_a_rule_is_narrowed_to() {
        use std::hash::Hasher;
        let property = make_sid(100, "name");
        let key = |for_subjects: Option<&[&str]>| {
            let mut rule = make_allow_restriction("r1", property.clone());
            rule.for_subjects =
                for_subjects.map(|names| names.iter().map(|n| make_sid(100, n)).collect());
            let mut h = std::collections::hash_map::DefaultHasher::new();
            assert!(view_ctx(vec![rule], property.clone()).hash_view_policy(&mut h));
            h.finish()
        };
        let keys = [
            key(None),
            key(Some(&[])),
            key(Some(&["alice"])),
            key(Some(&["bob"])),
        ];
        let distinct: HashSet<u64> = keys.into_iter().collect();
        assert_eq!(distinct.len(), 4);
        assert_eq!(key(Some(&["alice", "bob"])), key(Some(&["bob", "alice"])));
    }

    /// `checks_classes_of` says exactly when a rule's decision turns on the
    /// subject's classes: a caller passes none wherever it answers no.
    #[test]
    fn checks_classes_of_says_when_classes_change_a_decision() {
        let (ssn, alice, vip) = (
            make_sid(100, "ssn"),
            make_sid(100, "alice"),
            make_sid(100, "Vip"),
        );
        let hash =
            |on: bool, sid: &Sid| -> HashSet<Sid> { on.then(|| sid.clone()).into_iter().collect() };
        let mut checked = 0;
        for (on_property, on_subject, on_class, by_class) in (0..16)
            .map(|bits| (bits & 1 != 0, bits & 2 != 0, bits & 4 != 0, bits & 8 != 0))
            .filter(|&(.., on_class, by_class)| on_class || !by_class)
        {
            let mut rule = make_deny_restriction("r", ssn.clone());
            rule.for_classes = hash(on_class, &vip);
            rule.class_policy = on_class;
            (rule.target_mode, rule.targets) = match (on_property, on_subject, on_class) {
                (true, ..) => (TargetMode::OnProperty, hash(true, &ssn)),
                (_, true, _) => (TargetMode::OnSubject, hash(true, &alice)),
                (.., true) => (TargetMode::OnClass, HashSet::new()),
                _ => (TargetMode::Default, HashSet::new()),
            };
            if on_property && on_subject {
                rule.for_subjects = Some(hash(true, &alice));
            }
            let mut set = crate::build_policy_set(vec![rule], None, PolicyAction::View, None);
            if by_class {
                match set.selecting_classes_by_subject() {
                    Some(selecting) => set = selecting,
                    None => continue,
                }
            }
            let wrapper =
                PolicyWrapper::new(set, PolicySet::new(), false, true, Default::default());
            let ctx = PolicyContext::new(wrapper, None);
            for subject in [&alice, &make_sid(100, "bob")] {
                for property in [&ssn, &make_sid(100, "name")] {
                    let allowed = |classes: &[Sid]| {
                        ctx.allow_view_flake(subject, property, &FlakeValue::Long(1), classes)
                            .unwrap()
                    };
                    let turns_on_classes = allowed(&[]) != allowed(std::slice::from_ref(&vip));
                    assert_eq!(
                        ctx.view_set().checks_classes_of(subject, property),
                        turns_on_classes,
                        "property {on_property}, subject {on_subject}, class {on_class}, \
                         by class {by_class}: {subject} {property}"
                    );
                    checked += usize::from(turns_on_classes);
                }
            }
        }
        // property+class 2, property+subject+class 1, subject+class 2, and the
        // class alone selected by class 4.
        assert_eq!(checked, 9);
    }

    /// A context built without a named identity takes the one the policy
    /// values bind; a named identity takes precedence over it.
    #[test]
    fn values_bound_identity_is_the_requester() {
        let alice = make_sid(100, "alice");
        let wrapper = PolicyWrapper::new(
            PolicySet::new(),
            PolicySet::new(),
            false,
            false,
            std::collections::HashMap::from([("?$identity".to_string(), alice.clone())]),
        );
        let ctx = PolicyContext::new(wrapper.clone(), None);
        assert_eq!(ctx.identity, alice);
        let bob = make_sid(100, "bob");
        assert_eq!(PolicyContext::new(wrapper, Some(bob.clone())).identity, bob);
    }

    #[test]
    fn test_filter_by_required_no_required() {
        let r1 = make_allow_restriction("r1", make_sid(100, "name"));
        let r2 = make_deny_restriction("r2", make_sid(100, "age"));
        let candidates = vec![&r1, &r2];

        let filtered = filter_by_required(candidates);
        assert_eq!(filtered.len(), 2);
    }

    #[test]
    fn test_filter_by_required_with_required() {
        let r1 = make_allow_restriction("r1", make_sid(100, "name"));
        let mut r2 = make_deny_restriction("r2", make_sid(100, "age"));
        r2.required = true;

        let candidates = vec![&r1, &r2];
        let filtered = filter_by_required(candidates);

        assert_eq!(filtered.len(), 1);
        assert_eq!(filtered[0].id, "r2");
    }

    #[test]
    fn test_build_policy_values_clause() {
        let subject = make_sid(100, "alice");
        let identity = make_sid(100, "bob");
        let wrapper_values = std::collections::HashMap::new();

        let values = build_policy_values_clause(
            &subject,
            &FlakeValue::String("v".to_string()),
            true,
            &identity,
            &wrapper_values,
        );

        assert_eq!(
            values.get("?$this"),
            Some(&FlakeValue::Ref(subject.clone()))
        );
        assert_eq!(
            values.get("?$identity"),
            Some(&FlakeValue::Ref(identity.clone()))
        );
    }

    #[test]
    fn test_build_policy_values_clause_with_wrapper_values() {
        let subject = make_sid(100, "alice");
        let identity = make_sid(100, "bob");
        let custom_var = make_sid(100, "custom_value");

        let mut wrapper_values = std::collections::HashMap::new();
        wrapper_values.insert("?myVar".to_string(), custom_var.clone());

        let values = build_policy_values_clause(
            &subject,
            &FlakeValue::String("v".to_string()),
            true,
            &identity,
            &wrapper_values,
        );

        // Should include ?$this and ?$identity
        assert_eq!(
            values.get("?$this"),
            Some(&FlakeValue::Ref(subject.clone()))
        );
        assert_eq!(
            values.get("?$identity"),
            Some(&FlakeValue::Ref(identity.clone()))
        );
        // Should also include wrapper's policy values
        assert_eq!(
            values.get("?myVar"),
            Some(&FlakeValue::Ref(custom_var.clone()))
        );
    }

    #[test]
    fn test_build_policy_values_clause_override() {
        // Test that ?$this and ?$identity override any wrapper values with same names
        let subject = make_sid(100, "alice");
        let identity = make_sid(100, "bob");
        let wrong_identity = make_sid(100, "wrong");

        let mut wrapper_values = std::collections::HashMap::new();
        wrapper_values.insert("?$identity".to_string(), wrong_identity);

        let values = build_policy_values_clause(
            &subject,
            &FlakeValue::String("v".to_string()),
            true,
            &identity,
            &wrapper_values,
        );

        // ?$identity should be the correct one, not the wrapper's
        assert_eq!(
            values.get("?$identity"),
            Some(&FlakeValue::Ref(identity.clone()))
        );
    }

    /// A cache state in graph `g` at `t` 1, with no overlay.
    fn at(g: GraphId) -> ClassState {
        let unindexed = LedgerSnapshot::genesis("policy:test");
        ClassState::of(GraphDbRef::new(&unindexed, g, &NoOverlay, 1))
    }

    /// A snapshot indexed at `t` 5, naming the root `root` hashes if any.
    fn indexed(root: Option<&[u8]>) -> LedgerSnapshot {
        let mut snapshot = LedgerSnapshot::genesis("policy:test");
        snapshot.t = 5;
        if let Some(bytes) = root {
            snapshot.set_index_root_stats(None, ContentId::new(ContentKind::IndexRoot, bytes));
        }
        snapshot
    }

    /// An overlay with only an identity, to tell states apart.
    struct Stamped {
        version: Option<u64>,
        epoch: u64,
    }

    impl OverlayProvider for Stamped {
        fn as_any(&self) -> &dyn std::any::Any {
            self
        }
        fn epoch(&self) -> u64 {
            self.epoch
        }
        fn content_version(&self) -> Option<u64> {
            self.version
        }
        fn for_each_overlay_flake(
            &self,
            _g_id: GraphId,
            _index: fluree_db_core::IndexType,
            _first: Option<&fluree_db_core::Flake>,
            _rhs: Option<&fluree_db_core::Flake>,
            _leftmost: bool,
            _to_t: i64,
            _callback: &mut dyn FnMut(&fluree_db_core::Flake),
        ) {
        }
    }

    /// A plain and a reasoning query on one view read one graph at one `t`
    /// through different overlays; neither answers for the other. A state of
    /// an overlay with no content version answers only for itself: two such
    /// overlays can share an epoch.
    #[test]
    fn class_cache_keeps_overlays_apart() {
        let ctx = PolicyContext::new(PolicyWrapper::root(), None);
        let alice = make_sid(100, "alice");
        let unindexed = LedgerSnapshot::genesis("policy:test");
        let state = |version, epoch| {
            ClassState::of(GraphDbRef::new(
                &unindexed,
                3,
                &Stamped { version, epoch },
                1,
            ))
        };

        ctx.cache_subject_classes(
            &state(Some(7), 1),
            alice.clone(),
            vec![make_sid(100, "Person")],
        );
        assert!(ctx
            .get_cached_subject_classes(&state(Some(7), 2), &alice)
            .is_some());
        assert_eq!(
            ctx.get_cached_subject_classes(&state(Some(8), 1), &alice),
            None
        );
        assert_eq!(
            ctx.get_cached_subject_classes(&state(None, 1), &alice),
            None
        );

        let unversioned = state(None, 1);
        ctx.cache_subject_classes(&unversioned, alice.clone(), vec![make_sid(100, "Person")]);
        assert!(ctx
            .get_cached_subject_classes(&unversioned, &alice)
            .is_some());
        assert_eq!(
            ctx.get_cached_subject_classes(&state(None, 1), &alice),
            None
        );
    }

    /// A reasoning generation reads its base's graph at its base's `t`
    /// through an empty overlay, from another index root; neither answers for
    /// the other. One root is one state however often it is loaded, and so is
    /// an unindexed snapshot, but a snapshot holding indexed facts with no
    /// root id answers only for itself.
    #[test]
    fn class_cache_keeps_index_roots_apart() {
        let ctx = PolicyContext::new(PolicyWrapper::root(), None);
        let alice = make_sid(100, "alice");
        let state =
            |snapshot: &LedgerSnapshot| ClassState::of(GraphDbRef::new(snapshot, 0, &NoOverlay, 5));
        let base = state(&indexed(Some(b"base")));
        ctx.cache_subject_classes(&base, alice.clone(), vec![make_sid(100, "Person")]);

        assert!(ctx
            .get_cached_subject_classes(&state(&indexed(Some(b"base"))), &alice)
            .is_some());
        assert_eq!(
            ctx.get_cached_subject_classes(&state(&indexed(Some(b"generation"))), &alice),
            None
        );
        assert_eq!(
            ctx.get_cached_subject_classes(&state(&indexed(None)), &alice),
            None
        );

        let rootless = indexed(None);
        assert_ne!(state(&rootless), state(&rootless));
        let unindexed = LedgerSnapshot::genesis("policy:test");
        assert_eq!(state(&unindexed), state(&unindexed));
    }

    #[test]
    fn class_cache_keeps_graphs_apart() {
        // The same subject IRI can be typed differently in two named graphs —
        // exactly what `rr:graphMap` routing produces. Before the cache was keyed
        // on the graph, the second population overwrote the first and every
        // subsequent `f:onClass` decision for that subject used whichever graph
        // happened to be cached last.
        let ctx = PolicyContext::new(PolicyWrapper::root(), None);
        let subject = make_sid(100, "alice");
        let employee = make_sid(100, "Employee");
        let patient = make_sid(100, "Patient");

        ctx.cache_subject_classes(&at(3), subject.clone(), vec![employee.clone()]);
        ctx.cache_subject_classes(&at(4), subject.clone(), vec![patient.clone()]);

        assert_eq!(
            ctx.get_cached_subject_classes(&at(3), &subject),
            Some(vec![employee]),
            "graph 3's classes were clobbered by the graph 4 population"
        );
        assert_eq!(
            ctx.get_cached_subject_classes(&at(4), &subject),
            Some(vec![patient]),
            "graph 4 did not get its own entry"
        );
    }

    #[test]
    fn class_cache_miss_does_not_borrow_another_graphs_classes() {
        // A graph with no cached entry must miss, not silently inherit another
        // graph's classes. A miss degrades to "no classes", which is the
        // conservative direction; borrowing is what produces a wrong decision.
        let ctx = PolicyContext::new(PolicyWrapper::root(), None);
        let subject = make_sid(100, "alice");

        ctx.cache_subject_classes(&at(3), subject.clone(), vec![make_sid(100, "Employee")]);

        assert_eq!(ctx.get_cached_subject_classes(&at(7), &subject), None);
    }

    #[test]
    fn has_cached_subject_classes_is_keyed_on_graph_and_subject() {
        // `populate_class_cache` uses this to skip subjects it already resolved.
        // It must answer per (graph, subject): a hit in one graph is not a hit
        // in another, and a different subject in the same graph is a miss.
        let ctx = PolicyContext::new(PolicyWrapper::root(), None);
        let alice = make_sid(100, "alice");
        let bob = make_sid(100, "bob");

        assert!(!ctx.has_cached_subject_classes(&at(3), &alice));

        ctx.cache_subject_classes(&at(3), alice.clone(), vec![make_sid(100, "Employee")]);

        assert!(ctx.has_cached_subject_classes(&at(3), &alice));
        assert!(!ctx.has_cached_subject_classes(&at(4), &alice));
        assert!(!ctx.has_cached_subject_classes(&at(3), &bob));
    }

    #[test]
    fn retain_uncached_keeps_only_subjects_missing_from_the_graphs_cache() {
        // The batch filter `populate_class_cache` runs under one lock must agree
        // with the per-subject accessor: cached in this graph drops out, cached
        // in another graph or not at all stays, order and duplicates preserved.
        let ctx = PolicyContext::new(PolicyWrapper::root(), None);
        let alice = make_sid(100, "alice");
        let bob = make_sid(100, "bob");
        let carol = make_sid(100, "carol");

        ctx.cache_subject_classes(&at(3), alice.clone(), vec![make_sid(100, "Employee")]);
        ctx.cache_subject_classes(&at(4), bob.clone(), vec![make_sid(100, "Patient")]);

        let asked = vec![alice.clone(), bob.clone(), carol.clone(), bob.clone()];
        assert_eq!(
            ctx.retain_uncached(&at(3), &asked),
            vec![bob.clone(), carol, bob],
            "alice is cached in graph 3 and must be skipped; bob is cached only in graph 4"
        );
        assert!(ctx.retain_uncached(&at(3), &[alice]).is_empty());
    }

    #[test]
    fn a_poisoned_class_cache_still_applies_class_restrictions() {
        // A class-targeted restriction finds its subject's classes in the
        // context's cache. Once a holder of the cache's lock panics, the lock
        // is poisoned; the cache must keep answering through it, or every
        // subject reads as classless and a class-targeted deny stops applying.
        let person = make_sid(100, "Person");
        let name = make_sid(100, "name");
        let alice = make_sid(100, "alice");

        let mut deny = make_deny_restriction("hide-people", name.clone());
        deny.target_mode = TargetMode::OnClass;
        deny.targets = [person.clone()].into_iter().collect();
        deny.class_policy = true;
        deny.for_classes = [person.clone()].into_iter().collect();
        let mut set = PolicySet::new();
        set.restrictions.push(deny);
        set.by_property
            .entry(name.clone())
            .or_default()
            .push(PropertyPolicyEntry {
                idx: 0,
                class_check_needed: true,
            });
        let wrapper = PolicyWrapper::new(
            set,
            PolicySet::new(),
            false,
            true, // default allow: only the class deny can hide alice
            std::collections::HashMap::new(),
        );
        let ctx = PolicyContext::new(wrapper, None);

        let cache = Arc::clone(&ctx.class_cache);
        let poisoner = std::thread::spawn(move || {
            let _held = cache.write().expect("unpoisoned");
            panic!("a holder of the class cache panics");
        });
        assert!(poisoner.join().is_err());
        assert!(ctx.class_cache.is_poisoned());

        // As the query enforcer reads it: a miss is "no classes".
        let state = at(0);
        ctx.cache_subject_classes(&state, alice.clone(), vec![person.clone()]);
        let classes = ctx
            .get_cached_subject_classes(&state, &alice)
            .unwrap_or_default();
        let visible = ctx
            .allow_view_flake(
                &alice,
                &name,
                &FlakeValue::String("Alice".to_string()),
                &classes,
            )
            .unwrap();
        assert!(!visible, "the class-targeted deny must still hide alice");

        assert_eq!(classes, vec![person]);
        assert!(ctx.has_cached_subject_classes(&state, &alice));
        assert!(ctx.retain_uncached(&state, &[alice]).is_empty());
    }

    #[test]
    fn test_policy_context_root_always_allows() {
        let wrapper = PolicyWrapper::root();
        let ctx = PolicyContext::new(wrapper, None);

        let result = ctx
            .allow_view_flake(
                &make_sid(100, "alice"),
                &make_sid(100, "ssn"),
                &FlakeValue::String("123-45-6789".to_string()),
                &[],
            )
            .unwrap();

        assert!(result);
    }

    #[test]
    fn test_policy_context_deny_overrides_allow() {
        // Create policy set with deny first, then allow
        // Tests "Deny Overrides" combining algorithm: if any policy denies, access is denied
        let mut set = PolicySet::new();

        let deny = make_deny_restriction("deny", make_sid(100, "name"));
        let allow = make_allow_restriction("allow", make_sid(100, "name"));

        set.restrictions.push(deny);
        set.by_property
            .entry(make_sid(100, "name"))
            .or_default()
            .push(PropertyPolicyEntry {
                idx: 0,
                class_check_needed: false,
            });

        set.restrictions.push(allow);
        set.by_property
            .entry(make_sid(100, "name"))
            .or_default()
            .push(PropertyPolicyEntry {
                idx: 1,
                class_check_needed: false,
            });

        let wrapper = PolicyWrapper::new(
            set,
            PolicySet::new(),
            false,
            false, // default deny
            std::collections::HashMap::new(),
        );

        let ctx = PolicyContext::new(wrapper, None);

        // With "Deny Overrides" combining: Deny wins even if Allow also exists
        let result = ctx
            .allow_view_flake(
                &make_sid(100, "alice"),
                &make_sid(100, "name"),
                &FlakeValue::String("Alice".to_string()),
                &[],
            )
            .unwrap();

        assert!(!result); // Deny overrides allow
    }

    #[test]
    fn test_policy_context_default_deny() {
        // Create policy set with no matching policies
        let set = PolicySet::new();

        let wrapper = PolicyWrapper::new(
            set,
            PolicySet::new(),
            false,
            false, // default deny
            std::collections::HashMap::new(),
        );

        let ctx = PolicyContext::new(wrapper, None);

        let result = ctx
            .allow_view_flake(
                &make_sid(100, "alice"),
                &make_sid(100, "name"),
                &FlakeValue::String("Alice".to_string()),
                &[],
            )
            .unwrap();

        assert!(!result); // Default is deny
    }

    #[test]
    fn test_schema_flake_always_allowed() {
        // Create deny-all policy
        let mut set = PolicySet::new();
        let mut deny_all = make_deny_restriction("deny-all", make_sid(4, "subClassOf"));
        deny_all.target_mode = TargetMode::Default;
        deny_all.targets.clear();
        set.restrictions.push(deny_all);
        set.defaults.push(0);

        let wrapper = PolicyWrapper::new(
            set,
            PolicySet::new(),
            false,
            false, // default deny
            std::collections::HashMap::new(),
        );

        let ctx = PolicyContext::new(wrapper, None);

        // rdfs:subClassOf should be allowed regardless of policy
        let result = ctx
            .allow_view_flake(
                &make_sid(100, "Person"),
                &make_sid(RDFS, "subClassOf"),
                &FlakeValue::Ref(make_sid(100, "Thing")),
                &[],
            )
            .unwrap();

        assert!(result);
    }

    /// The schema exemption lives in the view entry points, not the shared
    /// evaluators: under deny-all sets, a schema flake is visible but its
    /// write is denied.
    #[tokio::test]
    async fn schema_flakes_bypass_view_policy_only() {
        let deny_all = |action: PolicyAction| {
            let mut deny_all = make_deny_restriction("deny-all", make_sid(RDFS, "subClassOf"));
            deny_all.target_mode = TargetMode::Default;
            deny_all.targets.clear();
            deny_all.action = action;
            let mut set = PolicySet::new();
            set.restrictions.push(deny_all);
            set.defaults.push(0);
            set
        };
        let wrapper = PolicyWrapper::new(
            deny_all(PolicyAction::View),
            deny_all(PolicyAction::Modify),
            false,
            false,
            std::collections::HashMap::new(),
        );
        let ctx = PolicyContext::new(wrapper, None);
        let subject = make_sid(100, "Person");
        let property = make_sid(RDFS, "subClassOf");
        let object = FlakeValue::Ref(make_sid(100, "Thing"));
        let tracker = Tracker::disabled();

        let viewed = ctx
            .allow_view_flake_async(&subject, &property, &object, &[], &SourceExecutor, &tracker)
            .await
            .unwrap();
        assert!(viewed, "view lets a schema flake through");
        let viewed = ctx
            .allow_view_flake_async_detailed(
                &subject,
                &property,
                &object,
                &[],
                &SourceExecutor,
                &tracker,
            )
            .await
            .unwrap();
        assert!(matches!(viewed, PolicyDecision::Allowed { .. }));

        let write = WriteFlakeInfo {
            lifecycle: crate::types::WriteVerb::Create,
            op: true,
            pre_classes: &[],
            union_classes: &[],
            type_object_class: None,
        };
        let written = ctx
            .allow_modify_flake_write_async_detailed(
                &subject,
                &property,
                &object,
                write,
                &SourceExecutor,
                &tracker,
            )
            .await
            .unwrap();
        assert!(
            matches!(written, PolicyDecision::Denied { .. }),
            "modify judges a schema flake like any other"
        );
    }
}
