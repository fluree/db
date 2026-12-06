//! Decorator that emits [`NameServiceEvent`]s on a [`LedgerEventBus`]
//! after successful nameservice writes.
//!
//! Wrap any nameservice implementation in [`NotifyingNameService`] to get
//! automatic event emission without modifying the backend itself.

use crate::WriteBasis;
use std::sync::Arc;

use crate::Fence;
use async_trait::async_trait;
use fluree_db_core::{ContentId, LedgerId};

use crate::{
    event_bus::LedgerEventBus, AdminPublisher, BranchLifecycle, CasResult, CommitPublisher,
    ConfigCasResult, ConfigLookup, ConfigPublisher, ConfigValue, GraphSourceLookup,
    GraphSourcePublisher, GraphSourceRecord, GraphSourceType, IndexPublisher, LedgerHeads,
    LiveHead, NameServiceEvent, NameServiceLookup, NsLookupResult, NsRecord, NsRecordSnapshot,
    RefKind, RefLookup, RefPublisher, RefValue, Result, StatusCasResult, StatusLookup,
    StatusPublisher, StatusValue, Subscription, SubscriptionScope,
};

/// Decorator that wraps a nameservice and emits events on a [`LedgerEventBus`]
/// after successful write operations.
///
/// Read-only methods delegate directly without side effects.
/// Write methods that mutate nameservice state emit the corresponding
/// [`NameServiceEvent`] variant on success.
#[derive(Debug)]
pub struct NotifyingNameService<N> {
    inner: N,
    event_bus: Arc<LedgerEventBus>,
}

impl<N> NotifyingNameService<N> {
    /// Wrap a nameservice with event notification.
    pub fn new(inner: N, event_bus: Arc<LedgerEventBus>) -> Self {
        Self { inner, event_bus }
    }

    /// Get a reference to the underlying nameservice.
    pub fn inner(&self) -> &N {
        &self.inner
    }

    /// Get a reference to the event bus.
    pub fn event_bus(&self) -> &Arc<LedgerEventBus> {
        &self.event_bus
    }

    /// Subscribe to events with the given scope.
    pub fn subscribe(&self, scope: SubscriptionScope) -> Subscription {
        self.event_bus.subscribe(scope)
    }
}

impl<N: crate::LedgerRegistry> NotifyingNameService<N> {
    /// The binding of `ledger_id`'s name, when it lists that branch with
    /// `fence`. A failed read gives `None`: the event then goes out without
    /// what the binding would have told it, rather than failing the write.
    async fn listing_binding(
        &self,
        ledger_id: &LedgerId,
        fence: Option<Fence>,
    ) -> Option<crate::NameBinding> {
        let binding = self
            .inner
            .get_binding(&ledger_id.ledger_name())
            .await
            .ok()??
            .value;
        let listed = binding.listing(ledger_id.branch())?;
        (Some(listed.fence) == fence).then_some(binding)
    }
}

impl<N: Clone> Clone for NotifyingNameService<N> {
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
            event_bus: Arc::clone(&self.event_bus),
        }
    }
}

// ---------------------------------------------------------------------------
// Read + branch lifecycle — pure delegation
// ---------------------------------------------------------------------------

#[async_trait]
impl<N> NameServiceLookup for NotifyingNameService<N>
where
    N: NameServiceLookup,
{
    async fn lookup(&self, ledger_id: &str) -> Result<Option<NsRecord>> {
        self.inner.lookup(ledger_id).await
    }

    async fn all_records(&self) -> Result<Vec<NsRecord>> {
        self.inner.all_records().await
    }

    async fn branch_records(&self, ledger_name: &str) -> Result<Vec<NsRecord>> {
        self.inner.branch_records(ledger_name).await
    }

    async fn heads(&self, ledger_id: &str) -> Result<Option<LedgerHeads>> {
        self.inner.heads(ledger_id).await
    }

    async fn live_head(&self, ledger_id: &str) -> Result<Option<LiveHead>> {
        self.inner.live_head(ledger_id).await
    }
}

#[async_trait]
impl<N> BranchLifecycle for NotifyingNameService<N>
where
    N: BranchLifecycle,
{
    async fn reset_head_fenced(
        &self,
        ledger_id: &str,
        basis: WriteBasis,
        snapshot: NsRecordSnapshot,
    ) -> Result<()> {
        let head = snapshot
            .commit_head_id
            .clone()
            .map(|id| (id, snapshot.commit_t));
        self.inner
            .reset_head_fenced(ledger_id, basis, snapshot)
            .await?;
        // A reset moves the head (a rebase, or a rollback), and its index
        // with it. Subscribers re-read the whole record on a commit event,
        // so query peers follow the index too.
        if let Some((commit_id, commit_t)) = head {
            self.event_bus
                .notify(NameServiceEvent::LedgerCommitPublished {
                    ledger_id: LedgerId::parse_persisted(ledger_id)?,
                    commit_id,
                    commit_t,
                });
        }
        Ok(())
    }

    // Pass-through wrapper: delegate so the inner backend's commit-CID index
    // (e.g. FileNameService) still accelerates incremental indexing. Falling
    // back to the trait default here would silently force the serial DAG walk
    // for the entire FileStorage server path, which wraps in this notifier.
    async fn pending_commit_cids(
        &self,
        ledger_id: &str,
        since_t: i64,
    ) -> Result<Option<Vec<(i64, ContentId)>>> {
        self.inner.pending_commit_cids(ledger_id, since_t).await
    }

    async fn prune_commit_index(&self, ledger_id: &str, up_to_t: i64) -> Result<()> {
        self.inner.prune_commit_index(ledger_id, up_to_t).await
    }
}

// ---------------------------------------------------------------------------
// Publisher — emit events after successful writes
// ---------------------------------------------------------------------------

#[async_trait]
impl<N> CommitPublisher for NotifyingNameService<N>
where
    N: CommitPublisher,
{
    async fn publish_commit_fenced(
        &self,
        ledger_id: &str,
        basis: WriteBasis,
        commit_t: i64,
        commit_id: &ContentId,
    ) -> Result<()> {
        self.inner
            .publish_commit_fenced(ledger_id, basis, commit_t, commit_id)
            .await?;
        self.event_bus
            .notify(NameServiceEvent::LedgerCommitPublished {
                ledger_id: LedgerId::parse(ledger_id)?,
                commit_id: commit_id.clone(),
                commit_t,
            });
        Ok(())
    }

    fn publishing_ledger_id(&self, ledger_id: &str) -> Option<String> {
        self.inner.publishing_ledger_id(ledger_id)
    }
}

#[async_trait]
impl<N> IndexPublisher for NotifyingNameService<N>
where
    N: IndexPublisher,
{
    async fn publish_index_fenced(
        &self,
        ledger_id: &str,
        basis: WriteBasis,
        index_t: i64,
        index_id: &ContentId,
    ) -> Result<()> {
        self.inner
            .publish_index_fenced(ledger_id, basis, index_t, index_id)
            .await?;
        self.event_bus
            .notify(NameServiceEvent::LedgerIndexPublished {
                ledger_id: LedgerId::parse(ledger_id)?,
                index_id: index_id.clone(),
                index_t,
            });
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// AdminPublisher — emit after successful allow-equal index publish
// ---------------------------------------------------------------------------

#[async_trait]
impl<N> AdminPublisher for NotifyingNameService<N>
where
    N: AdminPublisher,
{
    async fn publish_index_allow_equal_fenced(
        &self,
        ledger_id: &str,
        basis: WriteBasis,
        index_t: i64,
        index_id: &ContentId,
    ) -> Result<()> {
        self.inner
            .publish_index_allow_equal_fenced(ledger_id, basis, index_t, index_id)
            .await?;
        self.event_bus
            .notify(NameServiceEvent::LedgerIndexPublished {
                ledger_id: LedgerId::parse(ledger_id)?,
                index_id: index_id.clone(),
                index_t,
            });
        Ok(())
    }

    /// Emits nothing: nothing loads a frozen branch.
    async fn clear_frozen_index(&self, ledger_id: &str) -> Result<bool> {
        self.inner.clear_frozen_index(ledger_id).await
    }
}

// ---------------------------------------------------------------------------
// RefLookup — pure delegation
// ---------------------------------------------------------------------------

#[async_trait]
impl<N> RefLookup for NotifyingNameService<N>
where
    N: RefLookup,
{
    async fn get_ref(&self, ledger_id: &str, kind: RefKind) -> Result<Option<RefValue>> {
        self.inner.get_ref(ledger_id, kind).await
    }
}

// ---------------------------------------------------------------------------
// RefPublisher — emit only on successful CAS (Updated)
// ---------------------------------------------------------------------------

#[async_trait]
impl<N> RefPublisher for NotifyingNameService<N>
where
    N: RefPublisher,
{
    async fn compare_and_set_ref_fenced(
        &self,
        ledger_id: &str,
        basis: WriteBasis,
        kind: RefKind,
        expected: Option<&RefValue>,
        new: &RefValue,
    ) -> Result<CasResult> {
        let result = self
            .inner
            .compare_and_set_ref_fenced(ledger_id, basis, kind, expected, new)
            .await?;

        if matches!(result, CasResult::Updated) {
            if let Some(ref cid) = new.id {
                match kind {
                    RefKind::CommitHead => {
                        self.event_bus
                            .notify(NameServiceEvent::LedgerCommitPublished {
                                ledger_id: LedgerId::parse(ledger_id)?,
                                commit_id: cid.clone(),
                                commit_t: new.t,
                            });
                    }
                    RefKind::IndexHead => {
                        self.event_bus
                            .notify(NameServiceEvent::LedgerIndexPublished {
                                ledger_id: LedgerId::parse(ledger_id)?,
                                index_id: cid.clone(),
                                index_t: new.t,
                            });
                    }
                }
            }
        }

        Ok(result)
    }
}

// ---------------------------------------------------------------------------
// GraphSourceLookup — pure delegation
// ---------------------------------------------------------------------------

#[async_trait]
impl<N> GraphSourceLookup for NotifyingNameService<N>
where
    N: GraphSourceLookup,
{
    async fn lookup_graph_source(
        &self,
        graph_source_id: &str,
    ) -> Result<Option<GraphSourceRecord>> {
        self.inner.lookup_graph_source(graph_source_id).await
    }

    async fn lookup_any(&self, resource_id: &str) -> Result<NsLookupResult> {
        self.inner.lookup_any(resource_id).await
    }

    async fn all_graph_source_records(&self) -> Result<Vec<GraphSourceRecord>> {
        self.inner.all_graph_source_records().await
    }
}

// ---------------------------------------------------------------------------
// GraphSourcePublisher — emit after successful writes
// ---------------------------------------------------------------------------

#[async_trait]
impl<N> GraphSourcePublisher for NotifyingNameService<N>
where
    N: GraphSourcePublisher,
{
    async fn publish_graph_source(
        &self,
        name: &str,
        branch: &str,
        source_type: GraphSourceType,
        config: &str,
        dependencies: &[String],
    ) -> Result<()> {
        let graph_source_id = LedgerId::from_parts(name, branch)?;
        let canonical_deps = dependencies
            .iter()
            .map(|d| LedgerId::parse(d))
            .collect::<std::result::Result<Vec<_>, _>>()?;
        self.inner
            .publish_graph_source(name, branch, source_type.clone(), config, dependencies)
            .await?;
        self.event_bus
            .notify(NameServiceEvent::GraphSourceConfigPublished {
                graph_source_id,
                source_type,
                dependencies: canonical_deps,
            });
        Ok(())
    }

    async fn publish_graph_source_index(
        &self,
        name: &str,
        branch: &str,
        index_id: &ContentId,
        index_t: i64,
        sources: &[(String, u64)],
    ) -> Result<()> {
        self.inner
            .publish_graph_source_index(name, branch, index_id, index_t, sources)
            .await?;
        let graph_source_id = LedgerId::from_parts(name, branch)?;
        self.event_bus
            .notify(NameServiceEvent::GraphSourceIndexPublished {
                graph_source_id,
                index_id: index_id.clone(),
                index_t,
            });
        Ok(())
    }

    async fn retract_graph_source(&self, name: &str, branch: &str) -> Result<()> {
        self.inner.retract_graph_source(name, branch).await?;
        let graph_source_id = LedgerId::from_parts(name, branch)?;
        self.event_bus
            .notify(NameServiceEvent::GraphSourceRetracted { graph_source_id });
        Ok(())
    }

    /// Emits nothing: the source is retracted, and publishing it again
    /// announces it.
    async fn reset_graph_source_index(&self, name: &str, branch: &str) -> Result<()> {
        self.inner.reset_graph_source_index(name, branch).await
    }

    async fn publish_graph_source_index_allow_equal(
        &self,
        name: &str,
        branch: &str,
        index_id: &ContentId,
        index_t: i64,
        sources: &[(String, u64)],
    ) -> Result<()> {
        self.inner
            .publish_graph_source_index_allow_equal(name, branch, index_id, index_t, sources)
            .await?;
        let graph_source_id = LedgerId::from_parts(name, branch)?;
        self.event_bus
            .notify(NameServiceEvent::GraphSourceIndexPublished {
                graph_source_id,
                index_id: index_id.clone(),
                index_t,
            });
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// StatusLookup — pure delegation
// ---------------------------------------------------------------------------

#[async_trait]
impl<N> StatusLookup for NotifyingNameService<N>
where
    N: StatusLookup,
{
    async fn get_status(&self, ledger_id: &str) -> Result<Option<StatusValue>> {
        self.inner.get_status(ledger_id).await
    }
}

// ---------------------------------------------------------------------------
// StatusPublisher — pure delegation (no events)
// ---------------------------------------------------------------------------

#[async_trait]
impl<N> StatusPublisher for NotifyingNameService<N>
where
    N: StatusPublisher,
{
    async fn push_status_fenced(
        &self,
        ledger_id: &str,
        fence: Option<Fence>,
        expected: Option<&StatusValue>,
        new: &StatusValue,
    ) -> Result<StatusCasResult> {
        self.inner
            .push_status_fenced(ledger_id, fence, expected, new)
            .await
    }
}

// ---------------------------------------------------------------------------
// ConfigLookup — pure delegation
// ---------------------------------------------------------------------------

#[async_trait]
impl<N> ConfigLookup for NotifyingNameService<N>
where
    N: ConfigLookup,
{
    async fn get_config(&self, ledger_id: &str) -> Result<Option<ConfigValue>> {
        self.inner.get_config(ledger_id).await
    }
}

#[async_trait]
impl<N> crate::ReasoningIndexesLookup for NotifyingNameService<N>
where
    N: crate::ReasoningIndexesLookup,
{
    async fn get_reasoning_indexes(
        &self,
        ledger_id: &str,
    ) -> Result<Option<crate::ReasoningIndexes>> {
        self.inner.get_reasoning_indexes(ledger_id).await
    }
}

#[async_trait]
impl<N> crate::ReasoningIndexesPublisher for NotifyingNameService<N>
where
    N: crate::ReasoningIndexesPublisher,
{
    async fn push_reasoning_indexes_fenced(
        &self,
        ledger_id: &str,
        fence: Option<Fence>,
        expected_v: i64,
        new: &crate::ReasoningIndexes,
    ) -> Result<crate::ReasoningIndexesCasResult> {
        self.inner
            .push_reasoning_indexes_fenced(ledger_id, fence, expected_v, new)
            .await
    }

    fn max_reasoning_indexes_bytes(&self) -> Option<usize> {
        self.inner.max_reasoning_indexes_bytes()
    }
}

// ---------------------------------------------------------------------------
// ConfigPublisher — notify after a successful CAS
// ---------------------------------------------------------------------------

#[async_trait]
impl<N> ConfigPublisher for NotifyingNameService<N>
where
    N: ConfigPublisher,
{
    async fn push_config_fenced(
        &self,
        ledger_id: &str,
        fence: Option<Fence>,
        expected: Option<&ConfigValue>,
        new: &ConfigValue,
    ) -> Result<ConfigCasResult> {
        let result = self
            .inner
            .push_config_fenced(ledger_id, fence, expected, new)
            .await?;
        if matches!(result, ConfigCasResult::Updated) {
            self.event_bus
                .notify(NameServiceEvent::LedgerConfigPublished {
                    ledger_id: fluree_db_core::LedgerId::parse(ledger_id)?,
                    config_version: new.v,
                });
        }
        Ok(result)
    }
}

#[async_trait]
impl<N> crate::LedgerRegistry for NotifyingNameService<N>
where
    N: crate::LedgerRegistry,
{
    async fn get_binding(
        &self,
        name: &str,
    ) -> Result<Option<crate::Versioned<crate::NameBinding>>> {
        self.inner.get_binding(name).await
    }

    /// Announces each branch the new binding shows that the one it replaced
    /// did not, as the write confirming a branch's create does. When the
    /// replaced binding cannot be read as it was, every branch shown is
    /// announced.
    async fn cas_binding(
        &self,
        name: &str,
        expected: Option<u64>,
        new: Option<&crate::NameBinding>,
    ) -> Result<crate::RegistryCas<crate::NameBinding>> {
        let before = match new {
            Some(binding) if binding.is_active() => self
                .inner
                .get_binding(name)
                .await
                .ok()
                .flatten()
                .filter(|v| Some(v.version) == expected)
                .map(|v| v.value),
            _ => None,
        };
        let result = self.inner.cas_binding(name, expected, new).await?;
        if let (crate::RegistryCas::Updated { .. }, Some(binding)) = (&result, new) {
            for listing in &binding.branches {
                if !binding.shows(&listing.branch) {
                    continue;
                }
                let shown_before = before.as_ref().is_some_and(|b| {
                    b.instance == binding.instance
                        && b.shows(&listing.branch)
                        && b.fence_of(&listing.branch) == Some(listing.fence)
                });
                if shown_before {
                    continue;
                }
                if let Ok(ledger_id) = LedgerId::from_parts(name, &listing.branch) {
                    self.event_bus.notify(NameServiceEvent::LedgerCreated {
                        ledger_id,
                        instance: binding.instance.clone(),
                    });
                }
            }
        }
        Ok(result)
    }

    async fn list_bindings(&self) -> Result<Vec<(String, crate::Versioned<crate::NameBinding>)>> {
        self.inner.list_bindings().await
    }

    async fn get_dropped(
        &self,
        instance: &fluree_db_core::InstanceId,
    ) -> Result<Option<crate::Versioned<crate::DroppedLedger>>> {
        self.inner.get_dropped(instance).await
    }

    async fn cas_dropped(
        &self,
        instance: &fluree_db_core::InstanceId,
        expected: Option<u64>,
        new: Option<&crate::DroppedLedger>,
    ) -> Result<crate::RegistryCas<crate::DroppedLedger>> {
        self.inner.cas_dropped(instance, expected, new).await
    }

    async fn list_dropped(&self) -> Result<Vec<crate::Versioned<crate::DroppedLedger>>> {
        self.inner.list_dropped().await
    }

    fn max_dropped_entry_bytes(&self) -> Option<usize> {
        self.inner.max_dropped_entry_bytes()
    }
}

#[async_trait]
impl<N> crate::BranchRecordStore for NotifyingNameService<N>
where
    N: crate::BranchRecordStore + crate::LedgerRegistry,
{
    async fn raw_record(&self, ledger_id: &str) -> Result<Option<NsRecord>> {
        self.inner.raw_record(ledger_id).await
    }

    async fn all_raw_records(&self) -> Result<Vec<NsRecord>> {
        self.inner.all_raw_records().await
    }

    /// Announces the branch when its binding already shows it, as when a
    /// mirrored copy of a branch is inserted.
    async fn insert_record(&self, record: &NsRecord) -> Result<Option<NsRecord>> {
        let existing = self.inner.insert_record(record).await?;
        if existing.is_none() {
            if let Some(binding) = self.listing_binding(&record.ledger_id, record.fence).await {
                if binding.shows(&record.branch) {
                    self.event_bus.notify(NameServiceEvent::LedgerCreated {
                        ledger_id: record.ledger_id.clone(),
                        instance: binding.instance,
                    });
                }
            }
        }
        Ok(existing)
    }

    async fn adopt_record(
        &self,
        ledger_id: &str,
        fence: crate::Fence,
    ) -> Result<crate::FenceOutcome> {
        self.inner.adopt_record(ledger_id, fence).await
    }

    async fn freeze_record(
        &self,
        ledger_id: &str,
        fence: crate::Fence,
    ) -> Result<crate::FenceOutcome> {
        let outcome = self.inner.freeze_record(ledger_id, fence).await?;
        if outcome == crate::FenceOutcome::Applied {
            // A branch drop freezes the branch first, and one with children
            // deletes nothing until its last child goes, so the drop is
            // announced here. A ledger drop announces as it deletes.
            let id = LedgerId::parse_persisted(ledger_id)?;
            if let Some(binding) = self
                .listing_binding(&id, Some(fence))
                .await
                .filter(|b| b.is_active() && b.listing(id.branch()).is_some_and(|l| l.dropped))
            {
                self.event_bus.notify(NameServiceEvent::LedgerRetracted {
                    ledger_id: id,
                    instance: Some(binding.instance),
                });
            }
        }
        Ok(outcome)
    }

    async fn thaw_record(
        &self,
        ledger_id: &str,
        fence: crate::Fence,
    ) -> Result<crate::FenceOutcome> {
        self.inner.thaw_record(ledger_id, fence).await
    }

    async fn delete_record(
        &self,
        ledger_id: &str,
        fence: crate::Fence,
    ) -> Result<crate::FenceOutcome> {
        let id = LedgerId::parse_persisted(ledger_id)?;
        // A drop deletes records while its binding still lists them, which
        // names the ledger they belonged to.
        let instance = self
            .listing_binding(&id, Some(fence))
            .await
            .map(|b| b.instance);
        let outcome = self.inner.delete_record(ledger_id, fence).await?;
        if outcome == crate::FenceOutcome::Applied {
            self.event_bus.notify(NameServiceEvent::LedgerRetracted {
                ledger_id: id,
                instance,
            });
        }
        Ok(outcome)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{lifecycle, memory::MemoryNameService, SubscriptionScope};
    use fluree_db_core::{InstanceId, LedgerName};

    #[tokio::test]
    async fn successful_config_updates_publish_the_atomic_record_revision() {
        let bus = Arc::new(LedgerEventBus::new(8));
        let ns = NotifyingNameService::new(MemoryNameService::new(), bus.clone());
        let id = LedgerId::parse("config:main").unwrap();
        let record = lifecycle::create_ledger(&ns, &id).await.unwrap();
        let mut sub = bus.subscribe(SubscriptionScope::all());
        let prior = ns.get_config(id.as_str()).await.unwrap().unwrap();
        let next = ConfigValue::new(prior.v + 1, Some(crate::ConfigPayload::new()));
        assert_eq!(
            ns.push_config_fenced(id.as_str(), record.fence, Some(&prior), &next)
                .await
                .unwrap(),
            ConfigCasResult::Updated
        );
        assert_eq!(
            ns.lookup(id.as_str())
                .await
                .unwrap()
                .unwrap()
                .config_version,
            Some(next.v)
        );
        assert_eq!(
            drain(&mut sub),
            vec![NameServiceEvent::LedgerConfigPublished {
                ledger_id: id.clone(),
                config_version: next.v
            }]
        );
        assert!(matches!(
            ns.push_config_fenced(id.as_str(), record.fence, Some(&prior), &next)
                .await
                .unwrap(),
            ConfigCasResult::Conflict { .. }
        ));
        assert!(drain(&mut sub).is_empty());
    }

    fn drain(sub: &mut Subscription) -> Vec<NameServiceEvent> {
        std::iter::from_fn(|| sub.receiver.try_recv().ok()).collect()
    }

    fn created(ledger_id: &str, instance: &InstanceId) -> NameServiceEvent {
        NameServiceEvent::LedgerCreated {
            ledger_id: LedgerId::parse(ledger_id).unwrap(),
            instance: instance.clone(),
        }
    }

    fn retracted(ledger_id: &str, instance: &InstanceId) -> NameServiceEvent {
        NameServiceEvent::LedgerRetracted {
            ledger_id: LedgerId::parse(ledger_id).unwrap(),
            instance: Some(instance.clone()),
        }
    }

    /// Creates, branches, drops and restores announce the branches they
    /// show or remove, each naming the ledger it belongs to.
    #[tokio::test]
    async fn lifecycle_events_name_the_instance() {
        let bus = Arc::new(LedgerEventBus::new(64));
        let ns = NotifyingNameService::new(MemoryNameService::new(), Arc::clone(&bus));
        let mut sub = bus.subscribe(SubscriptionScope::all());
        let name = LedgerName::parse("mydb").unwrap();
        let main_id = LedgerId::parse("mydb:main").unwrap();

        let main = lifecycle::create_ledger(&ns, &main_id).await.unwrap();
        let instance = main.instance().unwrap();
        assert_eq!(drain(&mut sub), vec![created("mydb:main", &instance)]);

        lifecycle::create_branch(&ns, &name, "dev", "main", None)
            .await
            .unwrap();
        let events = drain(&mut sub);
        assert!(!events.is_empty());
        assert!(events.iter().all(|e| *e == created("mydb:dev", &instance)));

        lifecycle::drop_ledger(&ns, &name, false).await.unwrap();
        let events = drain(&mut sub);
        assert_eq!(events.len(), 2, "{events:?}");
        assert!(events.contains(&retracted("mydb:main", &instance)));
        assert!(events.contains(&retracted("mydb:dev", &instance)));

        lifecycle::restore_dropped(&ns, &instance).await.unwrap();
        let events = drain(&mut sub);
        assert!(events.contains(&created("mydb:main", &instance)));
        assert!(events.contains(&created("mydb:dev", &instance)));
        assert!(events
            .iter()
            .all(|e| matches!(e, NameServiceEvent::LedgerCreated { .. })));

        // A ledger created under the name later is another instance.
        lifecycle::drop_ledger(&ns, &name, true).await.unwrap();
        drain(&mut sub);
        let again = lifecycle::create_ledger(&ns, &main_id).await.unwrap();
        let next = again.instance().unwrap();
        assert_ne!(next, instance);
        assert_eq!(drain(&mut sub), vec![created("mydb:main", &next)]);
    }

    /// A branch drop deferred for its children announces the drop, though
    /// it deletes nothing yet.
    #[tokio::test]
    async fn a_deferred_branch_drop_is_announced() {
        let bus = Arc::new(LedgerEventBus::new(64));
        let ns = NotifyingNameService::new(MemoryNameService::new(), Arc::clone(&bus));
        let name = LedgerName::parse("mydb").unwrap();
        let main = lifecycle::create_ledger(&ns, &LedgerId::parse("mydb:main").unwrap())
            .await
            .unwrap();
        let instance = main.instance().unwrap();
        lifecycle::create_branch(&ns, &name, "dev", "main", None)
            .await
            .unwrap();
        lifecycle::create_branch(&ns, &name, "feature", "dev", None)
            .await
            .unwrap();
        let mut sub = bus.subscribe(SubscriptionScope::all());

        let begun = lifecycle::begin_drop_branch(&ns, &name, "dev")
            .await
            .unwrap();
        assert!(matches!(
            begun,
            lifecycle::BranchDrop::Deferred { already: false }
        ));
        assert_eq!(drain(&mut sub), vec![retracted("mydb:dev", &instance)]);
    }

    /// A reset moves the head and the index together; subscribers (query
    /// peers among them) hear of it as a commit and re-read the record.
    #[tokio::test]
    async fn a_reset_is_announced_as_a_commit() {
        use crate::testing::CurrentFence as _;
        use fluree_db_core::ContentKind;
        let bus = Arc::new(LedgerEventBus::new(16));
        let ns = NotifyingNameService::new(MemoryNameService::new(), Arc::clone(&bus));
        let id = LedgerId::parse("reset:main").unwrap();
        lifecycle::create_ledger(&ns, &id).await.expect("create");
        let mut sub = bus.subscribe(SubscriptionScope::all());
        let head = ContentId::new(ContentKind::Commit, b"rebased-head");
        ns.reset_head(
            id.as_str(),
            NsRecordSnapshot {
                commit_head_id: Some(head.clone()),
                commit_t: 2,
                index_head_id: None,
                index_t: 0,
            },
        )
        .await
        .expect("reset");
        assert_eq!(
            drain(&mut sub),
            vec![NameServiceEvent::LedgerCommitPublished {
                ledger_id: id,
                commit_id: head,
                commit_t: 2,
            }]
        );
    }
}
