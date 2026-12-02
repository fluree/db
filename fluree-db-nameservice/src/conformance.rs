//! Lifecycle conformance cases every nameservice backend must pass.
//!
//! Each case takes a fresh, empty backend. Invoke
//! [`lifecycle_conformance_tests!`](crate::lifecycle_conformance_tests) in a
//! backend's test module to run them all against it.

use crate::binding::{
    BindingState, BranchRecordStore, DroppedLedger, DroppedState, Fence, FenceOutcome,
    LedgerRegistry, NameBinding, RegistryCas, Versioned,
};
use crate::lifecycle::{self, BranchDrop, LifecycleStore};
use crate::WriteBasis;
use crate::{NameServiceError, NsRecord, Result};
use async_trait::async_trait;
use fluree_db_core::{InstanceId, LedgerId, LedgerName, StorageRoot};
use futures::future::BoxFuture;

fn id(s: &str) -> LedgerId {
    LedgerId::parse(s).unwrap()
}

fn name(s: &str) -> LedgerName {
    LedgerName::parse(s).unwrap()
}

fn assert_exists(err: NameServiceError) {
    assert!(
        matches!(err, NameServiceError::LedgerAlreadyExists(_)),
        "expected LedgerAlreadyExists, got {err}"
    );
}

fn assert_conflict(err: NameServiceError) {
    assert!(
        matches!(err, NameServiceError::Conflict(_)),
        "expected Conflict, got {err}"
    );
}

/// The child count readers see on `ledger_id`'s record.
/// The branches of `ledger` a listing shows, retracted ones left out, as
/// `Fluree::list_branches` filters `branch_records`.
async fn live_branches<S: crate::NameServiceLookup>(store: &S, ledger: &str) -> Vec<NsRecord> {
    let mut records = store.branch_records(ledger).await.unwrap();
    records.retain(|r| !r.retracted);
    records
}

async fn children<S: crate::NameServiceLookup>(store: &S, ledger_id: &str) -> u32 {
    store.lookup(ledger_id).await.unwrap().unwrap().branches
}

/// `inner`, which runs `interlude` against it once, just before the first
/// record insert: an operation paused there while someone else acts.
struct PausedBeforeInsert<'a, S> {
    inner: &'a S,
    interlude: parking_lot::Mutex<Option<BoxFuture<'a, ()>>>,
}

impl<'a, S> PausedBeforeInsert<'a, S> {
    fn new(inner: &'a S, interlude: impl std::future::Future<Output = ()> + Send + 'a) -> Self {
        Self {
            inner,
            interlude: parking_lot::Mutex::new(Some(Box::pin(interlude))),
        }
    }
}

impl<S> std::fmt::Debug for PausedBeforeInsert<'_, S> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("PausedBeforeInsert")
    }
}

#[async_trait]
impl<S: LifecycleStore> crate::ReasoningIndexesLookup for PausedBeforeInsert<'_, S> {
    async fn get_reasoning_indexes(
        &self,
        ledger_id: &str,
    ) -> Result<Option<crate::ReasoningIndexes>> {
        self.inner.get_reasoning_indexes(ledger_id).await
    }
}

#[async_trait]
impl<S: LifecycleStore> crate::ReasoningIndexesPublisher for PausedBeforeInsert<'_, S> {
    async fn push_reasoning_indexes_fenced(
        &self,
        ledger_id: &str,
        fence: Option<crate::Fence>,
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

#[async_trait]
impl<S: LifecycleStore> LedgerRegistry for PausedBeforeInsert<'_, S> {
    async fn get_binding(&self, name: &str) -> Result<Option<Versioned<NameBinding>>> {
        self.inner.get_binding(name).await
    }

    async fn cas_binding(
        &self,
        name: &str,
        expected: Option<u64>,
        new: Option<&NameBinding>,
    ) -> Result<RegistryCas<NameBinding>> {
        self.inner.cas_binding(name, expected, new).await
    }

    async fn list_bindings(&self) -> Result<Vec<(String, Versioned<NameBinding>)>> {
        self.inner.list_bindings().await
    }

    async fn get_dropped(&self, instance: &InstanceId) -> Result<Option<Versioned<DroppedLedger>>> {
        self.inner.get_dropped(instance).await
    }

    async fn cas_dropped(
        &self,
        instance: &InstanceId,
        expected: Option<u64>,
        new: Option<&DroppedLedger>,
    ) -> Result<RegistryCas<DroppedLedger>> {
        self.inner.cas_dropped(instance, expected, new).await
    }

    async fn list_dropped(&self) -> Result<Vec<Versioned<DroppedLedger>>> {
        self.inner.list_dropped().await
    }

    fn max_dropped_entry_bytes(&self) -> Option<usize> {
        self.inner.max_dropped_entry_bytes()
    }
}

#[async_trait]
impl<S: LifecycleStore> BranchRecordStore for PausedBeforeInsert<'_, S> {
    async fn raw_record(&self, ledger_id: &str) -> Result<Option<NsRecord>> {
        self.inner.raw_record(ledger_id).await
    }

    async fn all_raw_records(&self) -> Result<Vec<NsRecord>> {
        self.inner.all_raw_records().await
    }

    async fn insert_record(&self, record: &NsRecord) -> Result<Option<NsRecord>> {
        let interlude = self.interlude.lock().take();
        if let Some(interlude) = interlude {
            interlude.await;
        }
        self.inner.insert_record(record).await
    }

    async fn adopt_record(&self, ledger_id: &str, fence: Fence) -> Result<FenceOutcome> {
        self.inner.adopt_record(ledger_id, fence).await
    }

    async fn freeze_record(&self, ledger_id: &str, fence: Fence) -> Result<FenceOutcome> {
        self.inner.freeze_record(ledger_id, fence).await
    }

    async fn thaw_record(&self, ledger_id: &str, fence: Fence) -> Result<FenceOutcome> {
        self.inner.thaw_record(ledger_id, fence).await
    }

    async fn delete_record(&self, ledger_id: &str, fence: Fence) -> Result<FenceOutcome> {
        self.inner.delete_record(ledger_id, fence).await
    }
}

#[async_trait]
impl<S: LifecycleStore> crate::ConfigLookup for PausedBeforeInsert<'_, S> {
    async fn get_config(&self, ledger_id: &str) -> Result<Option<crate::ConfigValue>> {
        self.inner.get_config(ledger_id).await
    }
}

#[async_trait]
impl<S: LifecycleStore> crate::ConfigPublisher for PausedBeforeInsert<'_, S> {
    async fn push_config_fenced(
        &self,
        ledger_id: &str,
        fence: Option<Fence>,
        expected: Option<&crate::ConfigValue>,
        new: &crate::ConfigValue,
    ) -> Result<crate::ConfigCasResult> {
        self.inner
            .push_config_fenced(ledger_id, fence, expected, new)
            .await
    }
}

/// A create claims the name under a fresh instance root, and a second create
/// of the name is refused.
pub async fn create_claims_the_name<S: LifecycleStore>(store: &S) {
    let record = lifecycle::create_ledger(store, &id("mydb:main"))
        .await
        .unwrap();
    let binding = store.get_binding("mydb").await.unwrap().unwrap().value;
    assert_eq!(binding.state, BindingState::Active);
    assert_eq!(binding.root_branch, "main");
    assert_eq!(
        record.storage_root.as_ref().and_then(StorageRoot::instance),
        Some(binding.instance.clone())
    );
    assert_eq!(record.fence, binding.fence_of("main"));
    assert_eq!(
        store.raw_record("mydb:main").await.unwrap().unwrap().fence,
        record.fence
    );

    assert_exists(
        lifecycle::create_ledger(store, &id("mydb:main"))
            .await
            .unwrap_err(),
    );
    assert_exists(
        lifecycle::create_ledger(store, &id("mydb:other"))
            .await
            .unwrap_err(),
    );
}

/// A soft drop frees the name at once; the next create gets a new instance,
/// root and fence, and the dropped ledger waits in the registry.
pub async fn drop_frees_the_name<S: LifecycleStore>(store: &S) {
    let first = lifecycle::create_ledger(store, &id("mydb")).await.unwrap();
    let dropped = lifecycle::drop_ledger(store, &name("mydb"), false)
        .await
        .unwrap()
        .expect("dropped");
    assert!(!dropped.hard);
    assert!(store.get_binding("mydb").await.unwrap().is_none());
    assert!(store.raw_record("mydb:main").await.unwrap().is_none());

    let entry = store
        .get_dropped(&dropped.instance)
        .await
        .unwrap()
        .unwrap()
        .value;
    assert_eq!(entry.state, DroppedState::Dropped);
    assert_eq!(entry.name, "mydb");
    assert_eq!(Some(&entry.root), first.storage_root.as_ref());
    assert_eq!(entry.branches.len(), 1);
    assert!(entry.branches[0].frozen);

    let second = lifecycle::create_ledger(store, &id("mydb")).await.unwrap();
    assert_ne!(second.storage_root, first.storage_root);
    assert_ne!(second.fence, first.fence);

    assert!(lifecycle::drop_ledger(store, &name("absent"), false)
        .await
        .unwrap()
        .is_none());
}

/// Restore brings a dropped ledger back under its name and root, with a fresh
/// fence on every branch, and forgets the registry entry.
pub async fn restore_reinstates_under_fresh_fences<S: LifecycleStore>(store: &S) {
    let created = lifecycle::create_ledger(store, &id("mydb")).await.unwrap();
    lifecycle::create_branch(store, &name("mydb"), "dev", "main", None)
        .await
        .unwrap();
    let dropped = lifecycle::drop_ledger(store, &name("mydb"), false)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(dropped.entry.branches.len(), 2);

    let restored = lifecycle::restore_dropped(store, &dropped.instance)
        .await
        .unwrap();
    assert_eq!(restored.len(), 2);
    let binding = store.get_binding("mydb").await.unwrap().unwrap().value;
    assert_eq!(binding.state, BindingState::Active);
    assert_eq!(binding.instance, dropped.instance);
    assert_eq!(Some(&binding.root), created.storage_root.as_ref());
    for record in &restored {
        assert!(!record.frozen);
        assert_eq!(record.fence, binding.fence_of(&record.branch));
    }
    assert_ne!(binding.fence_of("main"), created.fence);
    assert!(store
        .get_dropped(&dropped.instance)
        .await
        .unwrap()
        .is_none());
}

/// Write a config holding `marker` to `ledger_id`'s branch, with a field
/// no reader knows.
async fn set_config<S: LifecycleStore>(
    store: &S,
    ledger_id: &str,
    marker: i64,
) -> crate::ConfigValue {
    let fence = store.raw_record(ledger_id).await.unwrap().unwrap().fence;
    let mut payload = crate::ConfigPayload::new();
    payload.extra.insert(
        "retention".into(),
        serde_json::json!({"journal": {"generation": marker}}),
    );
    payload
        .extra
        .insert("future".into(), serde_json::json!([marker]));
    let config = crate::ConfigValue::new(marker, Some(payload));
    let current = store.get_config(ledger_id).await.unwrap();
    let pushed = store
        .push_config_fenced(ledger_id, fence, current.as_ref(), &config)
        .await
        .unwrap();
    assert!(matches!(pushed, crate::ConfigCasResult::Updated));
    config
}

/// A soft drop keeps each branch's config, unknown fields included, and a
/// restore reinstates it under the branch's fresh fence before the ledger
/// is visible.
pub async fn restore_keeps_branch_configs<S: LifecycleStore>(store: &S) {
    lifecycle::create_ledger(store, &id("mydb")).await.unwrap();
    for branch in ["dev", "bare"] {
        lifecycle::create_branch(store, &name("mydb"), branch, "main", None)
            .await
            .unwrap();
    }
    let mut configs = std::collections::BTreeMap::new();
    for (branch, marker) in [("main", 1), ("dev", 2)] {
        let config = set_config(store, &format!("mydb:{branch}"), marker).await;
        configs.insert(branch.to_string(), config);
    }
    let dropped = lifecycle::drop_ledger(store, &name("mydb"), false)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(dropped.entry.configs.as_ref(), Some(&configs));

    let expected = &configs;
    lifecycle::restore_dropped_with(store, &dropped.instance, |_, records| async move {
        let binding = store.get_binding("mydb").await?.unwrap().value;
        assert_eq!(binding.state, BindingState::Restoring);
        for record in &records {
            let config = store.get_config(record.ledger_id.as_ref()).await?;
            match expected.get(&record.branch) {
                Some(kept) => assert_eq!(config.as_ref(), Some(kept)),
                None => assert!(config.is_none_or(|c| c.payload.is_none())),
            }
        }
        Ok(())
    })
    .await
    .unwrap();
    for (branch, config) in &configs {
        let restored = store.get_config(&format!("mydb:{branch}")).await.unwrap();
        assert_eq!(restored.as_ref(), Some(config));
    }
}

/// A restore stopped once its configs are in shows no branch, and resuming
/// it finishes with the configs in place: no branch is ever visible without
/// its config.
pub async fn an_interrupted_restore_shows_no_branch_without_its_config<
    S: LifecycleStore + crate::NameServiceLookup,
>(
    store: &S,
) {
    lifecycle::create_ledger(store, &id("mydb")).await.unwrap();
    let config = set_config(store, "mydb:main", 4).await;
    let dropped = lifecycle::drop_ledger(store, &name("mydb"), false)
        .await
        .unwrap()
        .unwrap();

    let stopped = lifecycle::restore_dropped_with(store, &dropped.instance, |_, _| async {
        Err(NameServiceError::storage("stopped"))
    })
    .await;
    assert!(stopped.is_err());
    assert!(store.lookup("mydb:main").await.unwrap().is_none());

    lifecycle::resume_restore(store, &dropped.instance)
        .await
        .unwrap()
        .expect("resumed");
    assert!(store.lookup("mydb:main").await.unwrap().is_some());
    let restored = store.get_config("mydb:main").await.unwrap();
    assert_eq!(restored.as_ref(), Some(&config));
}

/// An entry from before drops captured configs restores with none: its
/// branches come back with no config, not a refusal.
pub async fn an_entry_without_configs_restores_with_none<S: LifecycleStore>(store: &S) {
    lifecycle::create_ledger(store, &id("mydb")).await.unwrap();
    set_config(store, "mydb:main", 5).await;
    let dropped = lifecycle::drop_ledger(store, &name("mydb"), false)
        .await
        .unwrap()
        .unwrap();
    let held = store.get_dropped(&dropped.instance).await.unwrap().unwrap();
    let legacy = DroppedLedger {
        configs: None,
        ..held.value
    };
    let written = store
        .cas_dropped(&dropped.instance, Some(held.version), Some(&legacy))
        .await
        .unwrap();
    assert!(matches!(written, RegistryCas::Updated { .. }));

    lifecycle::restore_dropped(store, &dropped.instance)
        .await
        .unwrap();
    let restored = store.get_config("mydb:main").await.unwrap();
    assert!(restored.is_none_or(|c| c.payload.is_none()));
}

/// Thawing a frozen record admits its writes again, and only under its
/// fence.
pub async fn a_thawed_record_takes_writes_again<S: LifecycleStore>(store: &S) {
    let created = lifecycle::create_ledger(store, &id("mydb")).await.unwrap();
    let fence = created.fence.unwrap();
    assert_eq!(
        store.freeze_record("mydb:main", fence).await.unwrap(),
        FenceOutcome::Applied
    );
    assert!(store.raw_record("mydb:main").await.unwrap().unwrap().frozen);
    assert_eq!(
        store
            .thaw_record("mydb:main", Fence::generate())
            .await
            .unwrap(),
        FenceOutcome::Mismatch
    );
    assert_eq!(
        store.thaw_record("mydb:other", fence).await.unwrap(),
        FenceOutcome::Missing
    );
    assert_eq!(
        store.thaw_record("mydb:main", fence).await.unwrap(),
        FenceOutcome::Applied
    );
    assert!(!store.raw_record("mydb:main").await.unwrap().unwrap().frozen);
    set_config(store, "mydb:main", 6).await;
}

/// Restoring into a name another ledger now holds is refused, and the dropped
/// ledger stays restorable.
pub async fn restore_into_a_taken_name_is_refused<S: LifecycleStore>(store: &S) {
    lifecycle::create_ledger(store, &id("mydb")).await.unwrap();
    let dropped = lifecycle::drop_ledger(store, &name("mydb"), false)
        .await
        .unwrap()
        .unwrap();
    let replacement = lifecycle::create_ledger(store, &id("mydb")).await.unwrap();

    assert_exists(
        lifecycle::restore_dropped(store, &dropped.instance)
            .await
            .unwrap_err(),
    );
    let entry = store
        .get_dropped(&dropped.instance)
        .await
        .unwrap()
        .unwrap()
        .value;
    assert_eq!(entry.state, DroppedState::Dropped);
    assert_eq!(
        store.raw_record("mydb:main").await.unwrap().unwrap().fence,
        replacement.fence,
        "the replacement ledger is untouched"
    );
}

/// A restore that finds a record from before name bindings at one of its
/// keys, as a process from an older release still writing would leave,
/// cannot finish. It is undone, so it does not hold the name with nothing
/// able to finish, drop or purge it: the name is free, the records it put
/// back are gone, and the dropped ledger can be restored or purged.
pub async fn a_restore_an_older_records_blocks_is_undone<S: LifecycleStore>(store: &S) {
    lifecycle::create_ledger(store, &id("mydb")).await.unwrap();
    lifecycle::create_branch(store, &name("mydb"), "dev", "main", None)
        .await
        .unwrap();
    let dropped = lifecycle::drop_ledger(store, &name("mydb"), false)
        .await
        .unwrap()
        .unwrap();
    assert!(store
        .insert_record(&NsRecord::new(id("mydb:dev")))
        .await
        .unwrap()
        .is_none());

    assert_exists(
        lifecycle::restore_dropped(store, &dropped.instance)
            .await
            .unwrap_err(),
    );
    assert!(store.get_binding("mydb").await.unwrap().is_none());
    assert!(
        store.raw_record("mydb:main").await.unwrap().is_none(),
        "the record the restore put back is gone"
    );
    let entry = store.get_dropped(&dropped.instance).await.unwrap().unwrap();
    assert_eq!(entry.value.state, DroppedState::Dropped);
    lifecycle::begin_purge(store, &dropped.instance)
        .await
        .expect("the dropped ledger can be purged");
}

/// A hard drop leaves a purging entry that restore refuses and
/// `finish_purge` removes.
pub async fn hard_drop_purges<S: LifecycleStore>(store: &S) {
    lifecycle::create_ledger(store, &id("mydb")).await.unwrap();
    let dropped = lifecycle::drop_ledger(store, &name("mydb"), true)
        .await
        .unwrap()
        .unwrap();
    assert!(dropped.hard);
    assert_eq!(dropped.entry.state, DroppedState::Purging);
    assert!(lifecycle::restore_dropped(store, &dropped.instance)
        .await
        .is_err());
    lifecycle::finish_purge(store, &dropped.instance)
        .await
        .unwrap();
    assert!(store
        .get_dropped(&dropped.instance)
        .await
        .unwrap()
        .is_none());
}

/// A soft-dropped ledger can be purged later, and a purge under way blocks
/// restore.
pub async fn soft_dropped_ledger_can_be_purged<S: LifecycleStore>(store: &S) {
    lifecycle::create_ledger(store, &id("mydb")).await.unwrap();
    let dropped = lifecycle::drop_ledger(store, &name("mydb"), false)
        .await
        .unwrap()
        .unwrap();
    let entry = lifecycle::begin_purge(store, &dropped.instance)
        .await
        .unwrap();
    assert_eq!(entry.state, DroppedState::Purging);
    assert!(lifecycle::restore_dropped(store, &dropped.instance)
        .await
        .is_err());
    lifecycle::begin_purge(store, &dropped.instance)
        .await
        .expect("a purge under way resumes");
    lifecycle::finish_purge(store, &dropped.instance)
        .await
        .unwrap();
}

/// Branches are listed in the binding with their own fence, and count
/// against their parent.
pub async fn create_branch_lists_and_counts<S: LifecycleStore + crate::NameServiceLookup>(
    store: &S,
) {
    let main = lifecycle::create_ledger(store, &id("mydb")).await.unwrap();
    let dev = lifecycle::create_branch(store, &name("mydb"), "dev", "main", None)
        .await
        .unwrap();
    let binding = store.get_binding("mydb").await.unwrap().unwrap().value;
    assert_eq!(dev.fence, binding.fence_of("dev"));
    let listing = binding.listing("dev").unwrap();
    assert_eq!(listing.source.as_deref(), Some("main"));
    assert!(!listing.creating);
    assert_ne!(dev.fence, main.fence);
    assert_eq!(dev.source_branch.as_deref(), Some("main"));
    assert_eq!(dev.storage_root, main.storage_root);
    assert_eq!(children(store, "mydb:main").await, 1);

    assert_exists(
        lifecycle::create_branch(store, &name("mydb"), "dev", "main", None)
            .await
            .unwrap_err(),
    );
    assert!(matches!(
        lifecycle::create_branch(store, &name("mydb"), "x", "absent", None)
            .await
            .unwrap_err(),
        NameServiceError::NotFound(_)
    ));
}

/// A confirmed branch listed with no record is a create from before creates
/// were confirmed that did not finish, and creating the branch again takes
/// it over.
pub async fn unfinished_branch_create_is_taken_over<S: LifecycleStore>(store: &S) {
    lifecycle::create_ledger(store, &id("mydb")).await.unwrap();
    let dev = lifecycle::create_branch(store, &name("mydb"), "dev", "main", None)
        .await
        .unwrap();
    // Lose the record, as a crash before the insert would have.
    store
        .delete_record("mydb:dev", dev.fence.unwrap())
        .await
        .unwrap();

    let again = lifecycle::create_branch(store, &name("mydb"), "dev", "main", None)
        .await
        .unwrap();
    assert_ne!(again.fence, dev.fence);
}

/// A record at the key with a fence no binding lists is garbage from a
/// crashed or late writer, and does not block the key.
pub async fn garbage_record_does_not_block_create<S: LifecycleStore>(store: &S) {
    let mut garbage = NsRecord::new(id("mydb:main"));
    garbage.fence = Some(Fence::generate());
    assert!(store.insert_record(&garbage).await.unwrap().is_none());

    let created = lifecycle::create_ledger(store, &id("mydb")).await.unwrap();
    assert_eq!(
        store.raw_record("mydb:main").await.unwrap().unwrap().fence,
        created.fence
    );
}

/// A graph source shares the `name:branch` key space with ledger records.
/// A create under its key never replaces or damages it, and does not leave
/// the name held: the create is refused, or, on a backend that keeps the two
/// apart, succeeds beside it.
pub async fn a_graph_source_keeps_its_key<S: crate::NameServicePublisher>(store: &S) {
    use crate::GraphSourceType;
    let index = fluree_db_core::ContentId::new(fluree_db_core::ContentKind::IndexRoot, b"gs");
    store
        .publish_graph_source("search", "main", GraphSourceType::Bm25, "{}", &[])
        .await
        .unwrap();
    store
        .publish_graph_source_index("search", "main", &index, 5, &[])
        .await
        .unwrap();

    let created = lifecycle::create_ledger(store, &id("search")).await;
    let binding = store.get_binding("search").await.unwrap();
    match created {
        Ok(_) => assert!(binding.is_some_and(|b| b.value.is_active())),
        Err(e) => {
            assert_exists(e);
            assert!(binding.is_none(), "a refused create left {binding:?}");
        }
    }
    let source = store
        .lookup_graph_source("search:main")
        .await
        .unwrap()
        .expect("the graph source is kept");
    assert_eq!((source.index_id, source.index_t), (Some(index), 5));
}

/// A record with no fence predates fencing: it is never deleted to make
/// room.
pub async fn unfenced_record_is_never_deleted<S: LifecycleStore>(store: &S) {
    let legacy = NsRecord::new(id("mydb:main"));
    assert!(store.insert_record(&legacy).await.unwrap().is_none());
    assert_exists(
        lifecycle::create_ledger(store, &id("mydb"))
            .await
            .unwrap_err(),
    );
    assert!(store.raw_record("mydb:main").await.unwrap().is_some());
}

/// A drop interrupted after it claimed the binding resumes to completion.
pub async fn interrupted_drop_resumes<S: LifecycleStore>(store: &S) {
    lifecycle::create_ledger(store, &id("mydb")).await.unwrap();
    let binding = store.get_binding("mydb").await.unwrap().unwrap();
    let dropping = crate::NameBinding {
        state: BindingState::Dropping { hard: false },
        ..binding.value.clone()
    };
    store
        .cas_binding("mydb", Some(binding.version), Some(&dropping))
        .await
        .unwrap();
    assert_exists(
        lifecycle::create_ledger(store, &id("mydb"))
            .await
            .unwrap_err(),
    );

    // Resumed as the soft drop it started as, whatever the retry asks for.
    let dropped = lifecycle::drop_ledger(store, &name("mydb"), true)
        .await
        .unwrap()
        .unwrap();
    assert!(!dropped.hard);
    assert!(store.get_binding("mydb").await.unwrap().is_none());
    assert_eq!(dropped.entry.branches.len(), 1);
}

/// A pending create is invisible and can be abandoned, freeing the name.
pub async fn abandoned_create_frees_the_name<S: LifecycleStore>(store: &S) {
    let pending = lifecycle::begin_create(store, &id("mydb")).await.unwrap();
    assert_eq!(
        store
            .get_binding("mydb")
            .await
            .unwrap()
            .unwrap()
            .value
            .state,
        BindingState::Creating
    );
    assert_exists(
        lifecycle::create_ledger(store, &id("mydb"))
            .await
            .unwrap_err(),
    );
    lifecycle::abandon(store, &pending).await.unwrap();
    assert!(store.get_binding("mydb").await.unwrap().is_none());
    assert!(store.raw_record("mydb:main").await.unwrap().is_none());
    lifecycle::create_ledger(store, &id("mydb")).await.unwrap();
}

/// Writes conditional on a fence refuse any other fence.
pub async fn fenced_record_writes_check_the_fence<S: LifecycleStore>(store: &S) {
    let created = lifecycle::create_ledger(store, &id("mydb")).await.unwrap();
    let fence = created.fence.unwrap();
    let stale = Fence::generate();
    for outcome in [
        store.freeze_record("mydb:main", stale).await.unwrap(),
        store.delete_record("mydb:main", stale).await.unwrap(),
    ] {
        assert_eq!(outcome, FenceOutcome::Mismatch);
    }
    assert_eq!(
        store.freeze_record("mydb:absent", fence).await.unwrap(),
        FenceOutcome::Missing
    );
    assert_eq!(
        store.delete_record("mydb:main", fence).await.unwrap(),
        FenceOutcome::Applied
    );
}

/// A compare-and-swap from a read taken before a drop cannot match the
/// binding of the ledger that reused the name, even though the first
/// binding was deleted in between.
pub async fn stale_binding_version_never_matches_a_reused_name<S: LifecycleStore>(store: &S) {
    lifecycle::create_ledger(store, &id("mydb")).await.unwrap();
    let stale = store.get_binding("mydb").await.unwrap().unwrap();
    lifecycle::drop_ledger(store, &name("mydb"), false)
        .await
        .unwrap();
    lifecycle::create_ledger(store, &id("mydb")).await.unwrap();

    let mut overwrite = stale.value.clone();
    overwrite.branches.clear();
    let outcome = store
        .cas_binding("mydb", Some(stale.version), Some(&overwrite))
        .await
        .unwrap();
    assert!(
        matches!(outcome, crate::RegistryCas::Conflict { .. }),
        "a stale version matched the new binding: {outcome:?}"
    );
}

/// Record listings see neither bindings, registry entries, nor the records a
/// drop deleted.
pub async fn listings_skip_registry_state<S: LifecycleStore + crate::NameServiceLookup>(store: &S) {
    lifecycle::create_ledger(store, &id("gone")).await.unwrap();
    lifecycle::drop_ledger(store, &name("gone"), false)
        .await
        .unwrap();
    lifecycle::create_ledger(store, &id("kept")).await.unwrap();
    lifecycle::create_branch(store, &name("kept"), "dev", "main", None)
        .await
        .unwrap();

    let mut all: Vec<String> = store
        .all_records()
        .await
        .unwrap()
        .into_iter()
        .map(|r| r.ledger_id.to_string())
        .collect();
    all.sort();
    assert_eq!(all, vec!["kept:dev", "kept:main"]);
    assert!(live_branches(store, "gone").await.is_empty());
    assert_eq!(live_branches(store, "kept").await.len(), 2);
    assert!(store.lookup("gone:main").await.unwrap().is_none());
}

/// Dropping a leaf branch hides it at once but keeps its name taken until
/// its storage is gone; then the name is free and the parent's count is back.
pub async fn leaf_branch_drop_frees_the_branch<S: LifecycleStore + crate::NameServiceLookup>(
    store: &S,
) {
    lifecycle::create_ledger(store, &id("mydb")).await.unwrap();
    let dev = lifecycle::create_branch(store, &name("mydb"), "dev", "main", None)
        .await
        .unwrap();
    assert!(matches!(
        lifecycle::begin_drop_branch(store, &name("mydb"), "main")
            .await
            .unwrap_err(),
        NameServiceError::InvalidId(_)
    ));

    let BranchDrop::Purge(record) = lifecycle::begin_drop_branch(store, &name("mydb"), "dev")
        .await
        .unwrap()
    else {
        panic!("a leaf branch is purged at once");
    };
    assert_eq!(record.fence, dev.fence);
    assert_eq!(record.storage_root, dev.storage_root);
    assert!(store.raw_record("mydb:dev").await.unwrap().unwrap().frozen);
    assert!(store.lookup("mydb:dev").await.unwrap().unwrap().retracted);
    assert_eq!(live_branches(store, "mydb").await.len(), 1);
    assert_eq!(
        store.branch_records("mydb").await.unwrap().len(),
        2,
        "a dropped branch still listed is kept for GC"
    );
    assert_exists(
        lifecycle::create_branch(store, &name("mydb"), "dev", "main", None)
            .await
            .unwrap_err(),
    );

    let parent = lifecycle::finish_drop_branch(store, &name("mydb"), &record)
        .await
        .unwrap();
    assert!(parent.is_none(), "main is not dropped");
    assert!(store.raw_record("mydb:dev").await.unwrap().is_none());
    assert!(store.lookup("mydb:dev").await.unwrap().is_none());
    assert_eq!(children(store, "mydb:main").await, 0);
    // Finishing again is a no-op.
    lifecycle::finish_drop_branch(store, &name("mydb"), &record)
        .await
        .unwrap();
    assert_eq!(children(store, "mydb:main").await, 0);

    let again = lifecycle::create_branch(store, &name("mydb"), "dev", "main", None)
        .await
        .unwrap();
    assert_ne!(again.fence, dev.fence);
}

/// A branch with children is frozen but kept, since their history reaches
/// into its data; dropping its last child hands it back for purging.
pub async fn branch_with_children_drop_is_deferred<S: LifecycleStore + crate::NameServiceLookup>(
    store: &S,
) {
    lifecycle::create_ledger(store, &id("mydb")).await.unwrap();
    lifecycle::create_branch(store, &name("mydb"), "dev", "main", None)
        .await
        .unwrap();
    lifecycle::create_branch(store, &name("mydb"), "fx", "dev", None)
        .await
        .unwrap();

    let first = lifecycle::begin_drop_branch(store, &name("mydb"), "dev")
        .await
        .unwrap();
    assert!(matches!(first, BranchDrop::Deferred { already: false }));
    let second = lifecycle::begin_drop_branch(store, &name("mydb"), "dev")
        .await
        .unwrap();
    assert!(matches!(second, BranchDrop::Deferred { already: true }));
    assert!(store.lookup("mydb:dev").await.unwrap().unwrap().retracted);
    assert!(matches!(
        lifecycle::create_branch(store, &name("mydb"), "fy", "dev", None)
            .await
            .unwrap_err(),
        NameServiceError::NotFound(_)
    ));

    let BranchDrop::Purge(fx) = lifecycle::begin_drop_branch(store, &name("mydb"), "fx")
        .await
        .unwrap()
    else {
        panic!("fx is a leaf");
    };
    let dev = lifecycle::finish_drop_branch(store, &name("mydb"), &fx)
        .await
        .unwrap()
        .expect("dev's last child is gone");
    assert_eq!(dev.branch, "dev");
    assert_eq!(dev.storage_root, fx.storage_root);
    assert!(lifecycle::finish_drop_branch(store, &name("mydb"), &dev)
        .await
        .unwrap()
        .is_none());

    let binding = store.get_binding("mydb").await.unwrap().unwrap().value;
    let listed: Vec<&str> = binding.branches.iter().map(|b| b.branch.as_str()).collect();
    assert_eq!(listed, vec!["main"]);
    assert_eq!(children(store, "mydb:main").await, 0);
}

/// A branch whose create has not confirmed it reads as absent, and cannot be
/// dropped or branched from, but keeps its source's data until it is rolled
/// back.
pub async fn a_branch_being_created_reads_as_absent<
    S: LifecycleStore + crate::NameServiceLookup,
>(
    store: &S,
) {
    lifecycle::create_ledger(store, &id("mydb")).await.unwrap();
    lifecycle::create_branch(store, &name("mydb"), "dev", "main", None)
        .await
        .unwrap();
    // A create of fx from dev that stopped after inserting its record.
    let current = store.get_binding("mydb").await.unwrap().unwrap();
    let fence = Fence::generate();
    let mut next = current.value.clone();
    next.branches.push(crate::BranchFence {
        source: Some("dev".into()),
        creating: true,
        ..crate::BranchFence::new("fx", fence)
    });
    store
        .cas_binding("mydb", Some(current.version), Some(&next))
        .await
        .unwrap();
    let mut record = NsRecord::new(id("mydb:fx"));
    record.fence = Some(fence);
    record.source_branch = Some("dev".into());
    assert!(store.insert_record(&record).await.unwrap().is_none());

    assert!(store.lookup("mydb:fx").await.unwrap().is_none());
    assert_eq!(live_branches(store, "mydb").await.len(), 2);
    assert_eq!(children(store, "mydb:dev").await, 0);
    assert!(matches!(
        lifecycle::begin_drop_branch(store, &name("mydb"), "fx")
            .await
            .unwrap_err(),
        NameServiceError::NotFound(_)
    ));
    assert!(matches!(
        lifecycle::create_branch(store, &name("mydb"), "fy", "fx", None)
            .await
            .unwrap_err(),
        NameServiceError::NotFound(_)
    ));

    assert!(matches!(
        lifecycle::begin_drop_branch(store, &name("mydb"), "dev")
            .await
            .unwrap(),
        BranchDrop::Deferred { already: false }
    ));
    assert!(
        lifecycle::rollback_branch_create(store, &name("mydb"), "fx", fence)
            .await
            .unwrap()
    );
    assert!(store.raw_record("mydb:fx").await.unwrap().is_none());
    let dev_fence = store
        .get_binding("mydb")
        .await
        .unwrap()
        .unwrap()
        .value
        .fence_of("dev")
        .unwrap();
    assert!(matches!(
        lifecycle::resume_drop_branch(store, &name("mydb"), "dev", dev_fence)
            .await
            .unwrap(),
        Some(BranchDrop::Purge(_))
    ));
}

/// A branch create paused before inserting its record, and taken over
/// meanwhile, fails; its source counts the branch once, and frees once the
/// branch goes.
pub async fn a_taken_over_branch_create_counts_once<
    S: LifecycleStore + crate::NameServiceLookup,
>(
    store: &S,
) {
    lifecycle::create_ledger(store, &id("mydb")).await.unwrap();
    lifecycle::create_branch(store, &name("mydb"), "dev", "main", None)
        .await
        .unwrap();
    let paused = PausedBeforeInsert::new(store, async {
        lifecycle::create_branch(store, &name("mydb"), "fx", "dev", None)
            .await
            .unwrap();
    });
    assert_conflict(
        lifecycle::create_branch(&paused, &name("mydb"), "fx", "dev", None)
            .await
            .unwrap_err(),
    );
    assert!(store.lookup("mydb:fx").await.unwrap().is_some());
    assert_eq!(children(store, "mydb:dev").await, 1);

    assert!(matches!(
        lifecycle::begin_drop_branch(store, &name("mydb"), "dev")
            .await
            .unwrap(),
        BranchDrop::Deferred { .. }
    ));
    let BranchDrop::Purge(fx) = lifecycle::begin_drop_branch(store, &name("mydb"), "fx")
        .await
        .unwrap()
    else {
        panic!("fx is a leaf");
    };
    let parent = lifecycle::finish_drop_branch(store, &name("mydb"), &fx)
        .await
        .unwrap();
    assert_eq!(parent.map(|r| r.branch).as_deref(), Some("dev"));
}

/// A branch create paused before inserting its record, and rolled back
/// meanwhile, fails and leaves nothing behind.
pub async fn a_rolled_back_branch_create_fails<S: LifecycleStore + crate::NameServiceLookup>(
    store: &S,
) {
    lifecycle::create_ledger(store, &id("mydb")).await.unwrap();
    let paused = PausedBeforeInsert::new(store, async {
        let binding = store.get_binding("mydb").await.unwrap().unwrap().value;
        let listing = binding.listing("dev").unwrap();
        assert!(listing.creating);
        assert!(
            lifecycle::rollback_branch_create(store, &name("mydb"), "dev", listing.fence)
                .await
                .unwrap()
        );
    });
    assert_conflict(
        lifecycle::create_branch(&paused, &name("mydb"), "dev", "main", None)
            .await
            .unwrap_err(),
    );
    let binding = store.get_binding("mydb").await.unwrap().unwrap().value;
    assert!(binding.listing("dev").is_none());
    assert!(store.raw_record("mydb:dev").await.unwrap().is_none());
    lifecycle::create_branch(store, &name("mydb"), "dev", "main", None)
        .await
        .unwrap();
}

/// A branch drop that stopped after unlisting the branch still frees the
/// branch's dropped source.
pub async fn a_parent_frees_after_its_last_childs_drop_stopped<
    S: LifecycleStore + crate::NameServiceLookup,
>(
    store: &S,
) {
    lifecycle::create_ledger(store, &id("mydb")).await.unwrap();
    lifecycle::create_branch(store, &name("mydb"), "dev", "main", None)
        .await
        .unwrap();
    lifecycle::create_branch(store, &name("mydb"), "fx", "dev", None)
        .await
        .unwrap();
    lifecycle::begin_drop_branch(store, &name("mydb"), "dev")
        .await
        .unwrap();
    let BranchDrop::Purge(fx) = lifecycle::begin_drop_branch(store, &name("mydb"), "fx")
        .await
        .unwrap()
    else {
        panic!("fx is a leaf");
    };
    // fx's finish stopped once it had unlisted fx.
    let current = store.get_binding("mydb").await.unwrap().unwrap();
    let mut next = current.value.clone();
    next.branches.retain(|b| b.branch != "fx");
    store
        .cas_binding("mydb", Some(current.version), Some(&next))
        .await
        .unwrap();

    let dev_fence = next.fence_of("dev").unwrap();
    assert!(matches!(
        lifecycle::resume_drop_branch(store, &name("mydb"), "dev", dev_fence)
            .await
            .unwrap(),
        Some(BranchDrop::Purge(_))
    ));
    let parent = lifecycle::finish_drop_branch(store, &name("mydb"), &fx)
        .await
        .unwrap();
    assert_eq!(parent.map(|r| r.branch).as_deref(), Some("dev"));
    assert!(store.raw_record("mydb:fx").await.unwrap().is_none());
}

/// A branch dropped before its ledger comes back dropped when the ledger is
/// restored, rather than live over data its drop may have deleted.
pub async fn restore_keeps_dropped_branches_dropped<
    S: LifecycleStore + crate::NameServiceLookup,
>(
    store: &S,
) {
    lifecycle::create_ledger(store, &id("mydb")).await.unwrap();
    lifecycle::create_branch(store, &name("mydb"), "dev", "main", None)
        .await
        .unwrap();
    lifecycle::create_branch(store, &name("mydb"), "fx", "dev", None)
        .await
        .unwrap();
    lifecycle::begin_drop_branch(store, &name("mydb"), "dev")
        .await
        .unwrap();
    let dropped = lifecycle::drop_ledger(store, &name("mydb"), false)
        .await
        .unwrap()
        .unwrap();

    lifecycle::restore_dropped(store, &dropped.instance)
        .await
        .unwrap();
    let binding = store.get_binding("mydb").await.unwrap().unwrap().value;
    assert!(binding.listing("dev").unwrap().dropped);
    assert!(!binding.listing("fx").unwrap().dropped);
    assert!(store.raw_record("mydb:dev").await.unwrap().unwrap().frozen);
    assert!(store.lookup("mydb:dev").await.unwrap().unwrap().retracted);
    let fx = store.lookup("mydb:fx").await.unwrap().unwrap();
    assert!(!fx.retracted && !fx.frozen);
}

/// A record mirrored from its origin binds the name to the origin's instance
/// and root; a second branch joins the binding; a record from a newer
/// instance replaces it, and the old copies stop resolving.
pub async fn mirror_binds_the_origin_instance<S: LifecycleStore + crate::NameServiceLookup>(
    store: &S,
) {
    let origin = crate::memory::MemoryNameService::new();
    let main = lifecycle::create_ledger(&origin, &id("mydb"))
        .await
        .unwrap();
    let dev = lifecycle::create_branch(&origin, &name("mydb"), "dev", "main", None)
        .await
        .unwrap();

    let mut sent = main.clone();
    sent.fence = None;
    lifecycle::mirror_record(store, &sent).await.unwrap();
    lifecycle::mirror_record(store, &sent).await.unwrap();
    lifecycle::mirror_record(store, &dev).await.unwrap();

    let copy = store.lookup("mydb:main").await.unwrap().unwrap();
    assert_eq!(copy.storage_root, main.storage_root);
    let binding = store.get_binding("mydb").await.unwrap().unwrap().value;
    assert_eq!(Some(&binding.root), main.storage_root.as_ref());
    assert_eq!(binding.root_branch, "main");
    assert_eq!(binding.fence_of("dev"), dev.fence);
    assert_eq!(live_branches(store, "mydb").await.len(), 2);

    lifecycle::drop_ledger(&origin, &name("mydb"), true)
        .await
        .unwrap();
    let replacement = lifecycle::create_ledger(&origin, &id("mydb"))
        .await
        .unwrap();
    lifecycle::mirror_record(store, &replacement).await.unwrap();
    let copy = store.lookup("mydb:main").await.unwrap().unwrap();
    assert_eq!(copy.storage_root, replacement.storage_root);
    assert!(store.lookup("mydb:dev").await.unwrap().is_none());

    // The old ledger's drop, heard late, leaves the new copy alone.
    lifecycle::unmirror_record(store, &id("mydb"), main.instance().as_ref())
        .await
        .unwrap();
    assert!(store.lookup("mydb:main").await.unwrap().is_some());
    lifecycle::unmirror_record(store, &id("mydb"), replacement.instance().as_ref())
        .await
        .unwrap();
    assert!(store.lookup("mydb:main").await.unwrap().is_none());

    // A nameservice from before name bindings sends no root: its ledgers
    // are at their names.
    let mut legacy = NsRecord::new(id("old:main"));
    legacy.storage_root = None;
    lifecycle::mirror_record(store, &legacy).await.unwrap();
    let copy = store.lookup("old:main").await.unwrap().unwrap();
    assert_eq!(copy.storage_root, Some(StorageRoot::legacy(&name("old"))));
    assert_eq!(copy.instance(), Some(lifecycle::legacy_instance("old")));
}

/// A copy of a branch whose drop the owner deferred for its children stays,
/// dropped and frozen, while the copied children need it to reach their
/// history; the drop announced again after the last child goes removes it.
pub async fn an_unmirrored_branch_with_children_is_kept<
    S: LifecycleStore + crate::NameServiceLookup,
>(
    store: &S,
) {
    let origin = crate::memory::MemoryNameService::new();
    let main = lifecycle::create_ledger(&origin, &id("mydb"))
        .await
        .unwrap();
    let dev = lifecycle::create_branch(&origin, &name("mydb"), "dev", "main", None)
        .await
        .unwrap();
    let feature = lifecycle::create_branch(&origin, &name("mydb"), "feature", "dev", None)
        .await
        .unwrap();
    for record in [&main, &dev, &feature] {
        lifecycle::mirror_record(store, record).await.unwrap();
    }
    let instance = main.instance();

    lifecycle::unmirror_record(store, &id("mydb:dev"), instance.as_ref())
        .await
        .unwrap();
    let kept = store.lookup("mydb:dev").await.unwrap().expect("kept");
    assert!(kept.retracted, "reads as dropped");
    let copy = store.raw_record("mydb:dev").await.unwrap().unwrap();
    assert!(copy.frozen, "takes no writes");
    // Announced again, as a deferred drop resumed is, it stays.
    lifecycle::unmirror_record(store, &id("mydb:dev"), instance.as_ref())
        .await
        .unwrap();
    assert!(store.lookup("mydb:dev").await.unwrap().is_some());
    assert!(store.lookup("mydb:feature").await.unwrap().is_some());

    lifecycle::unmirror_record(store, &id("mydb:feature"), instance.as_ref())
        .await
        .unwrap();
    lifecycle::unmirror_record(store, &id("mydb:dev"), None)
        .await
        .unwrap();
    assert!(store.lookup("mydb:dev").await.unwrap().is_none());
    assert!(store.raw_record("mydb:dev").await.unwrap().is_none());
    assert!(store.lookup("mydb:main").await.unwrap().is_some());
}

/// A copy's index head reads the same through `lookup` and `get_ref`, and a
/// compare-and-swap from what `get_ref` read succeeds. A mirror (or a
/// restore) carries the head in the record itself, beside no index of its
/// own yet.
pub async fn a_mirrored_index_head_reads_and_swaps_as_one<
    S: crate::NameServicePublisher + LifecycleStore,
>(
    store: &S,
) {
    use crate::RefKind;
    use fluree_db_core::ContentKind;
    let origin = crate::memory::MemoryNameService::new();
    let mut sent = lifecycle::create_ledger(&origin, &id("mydb"))
        .await
        .unwrap();
    sent.commit_head_id = Some(cid(ContentKind::Commit, "c7"));
    sent.commit_t = 7;
    sent.index_head_id = Some(cid(ContentKind::IndexRoot, "i5"));
    sent.index_t = 5;
    lifecycle::mirror_record(store, &sent).await.unwrap();

    let copy = store.lookup("mydb:main").await.unwrap().unwrap();
    assert_eq!(copy.index_head_id, sent.index_head_id);
    assert_eq!(copy.index_t, 5);
    let read = store
        .get_ref("mydb:main", RefKind::IndexHead)
        .await
        .unwrap()
        .expect("an index head");
    assert_eq!((read.id.as_ref(), read.t), (sent.index_head_id.as_ref(), 5));

    let next = crate::RefValue {
        id: Some(cid(ContentKind::IndexRoot, "i6")),
        t: 6,
    };
    let swapped = store
        .compare_and_set_ref_fenced(
            "mydb:main",
            copy.write_basis(),
            RefKind::IndexHead,
            Some(&read),
            &next,
        )
        .await
        .unwrap();
    assert!(matches!(swapped, crate::CasResult::Updated), "{swapped:?}");
    let copy = store.lookup("mydb:main").await.unwrap().unwrap();
    assert_eq!((copy.index_head_id, copy.index_t), (next.id.clone(), 6));
    assert_eq!(
        store
            .get_ref("mydb:main", RefKind::IndexHead)
            .await
            .unwrap(),
        Some(next)
    );
}

/// Every change of a branch's index head raises its `index_seq`, and a write
/// that changes nothing leaves it: a newer root, another root at the same
/// `t`, a compare-and-set, and a reset to an older head each raise it; the
/// same root again, or an older `t`, do not.
pub async fn every_index_head_change_raises_its_seq<S: crate::NameServicePublisher>(store: &S) {
    use fluree_db_core::ContentKind;
    let created = lifecycle::create_ledger(store, &id("mydb")).await.unwrap();
    let basis = created.write_basis();
    // An index covers commits: the replicated backend refuses one past them.
    advance_commit(store, "mydb:main", created.fence, 10).await;
    let head = || async {
        let r = store.lookup("mydb:main").await.unwrap().unwrap();
        (r.index_head_id, r.index_t, r.index_seq)
    };
    let (a, b, c) = (
        cid(ContentKind::IndexRoot, "a"),
        cid(ContentKind::IndexRoot, "b"),
        cid(ContentKind::IndexRoot, "c"),
    );
    let (_, _, start) = head().await;

    store
        .publish_index_fenced("mydb:main", basis.clone(), 5, &a)
        .await
        .unwrap();
    let (id, t, after_a) = head().await;
    assert_eq!((id.as_ref(), t), (Some(&a), 5));
    assert!(after_a > start, "a publish: {start} -> {after_a}");

    store
        .publish_index_fenced("mydb:main", basis.clone(), 5, &a)
        .await
        .unwrap();
    store
        .publish_index_fenced("mydb:main", basis.clone(), 4, &b)
        .await
        .unwrap();
    store
        .publish_index_allow_equal_fenced("mydb:main", basis.clone(), 5, &a)
        .await
        .unwrap();
    assert_eq!(head().await, (Some(a.clone()), 5, after_a), "no change");

    store
        .publish_index_allow_equal_fenced("mydb:main", basis.clone(), 5, &b)
        .await
        .unwrap();
    let (id, t, after_b) = head().await;
    assert_eq!((id.as_ref(), t), (Some(&b), 5));
    assert!(
        after_b > after_a,
        "a same-t replacement: {after_a} -> {after_b}"
    );

    let current = crate::RefValue {
        id: Some(b.clone()),
        t: 5,
    };
    let next = crate::RefValue {
        id: Some(c.clone()),
        t: 6,
    };
    let swapped = store
        .compare_and_set_ref_fenced(
            "mydb:main",
            basis.clone(),
            crate::RefKind::IndexHead,
            Some(&current),
            &next,
        )
        .await
        .unwrap();
    assert!(matches!(swapped, crate::CasResult::Updated), "{swapped:?}");
    let (id, t, after_c) = head().await;
    assert_eq!((id.as_ref(), t), (Some(&c), 6));
    assert!(
        after_c > after_b,
        "a compare-and-set: {after_b} -> {after_c}"
    );

    let record = store.lookup("mydb:main").await.unwrap().unwrap();
    let mut snapshot = crate::NsRecordSnapshot::from_record(&record);
    snapshot.index_head_id = Some(a.clone());
    snapshot.index_t = 5;
    store
        .reset_head_fenced("mydb:main", basis.clone(), snapshot)
        .await
        .unwrap();
    let (id, t, after_reset) = head().await;
    assert_eq!((id.as_ref(), t), (Some(&a), 5));
    assert!(
        after_reset > after_c,
        "a reset to an older head: {after_c} -> {after_reset}"
    );

    let unborn = crate::NsRecordSnapshot {
        commit_head_id: None,
        commit_t: 0,
        index_head_id: None,
        index_t: 0,
    };
    store
        .reset_head_fenced("mydb:main", basis.clone(), unborn)
        .await
        .unwrap();
    let (id, _, after_unborn) = head().await;
    assert_eq!(id, None);
    assert!(
        after_unborn > after_reset,
        "a reset to an unborn branch: {after_reset} -> {after_unborn}"
    );
}

/// A publish below a mirrored record's index head changes nothing: the
/// head the record reads stays, and so does its revision.
pub async fn a_publish_below_a_mirrored_head_changes_nothing<
    S: crate::NameServicePublisher + LifecycleStore,
>(
    store: &S,
) {
    use fluree_db_core::ContentKind;
    let origin = crate::memory::MemoryNameService::new();
    let mut sent = lifecycle::create_ledger(&origin, &id("mydb"))
        .await
        .unwrap();
    sent.commit_head_id = Some(cid(ContentKind::Commit, "c7"));
    sent.commit_t = 7;
    sent.index_head_id = Some(cid(ContentKind::IndexRoot, "i5"));
    sent.index_t = 5;
    lifecycle::mirror_record(store, &sent).await.unwrap();
    let mirrored = store.lookup("mydb:main").await.unwrap().unwrap();
    let older = cid(ContentKind::IndexRoot, "i3");

    store
        .publish_index_fenced("mydb:main", mirrored.write_basis(), 3, &older)
        .await
        .unwrap();
    store
        .publish_index_allow_equal_fenced("mydb:main", mirrored.write_basis(), 3, &older)
        .await
        .unwrap();
    let after = store.lookup("mydb:main").await.unwrap().unwrap();
    assert_eq!(
        (after.index_head_id, after.index_t, after.index_seq),
        (sent.index_head_id, 5, mirrored.index_seq)
    );
}

fn assert_fenced<T: std::fmt::Debug>(result: crate::Result<T>, write: &str) {
    match result {
        Err(NameServiceError::Fenced(_)) => {}
        other => panic!("{write}: expected a fence refusal, got {other:?}"),
    }
}

/// [`assert_fenced`], also taking `NotFound` when `missing`.
fn assert_refused<T: std::fmt::Debug>(result: crate::Result<T>, write: &str, missing: bool) {
    match result {
        Err(NameServiceError::NotFound(_)) if missing => {}
        other => assert_fenced(other, write),
    }
}

fn cid(kind: fluree_db_core::ContentKind, label: &str) -> fluree_db_core::ContentId {
    fluree_db_core::ContentId::new(kind, label.as_bytes())
}

/// Advance `id`'s commit head to `t` presenting `fence`, by compare-and-set
/// from its current head. (`publish_commit` is not general on every backend:
/// the replicated one publishes only through its commit queue.)
async fn advance_commit<S: crate::NameServicePublisher>(
    store: &S,
    id: &str,
    fence: Option<Fence>,
    t: i64,
) {
    let current = store.get_ref(id, crate::RefKind::CommitHead).await.unwrap();
    let next = crate::RefValue {
        id: Some(cid(
            fluree_db_core::ContentKind::Commit,
            &format!("{id}@{t}"),
        )),
        t,
    };
    assert_eq!(
        store
            .compare_and_set_ref_fenced(
                id,
                WriteBasis::fenced(fence),
                crate::RefKind::CommitHead,
                current.as_ref(),
                &next
            )
            .await
            .unwrap(),
        crate::CasResult::Updated
    );
}

/// Try every kind of branch write against `id` presenting `fence`, and
/// require each to be refused.
async fn assert_every_write_refused<S: crate::NameServicePublisher>(
    store: &S,
    id: &str,
    fence: Option<Fence>,
) {
    assert_writes_refused(store, id, fence, false).await;
}

/// [`assert_every_write_refused`], also taking `NotFound` when `missing`:
/// a write to a record that does not exist may say so instead.
async fn assert_writes_refused<S: crate::NameServicePublisher>(
    store: &S,
    id: &str,
    fence: Option<Fence>,
    missing: bool,
) {
    use fluree_db_core::ContentKind::{Commit, IndexRoot};
    let commit = cid(Commit, "stale");
    let index = cid(IndexRoot, "stale");
    let head = |kind| async move { store.get_ref(id, kind).await.unwrap() };
    let next = |t| crate::RefValue {
        id: Some(commit.clone()),
        t,
    };
    assert_refused(
        store
            .publish_commit_fenced(id, WriteBasis::fenced(fence), 99, &commit)
            .await,
        "publish_commit",
        missing,
    );
    let current = head(crate::RefKind::CommitHead).await;
    assert_refused(
        store
            .compare_and_set_ref_fenced(
                id,
                WriteBasis::fenced(fence),
                crate::RefKind::CommitHead,
                current.as_ref(),
                &next(99),
            )
            .await,
        "compare_and_set_ref(commit)",
        missing,
    );
    assert_refused(
        store
            .fast_forward_commit_fenced(id, WriteBasis::fenced(fence), &next(99), 3)
            .await,
        "fast_forward_commit",
        missing,
    );
    assert_refused(
        store
            .publish_index_fenced(id, WriteBasis::fenced(fence), 99, &index)
            .await,
        "publish_index",
        missing,
    );
    assert_refused(
        store
            .publish_index_allow_equal_fenced(id, WriteBasis::fenced(fence), 99, &index)
            .await,
        "publish_index_allow_equal",
        missing,
    );
    let current = head(crate::RefKind::IndexHead).await;
    assert_refused(
        store
            .compare_and_set_ref_fenced(
                id,
                WriteBasis::fenced(fence),
                crate::RefKind::IndexHead,
                current.as_ref(),
                &crate::RefValue {
                    id: Some(index.clone()),
                    t: 99,
                },
            )
            .await,
        "compare_and_set_ref(index)",
        missing,
    );
    assert_refused(
        store
            .reset_head_fenced(
                id,
                WriteBasis::fenced(fence),
                crate::NsRecordSnapshot {
                    commit_head_id: None,
                    commit_t: 0,
                    index_head_id: None,
                    index_t: 0,
                },
            )
            .await,
        "reset_head",
        missing,
    );
    let status = store.get_status(id).await.unwrap();
    let next_status = crate::StatusValue::new(
        status.as_ref().map_or(1, |s| s.v + 1),
        crate::StatusPayload::new("ready"),
    );
    assert_refused(
        store
            .push_status_fenced(id, fence, status.as_ref(), &next_status)
            .await,
        "push_status",
        missing,
    );
    let config = store.get_config(id).await.unwrap();
    let next_config = crate::ConfigValue::new(config.as_ref().map_or(1, |c| c.v + 1), None);
    assert_refused(
        store
            .push_config_fenced(id, fence, config.as_ref(), &next_config)
            .await,
        "push_config",
        missing,
    );
    let heads = store
        .get_reasoning_indexes(id)
        .await
        .unwrap()
        .unwrap_or_default();
    let next_heads = crate::ReasoningIndexes {
        v: heads.v + 1,
        ..heads.clone()
    };
    assert_refused(
        store
            .push_reasoning_indexes_fenced(id, fence, heads.v, &next_heads)
            .await,
        "push_reasoning_indexes",
        missing,
    );
}

/// Every write to a branch record presents the fence its writer loaded: a
/// stale fence, or none, is refused; the branch's own fence is admitted.
pub async fn writes_present_the_branch_fence<S: crate::NameServicePublisher>(store: &S) {
    use fluree_db_core::ContentKind::{Commit, IndexRoot};
    let created = lifecycle::create_ledger(store, &id("mydb")).await.unwrap();
    let fence = created.fence;
    assert_every_write_refused(store, "mydb:main", Some(Fence::generate())).await;
    assert_every_write_refused(store, "mydb:main", None).await;

    advance_commit(store, "mydb:main", fence, 1).await;
    let head = store
        .get_ref("mydb:main", crate::RefKind::CommitHead)
        .await
        .unwrap();
    assert_eq!(head.as_ref().map(|h| h.t), Some(1));
    let c2 = crate::RefValue {
        id: Some(cid(Commit, "c2")),
        t: 2,
    };
    assert_eq!(
        store
            .compare_and_set_ref_fenced(
                "mydb:main",
                WriteBasis::fenced(fence),
                crate::RefKind::CommitHead,
                head.as_ref(),
                &c2
            )
            .await
            .unwrap(),
        crate::CasResult::Updated
    );
    store
        .publish_index_fenced(
            "mydb:main",
            WriteBasis::fenced(fence),
            2,
            &cid(IndexRoot, "i2"),
        )
        .await
        .unwrap();
    store
        .publish_index_allow_equal_fenced(
            "mydb:main",
            WriteBasis::fenced(fence),
            2,
            &cid(IndexRoot, "i2b"),
        )
        .await
        .unwrap();
    let record = store.lookup("mydb:main").await.unwrap().unwrap();
    assert_eq!((record.commit_t, record.index_t), (2, 2));
    assert_eq!(record.index_head_id, Some(cid(IndexRoot, "i2b")));

    let config = store.get_config("mydb:main").await.unwrap();
    let next = crate::ConfigValue::new(config.as_ref().map_or(1, |c| c.v + 1), None);
    assert_eq!(
        store
            .push_config_fenced("mydb:main", fence, config.as_ref(), &next)
            .await
            .unwrap(),
        crate::ConfigCasResult::Updated
    );
    store
        .reset_head_fenced(
            "mydb:main",
            WriteBasis::fenced(fence),
            crate::NsRecordSnapshot::from_record(&record),
        )
        .await
        .unwrap();
}

/// A frozen branch takes no write, even under its own fence.
pub async fn frozen_branch_refuses_writes<S: crate::NameServicePublisher>(store: &S) {
    lifecycle::create_ledger(store, &id("mydb")).await.unwrap();
    let dev = lifecycle::create_branch(store, &name("mydb"), "dev", "main", None)
        .await
        .unwrap();
    lifecycle::create_branch(store, &name("mydb"), "fx", "dev", None)
        .await
        .unwrap();
    lifecycle::begin_drop_branch(store, &name("mydb"), "dev")
        .await
        .unwrap();
    assert_every_write_refused(store, "mydb:dev", dev.fence).await;
}

/// A writer that loaded a ledger before it was dropped cannot publish into
/// it, nor into the ledger that reuses its name, nor into it once restored.
pub async fn stale_writers_are_refused_across_drop_and_restore<S: crate::NameServicePublisher>(
    store: &S,
) {
    use fluree_db_core::ContentKind::Commit;
    let old = lifecycle::create_ledger(store, &id("mydb")).await.unwrap();
    let dropped = lifecycle::drop_ledger(store, &name("mydb"), false)
        .await
        .unwrap()
        .unwrap();
    assert_fenced(
        store
            .publish_commit_fenced("mydb:main", old.write_basis(), 5, &cid(Commit, "late"))
            .await,
        "publish after drop",
    );
    assert!(
        store.raw_record("mydb:main").await.unwrap().is_none(),
        "a refused publish must not recreate the record"
    );

    let replacement = lifecycle::create_ledger(store, &id("mydb")).await.unwrap();
    assert_every_write_refused(store, "mydb:main", old.fence).await;
    let record = store.lookup("mydb:main").await.unwrap().unwrap();
    assert_eq!(record.commit_t, 0, "the stale writer left no trace");

    lifecycle::drop_ledger(store, &name("mydb"), true)
        .await
        .unwrap();
    lifecycle::restore_dropped(store, &dropped.instance)
        .await
        .unwrap();
    assert_every_write_refused(store, "mydb:main", old.fence).await;
    assert_every_write_refused(store, "mydb:main", replacement.fence).await;
    let restored = store.get_binding("mydb").await.unwrap().unwrap().value;
    advance_commit(store, "mydb:main", restored.fence_of("main"), 1).await;
}

/// A record no binding lists — an unfenced one, as a binary from before
/// name bindings left it — reads as absent and takes no write.
pub async fn unbound_record_is_invisible_and_takes_no_writes<S: crate::NameServicePublisher>(
    store: &S,
) {
    assert!(store
        .insert_record(&NsRecord::new(id("old:main")))
        .await
        .unwrap()
        .is_none());
    assert!(store.lookup("old:main").await.unwrap().is_none());
    assert!(store.all_records().await.unwrap().is_empty());
    assert_every_write_refused(store, "old:main", None).await;
    assert_every_write_refused(store, "old:main", Some(Fence::generate())).await;
}

/// A write to a record that does not exist is refused, whatever it
/// presents, and leaves no record behind: publication never creates one.
pub async fn publication_never_creates_a_record<S: crate::NameServicePublisher>(store: &S) {
    assert_writes_refused(store, "nobody:main", None, true).await;
    assert_writes_refused(store, "nobody:main", Some(Fence::generate()), true).await;
    assert!(store.raw_record("nobody:main").await.unwrap().is_none());
    assert!(store.lookup("nobody:main").await.unwrap().is_none());
}

/// A branch record as a binary from before name bindings left it: unfenced.
fn legacy_record(ledger_id: &str, source: Option<&str>, retracted: bool) -> NsRecord {
    NsRecord {
        source_branch: source.map(str::to_string),
        retracted,
        ..NsRecord::new(id(ledger_id))
    }
}

/// The migration binds a ledger from before name bindings to its name,
/// rooted where its data already is, and fences its records: from then on
/// only a writer holding the fence can publish. A retracted branch stays
/// listed as dropped. Running it again changes nothing.
pub async fn migration_binds_legacy_ledgers<S: crate::NameServicePublisher>(store: &S) {
    let main = NsRecord {
        commit_head_id: Some(cid(fluree_db_core::ContentKind::Commit, "legacy")),
        commit_t: 1,
        ..legacy_record("mydb:main", None, false)
    };
    for record in [
        main,
        legacy_record("mydb:dev", Some("main"), false),
        legacy_record("mydb:old", Some("main"), true),
    ] {
        assert!(store.insert_record(&record).await.unwrap().is_none());
    }

    let report = lifecycle::migrate_legacy(store).await.unwrap();
    assert_eq!(report.bound, vec!["mydb".to_string()]);
    assert!(report.dropped.is_empty());

    let binding = store.get_binding("mydb").await.unwrap().unwrap().value;
    assert_eq!(binding.state, BindingState::Active);
    assert_eq!(binding.instance, lifecycle::legacy_instance("mydb"));
    assert_eq!(binding.root, StorageRoot::legacy(&name("mydb")));
    assert_eq!(binding.root_branch, "main");
    assert_eq!(binding.branches.len(), 3);
    assert!(binding.listing("old").unwrap().dropped);

    let main = store.lookup("mydb:main").await.unwrap().expect("main");
    assert_eq!(main.fence, binding.fence_of("main"));
    assert!(main.fence.is_some());
    assert_eq!(main.commit_t, 1);
    assert_eq!(
        store.lookup("mydb:dev").await.unwrap().expect("dev").fence,
        binding.fence_of("dev")
    );
    assert!(store
        .lookup("mydb:old")
        .await
        .unwrap()
        .is_none_or(|r| r.retracted));

    assert_every_write_refused(store, "mydb:main", None).await;
    advance_commit(store, "mydb:main", main.fence, 2).await;

    assert!(lifecycle::migrate_legacy(store).await.unwrap().is_empty());
    assert_eq!(
        store.get_binding("mydb").await.unwrap().unwrap().value,
        binding
    );
}

/// A ledger whose branches were all retracted was soft-dropped: the
/// migration moves it to the registry, frees its name, and it restores to
/// its old root.
pub async fn migration_registers_soft_dropped_ledgers<S: LifecycleStore>(store: &S) {
    for record in [
        legacy_record("gone:main", None, true),
        legacy_record("gone:dev", Some("main"), true),
    ] {
        assert!(store.insert_record(&record).await.unwrap().is_none());
    }

    let report = lifecycle::migrate_legacy(store).await.unwrap();
    assert_eq!(report.dropped, vec!["gone".to_string()]);
    assert!(report.bound.is_empty());
    assert!(store.get_binding("gone").await.unwrap().is_none());
    assert!(store.raw_record("gone:main").await.unwrap().is_none());
    assert!(store.raw_record("gone:dev").await.unwrap().is_none());

    let instance = lifecycle::legacy_instance("gone");
    let entry = store.get_dropped(&instance).await.unwrap().unwrap().value;
    assert_eq!(entry.state, DroppedState::Dropped);
    assert_eq!(entry.name, "gone");
    assert_eq!(entry.root, StorageRoot::legacy(&name("gone")));
    assert_eq!(entry.branches.len(), 2);
    assert!(lifecycle::migrate_legacy(store).await.unwrap().is_empty());

    let restored = lifecycle::restore_dropped(store, &instance).await.unwrap();
    assert_eq!(restored.len(), 2);
    let binding = store.get_binding("gone").await.unwrap().unwrap().value;
    assert_eq!(binding.root, StorageRoot::legacy(&name("gone")));
    assert!(binding.branches.iter().all(|b| !b.dropped));
}

/// A migration interrupted after fencing some of a ledger's records, before
/// binding it, lists them all when it resumes.
/// The upgrade run again on a store in use, as after a 4.2 process created
/// records past it: a ledger it created is bound and seen, a branch it added
/// to a migrated ledger is listed beside the branches created since, and
/// nothing else changes.
pub async fn a_rerun_migration_binds_late_legacy_records<S: crate::NameServicePublisher>(
    store: &S,
) {
    assert!(store
        .insert_record(&legacy_record("mydb:main", None, false))
        .await
        .unwrap()
        .is_none());
    lifecycle::migrate_legacy(store).await.unwrap();
    let dev = lifecycle::create_branch(store, &name("mydb"), "dev", "main", None)
        .await
        .unwrap();
    lifecycle::create_ledger(store, &id("fresh")).await.unwrap();
    let fresh = store.get_binding("fresh").await.unwrap().unwrap();

    for record in [
        legacy_record("late:main", None, false),
        legacy_record("mydb:hotfix", Some("main"), false),
    ] {
        assert!(store.insert_record(&record).await.unwrap().is_none());
    }
    assert!(
        store.lookup("late:main").await.unwrap().is_none(),
        "unbound"
    );
    assert_exists(
        lifecycle::create_ledger(store, &id("late"))
            .await
            .unwrap_err(),
    );

    let report = lifecycle::migrate_legacy(store).await.unwrap();
    assert_eq!(report.bound, vec!["late".to_string(), "mydb".to_string()]);
    assert!(report.dropped.is_empty());

    let late = store.get_binding("late").await.unwrap().unwrap().value;
    assert_eq!(late.instance, lifecycle::legacy_instance("late"));
    let record = store.lookup("late:main").await.unwrap().expect("bound");
    assert_eq!(record.fence, late.fence_of("main"));
    let mydb = store.get_binding("mydb").await.unwrap().unwrap().value;
    assert_eq!(mydb.fence_of("dev"), dev.fence);
    assert!(mydb.fence_of("hotfix").is_some());
    assert!(store.lookup("mydb:hotfix").await.unwrap().is_some());
    assert_eq!(store.get_binding("fresh").await.unwrap(), Some(fresh));
}

/// The upgrade run again, as a Raft leader runs it on each election, finds
/// the record of a branch whose drop stopped between unlisting it and
/// deleting the record. It lists the branch as dropped, not live: its data
/// is already deleted.
pub async fn a_rerun_migration_keeps_a_stopped_branch_drop_dropped<
    S: crate::NameServicePublisher,
>(
    store: &S,
) {
    for record in [
        legacy_record("mydb:main", None, false),
        legacy_record("mydb:dev", Some("main"), false),
    ] {
        assert!(store.insert_record(&record).await.unwrap().is_none());
    }
    lifecycle::migrate_legacy(store).await.unwrap();
    let BranchDrop::Purge(dev) = lifecycle::begin_drop_branch(store, &name("mydb"), "dev")
        .await
        .unwrap()
    else {
        panic!("a leaf branch is purged");
    };
    // Unlisted, as the drop's last step does before deleting the record.
    let binding = store.get_binding("mydb").await.unwrap().unwrap();
    let mut unlisted = binding.value.clone();
    unlisted.branches.retain(|b| b.branch != "dev");
    store
        .cas_binding("mydb", Some(binding.version), Some(&unlisted))
        .await
        .unwrap();

    lifecycle::migrate_legacy(store).await.unwrap();

    assert!(store
        .lookup("mydb:dev")
        .await
        .unwrap()
        .is_none_or(|r| r.retracted));
    let binding = store.get_binding("mydb").await.unwrap().unwrap().value;
    assert!(binding.listing("dev").is_none_or(|l| l.dropped));
    assert!(store.lookup("mydb:main").await.unwrap().is_some());
    // The drop can still finish.
    lifecycle::finish_drop_branch(store, &name("mydb"), &dev)
        .await
        .unwrap();
    assert!(store.raw_record("mydb:dev").await.unwrap().is_none());
}

/// A branch an earlier release let begin with `/` is no ledger address, so
/// no request names it, but it is a branch of its ledger all the same: the
/// migration lists and fences it, a drop of the ledger takes it with the
/// rest, a restore brings it back, and a hard drop leaves no record of it.
pub async fn a_ledger_drop_takes_a_legacy_branch_with_it<S: crate::NameServicePublisher>(
    store: &S,
) {
    let legacy = LedgerId::from_persisted_parts("mydb", "/old").unwrap();
    for record in [
        legacy_record("mydb:main", None, false),
        NsRecord {
            source_branch: Some("main".to_string()),
            ..NsRecord::new(legacy.clone())
        },
    ] {
        assert!(store.insert_record(&record).await.unwrap().is_none());
    }

    let report = lifecycle::migrate_legacy(store).await.unwrap();
    assert_eq!(report.bound, vec!["mydb".to_string()]);
    assert!(report.quarantined.is_empty());
    let binding = store.get_binding("mydb").await.unwrap().unwrap().value;
    let fence = binding.fence_of("/old").expect("the binding lists it");
    let listed = store
        .raw_record(&legacy)
        .await
        .unwrap()
        .expect("its record");
    assert_eq!(listed.fence, Some(fence));
    assert!(
        matches!(
            store.lookup("mydb:/old").await,
            Err(NameServiceError::InvalidId(_))
        ),
        "a request cannot name the branch"
    );

    let dropped = lifecycle::drop_ledger(store, &name("mydb"), false)
        .await
        .unwrap()
        .expect("dropped");
    assert_eq!(dropped.entry.branches.len(), 2);
    assert!(dropped.entry.branches.iter().all(|r| r.frozen));
    assert!(store.get_binding("mydb").await.unwrap().is_none());
    assert!(store.raw_record("mydb:main").await.unwrap().is_none());
    assert!(store.raw_record(&legacy).await.unwrap().is_none());

    let restored = lifecycle::restore_dropped(store, &dropped.instance)
        .await
        .unwrap();
    assert_eq!(restored.len(), 2);
    let binding = store.get_binding("mydb").await.unwrap().unwrap().value;
    let restored_fence = binding.fence_of("/old").expect("listed again");
    assert_ne!(restored_fence, fence);
    let record = store.raw_record(&legacy).await.unwrap().expect("restored");
    assert_eq!(record.fence, Some(restored_fence));
    assert!(!record.frozen);

    let dropped = lifecycle::drop_ledger(store, &name("mydb"), true)
        .await
        .unwrap()
        .expect("dropped");
    assert!(dropped.hard);
    assert_eq!(dropped.entry.branches.len(), 2);
    lifecycle::finish_purge(store, &dropped.instance)
        .await
        .unwrap();
    assert!(store.get_binding("mydb").await.unwrap().is_none());
    assert!(store.raw_record("mydb:main").await.unwrap().is_none());
    assert!(store.raw_record(&legacy).await.unwrap().is_none());
}

pub async fn interrupted_migration_resumes<S: crate::NameServicePublisher>(store: &S) {
    for record in [
        legacy_record("mydb:main", None, false),
        legacy_record("mydb:dev", Some("main"), false),
    ] {
        assert!(store.insert_record(&record).await.unwrap().is_none());
    }
    lifecycle::migrate_legacy(store).await.unwrap();
    let fence = store.raw_record("mydb:dev").await.unwrap().unwrap().fence;
    // Roll back to the crash: the binding not yet written.
    let binding = store.get_binding("mydb").await.unwrap().unwrap();
    store
        .cas_binding("mydb", Some(binding.version), None)
        .await
        .unwrap();
    assert!(store
        .insert_record(&legacy_record("mydb:feature", Some("main"), false))
        .await
        .unwrap()
        .is_none());

    let report = lifecycle::migrate_legacy(store).await.unwrap();
    assert_eq!(report.bound, vec!["mydb".to_string()]);
    let binding = store.get_binding("mydb").await.unwrap().unwrap().value;
    assert_eq!(binding.branches.len(), 3);
    assert_eq!(binding.fence_of("dev"), fence);
    assert!(store.lookup("mydb:feature").await.unwrap().is_some());
}

/// Run every case in turn, each against a fresh backend from `make`: for
/// backends too costly to set up once per test. Keep in step with
/// [`lifecycle_conformance_tests!`](crate::lifecycle_conformance_tests).
/// A retracted graph source's index head can be cleared, so one created
/// again under its name publishes from `t` 0; a live one's is left alone.
/// A purge clears the index head of a frozen branch once it has released
/// that branch's index, and of no branch that is not frozen.
pub async fn a_frozen_branchs_index_head_clears<S: crate::NameServicePublisher>(store: &S) {
    use fluree_db_core::ContentKind::IndexRoot;
    let main = lifecycle::create_ledger(store, &id("mydb")).await.unwrap();
    let dev = lifecycle::create_branch(store, &name("mydb"), "dev", "main", None)
        .await
        .unwrap();
    lifecycle::create_branch(store, &name("mydb"), "fx", "dev", None)
        .await
        .unwrap();
    for (ledger, fence) in [("mydb:main", main.fence), ("mydb:dev", dev.fence)] {
        // Indexed, so committed.
        advance_commit(store, ledger, fence, 3).await;
        store
            .publish_index_allow_equal_fenced(
                ledger,
                WriteBasis::fenced(fence),
                3,
                &cid(IndexRoot, ledger),
            )
            .await
            .unwrap();
    }
    assert!(!store.clear_frozen_index("mydb:dev").await.unwrap(), "live");

    // With a child, the drop leaves the branch frozen.
    lifecycle::begin_drop_branch(store, &name("mydb"), "dev")
        .await
        .unwrap();
    assert!(store.clear_frozen_index("mydb:dev").await.unwrap());
    let dev = store.lookup("mydb:dev").await.unwrap().expect("kept");
    assert_eq!((dev.index_head_id, dev.index_t), (None, 0));
    assert!(!store.clear_frozen_index("mydb:main").await.unwrap());
    let main = store.lookup("mydb:main").await.unwrap().unwrap();
    assert_eq!(main.index_head_id, Some(cid(IndexRoot, "mydb:main")));
}

/// A graph source's index head is replaced at the same `t` by the write that
/// allows it, never at a lower one; the ordinary publish keeps the first.
pub async fn a_graph_source_index_is_replaced_at_the_same_t<S: crate::NameServicePublisher>(
    store: &S,
) {
    use crate::GraphSourceType;
    use fluree_db_core::ContentKind::IndexRoot;
    let head = || async {
        let record = store
            .lookup_graph_source("search:main")
            .await
            .unwrap()
            .expect("graph source");
        (record.index_id, record.index_t)
    };
    store
        .publish_graph_source(
            "search",
            "main",
            GraphSourceType::Bm25,
            "{}",
            &["docs:main".to_string()],
        )
        .await
        .unwrap();
    store
        .publish_graph_source_index("search", "main", &cid(IndexRoot, "a"), 5, &[])
        .await
        .unwrap();
    store
        .publish_graph_source_index("search", "main", &cid(IndexRoot, "b"), 5, &[])
        .await
        .unwrap();
    assert_eq!(head().await, (Some(cid(IndexRoot, "a")), 5));
    store
        .publish_graph_source_index_allow_equal("search", "main", &cid(IndexRoot, "b"), 5, &[])
        .await
        .unwrap();
    assert_eq!(head().await, (Some(cid(IndexRoot, "b")), 5));
    store
        .publish_graph_source_index_allow_equal("search", "main", &cid(IndexRoot, "c"), 4, &[])
        .await
        .unwrap();
    assert_eq!(head().await, (Some(cid(IndexRoot, "b")), 5));
}

pub async fn retracted_graph_source_index_resets<S: crate::NameServicePublisher>(store: &S) {
    use crate::{GraphSourceLookup, GraphSourceType};
    use fluree_db_core::{ContentId, ContentKind};

    let index = |n: &str| ContentId::new(ContentKind::IndexRoot, n.as_bytes());
    let deps = ["docs:main".to_string()];
    async fn head<S: GraphSourceLookup>(store: &S) -> (bool, Option<ContentId>, i64) {
        let record = store
            .lookup_graph_source("search:main")
            .await
            .unwrap()
            .expect("graph source");
        (record.retracted, record.index_id, record.index_t)
    }
    store
        .publish_graph_source("search", "main", GraphSourceType::Bm25, "{}", &deps)
        .await
        .unwrap();
    store
        .publish_graph_source_index("search", "main", &index("a"), 5, &[])
        .await
        .unwrap();
    store
        .reset_graph_source_index("search", "main")
        .await
        .unwrap();
    assert_eq!(head(store).await, (false, Some(index("a")), 5), "live");

    store.retract_graph_source("search", "main").await.unwrap();
    store
        .reset_graph_source_index("search", "main")
        .await
        .unwrap();
    store
        .publish_graph_source("search", "main", GraphSourceType::Bm25, "{}", &deps)
        .await
        .unwrap();
    store
        .publish_graph_source_index("search", "main", &index("b"), 1, &[])
        .await
        .unwrap();
    assert_eq!(head(store).await, (false, Some(index("b")), 1), "recreated");

    store
        .reset_graph_source_index("nothing", "main")
        .await
        .unwrap();
}

/// The resume-only entry points finish an operation already under way and
/// nothing else: never a drop, restore or branch drop of their own.
pub async fn resuming_starts_nothing<S: LifecycleStore>(store: &S) {
    lifecycle::create_ledger(store, &id("mydb")).await.unwrap();
    let dev = lifecycle::create_branch(store, &name("mydb"), "dev", "main", None)
        .await
        .unwrap();

    assert!(lifecycle::resume_drop_ledger(store, &name("mydb"))
        .await
        .unwrap()
        .is_none());
    let dev_fence = dev.fence.expect("fenced");
    for fence in [dev_fence, Fence::generate()] {
        assert!(
            lifecycle::resume_drop_branch(store, &name("mydb"), "dev", fence)
                .await
                .unwrap()
                .is_none(),
            "dev is not dropping"
        );
    }
    let binding = store.get_binding("mydb").await.unwrap().unwrap().value;
    assert_eq!(binding.state, BindingState::Active);
    assert!(!binding.listing("dev").unwrap().dropped);

    // A branch dropping under another fence is not the drop being resumed.
    lifecycle::begin_drop_branch(store, &name("mydb"), "dev")
        .await
        .unwrap();
    assert!(
        lifecycle::resume_drop_branch(store, &name("mydb"), "dev", Fence::generate())
            .await
            .unwrap()
            .is_none()
    );

    let dropped = lifecycle::drop_ledger(store, &name("mydb"), false)
        .await
        .unwrap()
        .unwrap();
    assert!(lifecycle::resume_restore(store, &dropped.instance)
        .await
        .unwrap()
        .is_none());
    assert_eq!(
        store
            .get_dropped(&dropped.instance)
            .await
            .unwrap()
            .unwrap()
            .value
            .state,
        DroppedState::Dropped
    );
    assert!(store.get_binding("mydb").await.unwrap().is_none());
}

/// A create that stops is rolled back only at the version it was seen at: a
/// renewed claim is left alone, and a rolled-back creator can neither renew
/// nor activate. The name is free again afterwards.
pub async fn stopped_create_is_rolled_back_unless_renewed<S: LifecycleStore>(store: &S) {
    let mut pending = lifecycle::begin_create(store, &id("mydb")).await.unwrap();
    let seen = store.get_binding("mydb").await.unwrap().unwrap().version;

    assert!(lifecycle::renew_claim(store, &mut pending).await.unwrap());
    assert!(
        lifecycle::rollback_create(store, "mydb", seen)
            .await
            .unwrap()
            .is_none(),
        "renewed since it was seen"
    );
    assert!(store.raw_record("mydb:main").await.unwrap().is_some());

    let seen = store.get_binding("mydb").await.unwrap().unwrap().version;
    let rolled_back = lifecycle::rollback_create(store, "mydb", seen)
        .await
        .unwrap()
        .expect("rolled back");
    assert_eq!(rolled_back.instance, pending.instance);
    assert!(store.get_binding("mydb").await.unwrap().is_none());
    assert!(store.raw_record("mydb:main").await.unwrap().is_none());

    assert!(!lifecycle::renew_claim(store, &mut pending).await.unwrap());
    assert!(lifecycle::activate(store, &pending).await.is_err());
    lifecycle::create_ledger(store, &id("mydb")).await.unwrap();

    // An active ledger is not a create to roll back.
    let active = store.get_binding("mydb").await.unwrap().unwrap().version;
    assert!(lifecycle::rollback_create(store, "mydb", active)
        .await
        .unwrap()
        .is_none());
    assert!(store.get_binding("mydb").await.unwrap().is_some());
}

/// A creator rolled back while paused, resumed after another ledger took the
/// name, finds that ledger's record at its key and deletes nothing.
pub async fn a_rolled_back_creator_deletes_nothing<S: LifecycleStore + crate::NameServiceLookup>(
    store: &S,
) {
    let stale = lifecycle::begin_create(store, &id("mydb")).await.unwrap();
    let seen = store.get_binding("mydb").await.unwrap().unwrap().version;
    lifecycle::rollback_create(store, "mydb", seen)
        .await
        .unwrap()
        .expect("rolled back");
    let live = lifecycle::create_ledger(store, &id("mydb")).await.unwrap();

    let resumed = NsRecord {
        storage_root: None,
        ..stale.record.clone()
    };
    assert!(matches!(
        lifecycle::insert_fenced(store, &resumed).await.unwrap_err(),
        NameServiceError::Conflict(_)
    ));
    let record = store
        .lookup("mydb:main")
        .await
        .unwrap()
        .expect("still live");
    assert_eq!(record.fence, live.fence);
}

/// A restore that made its ledger visible and stopped before forgetting its
/// entry leaves that entry restoring. Dropping the ledger replaces the entry
/// rather than adopt it, so the stale restore cannot be resumed.
pub async fn drop_replaces_a_finished_restores_entry<S: LifecycleStore>(store: &S) {
    lifecycle::create_ledger(store, &id("mydb")).await.unwrap();
    let dropped = lifecycle::drop_ledger(store, &name("mydb"), false)
        .await
        .unwrap()
        .unwrap();
    let stale = store
        .get_dropped(&dropped.instance)
        .await
        .unwrap()
        .unwrap()
        .value;
    lifecycle::restore_dropped(store, &dropped.instance)
        .await
        .unwrap();
    let fences = stale
        .branches
        .iter()
        .map(|r| crate::BranchFence::new(&r.branch, Fence::generate()))
        .collect();
    let leftover = crate::DroppedLedger {
        state: DroppedState::Restoring { fences },
        ..stale
    };
    store
        .cas_dropped(&dropped.instance, None, Some(&leftover))
        .await
        .unwrap();

    lifecycle::drop_ledger(store, &name("mydb"), false)
        .await
        .unwrap()
        .expect("dropped");
    let entry = store
        .get_dropped(&dropped.instance)
        .await
        .unwrap()
        .unwrap()
        .value;
    assert_eq!(entry.state, DroppedState::Dropped);
    assert!(lifecycle::resume_restore(store, &dropped.instance)
        .await
        .unwrap()
        .is_none());
    assert!(
        store.get_binding("mydb").await.unwrap().is_none(),
        "stays dropped"
    );
}

/// A create under way cannot be dropped: it has nothing a drop could keep.
/// Rolling it back is what frees the name.
pub async fn a_create_under_way_is_not_dropped<S: LifecycleStore>(store: &S) {
    lifecycle::begin_create(store, &id("mydb")).await.unwrap();
    assert!(matches!(
        lifecycle::drop_ledger(store, &name("mydb"), true)
            .await
            .unwrap_err(),
        NameServiceError::Conflict(_)
    ));
    assert_eq!(
        store
            .get_binding("mydb")
            .await
            .unwrap()
            .unwrap()
            .value
            .state,
        BindingState::Creating
    );
}

/// A dropped branch has no heads, status or config to read.
pub async fn a_dropped_branch_reads_as_absent<S: crate::NameServicePublisher>(store: &S) {
    use crate::RefKind;
    lifecycle::create_ledger(store, &id("mydb")).await.unwrap();
    lifecycle::drop_ledger(store, &name("mydb"), false)
        .await
        .unwrap();
    assert!(store.heads("mydb:main").await.unwrap().is_none());
    for kind in [RefKind::CommitHead, RefKind::IndexHead] {
        assert!(store.get_ref("mydb:main", kind).await.unwrap().is_none());
    }
    assert!(store.get_status("mydb:main").await.unwrap().is_none());
    assert!(store.get_config("mydb:main").await.unwrap().is_none());
    assert!(store
        .get_reasoning_indexes("mydb:main")
        .await
        .unwrap()
        .is_none());
}

/// `live_head` is the commit head of the record `lookup` returns wherever
/// that record is live, and `None` elsewhere: a dropped branch still listed,
/// a dropped ledger, an unknown name, and a graph source.
pub async fn live_head_agrees_with_lookup<S: crate::NameServicePublisher>(store: &S) {
    let main = lifecycle::create_ledger(store, &id("mydb")).await.unwrap();
    advance_commit(store, "mydb:main", main.fence, 3).await;
    lifecycle::create_branch(store, &name("mydb"), "dev", "main", None)
        .await
        .unwrap();
    lifecycle::create_branch(store, &name("mydb"), "gone", "main", None)
        .await
        .unwrap();
    lifecycle::create_branch(store, &name("mydb"), "child", "gone", None)
        .await
        .unwrap();
    // Deferred while it has a child: it stays listed, as dropped.
    lifecycle::begin_drop_branch(store, &name("mydb"), "gone")
        .await
        .unwrap();
    lifecycle::create_ledger(store, &id("other")).await.unwrap();
    lifecycle::drop_ledger(store, &name("other"), false)
        .await
        .unwrap();
    store
        .publish_graph_source("source", "main", crate::GraphSourceType::Bm25, "{}", &[])
        .await
        .unwrap();

    for (ledger_id, live) in [
        ("mydb:main", true),
        ("mydb:dev", true),
        ("mydb:gone", false),
        ("other:main", false),
        ("unknown:main", false),
        ("source:main", false),
    ] {
        let head = store.live_head(ledger_id).await.unwrap();
        let record = store.lookup(ledger_id).await.unwrap();
        assert_eq!(head.is_some(), live, "{ledger_id}: {record:?}");
        let live_record = record.filter(|r| !r.retracted);
        assert_eq!(head, live_record.map(crate::LiveHead::from), "{ledger_id}");
    }
    let main = store.live_head("mydb:main").await.unwrap().unwrap();
    assert_eq!(main.commit.t, 3);
    assert!(main.commit.id.is_some());
}

/// A sample reasoning-indexes document with one active index.
fn sample_heads(v: i64, revision: u64) -> crate::ReasoningIndexes {
    use fluree_db_core::reasoning_index::{
        ClockPolicy, ErasureEpoch, ReasoningIndexEntry, ReasoningIndexId, Registration,
        RegistrationState, SemanticKey,
    };
    let mut indexes = std::collections::BTreeMap::new();
    indexes.insert(
        ReasoningIndexId::parse("01JC0000000000000000000000").unwrap(),
        ReasoningIndexEntry {
            registration: Registration {
                revision,
                semantics: SemanticKey {
                    program: cid(fluree_db_core::ContentKind::LedgerConfig, "program"),
                    reasoned_graph: None,
                    clock: ClockPolicy::SnapshotCommitTime,
                },
                program: serde_json::json!({"reasoning": "owl2rl"}),
                state: RegistrationState::Active,
            },
            floor: ErasureEpoch(0),
            head: None,
        },
    );
    crate::ReasoningIndexes { v, indexes }
}

/// A soft-dropped ledger keeps each branch's reasoning-indexes document in its
/// entry, and a restore writes it back under the fresh fence; the old fence
/// takes no write.
pub async fn reasoning_indexes_survive_drop_and_restore<S: crate::NameServicePublisher>(store: &S) {
    let created = lifecycle::create_ledger(store, &id("mydb")).await.unwrap();
    let doc = sample_heads(1, 3);
    store
        .push_reasoning_indexes_fenced("mydb:main", created.fence, 0, &doc)
        .await
        .unwrap();
    let dropped = lifecycle::drop_ledger(store, &name("mydb"), false)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(dropped.entry.reasoning_indexes.get("main"), Some(&doc));
    assert!(store
        .get_reasoning_indexes("mydb:main")
        .await
        .unwrap()
        .is_none());

    let restored = lifecycle::restore_dropped(store, &dropped.instance)
        .await
        .unwrap();
    let fence = restored[0].fence;
    let back = store
        .get_reasoning_indexes("mydb:main")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(back.indexes, doc.indexes);
    assert_fenced(
        store
            .push_reasoning_indexes_fenced(
                "mydb:main",
                created.fence,
                back.v,
                &sample_heads(back.v + 1, 4),
            )
            .await,
        "push_reasoning_indexes with the fence from before the drop",
    );
    assert_eq!(
        store
            .push_reasoning_indexes_fenced("mydb:main", fence, back.v, &sample_heads(back.v + 1, 4))
            .await
            .unwrap(),
        crate::ReasoningIndexesCasResult::Updated
    );
}

/// A branch's reasoning-indexes document swaps on its version under the
/// branch fence; a conflict carries the document as it stands, and commit
/// and index publication leave it alone.
pub async fn reasoning_indexes_swap_on_version<S: crate::NameServicePublisher>(store: &S) {
    use fluree_db_core::ContentKind::IndexRoot;
    let created = lifecycle::create_ledger(store, &id("mydb")).await.unwrap();
    let fence = created.fence;
    let unborn = store
        .get_reasoning_indexes("mydb:main")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(unborn.v, 0);
    assert!(unborn.indexes.is_empty());

    let first = sample_heads(1, 1);
    assert_eq!(
        store
            .push_reasoning_indexes_fenced("mydb:main", fence, 0, &first)
            .await
            .unwrap(),
        crate::ReasoningIndexesCasResult::Updated
    );
    // A writer that read v=0 loses, and is handed the current document.
    let stale = sample_heads(1, 7);
    assert_eq!(
        store
            .push_reasoning_indexes_fenced("mydb:main", fence, 0, &stale)
            .await
            .unwrap(),
        crate::ReasoningIndexesCasResult::Conflict {
            actual: Some(first.clone())
        }
    );
    // The version must advance.
    assert!(matches!(
        store
            .push_reasoning_indexes_fenced("mydb:main", fence, 1, &sample_heads(1, 2))
            .await
            .unwrap(),
        crate::ReasoningIndexesCasResult::Conflict { .. }
    ));

    advance_commit(store, "mydb:main", fence, 1).await;
    store
        .publish_index_fenced(
            "mydb:main",
            WriteBasis::fenced(fence),
            1,
            &cid(IndexRoot, "i1"),
        )
        .await
        .unwrap();
    assert_eq!(
        store.get_reasoning_indexes("mydb:main").await.unwrap(),
        Some(first.clone())
    );

    let second = sample_heads(2, 2);
    assert_eq!(
        store
            .push_reasoning_indexes_fenced("mydb:main", fence, 1, &second)
            .await
            .unwrap(),
        crate::ReasoningIndexesCasResult::Updated
    );
    assert_eq!(
        store.get_reasoning_indexes("mydb:main").await.unwrap(),
        Some(second)
    );
    assert!(store
        .get_reasoning_indexes("other:main")
        .await
        .unwrap()
        .is_none());
}

/// Fields a later version wrote into a binding survive this version's
/// rewrites of it.
pub async fn unknown_binding_fields_survive_rewrites<S: LifecycleStore>(store: &S) {
    lifecycle::create_ledger(store, &id("mydb")).await.unwrap();
    let current = store.get_binding("mydb").await.unwrap().unwrap();
    let mut later = current.value.clone();
    later
        .extra
        .insert("future".to_string(), serde_json::json!({"x": 1}));
    later.branches[0]
        .extra
        .insert("future".to_string(), serde_json::json!(2));
    store
        .cas_binding("mydb", Some(current.version), Some(&later))
        .await
        .unwrap();

    lifecycle::create_branch(store, &name("mydb"), "dev", "main", None)
        .await
        .unwrap();
    let binding = store.get_binding("mydb").await.unwrap().unwrap().value;
    assert_eq!(
        binding.extra.get("future"),
        Some(&serde_json::json!({"x": 1}))
    );
    assert_eq!(
        binding.listing("main").unwrap().extra.get("future"),
        Some(&serde_json::json!(2))
    );
}

pub async fn run_all<S, F, Fut>(mut make: F)
where
    S: crate::NameServicePublisher,
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = S>,
{
    create_claims_the_name(&make().await).await;
    drop_frees_the_name(&make().await).await;
    restore_reinstates_under_fresh_fences(&make().await).await;
    restore_keeps_branch_configs(&make().await).await;
    an_interrupted_restore_shows_no_branch_without_its_config(&make().await).await;
    an_entry_without_configs_restores_with_none(&make().await).await;
    a_thawed_record_takes_writes_again(&make().await).await;
    restore_into_a_taken_name_is_refused(&make().await).await;
    a_restore_an_older_records_blocks_is_undone(&make().await).await;
    hard_drop_purges(&make().await).await;
    soft_dropped_ledger_can_be_purged(&make().await).await;
    create_branch_lists_and_counts(&make().await).await;
    unfinished_branch_create_is_taken_over(&make().await).await;
    garbage_record_does_not_block_create(&make().await).await;
    unfenced_record_is_never_deleted(&make().await).await;
    interrupted_drop_resumes(&make().await).await;
    abandoned_create_frees_the_name(&make().await).await;
    fenced_record_writes_check_the_fence(&make().await).await;
    stale_binding_version_never_matches_a_reused_name(&make().await).await;
    listings_skip_registry_state(&make().await).await;
    leaf_branch_drop_frees_the_branch(&make().await).await;
    branch_with_children_drop_is_deferred(&make().await).await;
    a_branch_being_created_reads_as_absent(&make().await).await;
    a_taken_over_branch_create_counts_once(&make().await).await;
    a_rolled_back_branch_create_fails(&make().await).await;
    a_parent_frees_after_its_last_childs_drop_stopped(&make().await).await;
    restore_keeps_dropped_branches_dropped(&make().await).await;
    mirror_binds_the_origin_instance(&make().await).await;
    writes_present_the_branch_fence(&make().await).await;
    frozen_branch_refuses_writes(&make().await).await;
    stale_writers_are_refused_across_drop_and_restore(&make().await).await;
    unbound_record_is_invisible_and_takes_no_writes(&make().await).await;
    publication_never_creates_a_record(&make().await).await;
    migration_binds_legacy_ledgers(&make().await).await;
    migration_registers_soft_dropped_ledgers(&make().await).await;
    interrupted_migration_resumes(&make().await).await;
    retracted_graph_source_index_resets(&make().await).await;
    resuming_starts_nothing(&make().await).await;
    stopped_create_is_rolled_back_unless_renewed(&make().await).await;
    a_rolled_back_creator_deletes_nothing(&make().await).await;
    drop_replaces_a_finished_restores_entry(&make().await).await;
    a_create_under_way_is_not_dropped(&make().await).await;
    a_dropped_branch_reads_as_absent(&make().await).await;
    unknown_binding_fields_survive_rewrites(&make().await).await;
    a_graph_source_keeps_its_key(&make().await).await;
    a_mirrored_index_head_reads_and_swaps_as_one(&make().await).await;
    an_unmirrored_branch_with_children_is_kept(&make().await).await;
    a_rerun_migration_binds_late_legacy_records(&make().await).await;
    a_rerun_migration_keeps_a_stopped_branch_drop_dropped(&make().await).await;
    reasoning_indexes_swap_on_version(&make().await).await;
    reasoning_indexes_survive_drop_and_restore(&make().await).await;
    a_ledger_drop_takes_a_legacy_branch_with_it(&make().await).await;
    live_head_agrees_with_lookup(&make().await).await;
    every_index_head_change_raises_its_seq(&make().await).await;
    a_publish_below_a_mirrored_head_changes_nothing(&make().await).await;
}

/// The writes a purge makes, which the backends it runs on support (file,
/// memory, and the Raft nameservice, whose suite runs them itself).
#[macro_export]
macro_rules! purge_conformance_tests {
    ($make:expr) => {
        $crate::lifecycle_conformance_tests!(@cases $make;
            a_frozen_branchs_index_head_clears,
            a_graph_source_index_is_replaced_at_the_same_t,
        );
    };
}

/// Expand to one `#[tokio::test]` per conformance case, each against a fresh
/// backend from `$make`: an async expression evaluating to `(backend, guard)`,
/// where `guard` keeps whatever the backend needs (a temporary directory)
/// alive for the test.
#[macro_export]
macro_rules! lifecycle_conformance_tests {
    ($make:expr) => {
        $crate::lifecycle_conformance_tests!(@cases $make;
            create_claims_the_name,
            drop_frees_the_name,
            restore_reinstates_under_fresh_fences,
            restore_keeps_branch_configs,
            an_interrupted_restore_shows_no_branch_without_its_config,
            an_entry_without_configs_restores_with_none,
            a_thawed_record_takes_writes_again,
            restore_into_a_taken_name_is_refused,
            a_restore_an_older_records_blocks_is_undone,
            hard_drop_purges,
            soft_dropped_ledger_can_be_purged,
            create_branch_lists_and_counts,
            unfinished_branch_create_is_taken_over,
            garbage_record_does_not_block_create,
            unfenced_record_is_never_deleted,
            interrupted_drop_resumes,
            abandoned_create_frees_the_name,
            fenced_record_writes_check_the_fence,
            stale_binding_version_never_matches_a_reused_name,
            listings_skip_registry_state,
            leaf_branch_drop_frees_the_branch,
            branch_with_children_drop_is_deferred,
            a_branch_being_created_reads_as_absent,
            a_taken_over_branch_create_counts_once,
            a_rolled_back_branch_create_fails,
            a_parent_frees_after_its_last_childs_drop_stopped,
            restore_keeps_dropped_branches_dropped,
            mirror_binds_the_origin_instance,
            writes_present_the_branch_fence,
            frozen_branch_refuses_writes,
            stale_writers_are_refused_across_drop_and_restore,
            unbound_record_is_invisible_and_takes_no_writes,
            publication_never_creates_a_record,
            migration_binds_legacy_ledgers,
            migration_registers_soft_dropped_ledgers,
            interrupted_migration_resumes,
            retracted_graph_source_index_resets,
            resuming_starts_nothing,
            stopped_create_is_rolled_back_unless_renewed,
            a_rolled_back_creator_deletes_nothing,
            drop_replaces_a_finished_restores_entry,
            a_create_under_way_is_not_dropped,
            a_dropped_branch_reads_as_absent,
            unknown_binding_fields_survive_rewrites,
            a_graph_source_keeps_its_key,
            a_mirrored_index_head_reads_and_swaps_as_one,
            an_unmirrored_branch_with_children_is_kept,
            a_rerun_migration_binds_late_legacy_records,
            a_rerun_migration_keeps_a_stopped_branch_drop_dropped,
            reasoning_indexes_swap_on_version,
            reasoning_indexes_survive_drop_and_restore,
            a_ledger_drop_takes_a_legacy_branch_with_it,
            live_head_agrees_with_lookup,
            every_index_head_change_raises_its_seq,
            a_publish_below_a_mirrored_head_changes_nothing,
        );
    };
    (@cases $make:expr; $($case:ident),* $(,)?) => {
        $(
            #[tokio::test]
            async fn $case() {
                let (store, _guard) = $make;
                $crate::conformance::$case(&store).await;
            }
        )*
    };
}
