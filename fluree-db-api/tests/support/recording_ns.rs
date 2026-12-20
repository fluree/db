//! A read-only nameservice that records every id it is asked about and
//! delegates to the real one, so a test can see which ledgers a query read.

use async_trait::async_trait;
use fluree_db_nameservice::{
    ConfigLookup, ConfigValue, GraphSourceLookup, GraphSourceRecord, LedgerHeads, LiveHead,
    NameServiceError, NameServiceLookup, NameServicePublisher, NsLookupResult, NsRecord, RefKind,
    RefLookup, RefValue, Result, StatusLookup, StatusValue,
};
use futures::future::BoxFuture;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

/// What a lookup asked about a record.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Asked {
    /// A read of a ledger's (or any resource's) own record or heads.
    Record,
    /// A read of only a live ledger's commit head.
    LiveHead,
    /// A probe for a graph-source record under the id.
    GraphSource,
}

#[derive(Debug)]
pub struct RecordingLookups {
    inner: Arc<dyn NameServicePublisher>,
    asked: Mutex<Vec<(Asked, String)>>,
    failing: AtomicBool,
    after_live_head: Mutex<Option<AfterLiveHead>>,
    /// While `true`, full record lookups wait ([`Self::hold_lookups`]).
    held: tokio::sync::watch::Sender<bool>,
}

/// What to run once the head of the named ledger has been read.
struct AfterLiveHead(String, BoxFuture<'static, ()>);

impl std::fmt::Debug for AfterLiveHead {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("AfterLiveHead").field(&self.0).finish()
    }
}

impl RecordingLookups {
    pub fn new(inner: Arc<dyn NameServicePublisher>) -> Self {
        Self {
            inner,
            asked: Mutex::new(Vec::new()),
            failing: AtomicBool::new(false),
            after_live_head: Mutex::new(None),
            held: tokio::sync::watch::Sender::new(false),
        }
    }

    /// Hold every full record lookup until [`Self::release_lookups`], as a
    /// slow nameservice would: a load that began stays in flight, and others
    /// asking for the same ledger meanwhile wait on it.
    pub fn hold_lookups(&self) {
        self.held.send_replace(true);
    }

    /// Let held lookups, and every one after, answer.
    pub fn release_lookups(&self) {
        self.held.send_replace(false);
    }

    /// Run `then` to completion between the next read of `id`'s live head and
    /// its answer, so the caller gets the head from before it.
    pub fn after_next_live_head(
        &self,
        id: &str,
        then: impl std::future::Future<Output = ()> + Send + 'static,
    ) {
        *self.after_live_head.lock().unwrap() = Some(AfterLiveHead(id.to_string(), Box::pin(then)));
    }

    /// Fail every full record lookup from now on, or stop failing them.
    pub fn fail_lookups(&self, failing: bool) {
        self.failing.store(failing, Ordering::Relaxed);
    }

    /// Whether any lookup named an id containing `needle`.
    pub fn asked_about(&self, needle: &str) -> bool {
        self.asked
            .lock()
            .unwrap()
            .iter()
            .any(|(_, id)| id.contains(needle))
    }

    /// Every id whose own record a lookup read (graph-source probes aside).
    pub fn records_read(&self) -> Vec<String> {
        self.asked
            .lock()
            .unwrap()
            .iter()
            .filter(|(kind, _)| *kind != Asked::GraphSource)
            .map(|(_, id)| id.clone())
            .collect()
    }

    /// Everything asked, in order.
    pub fn asked(&self) -> Vec<(Asked, String)> {
        self.asked.lock().unwrap().clone()
    }

    fn record(&self, kind: Asked, id: &str) {
        self.asked.lock().unwrap().push((kind, id.to_string()));
    }
}

#[async_trait]
impl GraphSourceLookup for RecordingLookups {
    async fn lookup_graph_source(&self, id: &str) -> Result<Option<GraphSourceRecord>> {
        self.record(Asked::GraphSource, id);
        self.inner.lookup_graph_source(id).await
    }
    async fn lookup_any(&self, id: &str) -> Result<NsLookupResult> {
        self.record(Asked::Record, id);
        self.inner.lookup_any(id).await
    }
    async fn all_graph_source_records(&self) -> Result<Vec<GraphSourceRecord>> {
        self.inner.all_graph_source_records().await
    }
}

#[async_trait]
impl RefLookup for RecordingLookups {
    async fn get_ref(&self, id: &str, kind: RefKind) -> Result<Option<RefValue>> {
        self.record(Asked::Record, id);
        self.inner.get_ref(id, kind).await
    }
}

#[async_trait]
impl StatusLookup for RecordingLookups {
    async fn get_status(&self, id: &str) -> Result<Option<StatusValue>> {
        self.record(Asked::Record, id);
        self.inner.get_status(id).await
    }
}

#[async_trait]
impl ConfigLookup for RecordingLookups {
    async fn get_config(&self, id: &str) -> Result<Option<ConfigValue>> {
        self.record(Asked::Record, id);
        self.inner.get_config(id).await
    }
}

#[async_trait]
impl fluree_db_nameservice::ReasoningIndexesLookup for RecordingLookups {
    async fn get_reasoning_indexes(
        &self,
        id: &str,
    ) -> Result<Option<fluree_db_nameservice::ReasoningIndexes>> {
        self.record(Asked::Record, id);
        self.inner.get_reasoning_indexes(id).await
    }
}

#[async_trait]
impl NameServiceLookup for RecordingLookups {
    async fn lookup(&self, id: &str) -> Result<Option<NsRecord>> {
        self.record(Asked::Record, id);
        // Other tasks run meanwhile, as they do while a remote one answers.
        tokio::task::yield_now().await;
        let _ = self.held.subscribe().wait_for(|held| !*held).await;
        if self.failing.load(Ordering::Relaxed) {
            return Err(NameServiceError::storage("lookups are failing"));
        }
        self.inner.lookup(id).await
    }
    async fn all_records(&self) -> Result<Vec<NsRecord>> {
        self.inner.all_records().await
    }
    async fn branch_records(&self, name: &str) -> Result<Vec<NsRecord>> {
        self.inner.branch_records(name).await
    }
    async fn heads(&self, id: &str) -> Result<Option<LedgerHeads>> {
        self.record(Asked::Record, id);
        self.inner.heads(id).await
    }
    async fn live_head(&self, id: &str) -> Result<Option<LiveHead>> {
        self.record(Asked::LiveHead, id);
        let head = self.inner.live_head(id).await;
        let then = self
            .after_live_head
            .lock()
            .unwrap()
            .take_if(|AfterLiveHead(ledger, _)| ledger == id);
        if let Some(AfterLiveHead(_, then)) = then {
            then.await;
        }
        head
    }
}
