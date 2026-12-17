//! What a query context's ids and `Sid`s are read through.

use crate::binary_range::BinaryRangeProvider;
use fluree_db_binary_index::{BinaryGraphView, BinaryIndexStore, TermView};
use fluree_db_core::dict_novelty::DictNovelty;
use fluree_db_core::{GraphId, LedgerSnapshot, NamespaceTable};
use std::sync::Arc;

/// The namespace table, index store and dictionary novelty one snapshot's
/// terms are read through.
///
/// A subject or string id names a term in one store and one dictionary
/// novelty, and a namespace code names a prefix in one table. A reader takes
/// the three from a snapshot as this one value, so it cannot hold a store
/// without the novelty and the namespaces its ids are spelled with.
#[derive(Clone)]
pub struct TermSource {
    namespaces: Arc<NamespaceTable>,
    store: Option<Arc<BinaryIndexStore>>,
    dict_novelty: Option<Arc<DictNovelty>>,
}

impl TermSource {
    /// `snapshot`'s terms: its namespace table, and the store and dictionary
    /// novelty of its range provider when it has one.
    pub fn of(snapshot: &LedgerSnapshot) -> Self {
        let provider = binary_range_provider(snapshot);
        Self {
            namespaces: snapshot.shared_namespaces(),
            store: provider.map(|p| Arc::clone(p.store())),
            dict_novelty: provider.map(|p| Arc::clone(p.dict_novelty())),
        }
    }

    /// `snapshot`'s namespace table with no index to read: every term is a
    /// `Sid`.
    pub fn without_index(snapshot: &LedgerSnapshot) -> Self {
        Self {
            namespaces: snapshot.shared_namespaces(),
            store: None,
            dict_novelty: None,
        }
    }

    /// This source reading ids through `store`.
    pub fn with_store(mut self, store: Arc<BinaryIndexStore>) -> Self {
        self.store = Some(store);
        self
    }

    /// This source reading ids past the store's through `dict_novelty`.
    pub fn with_dict_novelty(mut self, dict_novelty: Arc<DictNovelty>) -> Self {
        self.dict_novelty = Some(dict_novelty);
        self
    }

    /// This source spelling namespace codes from `namespaces` instead of the
    /// snapshot's table: a write in flight reads terms through the table it
    /// staged on, which holds the namespaces it registers.
    pub fn with_namespaces(mut self, namespaces: Arc<NamespaceTable>) -> Self {
        self.namespaces = namespaces;
        self
    }

    /// Read no index from here on.
    pub fn drop_index(&mut self) {
        self.store = None;
        self.dict_novelty = None;
    }

    #[inline]
    pub fn namespaces(&self) -> &Arc<NamespaceTable> {
        &self.namespaces
    }

    #[inline]
    pub fn store(&self) -> Option<&Arc<BinaryIndexStore>> {
        self.store.as_ref()
    }

    #[inline]
    pub fn dict_novelty(&self) -> Option<&Arc<DictNovelty>> {
        self.dict_novelty.as_ref()
    }

    /// Whether an id read through this source names the same term through
    /// `other`: both read one store and one dictionary novelty.
    pub fn shares_ids_with(&self, other: &TermSource) -> bool {
        same(self.store(), other.store()) && same(self.dict_novelty(), other.dict_novelty())
    }

    /// [`Self::shares_ids_with`] the source [`Self::of`] would build for
    /// `snapshot`, without building it.
    pub(crate) fn shares_ids_with_snapshot(&self, snapshot: &LedgerSnapshot) -> bool {
        let provider = binary_range_provider(snapshot);
        same(self.store(), provider.map(BinaryRangeProvider::store))
            && same(
                self.dict_novelty(),
                provider.map(BinaryRangeProvider::dict_novelty),
            )
    }

    /// The store and dictionary novelty ids are read through, by address.
    pub(crate) fn id_key(&self) -> (Option<usize>, Option<usize>) {
        (
            self.store.as_ref().map(|s| Arc::as_ptr(s) as usize),
            self.dict_novelty.as_ref().map(|d| Arc::as_ptr(d) as usize),
        )
    }

    /// The decoder for this source's ids; `None` with no store.
    pub fn term_view(&self) -> Option<TermView> {
        let store = self.store.as_ref()?;
        Some(
            TermView::new(Arc::clone(store), self.dict_novelty.clone())
                .with_namespaces(Arc::clone(&self.namespaces)),
        )
    }

    /// Graph `g_id` of this source's store; `None` with no store.
    pub fn graph_view(&self, g_id: GraphId) -> Option<BinaryGraphView> {
        self.store
            .as_ref()
            .map(|store| self.graph_view_in(store, g_id))
    }

    /// Graph `g_id` of `store`, read through this source's dictionary novelty
    /// and namespace table: for a reader handed the store of a scope member,
    /// which shares them ([`Self::shares_ids_with`]).
    pub fn graph_view_in(&self, store: &Arc<BinaryIndexStore>, g_id: GraphId) -> BinaryGraphView {
        BinaryGraphView::with_novelty(Arc::clone(store), g_id, self.dict_novelty.clone())
            .with_namespaces(Arc::clone(&self.namespaces))
    }
}

/// Whether `a` and `b` are one shared value, or both absent.
fn same<T>(a: Option<&Arc<T>>, b: Option<&Arc<T>>) -> bool {
    match (a, b) {
        (Some(a), Some(b)) => Arc::ptr_eq(a, b),
        (None, None) => true,
        _ => false,
    }
}

/// The snapshot's `RangeProvider` as a [`BinaryRangeProvider`].
pub(crate) fn binary_range_provider(snapshot: &LedgerSnapshot) -> Option<&BinaryRangeProvider> {
    snapshot
        .range_provider
        .as_ref()
        .and_then(|rp| rp.as_any().downcast_ref::<BinaryRangeProvider>())
}
