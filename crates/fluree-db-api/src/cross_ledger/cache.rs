//! Per-instance governance artifact cache.
//!
//! Lives on the `Fluree` handle so resolved artifacts are shareable
//! across requests and across every data ledger that references the
//! same `(ArtifactKind, model_ledger_id, graph_iri, model head)` of the
//! same model ledger instance.
//! That is the property that makes "model edit propagates atomically
//! to every governed dataset" cheap — one cache entry is reused by
//! every D that points at the same M graph at the same M head.
//!
//! Phase 1a uses a Moka TinyLFU cache bounded by entry count. Unifying
//! with `fluree-db-binary-index::LeafletCache`'s byte budget is a
//! follow-up: the binary-index crate sits below `fluree-db-api`,
//! `fluree-db-policy`, and the cross-ledger module, so caching typed
//! `ResolvedGraph` values there would be a layering inversion. The
//! follow-up adds an opaque-blob variant to `LeafletCache`, serializes
//! the artifact to bytes at this boundary, and re-uses the existing
//! `FLUREE_LEAFLET_CACHE_BYTES` budget. Deferred until the artifact
//! representation stabilizes.
//!
//! The cache is read- and write-only on the resolver hot path:
//!
//! - Resolver: per-request memo miss → cache lookup → cache miss
//!   triggers materialization → write back into both per-request memo
//!   and instance cache → return.
//! - Cache invalidation is implicit: every new head of M, including one
//!   that repeats an earlier `t` (M dropped and recreated, or rebased),
//!   has a new head commit and therefore a new key. Old entries age out
//!   under TinyLFU eviction. There is no watermark-on-write channel.
//!   The key also carries M's instance, so no entry crosses a drop and
//!   recreate of M.

use super::types::{ResolutionKey, ResolvedGraph};
use fluree_db_core::{ContentId, GraphId, InstanceId, LedgerId};
// moka's eviction clock reads std::time::Instant at cache construction, which
// aborts on wasm32-unknown-unknown; use core's clock-free LRU stand-in there.
#[cfg(target_arch = "wasm32")]
use fluree_db_core::wasm_cache::Cache;
#[cfg(not(target_arch = "wasm32"))]
use moka::sync::Cache;
use std::sync::Arc;

/// Default maximum number of cache entries.
///
/// Sized for governance artifacts, which are coarser than leaflets —
/// a few thousand `(model, graph, t)` triples cover most realistic
/// fleets. Phase 1a doesn't expose a tuning knob; if memory pressure
/// becomes a concern the right fix is the byte-budget unification
/// described in the module doc.
const DEFAULT_MAX_ENTRIES: u64 = 4_096;

/// A [`ResolutionKey`] with the instance of the model ledger it names.
pub(crate) type GovernanceKey = (Option<InstanceId>, ResolutionKey);

/// Per-instance cache of resolved cross-ledger governance artifacts.
///
/// Thin wrapper around `moka::sync::Cache` so the cache type is named
/// and discoverable. Cheap to clone via `Arc`.
#[derive(Debug)]
pub struct GovernanceCache {
    inner: Cache<GovernanceKey, Arc<ResolvedGraph>>,
    /// See [`ViewVerdictKey`].
    view_verdicts: Cache<ViewVerdictKey, bool>,
}

/// Whether a request's policy gives an unrestricted view of a ledger at a
/// commit: the ledger, the commit, the policy inputs by content
/// (`ViewGovernance::digest`), and the ledger's graphs dropped since the
/// commit with the `t` of each one's latest drop. A commit's config and
/// policies never change, so neither does the answer until a later drop
/// takes a graph they are read from (as of every earlier `t`), and a request
/// that reads the rules of a ledger at a past commit does not open the ledger
/// there to ask again. A new drop is a new key: the answer is asked once
/// more, as of the drops there are now. A policy read from another ledger
/// moves with that ledger, so an answer that read one is not kept.
pub(crate) type ViewVerdictKey = (LedgerId, ContentId, [u8; 32], Vec<(GraphId, i64)>);

impl GovernanceCache {
    /// Build a cache with the default capacity.
    pub fn new() -> Self {
        Self::with_capacity(DEFAULT_MAX_ENTRIES)
    }

    /// Build a cache with a custom entry-count limit. Useful for tests
    /// that want a small cache to exercise eviction, or for embedded
    /// builds that want a tighter ceiling.
    pub fn with_capacity(max_entries: u64) -> Self {
        Self {
            inner: Cache::builder().max_capacity(max_entries).build(),
            view_verdicts: Cache::builder().max_capacity(max_entries).build(),
        }
    }

    /// Whether the keyed policy inputs give an unrestricted view, if known.
    pub(crate) fn unrestricted_view(&self, key: &ViewVerdictKey) -> Option<bool> {
        self.view_verdicts.get(key)
    }

    /// Record whether the keyed policy inputs give an unrestricted view.
    pub(crate) fn record_view(&self, key: ViewVerdictKey, unrestricted: bool) {
        self.view_verdicts.insert(key, unrestricted);
    }

    /// Look up a resolved artifact. Returns `Some(Arc)` on hit; the
    /// returned Arc is shared with the cache and any other live
    /// references, so a cache hit is a cheap pointer clone.
    pub(crate) fn get(&self, key: &GovernanceKey) -> Option<Arc<ResolvedGraph>> {
        self.inner.get(key)
    }

    /// Insert a resolved artifact. Idempotent — if a value already
    /// exists for the key (e.g., two concurrent requests both raced
    /// to materialize the same (M, graph, t)) the existing entry
    /// is replaced. The resolver constructs an `Arc::new` per
    /// materialization, so concurrent racers don't share an Arc —
    /// the second one's writeback wins, the first's Arc becomes
    /// reachable only through any prior `get` clones.
    pub(crate) fn insert(&self, key: GovernanceKey, value: Arc<ResolvedGraph>) {
        self.inner.insert(key, value);
    }

    /// Approximate count of entries currently cached. Exposed for
    /// tests and diagnostics — Moka's count is best-effort.
    pub fn entry_count(&self) -> u64 {
        self.inner.entry_count()
    }
}

impl Default for GovernanceCache {
    fn default() -> Self {
        Self::new()
    }
}
