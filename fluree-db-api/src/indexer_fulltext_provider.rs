//! API-side `FulltextConfigProvider` implementation.
//!
//! Wires the indexer's per-build config refresh hook to the ledger's live
//! `f:fullTextDefaults`. Used by background / CLI incremental indexing so
//! those paths keep collecting configured plain-string values after the
//! first reindex that picked up the config.
//!
//! Config changes still require a manual reindex to take full effect on
//! existing data (see `docs/indexing-and-search/fulltext.md` §"Reindexing
//! after a config change"). What this provider guarantees is that **once**
//! a property is configured and an index exists, new commits adding values
//! on that property continue to flow into the arena during incremental
//! updates. Without this, only the one-shot reindex would pick up config
//! and subsequent incremental runs would silently stop collecting
//! configured values.

use std::sync::Arc;

use async_trait::async_trait;
use fluree_db_core::graph_registry::names_config_graph;
use fluree_db_core::{first_t_where_graph_registered, GraphRegistrationProbe};
use fluree_db_indexer::{ConfiguredFulltextProperty, FulltextConfigProvider};
use fluree_db_ledger::LedgerState;
use fluree_db_nameservice::NameServiceLookup;

use crate::StorageBackend;

/// Provider backed by this connection's storage + nameservice. Loads the
/// target ledger on each call and resolves `f:fullTextDefaults` against
/// the current state. Failures log + return empty — a bad config read
/// should never block indexing.
pub(crate) struct ApiFulltextConfigProvider {
    pub(crate) backend: StorageBackend,
    pub(crate) nameservice: Arc<dyn NameServiceLookup>,
    pub(crate) leaflet_cache: Arc<fluree_db_binary_index::LeafletCache>,
    pub(crate) cache_dir: std::path::PathBuf,
}

impl std::fmt::Debug for ApiFulltextConfigProvider {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ApiFulltextConfigProvider").finish()
    }
}

impl ApiFulltextConfigProvider {
    async fn resolve(&self, ledger_id: &str) -> Result<Vec<ConfiguredFulltextProperty>, String> {
        // 0. Envelope-only short-circuit — unindexed ledgers only.
        //
        // The config graph must be registered in some commit's
        // `graph_delta` before any flake can belong to it, under any
        // ledger's config graph IRI: a branch or a copy registered its
        // source's. On a ledger with no index yet, probe the chain
        // envelope-only (byte-range ~128 KiB per commit on range-capable
        // backends): if none ever appears, no `f:LedgerConfig` can exist
        // and we return without paying for `LedgerState::load`, which on
        // an unindexed ledger reads every commit in full and builds the
        // whole chain as novelty.
        //
        // That is the case that drove a Lambda first reindex past the
        // 900 s ceiling: `LedgerState::load` read all 787 commits just to
        // discover an empty config graph.
        //
        // Once an index exists the probe is skipped. It walks the whole
        // chain from head to genesis, one sequential range read per
        // commit, even after a hit, while `LedgerState::load` on an
        // indexed ledger reads only the index root plus the commits since
        // `index_t`. The probe therefore cost far more than the load it
        // could save: on a 2,700-commit ledger it was most of every
        // incremental build's wall-clock, and the load below is correct
        // whether the config graph is absent, indexed, or only in novelty.
        //
        // On an unindexed ledger only `NotFound` short-circuits. `Found(_)`
        // and `Inconclusive` fall through to the full load:
        //
        // - `Found(_)`: the chain definitely registered the config graph,
        //   so we need to read the actual flakes to extract config.
        // - `Inconclusive`: at least one v3 envelope on the chain (which
        //   never encoded `graph_delta`), so we can't tell from envelopes
        //   alone whether the IRI is registered. Fall through to a full
        //   `LedgerState::load` so legacy chains don't silently lose
        //   their fulltext config.
        let record = self
            .nameservice
            .lookup(ledger_id)
            .await
            .map_err(|e| format!("nameservice lookup: {e}"))?;
        if let Some(record) = record.as_ref().filter(|r| r.index_head_id.is_none()) {
            if let Some(head_id) = record.commit_head_id.as_ref() {
                let cs = if record.source_branch.is_some() {
                    let branched = fluree_db_nameservice::build_branched_store(
                        &self.backend,
                        self.nameservice.as_ref(),
                        record,
                    )
                    .await
                    .map_err(|e| format!("build_branched_store: {e}"))?;
                    Arc::new(branched) as Arc<dyn fluree_db_core::ContentStore>
                } else {
                    self.backend.content_store(&record.ledger_id)
                };
                let probe =
                    first_t_where_graph_registered(cs.as_ref(), head_id, names_config_graph)
                        .await
                        .map_err(|e| format!("envelope walk for config graph: {e}"))?;
                match probe {
                    GraphRegistrationProbe::NotFound => {
                        tracing::debug!(
                            ledger_id,
                            "fulltext config provider: config graph never registered; \
                             skipping LedgerState::load + resolve_ledger_config"
                        );
                        return Ok(Vec::new());
                    }
                    GraphRegistrationProbe::Found(t) => {
                        // No index yet, so the load below reads the whole
                        // chain as novelty. That happens once per ledger:
                        // every build after the first takes the indexed
                        // path, which skips this probe.
                        tracing::debug!(
                            ledger_id,
                            first_t = t,
                            "fulltext config provider: config graph registered; \
                             proceeding with full state load + resolve"
                        );
                    }
                    GraphRegistrationProbe::Inconclusive => {
                        tracing::debug!(
                            ledger_id,
                            "fulltext config provider: envelope-only probe inconclusive \
                             (v3 envelope on chain); falling through to full state load"
                        );
                    }
                }
            }
        }

        // 1. Load ledger state: the index snapshot (if any) plus novelty
        //    from the commits after `index_t`.
        let mut state = LedgerState::load(self.nameservice.as_ref(), ledger_id, &self.backend)
            .await
            .map_err(|e| format!("LedgerState::load: {e}"))?;

        // 2. If an index exists, load the binary store so the config graph
        //    can be read via the indexed side too. Without this, only
        //    overlay/novelty entries would be visible — fine for configs
        //    committed since the last index, wrong for configs that have
        //    already been indexed.
        crate::ledger_manager::load_and_attach_binary_store(
            &self.backend,
            self.nameservice.as_ref(),
            &mut state,
            &self.cache_dir,
            Some(Arc::clone(&self.leaflet_cache)),
            None,
        )
        .await
        .map_err(|e| format!("load binary index store: {e}"))?;

        // 3. Resolve `f:fullTextDefaults` against the loaded state.
        //
        // Use `state.t()` (= max(novelty.t, snapshot.t)) as the upper bound so
        // config flakes committed since the last index are visible. On a
        // first-ever build there is no index, so `snapshot.t == 0` and all
        // config lives in novelty — querying at `snapshot.t` would filter it
        // out (`Novelty::for_each_overlay_flake` keeps only `flake.t <= to_t`).
        let overlay: &dyn fluree_db_core::OverlayProvider = &*state.novelty;
        let to_t = state.t();
        let ledger_config =
            crate::config_resolver::resolve_ledger_config(&state.snapshot, overlay, to_t)
                .await
                .map_err(|e| format!("resolve_ledger_config: {e}"))?;

        Ok(ledger_config
            .map(|cfg| crate::config_resolver::configured_fulltext_properties_for_indexer(&cfg))
            .unwrap_or_default())
    }
}

#[async_trait]
impl FulltextConfigProvider for ApiFulltextConfigProvider {
    async fn fulltext_configured_properties(
        &self,
        ledger_id: &str,
    ) -> Vec<ConfiguredFulltextProperty> {
        match self.resolve(ledger_id).await {
            Ok(list) => list,
            Err(e) => {
                tracing::warn!(
                    ledger_id,
                    error = %e,
                    "fulltext config provider failed; continuing without configured properties \
                     (@fulltext datatype path still works)"
                );
                Vec::new()
            }
        }
    }
}

#[cfg(all(test, feature = "native"))]
mod tests {
    //! The provider runs before every index build, so what it reads per
    //! build matters as much as what it returns. These tests build it over a
    //! `CountingContentStore` and assert both: the configured properties it
    //! resolves, and how many commit blobs it touched to get them.

    use super::*;
    use crate::Novelty;
    use crate::{FlureeBuilder, IndexConfig, ReindexOptions};
    use async_trait::async_trait;
    use fluree_db_core::error::Result as StorageResult;
    use fluree_db_core::{ContentId, ContentKind, ContentStore, LedgerSnapshot, StorageBackend};
    use serde_json::json;
    use std::sync::atomic::{AtomicU64, Ordering};

    /// Commit-blob reads through a [`CountingContentStore`], split by call
    /// shape: the envelope probe uses `get_range`, `LedgerState::load` uses
    /// `get`.
    #[derive(Default, Debug)]
    struct CommitReads {
        full: AtomicU64,
        range: AtomicU64,
    }

    impl CommitReads {
        fn full(&self) -> u64 {
            self.full.load(Ordering::Relaxed)
        }
        fn range(&self) -> u64 {
            self.range.load(Ordering::Relaxed)
        }
        fn total(&self) -> u64 {
            self.full() + self.range()
        }
    }

    #[derive(Debug)]
    struct CountingContentStore {
        inner: Arc<dyn ContentStore>,
        reads: Arc<CommitReads>,
    }

    fn is_commit(id: &ContentId) -> bool {
        matches!(id.content_kind(), Some(ContentKind::Commit))
    }

    #[async_trait]
    impl ContentStore for CountingContentStore {
        fn permits_plaintext_cache(&self) -> bool {
            self.inner.permits_plaintext_cache()
        }
        fn is_remote(&self) -> bool {
            self.inner.is_remote()
        }
        async fn has(&self, id: &ContentId) -> StorageResult<bool> {
            self.inner.has(id).await
        }
        async fn get(&self, id: &ContentId) -> StorageResult<Vec<u8>> {
            if is_commit(id) {
                self.reads.full.fetch_add(1, Ordering::Relaxed);
            }
            self.inner.get(id).await
        }
        async fn put(&self, kind: ContentKind, bytes: &[u8]) -> StorageResult<ContentId> {
            self.inner.put(kind, bytes).await
        }
        async fn put_with_id(&self, id: &ContentId, bytes: &[u8]) -> StorageResult<()> {
            self.inner.put_with_id(id, bytes).await
        }
        async fn release(&self, id: &ContentId) -> StorageResult<()> {
            self.inner.release(id).await
        }
        async fn get_range(
            &self,
            id: &ContentId,
            range: std::ops::Range<u64>,
        ) -> StorageResult<Vec<u8>> {
            if is_commit(id) {
                self.reads.range.fetch_add(1, Ordering::Relaxed);
            }
            self.inner.get_range(id, range).await
        }
    }

    const NO_AUTO: IndexConfig = IndexConfig {
        reindex_min_bytes: 1_000_000_000,
        reindex_max_bytes: 1_000_000_000,
    };

    /// A provider over `fluree`'s nameservice whose content reads for
    /// `ledger_id` go through a counter.
    fn counting_provider(
        fluree: &crate::Fluree,
        ledger_id: &str,
    ) -> (ApiFulltextConfigProvider, Arc<CommitReads>) {
        let reads = Arc::new(CommitReads::default());
        let store = CountingContentStore {
            inner: fluree.content_store(ledger_id),
            reads: Arc::clone(&reads),
        };
        let provider = ApiFulltextConfigProvider {
            backend: StorageBackend::Permanent(Arc::new(store)),
            nameservice: fluree.nameservice_mode.as_arc_reader(),
            leaflet_cache: Arc::clone(&fluree.leaflet_cache),
            cache_dir: fluree.binary_store_cache_dir(),
        };
        (provider, reads)
    }

    async fn genesis(fluree: &crate::Fluree, ledger_id: &str) -> LedgerState {
        let ledger = LedgerState::new(LedgerSnapshot::genesis(ledger_id), Novelty::new(0));
        // One plain commit so the ledger exists in the nameservice.
        insert_entities(fluree, ledger, 0, 1).await
    }

    async fn insert_entities(
        fluree: &crate::Fluree,
        mut ledger: LedgerState,
        start: usize,
        n: usize,
    ) -> LedgerState {
        for i in start..start + n {
            let tx = json!({
                "@context": { "ex": "http://example.org/" },
                "@id": format!("ex:entity{i}"),
                "ex:title": format!("entity {i}"),
            });
            ledger = fluree
                .insert_with_opts(
                    ledger,
                    &tx,
                    Default::default(),
                    Default::default(),
                    &NO_AUTO,
                )
                .await
                .expect("insert")
                .ledger;
        }
        ledger
    }

    async fn write_config(fluree: &crate::Fluree, ledger: LedgerState) -> LedgerState {
        let ledger_id = ledger.ledger_id().to_string();
        let config_iri = format!("urn:fluree:{ledger_id}#config");
        let trig = format!(
            r"
            @prefix f: <https://ns.flur.ee/db#> .
            @prefix rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .
            @prefix ex: <http://example.org/> .

            GRAPH <{config_iri}> {{
                <urn:config:main> rdf:type f:LedgerConfig .
                <urn:config:main> f:fullTextDefaults <urn:config:ft> .
                <urn:config:ft> rdf:type f:FullTextDefaults .
                <urn:config:ft> f:property <urn:config:ft:title> .
                <urn:config:ft:title> rdf:type f:FullTextProperty .
                <urn:config:ft:title> f:target ex:title .
            }}
        "
        );
        fluree
            .stage_owned(ledger)
            .upsert_turtle(&trig)
            .execute()
            .await
            .expect("write fulltext config");
        fluree
            .ledger(&ledger_id)
            .await
            .expect("reload after config")
    }

    async fn reindex(fluree: &crate::Fluree, ledger_id: &str) -> LedgerState {
        fluree
            .reindex(ledger_id, ReindexOptions::default())
            .await
            .expect("reindex");
        fluree
            .ledger(ledger_id)
            .await
            .expect("reload after reindex")
    }

    fn property_iris(props: &[ConfiguredFulltextProperty]) -> Vec<&str> {
        props.iter().map(|p| p.property_iri.as_str()).collect()
    }

    /// Long enough that a head-to-genesis walk dwarfs the post-index tail.
    const PRE_INDEX_COMMITS: usize = 40;
    const POST_INDEX_COMMITS: usize = 3;

    /// Reads that loading `POST_INDEX_COMMITS` commits of novelty may
    /// cost: one full read each, with slack for a re-read. A walk of the
    /// `PRE_INDEX_COMMITS`-long indexed prefix cannot fit under it.
    const INDEXED_READ_BUDGET: u64 = 2 * (POST_INDEX_COMMITS as u64 + 1);

    #[tokio::test]
    async fn indexed_config_before_index_resolves_without_walking_chain() {
        let fluree = FlureeBuilder::memory().build_memory();
        let ledger_id = "unit/ft-provider-config-indexed:main";
        let ledger = genesis(&fluree, ledger_id).await;
        let ledger = write_config(&fluree, ledger).await;
        let ledger = insert_entities(&fluree, ledger, 1, PRE_INDEX_COMMITS).await;
        drop(ledger);
        let ledger = reindex(&fluree, ledger_id).await;
        let _ = insert_entities(&fluree, ledger, 1000, POST_INDEX_COMMITS).await;

        let (provider, reads) = counting_provider(&fluree, ledger_id);
        let props = provider.resolve(ledger_id).await.expect("resolve");

        assert_eq!(property_iris(&props), ["http://example.org/title"]);
        assert_eq!(reads.range(), 0, "envelope probe ran on an indexed ledger");
        assert!(
            reads.total() <= INDEXED_READ_BUDGET,
            "read {} commit blobs for {POST_INDEX_COMMITS} commits of novelty: {reads:?}",
            reads.total()
        );
    }

    #[tokio::test]
    async fn indexed_config_only_in_novelty_resolves() {
        let fluree = FlureeBuilder::memory().build_memory();
        let ledger_id = "unit/ft-provider-config-novelty:main";
        let ledger = genesis(&fluree, ledger_id).await;
        let ledger = insert_entities(&fluree, ledger, 1, PRE_INDEX_COMMITS).await;
        drop(ledger);
        let ledger = reindex(&fluree, ledger_id).await;
        let ledger = write_config(&fluree, ledger).await;
        let _ = insert_entities(&fluree, ledger, 1000, POST_INDEX_COMMITS - 1).await;

        let (provider, reads) = counting_provider(&fluree, ledger_id);
        let props = provider.resolve(ledger_id).await.expect("resolve");

        assert_eq!(property_iris(&props), ["http://example.org/title"]);
        assert_eq!(reads.range(), 0, "envelope probe ran on an indexed ledger");
        assert!(
            reads.total() <= INDEXED_READ_BUDGET,
            "read {} commit blobs for {POST_INDEX_COMMITS} commits of novelty: {reads:?}",
            reads.total()
        );
    }

    #[tokio::test]
    async fn indexed_without_config_resolves_empty_without_walking_chain() {
        let fluree = FlureeBuilder::memory().build_memory();
        let ledger_id = "unit/ft-provider-no-config-indexed:main";
        let ledger = genesis(&fluree, ledger_id).await;
        let ledger = insert_entities(&fluree, ledger, 1, PRE_INDEX_COMMITS).await;
        drop(ledger);
        let ledger = reindex(&fluree, ledger_id).await;
        let _ = insert_entities(&fluree, ledger, 1000, POST_INDEX_COMMITS).await;

        let (provider, reads) = counting_provider(&fluree, ledger_id);
        let props = provider.resolve(ledger_id).await.expect("resolve");

        assert!(props.is_empty(), "no config graph, got {props:?}");
        assert_eq!(reads.range(), 0, "envelope probe ran on an indexed ledger");
        assert!(
            reads.total() <= INDEXED_READ_BUDGET,
            "read {} commit blobs for {POST_INDEX_COMMITS} commits of novelty: {reads:?}",
            reads.total()
        );
    }

    /// First build of a ledger with no index and no config: the envelope
    /// probe answers `NotFound` and the provider returns before
    /// `LedgerState::load`, so no commit is read in full.
    #[tokio::test]
    async fn unindexed_without_config_short_circuits_on_probe() {
        let fluree = FlureeBuilder::memory().build_memory();
        let ledger_id = "unit/ft-provider-no-config-unindexed:main";
        let ledger = genesis(&fluree, ledger_id).await;
        let _ = insert_entities(&fluree, ledger, 1, PRE_INDEX_COMMITS).await;

        let (provider, reads) = counting_provider(&fluree, ledger_id);
        let props = provider.resolve(ledger_id).await.expect("resolve");

        assert!(props.is_empty(), "no config graph, got {props:?}");
        assert_eq!(reads.full(), 0, "LedgerState::load ran despite NotFound");
        assert!(reads.range() > 0, "envelope probe did not run");
    }

    /// First build of a ledger with no index but a config graph: the probe
    /// finds it and the full load resolves it.
    #[tokio::test]
    async fn unindexed_with_config_resolves_via_full_load() {
        let fluree = FlureeBuilder::memory().build_memory();
        let ledger_id = "unit/ft-provider-config-unindexed:main";
        let ledger = genesis(&fluree, ledger_id).await;
        let ledger = write_config(&fluree, ledger).await;
        let _ = insert_entities(&fluree, ledger, 1, 3).await;

        let (provider, reads) = counting_provider(&fluree, ledger_id);
        let props = provider.resolve(ledger_id).await.expect("resolve");

        assert_eq!(property_iris(&props), ["http://example.org/title"]);
        assert!(reads.range() > 0, "envelope probe did not run");
    }
}
