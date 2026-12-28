//! API-side `LedgerConfigProvider` implementation.
//!
//! Wires the indexer's per-build config refresh hook to the ledger's live
//! `f:fullTextDefaults` and `f:graphPlacement`. Used by background / CLI
//! incremental indexing so those paths keep collecting configured
//! plain-string values after the first reindex that picked up the config,
//! and place named graphs as the config currently asks.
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
use fluree_db_core::graph_registry::{names_config_graph, CONFIG_GRAPH_ID};
use fluree_db_core::{first_t_where_graph_registered_after, GraphRegistrationProbe};
use fluree_db_indexer::{LedgerConfigProvider, LedgerIndexingConfig};
use fluree_db_ledger::LedgerState;
use fluree_db_nameservice::NameServiceLookup;

use crate::StorageBackend;

/// Provider backed by this connection's storage + nameservice. Loads the
/// target ledger on each call and resolves its indexing config against the
/// current state. Failures log + return the default — a bad config read
/// should never block indexing.
pub(crate) struct ApiLedgerConfigProvider {
    pub(crate) backend: StorageBackend,
    pub(crate) nameservice: Arc<dyn NameServiceLookup>,
    pub(crate) leaflet_cache: Arc<fluree_db_binary_index::LeafletCache>,
}

impl std::fmt::Debug for ApiLedgerConfigProvider {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ApiLedgerConfigProvider").finish()
    }
}

impl ApiLedgerConfigProvider {
    async fn resolve(&self, ledger_id: &str) -> Result<LedgerIndexingConfig, String> {
        // 0. Envelope-only short-circuit.
        //
        // The config graph must be registered in some commit's
        // `graph_delta` before any flake can belong to it, under any
        // ledger's config graph IRI: a branch or a copy registered its
        // source's. Probe the chain envelope-only (byte-range
        // ~128 KiB per commit on range-capable backends) — if none
        // ever appears, no `f:LedgerConfig` can exist and we can return
        // immediately without paying for `LedgerState::load`'s full
        // chain walk + novelty build.
        //
        // This is the common case on a fresh reindex of a ledger that
        // never set up fulltext config, which is what was driving Lambda
        // first-reindex past the 900s ceiling — `LedgerState::load`
        // walked all 787 commits via `load_commit_by_id`
        // (`read_commit_v4` per commit) just to discover an empty config
        // graph.
        //
        // Only `NotFound` short-circuits. `Found(_)` and `Inconclusive`
        // fall through to the full-load path:
        //
        // - `Found(_)`: the chain definitely registered the config graph,
        //   so we need to read the actual flakes to extract config.
        // - `Inconclusive`: at least one v3 envelope on the chain (which
        //   never encoded `graph_delta`), so we can't tell from envelopes
        //   alone whether the IRI is registered. Fall through to a full
        //   `LedgerState::load` so legacy chains don't silently lose
        //   their fulltext config — the full load is itself fast now
        //   thanks to `bulk_apply_commits` in `load_novelty`.
        let record = self
            .nameservice
            .lookup(ledger_id)
            .await
            .map_err(|e| format!("nameservice lookup: {e}"))?;
        if let Some(record) = &record {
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
                    self.backend.content_store(&record.storage_namespace())
                };
                // The last index holds whatever config its commits wrote:
                // with any, go straight to the full load; with none, only
                // the commits since can register the config graph, so the
                // probe reads one envelope per new commit instead of walking
                // back to genesis on every build.
                let after_t = match record.index_head_id.as_ref() {
                    Some(root_id) => {
                        let bytes = cs
                            .get(root_id)
                            .await
                            .map_err(|e| format!("read index root: {e}"))?;
                        let root = fluree_db_binary_index::IndexRoot::decode(&bytes)
                            .map_err(|e| format!("decode index root: {e}"))?;
                        (!root.holds_named_graph(CONFIG_GRAPH_ID)).then_some(root.index_t)
                    }
                    None => Some(0),
                };
                if let Some(after_t) = after_t {
                    let probe = first_t_where_graph_registered_after(
                        cs.as_ref(),
                        head_id,
                        names_config_graph,
                        after_t,
                    )
                    .await
                    .map_err(|e| format!("envelope walk for config graph: {e}"))?;
                    match probe {
                        GraphRegistrationProbe::NotFound => {
                            tracing::debug!(
                                ledger_id,
                                "ledger config provider: config graph never registered; \
                             skipping LedgerState::load + resolve_ledger_config"
                            );
                            return Ok(LedgerIndexingConfig::default());
                        }
                        GraphRegistrationProbe::Found(t) => {
                            // FUTURE OPTIMIZATION (per PR #1211 review by @bplatz):
                            // `t` here is the earliest commit at which the config
                            // graph was registered — every flake we care about lives
                            // at `t' >= t`. The `LedgerState::load` call below still
                            // walks the whole chain (`stop_at_t = 0`) because that's
                            // the only entry point it currently exposes. Threading
                            // `t` through as a `stop_at_t` hint, OR moving config
                            // resolution behind a `g_id`-filtered novelty load,
                            // would eliminate the redundant pass on registered-
                            // config ledgers. Tracked as a follow-up; the
                            // `Found(t)` value here is already plumbed through the
                            // public API to support that work.
                            tracing::debug!(
                                ledger_id,
                                first_t = t,
                                "ledger config provider: config graph registered; \
                             proceeding with full state load + resolve"
                            );
                        }
                        GraphRegistrationProbe::Inconclusive => {
                            tracing::debug!(
                                ledger_id,
                                "ledger config provider: envelope-only probe inconclusive \
                             (v3 envelope on chain); falling through to full state load"
                            );
                        }
                    }
                }
            }
        }

        // 1. Load ledger state (snapshot + novelty).
        let (mut state, root) = LedgerState::load_decoding_root(
            self.nameservice.as_ref(),
            ledger_id,
            &self.backend,
            crate::ledger_manager::decode_index_root,
        )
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
            Some(Arc::clone(&self.leaflet_cache)),
            None,
            root,
        )
        .await
        .map_err(|e| format!("load binary index store: {e}"))?;

        // 3. Resolve the ledger config against the loaded state.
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
            .map(|cfg| crate::config_resolver::indexing_config_for_indexer(&cfg))
            .unwrap_or_default())
    }
}

#[async_trait]
impl LedgerConfigProvider for ApiLedgerConfigProvider {
    async fn indexing_config(&self, ledger_id: &str) -> LedgerIndexingConfig {
        match self.resolve(ledger_id).await {
            Ok(config) => config,
            Err(e) => {
                tracing::warn!(
                    ledger_id,
                    error = %e,
                    "ledger config provider failed; continuing without configured properties \
                     (@fulltext datatype path still works) and with automatic graph placement"
                );
                LedgerIndexingConfig::default()
            }
        }
    }
}
