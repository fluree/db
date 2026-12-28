//! Full index rebuild pipeline (Phase A..F).
//!
//! Walks the entire commit chain from genesis, resolves all commits into
//! sorted run files, builds per-graph leaf/branch indexes for all sort
//! orders, and writes an `IndexRoot` (FIR6) descriptor to storage.

use fluree_db_binary_index::{BinaryPrevIndexRef, GraphArenaRefs, RunRecord, VectorDictRef};
use fluree_db_core::{ContentId, ContentStore};

use crate::error::{IndexerError, Result};
use crate::run_index;
use crate::{IndexResult, IndexStats, IndexerConfig};

use super::upload_dicts::upload_dicts_from_disk;

use tracing::Instrument;

/// Dedicated multi-thread runtime used to drive the full-rebuild's `block_on`.
///
/// The rebuild pipeline runs on a `spawn_blocking` thread (it holds non-Send
/// dictionaries across awaits) and `block_on`s its S3 reads/writes. Driving
/// that `block_on` with the *main* runtime's handle means its IO reactor is
/// only advanced when a main worker is free — on a small-worker runtime under
/// concurrent load the rebuild's S3 IO can stall (the same starvation class as
/// the read-path bridges, just lower-exposure since a rebuild is rare). Driving
/// it on a small dedicated runtime gives the rebuild its own reactor/workers,
/// independent of main-runtime pressure. Lazily built; ~2 workers is plenty to
/// drive epoll (the rebuild's CPU parallelism uses its own thread pools, not
/// tokio workers).
fn dedicated_rebuild_runtime() -> &'static tokio::runtime::Runtime {
    static RT: std::sync::OnceLock<tokio::runtime::Runtime> = std::sync::OnceLock::new();
    RT.get_or_init(|| {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .thread_name("fluree-index-rebuild")
            .build()
            .expect("build dedicated index-rebuild runtime")
    })
}

/// Where `ledger_id`'s rebuilds keep their session directories: a local
/// scratch directory keyed by the ledger id, not a storage key.
fn session_root(data_dir: Option<&std::path::Path>, ledger_id: &str) -> std::path::PathBuf {
    let data_dir = data_dir.map_or_else(
        || std::env::temp_dir().join("fluree-index"),
        std::path::Path::to_path_buf,
    );
    let ledger_id_path = match fluree_db_core::LedgerId::parse(ledger_id) {
        Ok(id) => format!("{}/{}", id.name(), id.branch()),
        Err(_) => ledger_id.replace(':', "/"),
    };
    data_dir.join(ledger_id_path)
}

/// Remove `ledger_id`'s rebuild session directories, under `data_dir` (the
/// system temp directory when `None`), whose process is no longer running:
/// a crash's, holding plaintext ledger content. A directory not named for a
/// process is left alone. Returns how many it removed.
pub fn clear_rebuild_residue(
    data_dir: Option<&std::path::Path>,
    ledger_id: &str,
) -> std::io::Result<usize> {
    let root = session_root(data_dir, ledger_id);
    let mut removed = 0;
    for kind in ["tmp_import", "index"] {
        removed += fluree_db_core::process::clear_ended(&root.join(kind), |name| {
            name.split_once('-')?.0.parse().ok()
        })?;
    }
    Ok(removed)
}

/// The rebuild's session directories, removed when dropped.
///
/// Both trees hold plaintext ledger content — sorted commit runs, dictionaries,
/// staged leaves — and default to the system temp directory. Tying their
/// removal to a drop rather than to the success path means every exit clears
/// them: an early `?`, a panic unwinding the blocking task, or the normal
/// return. A directory that was never created is not an error.
struct SessionDirs {
    run_dir: std::path::PathBuf,
    index_dir: std::path::PathBuf,
}

impl Drop for SessionDirs {
    fn drop(&mut self) {
        for dir in [&self.run_dir, &self.index_dir] {
            match std::fs::remove_dir_all(dir) {
                Ok(()) => {}
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(e) => {
                    tracing::warn!(dir = %dir.display(), %e, "failed to remove index build session dir");
                }
            }
        }
    }
}

/// Build a binary index from the full commit chain, from scratch.
///
/// Unlike `build_index_for_ledger`, this skips the nameservice lookup and
/// the "already current" early-return check. Use this when you already have
/// the `NsRecord` and want to force a rebuild (e.g., `reindex`).
///
/// Runs the entire pipeline on a blocking thread via `spawn_blocking` +
/// `handle.block_on()` because internal dictionaries contain non-Send types
/// held across await points.
///
/// Pipeline:
/// 1. Walk commit chain backward → forward CID list
/// 2. Resolve commits into batched chunks with per-chunk local dicts
/// 3. Dict merge (subjects + strings) → global IDs + remap tables
/// 4. Build SPOT from sorted commit files (k-way merge with g_id)
/// 5. Remap + build secondary indexes (PSOT/POST/OPST)
/// 6. Upload artifacts to CAS and write BinaryIndexRoot
pub async fn rebuild_index_from_commits(
    content_store: std::sync::Arc<dyn ContentStore>,
    tracker: fluree_db_core::tracking::Tracker,
    ledger_id: &str,
    record: &fluree_db_nameservice::NsRecord,
    config: IndexerConfig,
) -> Result<IndexResult> {
    rebuild_index_from_commits_with_store(content_store, tracker, ledger_id, record, config).await
}

/// Like [`rebuild_index_from_commits`], but accepts a caller-provided
/// [`ContentStore`] for reading commit blobs. Use this when commit history
/// spans multiple storage namespaces (e.g. rebasing a branch whose commit
/// chain falls through to parent namespaces via `BranchedContentStore`).
pub async fn rebuild_index_from_commits_with_store<C>(
    commit_store: C,
    tracker: fluree_db_core::tracking::Tracker,
    ledger_id: &str,
    record: &fluree_db_nameservice::NsRecord,
    config: IndexerConfig,
) -> Result<IndexResult>
where
    C: ContentStore + Clone + Send + Sync + 'static,
{
    rebuild_from_store(commit_store, tracker, ledger_id, record, config)
        .await
        .map(|result| IndexResult {
            basis: record.write_basis(),
            ..result
        })
}

async fn rebuild_from_store<C>(
    commit_store: C,
    tracker: fluree_db_core::tracking::Tracker,
    ledger_id: &str,
    record: &fluree_db_nameservice::NsRecord,
    config: IndexerConfig,
) -> Result<IndexResult>
where
    C: ContentStore + Clone + Send + Sync + 'static,
{
    use crate::run_index::resolve::link_synth::AttachmentOp;
    use futures::stream::StreamExt;
    use run_index::resolver::{RebuildChunk, SharedResolverState};
    use run_index::spool::SortedCommitInfo;

    let head_commit_id = record
        .commit_head_id
        .clone()
        .ok_or(IndexerError::NoCommits)?;

    let ledger_dir = session_root(config.data_dir.as_deref(), ledger_id);
    // A crashed rebuild's sessions stay on a persistent directory until
    // something clears them, so clear this ledger's before staging another.
    match clear_rebuild_residue(config.data_dir.as_deref(), ledger_id) {
        Ok(0) => {}
        Ok(removed) => tracing::info!(removed, "cleared crashed rebuild sessions"),
        Err(e) => tracing::warn!(%e, "failed to clear crashed rebuild sessions"),
    }
    // Named for this process, so another can tell a crash's left behind.
    let session_id = format!("{}-{}", std::process::id(), uuid::Uuid::new_v4());
    let run_dir = ledger_dir.join("tmp_import").join(&session_id);
    // Scope the staging index dir to this rebuild's session too. Both dirs hold
    // ephemeral, content-addressed artifacts that are read back and uploaded to
    // the ContentStore; the canonical data lives in the CAS afterward. Without
    // the session_id, concurrent rebuilds of the same ledger share one on-disk
    // staging tree and a non-atomic `std::fs::write` can be observed mid-write
    // by the other rebuild's upload read-back, surfacing as a CID mismatch.
    let index_dir = ledger_dir.join("index").join(&session_id);

    tracing::info!(
        %head_commit_id,
        ?run_dir,
        ?index_dir,
        "starting binary index rebuild from commits"
    );

    // Capture values for the blocking task
    let ledger_id = ledger_id.to_string();
    let prev_index = record.index_head_id.clone().map(|id| BinaryPrevIndexRef {
        t: record.index_t,
        id,
    });
    let commit_t = record.commit_t;
    // Drive the rebuild's `block_on` on a dedicated runtime so the future, its
    // timers, and any tasks it spawns are advanced by dedicated workers rather
    // than the (possibly starved) main runtime.
    //
    // Isolation boundary — what this DOES and does NOT cover:
    //   * Covered: the rebuild future itself, sleeps/timeouts, `tokio::spawn`ed
    //     work, and any S3 connection *opened during the rebuild* (its socket
    //     and hyper connection-driver task register on this dedicated runtime,
    //     because `block_on` enters its context, so `Handle::current()` inside
    //     the future resolves here).
    //   * NOT covered: a connection *reused from the AWS SDK's shared pool*.
    //     The S3 client is built once from a cached `SdkConfig` on the main
    //     runtime and cloned everywhere, so its hyper pool is process-wide; a
    //     pooled connection keeps its driver task and registered socket on
    //     whichever runtime first established it (typically the main one). If
    //     that runtime is fully starved, a reused connection can still stall —
    //     this dedicated runtime cannot re-home an existing socket's reactor.
    //
    // That residual gap is acceptable here: (1) full rebuilds are rare and
    // admin-triggered (the hot incremental path in incremental.rs prefetches
    // and never `block_on`s under `spawn_blocking`); (2) under the load that
    // starves the main runtime the pool is busy, so the rebuild tends to open
    // its own (covered) connections; and (3) the de-starvation fixes on the
    // read/bridge paths (block_in_place at the sync bridges + moka
    // single-flight) keep the main reactor live, so even reused connections are
    // driven. A hard boundary
    // would require a dedicated S3 client/HTTP connector for the rebuild, which
    // would break the storage-agnostic `ContentStore` abstraction this fn is
    // written against — not justified for this path.
    let handle = dedicated_rebuild_runtime().handle().clone();
    let parent_span = tracing::Span::current();

    tokio::task::spawn_blocking(move || {
        let _guard = parent_span.enter(); // safe: spawn_blocking pins to one thread
                                          // Owned by the blocking task, not the caller's future: the task runs to
                                          // completion even when the caller is cancelled, so the directories are
                                          // removed only after the last write to them.
        let _session_dirs = SessionDirs {
            run_dir: run_dir.clone(),
            index_dir: index_dir.clone(),
        };
        handle.block_on(async {
            std::fs::create_dir_all(&run_dir)
                .map_err(|e| IndexerError::StorageWrite(e.to_string()))?;

            let content_store = commit_store;

            // Phase spans below use .entered() — safe because block_on inside
            // spawn_blocking pins this async task to a single OS thread.

            // ---- Phase A: Walk commit chain backward to collect CIDs ----
            //
            // Single-pass DAG walk that captures both the chronological CID
            // list and the authoritative `NsSplitMode` from the genesis
            // commit. Envelope fetches use byte-range reads (~128 KiB probe)
            // instead of full-blob reads, so per-commit bandwidth on remote
            // storage drops from the whole commit blob to the envelope
            // header plus metadata.
            let _span_a =
                tracing::debug_span!("commit_chain_walk", commits = tracing::field::Empty)
                    .entered();
            let walk_started = std::time::Instant::now();
            let (commit_cids, ledger_split_mode, lifecycles, last_by_value_t, chain_namespaces) = {
                // stop_at_t=0 collects all commits (t starts at 1).
                let walk = fluree_db_core::collect_first_parent_cids_with_split_mode(
                    &content_store,
                    &head_commit_id,
                    0,
                )
                .await?;

                // Sorted by t descending; reverse for chronological (genesis-first).
                let cids: Vec<ContentId> =
                    walk.commits.into_iter().rev().map(|(_, cid)| cid).collect();
                // Graph lifecycles, likewise oldest first.
                let lifecycles: Vec<fluree_db_core::CommitGraphLifecycle> =
                    walk.lifecycles.into_iter().rev().collect();
                (
                    cids,
                    walk.split_mode,
                    lifecycles,
                    walk.last_by_value_t,
                    walk.namespace_codes,
                )
            };
            _span_a.record("commits", commit_cids.len());
            tracing::info!(
                commits = commit_cids.len(),
                split_mode = ?ledger_split_mode,
                elapsed_ms = walk_started.elapsed().as_millis() as u64,
                "Phase A complete: commit chain walked"
            );
            drop(_span_a);

            // ---- Phase B: Resolve commits into batched chunks ----
            //
            // Fetches are pipelined via `buffered(K)` so the next K commit
            // blobs are in flight while the resolver works on the current
            // one, hiding S3 round-trip latency behind local decode cost.
            // `buffered` preserves input order, so chunk boundaries and the
            // spatial/fulltext entry-range bookkeeping stay byte-identical
            // to serial execution.
            //
            // Concurrency is env-tunable (FLUREE_REBUILD_FETCH_CONCURRENCY),
            // defaulting to 3 — enough to hide typical 25-50ms S3 RTT while
            // keeping per-blob memory overhead bounded. K=1 reproduces the
            // previous serial behavior for regression parity.
            let _span_b = tracing::debug_span!(
                "commit_resolve",
                commits = commit_cids.len(),
                fetch_concurrency = tracing::field::Empty,
            )
            .entered();

            let fetch_concurrency: usize = std::env::var("FLUREE_REBUILD_FETCH_CONCURRENCY")
                .ok()
                .and_then(|s| s.parse::<usize>().ok())
                .filter(|&k| k > 0)
                .unwrap_or(3);
            _span_b.record("fetch_concurrency", fetch_concurrency);

            let mut shared = SharedResolverState::new_for_ledger(&ledger_id);
            // Every namespace the chain publishes, before any commit resolves:
            // a commit can use a code that only a later commit publishes, and
            // each commit's own delta, applied as it resolves, would come too
            // late for it.
            shared.apply_namespace_delta(&chain_namespaces);
            // Then the previous root's, for codes no commit defines: an import
            // that registered a Turtle prelude's prefixes before parsing wrote
            // them to its root and to no commit. The chain's own definitions
            // come first and are never replaced.
            // A read that fails for any reason but absence fails the build
            // as retryable: skipping the seed would refuse those codes as
            // `Unindexable`, which halts the ledger's indexing.
            if let Some(prev) = prev_index.as_ref() {
                let root = match content_store.get(&prev.id).await {
                    Ok(bytes) => fluree_db_binary_index::IndexRoot::decode(&bytes).ok(),
                    Err(fluree_db_core::Error::NotFound(_)) => None,
                    Err(e) => {
                        return Err(IndexerError::StorageRead(format!(
                            "read previous index root {}: {e}",
                            prev.id
                        )))
                    }
                };
                match root {
                    Some(root) => {
                        shared.apply_namespace_delta(&root.namespace_codes.into_iter().collect());
                    }
                    None => tracing::warn!(
                        prev_root = %prev.id,
                        "previous index root missing or undecodable; its namespaces are not seeded"
                    ),
                }
            }
            // A full rebuild writes a fresh root, so it adopts the inline-decimal
            // format: small exact decimals encode inline, the rest fall back to
            // the arena. Existing ledgers keep their format until reindexed.
            shared.decimal_encoding = fluree_db_core::DecimalEncoding::InlineWhenFits;
            // Rebuilds resolve the term ordinals in Phase C, so links are synthesized.
            shared.link_synth.enable();

            // Pre-insert rdf:type into predicate dictionary so class tracking
            // works from the very first commit.
            let rdf_type_p_id = shared.predicates.get_or_insert(fluree_vocab::rdf::TYPE);

            // Pre-insert `"en"` into the language dictionary so the fulltext
            // arena builder's English bucket (and `resolve_lang_id("en")` at
            // query time) get a stable lang_id. Inserting here — before
            // `languages.dict` is persisted — ensures the `"en"` tag ends up
            // in the uploaded language dict too.
            let _ = shared.languages.get_or_insert(Some("en"));

            // Enable spatial geometry collection during resolution.
            shared.spatial_hook = Some(crate::spatial_hook::SpatialHook::new());

            // Enable fulltext collection during resolution.
            shared.fulltext_hook = Some(crate::fulltext_hook::FulltextHook::new());

            // Seed the configured full-text property set for this run.
            // Pre-registers each configured graph/property IRI in the global
            // dicts so `(GraphId, p_id)` lookups in `FulltextHook::on_op` are
            // stable even if no triple in this commit window touches them.
            if !config.fulltext_configured_properties.is_empty() {
                shared.configure_fulltext_properties(&config.fulltext_configured_properties);
                tracing::debug!(
                    count = config.fulltext_configured_properties.len(),
                    "fulltext: seeded configured property set for rebuild"
                );
            }

            // Enable schema hierarchy extraction during resolution.
            shared.schema_hook = Some(crate::stats::SchemaExtractor::new());
            // Every commit is read in order, so the retractions of big
            // integers staged by value can be told what they retract. Kept
            // through the last such commit only; a ledger with none (any
            // ledger this release created) keeps nothing.
            if last_by_value_t.is_some() {
                shared.big_integers = Some(Default::default());
            }

            // What a graph held before its latest drop is not indexed: the
            // commits keep it, the index does not (see `Commit::graph_drops`).
            let graph_floors =
                crate::run_index::build::incremental_resolve::graph_floors(&lifecycles, &shared);
            shared.set_graph_floors(graph_floors);

            let chunk_max_flakes: u64 = 5_000_000; // ~5M flakes per chunk
            let mut chunk = RebuildChunk::new();
            let mut chunks: Vec<RebuildChunk> = Vec::new();

            // Track spatial entry ranges per chunk for subject ID remapping.
            // Each entry is (start_idx, end_idx) into spatial_hook.entries().
            let mut spatial_chunk_ranges: Vec<(usize, usize)> = Vec::new();
            let mut spatial_cursor: usize = 0;

            // Track fulltext entry ranges per chunk for string ID remapping.
            let mut fulltext_chunk_ranges: Vec<(usize, usize)> = Vec::new();
            let mut fulltext_cursor: usize = 0;

            // Accumulate commit statistics for index root
            let mut total_commit_size = 0u64;
            let mut total_asserts = 0u64;
            let mut total_retracts = 0u64;
            let resolve_started = std::time::Instant::now();

            let total_commits = commit_cids.len();
            let fetch_store = content_store.clone();
            let mut fetch_stream =
                futures::stream::iter(commit_cids.iter().cloned().enumerate().collect::<Vec<_>>())
                    .map(move |(i, cid)| {
                        let store = fetch_store.clone();
                        async move {
                            let bytes = store.get(&cid).await.map_err(|e| {
                                IndexerError::StorageRead(format!("read {cid}: {e}"))
                            })?;
                            Ok::<_, IndexerError>((i, cid, bytes))
                        }
                    })
                    .buffered(fetch_concurrency);

            while let Some(res) = fetch_stream.next().await {
                let (i, cid, bytes) = res?;

                // If chunk is non-empty and near budget, flush before processing
                // the next commit to avoid memory bloat on large commits.
                if !chunk.is_empty() && chunk.flake_count() >= chunk_max_flakes {
                    let spatial_end = shared
                        .spatial_hook
                        .as_ref()
                        .map_or(0, super::super::spatial_hook::SpatialHook::entry_count);
                    spatial_chunk_ranges.push((spatial_cursor, spatial_end));
                    spatial_cursor = spatial_end;
                    let fulltext_end = shared
                        .fulltext_hook
                        .as_ref()
                        .map_or(0, super::super::fulltext_hook::FulltextHook::entry_count);
                    fulltext_chunk_ranges.push((fulltext_cursor, fulltext_end));
                    fulltext_cursor = fulltext_end;
                    chunks.push(std::mem::take(&mut chunk));
                }

                let resolved = shared
                    .resolve_commit_into_chunk(&bytes, &cid.address_digest(), &mut chunk)
                    .map_err(|e| match e {
                        run_index::ResolverError::Unindexable(_) => {
                            IndexerError::Unindexable(format!("commit {cid}: {e}"))
                        }
                        e => IndexerError::StorageRead(e.to_string()),
                    })?;

                if last_by_value_t.is_some_and(|last| i64::from(resolved.t) >= last) {
                    shared.big_integers = None;
                }

                // Accumulate totals
                total_commit_size += resolved.size;
                total_asserts += resolved.asserts as u64;
                total_retracts += resolved.retracts as u64;

                tracing::debug!(
                    commit = i + 1,
                    t = resolved.t,
                    ops = resolved.total_records,
                    chunk_flakes = chunk.flake_count(),
                    "commit resolved into chunk"
                );
                if (i + 1) % 500 == 0 {
                    tracing::info!(
                        commits_resolved = i + 1,
                        total_commits,
                        t = resolved.t,
                        chunk_flakes = chunk.flake_count(),
                        elapsed_ms = resolve_started.elapsed().as_millis() as u64,
                        "Phase B progress: resolved commits into chunks"
                    );
                }

                // Post-commit flush check.
                if chunk.flake_count() >= chunk_max_flakes {
                    let spatial_end = shared
                        .spatial_hook
                        .as_ref()
                        .map_or(0, super::super::spatial_hook::SpatialHook::entry_count);
                    spatial_chunk_ranges.push((spatial_cursor, spatial_end));
                    spatial_cursor = spatial_end;
                    let fulltext_end = shared
                        .fulltext_hook
                        .as_ref()
                        .map_or(0, super::super::fulltext_hook::FulltextHook::entry_count);
                    fulltext_chunk_ranges.push((fulltext_cursor, fulltext_end));
                    fulltext_cursor = fulltext_end;
                    chunks.push(std::mem::take(&mut chunk));
                }
            }

            // A reasoning index's derived facts follow the last commit, at its `t`.
            if let Some(derived) = config.derived_facts.as_deref() {
                let resolved = shared
                    .resolve_derived_into_chunk(derived, &mut chunk)
                    .map_err(|e| match e {
                        run_index::ResolverError::Unindexable(_) => {
                            IndexerError::Unindexable(format!("derived facts: {e}"))
                        }
                        e => IndexerError::StorageRead(e.to_string()),
                    })?;
                total_asserts += resolved.asserts as u64;
                total_retracts += resolved.retracts as u64;
            }

            // Push final chunk if non-empty.
            if !chunk.is_empty() {
                let spatial_end = shared
                    .spatial_hook
                    .as_ref()
                    .map_or(0, super::super::spatial_hook::SpatialHook::entry_count);
                spatial_chunk_ranges.push((spatial_cursor, spatial_end));
                let fulltext_end = shared
                    .fulltext_hook
                    .as_ref()
                    .map_or(0, super::super::fulltext_hook::FulltextHook::entry_count);
                fulltext_chunk_ranges.push((fulltext_cursor, fulltext_end));
                chunks.push(chunk);
            }

            tracing::info!(
                chunks = chunks.len(),
                total_asserts,
                total_retracts,
                predicates = shared.predicates.len(),
                graphs = shared.graphs.len(),
                "Phase B complete: all commits resolved into chunks"
            );

            drop(_span_b);

            // Finalize schema extraction from rebuild ops.
            let db_schema: Option<fluree_db_core::IndexSchema> = shared
                .schema_hook
                .take()
                .and_then(|ex| ex.finalize(commit_t));

            // ---- Phase C: Dict merge → global IDs + remap tables ----
            let _span_c = tracing::debug_span!("dict_merge_and_remap").entered();
            // Separate dicts from records so merge can borrow owned dicts.
            let mut subject_dicts = Vec::with_capacity(chunks.len());
            let mut string_dicts = Vec::with_capacity(chunks.len());
            let mut chunk_records: Vec<Vec<RunRecord>> = Vec::with_capacity(chunks.len());
            let mut chunk_terms: Vec<Vec<RunRecord>> = Vec::with_capacity(chunks.len());
            let mut chunk_attachments: Vec<Vec<AttachmentOp>> = Vec::with_capacity(chunks.len());

            for chunk in chunks {
                subject_dicts.push(chunk.subjects);
                string_dicts.push(chunk.strings);
                chunk_records.push(chunk.records);
                chunk_terms.push(chunk.terms);
                chunk_attachments.push(chunk.attachments);
            }
            // Every chunk's attachment ops, global ids, for one replay after
            // the loop: a reifier's ops span chunks.
            let mut all_attachments: Vec<AttachmentOp> = Vec::new();

            // Triple-term interning happens here, once ids are global: the
            // registry gives each term entry its `o_type`, the builder its
            // handle. Custom datatypes are all known after Phase B.
            let term_registry = {
                let reserved = fluree_db_core::DatatypeDictId::RESERVED_COUNT as usize;
                let custom: Vec<String> = (reserved..shared.datatypes.len() as usize)
                    .filter_map(|i| shared.datatypes.resolve(i as u32).map(str::to_string))
                    .collect();
                fluree_db_core::o_type_registry::OTypeRegistry::new(&custom)
            };
            let mut term_builder = fluree_db_binary_index::dict::TermDictBuilder::new();

            let (subject_merge, subject_remaps) =
                run_index::dict_merge::merge_subject_dicts(&subject_dicts);
            let (string_merge, string_remaps) =
                run_index::dict_merge::merge_string_dicts(&string_dicts);

            // Remap spatial entries' chunk-local subject IDs → global sid64.
            // The spatial hook accumulated entries with chunk-local s_id values;
            // spatial_chunk_ranges[ci] = (start, end) into entries for chunk ci.
            let spatial_entries: Vec<crate::spatial_hook::SpatialEntry> = {
                let mut all_entries = shared
                    .spatial_hook
                    .take()
                    .map(super::super::spatial_hook::SpatialHook::into_entries)
                    .unwrap_or_default();

                let mut keep = vec![true; all_entries.len()];
                for (ci, &(start, end)) in spatial_chunk_ranges.iter().enumerate() {
                    let s_remap = &subject_remaps[ci];
                    for (entry, keep) in all_entries[start..end]
                        .iter_mut()
                        .zip(&mut keep[start..end])
                    {
                        let local_s = entry.subject_id as usize;
                        if let Some(&global_s) = s_remap.get(local_s) {
                            entry.subject_id = global_s;
                        } else {
                            tracing::warn!(
                                chunk = ci,
                                local_s,
                                "spatial entry subject_id remap miss; skipping"
                            );
                            *keep = false;
                        }
                    }
                }
                let mut keep = keep.into_iter();
                all_entries.retain(|_| keep.next().unwrap_or(true));

                if !all_entries.is_empty() {
                    tracing::info!(
                        spatial_entries = all_entries.len(),
                        "spatial entries collected and remapped to global IDs"
                    );
                }
                all_entries
            };

            // Remap fulltext entries' chunk-local string IDs → global string IDs.
            // The fulltext hook accumulated entries with chunk-local string_id values;
            // fulltext_chunk_ranges[ci] = (start, end) into entries for chunk ci.
            let fulltext_entries: Vec<crate::fulltext_hook::FulltextEntry> = {
                let mut all_entries = shared
                    .fulltext_hook
                    .take()
                    .map(super::super::fulltext_hook::FulltextHook::into_entries)
                    .unwrap_or_default();

                for (ci, &(start, end)) in fulltext_chunk_ranges.iter().enumerate() {
                    let str_remap = &string_remaps[ci];
                    for entry in &mut all_entries[start..end] {
                        let local_str = entry.string_id as usize;
                        if let Some(&global_str) = str_remap.get(local_str) {
                            entry.string_id = global_str;
                        } else {
                            tracing::warn!(
                                chunk = ci,
                                local_str,
                                "fulltext entry string_id remap miss; skipping"
                            );
                            // Mark as retraction so it's skipped by the builder.
                            entry.is_assert = false;
                            entry.string_id = u32::MAX;
                        }
                    }
                }

                if !all_entries.is_empty() {
                    tracing::info!(
                        fulltext_entries = all_entries.len(),
                        "fulltext entries collected and remapped to global IDs"
                    );
                }
                all_entries
            };

            // Remap records to global IDs in-place, sort by cmp_g_spot, write .fsc files.
            let commits_dir = run_dir.join("sorted_commits");
            std::fs::create_dir_all(&commits_dir)
                .map_err(|e| IndexerError::StorageWrite(e.to_string()))?;

            let mut sorted_commit_infos: Vec<SortedCommitInfo> = Vec::new();

            for (ci, records) in chunk_records.iter_mut().enumerate() {
                let s_remap = &subject_remaps[ci];
                let str_remap = &string_remaps[ci];

                // Remap chunk-local IDs → global IDs in-place.
                for record in records.iter_mut() {
                    // Subject: chunk-local u64 → global sid64
                    let local_s = record.s_id.as_u64() as usize;
                    let global_s = *s_remap.get(local_s).ok_or_else(|| {
                        IndexerError::StorageWrite(format!(
                            "subject remap miss: chunk {ci}, local_s={local_s}"
                        ))
                    })?;
                    record.s_id = fluree_db_core::subject_id::SubjectId::from_u64(global_s);

                    // Object: remap if REF_ID (subject) or LEX_ID/JSON_ID (string)
                    let kind = fluree_db_core::value_id::ObjKind::from_u8(record.o_kind);
                    if kind == fluree_db_core::value_id::ObjKind::REF_ID {
                        let local_o = record.o_key as usize;
                        record.o_key = *s_remap.get(local_o).ok_or_else(|| {
                            IndexerError::StorageWrite(format!(
                                "subject remap miss: chunk {ci}, local_o={local_o}"
                            ))
                        })?;
                    } else if kind == fluree_db_core::value_id::ObjKind::LEX_ID
                        || kind == fluree_db_core::value_id::ObjKind::JSON_ID
                    {
                        let local_str = fluree_db_core::value_id::ObjKey::from_u64(record.o_key)
                            .decode_u32_id() as usize;
                        let global_str = *str_remap.get(local_str).ok_or_else(|| {
                            IndexerError::StorageWrite(format!(
                                "string remap miss: chunk {ci}, local_str={local_str}"
                            ))
                        })?;
                        record.o_key =
                            fluree_db_core::value_id::ObjKey::encode_u32_id(global_str).as_u64();
                    }
                    // else: inline types, no remap needed
                }

                // Term entries get the same remap; link records then trade
                // their ordinal for the global handle.
                let terms = &mut chunk_terms[ci];
                for term in terms.iter_mut() {
                    crate::run_index::resolve::resolver::remap_term_record(
                        term, s_remap, str_remap,
                    )
                    .map_err(|e| IndexerError::StorageWrite(format!("chunk {ci}: {e}")))?;
                }
                let mut attachments = std::mem::take(&mut chunk_attachments[ci]);
                for op in &mut attachments {
                    op.remap(s_remap, str_remap)
                        .map_err(|e| IndexerError::StorageWrite(format!("chunk {ci}: {e}")))?;
                }
                all_attachments.append(&mut attachments);

                let handles = crate::run_index::resolve::resolver::intern_chunk_terms(
                    terms,
                    &term_registry,
                    &mut |keys| {
                        keys.iter()
                            .map(|&k| term_builder.get_or_insert(k))
                            .collect()
                    },
                )
                .map_err(|e| IndexerError::StorageWrite(format!("chunk {ci}: {e}")))?;
                let triple_term = fluree_db_core::value_id::ObjKind::TRIPLE_TERM.as_u8();
                for record in records.iter_mut() {
                    if record.o_kind != triple_term {
                        continue;
                    }
                    record.o_key = *handles.get(record.o_key as usize).ok_or_else(|| {
                        IndexerError::StorageWrite(format!(
                            "term ordinal {} out of range in chunk {ci}",
                            record.o_key
                        ))
                    })?;
                }

                // Sort by (g_id, SPOT).
                records.sort_unstable_by(fluree_db_binary_index::format::run_record::cmp_g_spot);
                let graph_events = crate::run_index::build::graph_scope::graph_event_counts(
                    records.iter().map(|r| (r.g_id, r.op)),
                );

                // Write sorted commit file (.fsc) via SpoolWriter.
                let fsc_path = commits_dir.join(format!("chunk_{ci:05}.fsc"));
                let mut spool_writer = run_index::spool::SpoolWriter::new(&fsc_path, ci)
                    .map_err(|e| IndexerError::StorageWrite(e.to_string()))?;
                for record in records.iter() {
                    spool_writer
                        .push(record)
                        .map_err(|e| IndexerError::StorageWrite(e.to_string()))?;
                }
                let spool_info = spool_writer
                    .finish()
                    .map_err(|e| IndexerError::StorageWrite(e.to_string()))?;

                // Extract rdf:type events into .types sidecar (for ClassBitsetTable),
                // retractions too, which building the membership nets.
                // Records are already global IDs, so sidecar entries are global too.
                let ref_id = fluree_db_core::value_id::ObjKind::REF_ID.as_u8();
                let types_path = commits_dir.join(format!("chunk_{ci:05}.types"));
                {
                    let file = std::fs::File::create(&types_path)
                        .map_err(|e| IndexerError::StorageWrite(e.to_string()))?;
                    let mut bw = std::io::BufWriter::new(file);
                    for record in records.iter() {
                        if record.p_id == rdf_type_p_id && record.o_kind == ref_id {
                            crate::run_index::build::build_from_commits::write_type_event(
                                &mut bw, record,
                            )
                            .map_err(|e| IndexerError::StorageWrite(e.to_string()))?;
                        }
                    }
                    std::io::Write::flush(&mut bw)
                        .map_err(|e| IndexerError::StorageWrite(e.to_string()))?;
                }

                // The chunk is on disk; release its buffers now rather than
                // after the loop, so the peak is one chunk plus the link
                // replay, not every chunk.
                records.clear();
                records.shrink_to_fit();
                terms.clear();
                terms.shrink_to_fit();

                sorted_commit_infos.push(SortedCommitInfo {
                    path: fsc_path,
                    record_count: spool_info.record_count,
                    byte_len: spool_info.byte_len,
                    chunk_idx: ci,
                    subject_count: subject_dicts[ci].len(),
                    string_count: string_dicts[ci].len() as u64,
                    types_map_path: Some(types_path),
                    duplicates_removed: 0,
                    term_table: None,
                    graph_events,
                });
            }

            // Link records: replay every reifier's attachment history from
            // nothing, streamed straight into one more sorted commit file.
            let links_emitted = if all_attachments.is_empty() {
                0
            } else {
                let link_ids = shared.link_synth.link_ids().ok_or_else(|| {
                    IndexerError::StorageWrite("attachment ops without link ids".into())
                })?;
                let ci = chunk_records.len();
                let fsc_path = commits_dir.join("links.fsc");
                let mut spool_writer = run_index::spool::SpoolWriter::new(&fsc_path, ci)
                    .map_err(|e| IndexerError::StorageWrite(e.to_string()))?;
                let emitted = crate::run_index::resolve::link_synth::replay_attachments(
                    &mut all_attachments,
                    |_, _| [None; 3],
                    &term_registry,
                    link_ids,
                    &mut |key| term_builder.get_or_insert(key),
                    &mut |record| spool_writer.push(&record),
                )
                .map_err(|e| IndexerError::StorageWrite(e.to_string()))?;
                drop(all_attachments);
                let spool_info = spool_writer
                    .finish()
                    .map_err(|e| IndexerError::StorageWrite(e.to_string()))?;
                if emitted > 0 {
                    sorted_commit_infos.push(SortedCommitInfo {
                        path: fsc_path,
                        record_count: spool_info.record_count,
                        byte_len: spool_info.byte_len,
                        chunk_idx: ci,
                        subject_count: 0,
                        string_count: 0,
                        types_map_path: None,
                        duplicates_removed: 0,
                        term_table: None,
                        graph_events: Vec::new(),
                    });
                } else {
                    let _ = std::fs::remove_file(&fsc_path);
                }
                emitted
            };

            // Records are persisted to .fsc files on disk — free the in-memory
            // copies immediately. For large datasets (e.g. 60M flakes) this
            // reclaims ~2-6 GB of heap before the index build phase.
            drop(chunk_records);
            drop(chunk_terms);
            drop(subject_remaps);
            drop(string_remaps);
            drop(subject_dicts);
            drop(string_dicts);

            // Persist global dicts to disk for index-store loading + CAS upload.
            {
                use run_index::dict_io::{write_language_dict, write_predicate_dict};

                let preds: Vec<&str> = (0..shared.predicates.len())
                    .map(|p_id| shared.predicates.resolve(p_id).unwrap_or(""))
                    .collect();
                std::fs::write(
                    run_dir.join("predicates.json"),
                    serde_json::to_vec(&preds)
                        .map_err(|e| IndexerError::Serialization(e.to_string()))?,
                )
                .map_err(|e| IndexerError::StorageWrite(e.to_string()))?;

                write_predicate_dict(&run_dir.join("graphs.dict"), &shared.graphs)
                    .map_err(|e| IndexerError::StorageWrite(e.to_string()))?;
                write_predicate_dict(&run_dir.join("datatypes.dict"), &shared.datatypes)
                    .map_err(|e| IndexerError::StorageWrite(e.to_string()))?;

                run_index::persist_namespaces(&shared.ns_prefixes, &run_dir)
                    .map_err(|e| IndexerError::StorageWrite(e.to_string()))?;

                write_language_dict(&run_dir.join("languages.dict"), &shared.languages)
                    .map_err(|e| IndexerError::StorageWrite(e.to_string()))?;
            }

            // Write subject/string forward files + indexes from merge results.
            run_index::dict_merge::persist_merge_artifacts(
                &run_dir,
                &subject_merge,
                &string_merge,
                &shared.ns_prefixes,
            )
            .map_err(|e: std::io::Error| IndexerError::StorageWrite(e.to_string()))?;

            // Write numbig arenas (per-graph subdirectories)
            for (&g_id, per_pred) in &shared.numbigs {
                if per_pred.is_empty() {
                    continue;
                }
                let nb_dir = run_dir.join(format!("g_{g_id}")).join("numbig");
                std::fs::create_dir_all(&nb_dir)
                    .map_err(|e| IndexerError::StorageWrite(e.to_string()))?;
                for (&p_id, arena) in per_pred {
                    fluree_db_binary_index::arena::numbig::write_numbig_arena(
                        &nb_dir.join(format!("p_{p_id}.nba")),
                        arena,
                    )
                    .map_err(|e| IndexerError::StorageWrite(e.to_string()))?;
                }
            }

            // Write vector arenas (per-graph subdirectories, shards + manifests per predicate)
            for (&g_id, per_pred) in &shared.vectors {
                if per_pred.is_empty() {
                    continue;
                }
                let vec_dir = run_dir.join(format!("g_{g_id}")).join("vectors");
                std::fs::create_dir_all(&vec_dir)
                    .map_err(|e| IndexerError::StorageWrite(e.to_string()))?;
                for (&p_id, arena) in per_pred {
                    if arena.is_empty() {
                        continue;
                    }
                    let shard_paths = fluree_db_binary_index::arena::vector::write_vector_shards(
                        &vec_dir, p_id, arena,
                    )
                    .map_err(|e| IndexerError::StorageWrite(e.to_string()))?;
                    let shard_infos: Vec<fluree_db_binary_index::arena::vector::ShardInfo> =
                        shard_paths
                            .iter()
                            .enumerate()
                            .map(|(i, path)| {
                                let cap = fluree_db_binary_index::arena::vector::SHARD_CAPACITY;
                                let start = i as u32 * cap;
                                let count = (arena.len() - start).min(cap);
                                fluree_db_binary_index::arena::vector::ShardInfo {
                                    cas: path.display().to_string(),
                                    count,
                                }
                            })
                            .collect();
                    fluree_db_binary_index::arena::vector::write_vector_manifest(
                        &vec_dir.join(format!("p_{p_id}.vam")),
                        arena,
                        &shard_infos,
                    )
                    .map_err(|e| IndexerError::StorageWrite(e.to_string()))?;
                }
            }

            tracing::info!(
                subjects = subject_merge.total_subjects,
                strings = string_merge.total_strings,
                "Phase C complete: dict merge done"
            );
            drop(_span_c);

            // ---- Build FLI3/FBR3 + FIR6 root ----
            let _span_v3 = tracing::debug_span!("v3_rebuild").entered();

            // Build OTypeRegistry from custom datatype IRIs.
            let reserved = fluree_db_core::DatatypeDictId::RESERVED_COUNT as usize;
            let custom_dt_iris: Vec<String> = (reserved..shared.datatypes.len() as usize)
                .filter_map(|i| {
                    shared
                        .datatypes
                        .resolve(i as u32)
                        .map(std::string::ToString::to_string)
                })
                .collect();
            let registry = fluree_db_core::o_type_registry::OTypeRegistry::new(&custom_dt_iris);

            // Collect all graph IDs: g_id 0 (default) + named graphs (1+).
            // Graph IRI list maps dict_index → graph IRI, where g_id = dict_index + 1
            // (g_id=0 is always the default graph, g_id=1 is always txn-meta).
            let all_g_ids: Vec<fluree_db_core::GraphId> = {
                let mut ids = vec![0]; // default graph
                for g_idx in 0..shared.graphs.len() {
                    let g_id = (g_idx + 1) as fluree_db_core::GraphId;
                    if !ids.contains(&g_id) {
                        ids.push(g_id);
                    }
                }
                ids
            };

            // Small user named graphs share the pooled tree, built in one pass
            // with their history; the default graph, the system graphs and
            // large named graphs keep a tree each.
            let user_g_ids: Vec<fluree_db_core::GraphId> = all_g_ids
                .iter()
                .copied()
                .filter(|&g| g >= fluree_db_core::graph_registry::FIRST_USER_GRAPH_ID)
                .collect();
            let placement = crate::run_index::build::graph_scope::PlacementPolicy::new(
                &config.graph_placement,
                |iri| shared.graphs.get(iri).map(|id| id + 1),
            );
            let (_, pooled_g_ids) = crate::run_index::build::graph_scope::place_named_graphs(
                &placement,
                &user_g_ids,
                &sorted_commit_infos,
            );
            let pool = (!pooled_g_ids.is_empty()).then(|| {
                std::sync::Arc::new(crate::run_index::build::graph_scope::PoolGraphs::new(
                    pooled_g_ids.iter().copied(),
                ))
            });
            let builds: Vec<(fluree_db_core::GraphId, Option<std::sync::Arc<_>>)> = all_g_ids
                .iter()
                .copied()
                .filter(|g| !pool.as_ref().is_some_and(|p| p.contains(*g)))
                .map(|g| (g, None))
                .chain(pool.clone().map(|p| (0, Some(p))))
                .collect();

            tracing::info!(
                graph_count = all_g_ids.len(),
                pooled = pooled_g_ids.len(),
                "V3 rebuild: building indexes for all graphs"
            );

            // Phase D-V3: Build FLI3/FBR3 per graph from globally-remapped .fsc files.
            // Each graph gets its own run dir and build call, then results are merged.
            let mut merged_order_results: Vec<(
                fluree_db_binary_index::format::run_record::RunSortOrder,
                crate::run_index::build::index_build::IndexBuildResult,
            )> = Vec::new();
            let mut total_rows = 0u64;
            let mut total_remap_ms = 0u128;
            let mut total_build_ms = 0u128;

            for (g_id, build_pool) in builds {
                let v3_run_dir = match build_pool {
                    Some(_) => run_dir.join("v3_runs_pool"),
                    None => run_dir.join(format!("v3_runs_g{g_id}")),
                };
                std::fs::create_dir_all(&v3_run_dir)
                    .map_err(|e| IndexerError::StorageWrite(e.to_string()))?;

                let v3_config = crate::BuildConfig {
                    run_dir: v3_run_dir,
                    index_dir: index_dir.clone(),
                    g_id,
                    leaflet_target_rows: config.leaflet_rows,
                    leaf_target_rows: match build_pool {
                        Some(_) => crate::run_index::build::graph_scope::pooled_leaf_rows(
                            config.leaflet_rows,
                        ),
                        None => config.leaf_rows,
                    },
                    zstd_level: 1,
                    run_budget_bytes: config.run_budget_bytes,
                    worker_count: 1,
                    // The rebuild path has no CLI/server-style entry point,
                    // so raise the soft limit here before detecting the
                    // budget (library embedders reach this cold).
                    fd_budget: {
                        let raise = fluree_db_core::fd_limit::raise_nofile_soft_to_hard();
                        fluree_db_core::fd_limit::log_raise_outcome(&raise);
                        fluree_db_core::fd_limit::FdBudget::detect()
                    },
                    remap_progress: None,
                    build_progress: None,
                    stage_marker: None,
                    term_builder: None,
                    history_drop: match build_pool {
                        Some(_) => shared.pool_history_drop(&config.history_suppression),
                        None => shared.history_drop_for(&config.history_suppression, g_id),
                    },
                    pool: build_pool.clone(),
                };

                let v3_result = crate::build_indexes_from_remapped_commits(
                    &sorted_commit_infos,
                    &registry,
                    &v3_config,
                )
                .map_err(|e| IndexerError::StorageWrite(e.to_string()))?;

                tracing::info!(
                    g_id,
                    total_rows = v3_result.total_rows,
                    orders = v3_result.order_results.len(),
                    remap_ms = v3_result.remap_elapsed.as_millis(),
                    build_ms = v3_result.build_elapsed.as_millis(),
                    "Phase D-V3: graph indexes built"
                );

                if g_id == 0 && build_pool.is_none() {
                    total_rows = v3_result.total_rows;
                }
                total_remap_ms += v3_result.remap_elapsed.as_millis();
                total_build_ms += v3_result.build_elapsed.as_millis();

                // Merge order results: append graph results into matching orders.
                for (order, order_result) in v3_result.order_results {
                    if let Some((_, existing)) =
                        merged_order_results.iter_mut().find(|(o, _)| *o == order)
                    {
                        existing.graphs.extend(order_result.graphs);
                        existing.total_rows += order_result.total_rows;
                    } else {
                        merged_order_results.push((order, order_result));
                    }
                }
            }

            // Wrap merged results into a BuildResult for the upload path.
            let v3_result = crate::BuildResult {
                order_results: merged_order_results,
                total_rows,
                total_remapped: 0,
                remap_elapsed: std::time::Duration::from_millis(total_remap_ms as u64),
                build_elapsed: std::time::Duration::from_millis(total_build_ms as u64),
                duplicates_removed: 0,
            };

            tracing::info!(
                total_rows = v3_result.total_rows,
                graphs = all_g_ids.len(),
                "Phase D-V3 complete: all graph indexes built"
            );
            // ---- Phase D-V3 stats: Streaming HLL + class stats ----
            //
            // Uses two separate passes over the .fsc files:
            //   Pass 1 (HLL): feeds ALL records to IdStatsHook in HLL-only mode
            //                  (no per-subject maps — bounded memory). It
            //                  observes them for the sketches only: counts
            //                  from an op's sign miscount a same-`t` pair or a
            //                  retraction of a fact never asserted.
            //   Pass 2 (class + counts): k-way merges .fsc files, deduplicates,
            //                   feeds winning assertions to
            //                   SpotClassStatsCollector (O(1) per-subject,
            //                   class-level accumulators) and counts them, one
            //                   per fact the index holds, in the IdStatsHook.
            //
            // This replaces the old approach that accumulated ~16 GB of per-subject
            // HashMaps. Total stats-phase memory is now ~200 MB - 1 GB.

            let rdf_type_p_id = shared
                .predicates
                .get_or_insert("http://www.w3.org/1999/02/22-rdf-syntax-ns#type");

            // ---- Pass 1: HLL sketches (all records, no ordering needed) ----
            let pass1_started = std::time::Instant::now();
            let mut stats_hook = crate::stats::IdStatsHook::new_hll_only();
            stats_hook.set_rdf_type_p_id(rdf_type_p_id);

            for info in &sorted_commit_infos {
                let reader = run_index::SpoolReader::open(&info.path, info.record_count)
                    .map_err(|e| IndexerError::StorageWrite(e.to_string()))?;

                for result in reader {
                    let record = result.map_err(|e| IndexerError::StorageWrite(e.to_string()))?;
                    let v2 = fluree_db_binary_index::format::run_record_v2::RunRecordV2::from_v1(
                        &record, &registry,
                    );
                    let sr = crate::stats::stats_record_from_v2(&v2, record.op);
                    stats_hook.observe_record(&sr);
                }
            }
            let pass1_ms = pass1_started.elapsed().as_millis() as u64;
            let pass2_started = std::time::Instant::now();

            // ---- Pass 2: Streaming class stats via k-way merge ----
            //
            // Build ClassMembership from .types sidecars (global IDs), then
            // k-way merge .fsc files in cmp_v2_g_spot order with dedup. Feed
            // deduped winning assertions to SpotClassStatsCollector.

            let types_paths: Vec<std::path::PathBuf> = sorted_commit_infos
                .iter()
                .filter_map(|info| info.types_map_path.clone())
                .collect();
            let class_membership =
                crate::run_index::build::ClassMembership::build_from_global_types(&types_paths)
                    .map_err(|e| IndexerError::StorageWrite(e.to_string()))?;

            let (spot_class_stats, live_term_rows) = {
                use crate::run_index::build::SpotClassStatsCollector;
                use crate::run_index::runs::spool::V1SpoolMergeAdapter;
                use fluree_db_binary_index::format::run_record_v2::cmp_v2_g_spot;

                let mut collector = SpotClassStatsCollector::new(rdf_type_p_id, class_membership);

                // Open V1 spool merge adapters for all .fsc files.
                let registry = std::sync::Arc::new(registry);
                let mut streams: Vec<V1SpoolMergeAdapter> =
                    Vec::with_capacity(sorted_commit_infos.len());
                for info in &sorted_commit_infos {
                    let adapter = V1SpoolMergeAdapter::open(
                        &info.path,
                        info.record_count,
                        std::sync::Arc::clone(&registry),
                    )
                    .map_err(|e| IndexerError::StorageWrite(e.to_string()))?;
                    streams.push(adapter);
                }

                let mut merge =
                    crate::run_index::build::merge::KWayMerge::new(streams, cmp_v2_g_spot)
                        .map_err(|e| IndexerError::StorageWrite(e.to_string()))?;

                // Iterate with dedup: next_deduped() returns the winning record
                // per identity group (highest t, and at one t the assert): an
                // assertion is a fact the index holds. Feed it to the collector
                // and count it.
                //
                // Link counts come from here, not from pass 1: a commit chain can
                // re-assert a live link (a bulk import restating an annotation),
                // which pass 1 counts once per copy.
                let mut live_term_rows: std::collections::BTreeMap<(u32, u32), u64> =
                    std::collections::BTreeMap::new();
                while let Some((winner, op)) = merge
                    .next_deduped()
                    .map_err(|e| IndexerError::StorageWrite(e.to_string()))?
                {
                    if op == 1 {
                        if fluree_db_core::o_type::OType::from_u16(winner.o_type)
                            == fluree_db_core::o_type::OType::TRIPLE_TERM
                        {
                            let inner = fluree_db_core::triple_term::term_handle_p_id(winner.o_key);
                            *live_term_rows.entry((winner.p_id, inner)).or_insert(0) += 1;
                        }
                        collector.on_record(&winner);
                        stats_hook.count_present(&crate::stats::stats_record_from_v2(&winner, op));
                    }
                }
                let live_term_rows: Vec<(u32, u32, u64)> = live_term_rows
                    .into_iter()
                    .map(|((p_id, inner), n)| (p_id, inner, n))
                    .collect();

                (collector.finish(), live_term_rows)
            };

            let pass2_ms = pass2_started.elapsed().as_millis() as u64;

            // Finalize, then write every entry with its HLLs to the
            // statistics store: one hot object while they are few, else
            // base segments.
            let entries = stats_hook.properties().len();
            let mut id_stats_result = stats_hook.finalize();
            let registers = std::mem::take(&mut id_stats_result.registers);
            let store_started = std::time::Instant::now();
            let segments = crate::stats::encode_stats_segments(
                &id_stats_result.graphs,
                &registers,
                config.stats_compaction.segment_target_entries,
            )?;
            drop(registers);
            let (stats_store, store_bytes) =
                crate::stats::put_build_store(&content_store, segments, &config.stats_compaction)
                    .await?;
            tracing::debug!(
                pass1_ms,
                pass2_ms,
                entries,
                segments = stats_store.segments.len(),
                store_bytes,
                store_write_ms = store_started.elapsed().as_millis() as u64,
                "Phase D-V3 stats: passes complete"
            );

            // ---- Build IndexStats for FIR6 root ----
            let stats_encoder = fluree_db_core::StatsIriEncoder::from_namespace_codes(
                &shared.ns_prefixes,
                ledger_split_mode,
            );
            let graph_count;
            let mut db_stats = {
                use fluree_db_core::index_stats as is;

                let properties = crate::stats::aggregate_property_entries_from_graphs(
                    &id_stats_result.graphs,
                    &stats_encoder,
                    |p_id| shared.predicates.resolve(p_id).map(ToString::to_string),
                );

                // Convert SpotClassStats → per-graph ClassStatEntry using the
                // existing build_class_stat_entries() (shared with import path).
                let predicate_sids: Vec<(u16, String)> = (0..shared.predicates.len())
                    .map(|p_id| {
                        stats_encoder.encode_parts(shared.predicates.resolve(p_id).unwrap_or(""))
                    })
                    .collect();

                let language_tags: Vec<String> = {
                    let mut tags: Vec<(u16, String)> = shared
                        .languages
                        .iter()
                        .map(|(id, tag)| (id, tag.to_string()))
                        .collect();
                    tags.sort_by_key(|(id, _)| *id);
                    tags.into_iter().map(|(_, tag)| tag).collect()
                };

                let mut per_graph_classes = crate::stats::build_class_stat_entries(
                    &spot_class_stats,
                    &predicate_sids,
                    &language_tags,
                    None, // uncapped: cs.class_prop_refs now uses ClassMembership (no 64-class cap).
                    &run_dir,
                    &shared.ns_prefixes,
                )
                .map_err(|e| IndexerError::StorageWrite(e.to_string()))?;

                // Class tables stay in the root, per graph; the per-graph
                // property stats are the store's, or inline (below).
                let graph_classes = crate::stats::graph_class_tables(
                    &id_stats_result.graphs,
                    &mut per_graph_classes,
                );
                let root_classes = crate::stats::union_graph_class_tables(&graph_classes);
                let links = crate::stats::link_stat_entries(
                    &live_term_rows,
                    shared.predicates.get(fluree_vocab::rdf::REIFIES),
                    |p_id| {
                        predicate_sids
                            .get(p_id as usize)
                            .cloned()
                            .unwrap_or_default()
                    },
                );

                graph_count = id_stats_result.graphs.len();
                let mut stats = is::IndexStats {
                    graph_classes: Some(
                        graph_classes
                            .into_iter()
                            .map(|(g_id, classes)| (g_id, classes.into()))
                            .collect(),
                    ),
                    flakes: id_stats_result.total_flakes,
                    size: total_commit_size,
                    properties: Some(properties),
                    classes: root_classes,
                    graphs: None,
                    // A full rebuild walks the entire commit chain from
                    // genesis, feeding every record — asserts and retracts,
                    // including facts later retracted — through the stats
                    // hook, so the historical tag sets cover every `t` the
                    // ledger has ever had.
                    historical_since_t: Some(0),
                    links: Some(links),
                    class_placement: Default::default(),
                };
                if crate::stats::inline_graph_stats(&stats_store.segments) {
                    stats.fill_graphs(crate::stats::finalized_graph_stats(&id_stats_result.graphs));
                }
                stats
            };

            tracing::info!(
                total_flakes = db_stats.flakes,
                property_count = db_stats.properties.as_ref().map_or(0, std::vec::Vec::len),
                graph_count,
                "Phase D-V3 stats: collected"
            );
            // Class tables past the root's budget go to the statistics store.
            let class_store = crate::stats::place_class_tables(
                &content_store,
                &mut db_stats,
                &config.stats_compaction,
            )
            .await?
            .map(|(refs, _)| refs);

            // Phase E-V3: Upload V3 artifacts to CAS.
            let v3_uploaded =
                super::upload::upload_indexes_to_cas(&content_store, &tracker, &v3_result)
                    .instrument(tracing::debug_span!("upload_v3_indexes"))
                    .await?;

            // Phase F-V3: Upload dicts + assemble FIR6 root.
            let uploaded_dicts = upload_dicts_from_disk(
                &content_store,
                &run_dir,
                &shared.ns_prefixes,
                false,
                config.numbig_chunk_bytes,
            )
            .instrument(tracing::debug_span!("upload_dicts_v3"))
            .await?;

            let term_dict = if term_builder.is_empty() {
                None
            } else {
                let term_count = term_builder.len();
                let refs = term_builder
                    .upload(&content_store)
                    .await
                    .map_err(|e| IndexerError::StorageWrite(format!("term dictionary: {e}")))?;
                tracing::info!(
                    term_count,
                    predicates = refs.forward_packs.len(),
                    links = links_emitted,
                    "triple-term dictionary uploaded"
                );
                Some(refs)
            };

            // Build namespace codes BTreeMap from shared.ns_prefixes.
            let ns_codes: std::collections::BTreeMap<u16, String> = shared
                .ns_prefixes
                .iter()
                .map(|(&k, v)| (k, v.clone()))
                .collect();

            let predicate_sids: Vec<(u16, String)> = (0..shared.predicates.len())
                .map(|p_id| {
                    stats_encoder.encode_parts(shared.predicates.resolve(p_id).unwrap_or(""))
                })
                .collect();

            // Build + upload fulltext arenas from collected hook entries.
            // Groups by (g_id, p_id, bucket_lang_id). `DatatypeFulltext`
            // entries resolve to the dict-assigned id for `"en"`; configured
            // entries use the row's tag or fall back to English. May mutate
            // `shared.languages` by inserting `"en"` on first use.
            let fulltext_by_graph: std::collections::BTreeMap<
                fluree_db_core::GraphId,
                Vec<fluree_db_binary_index::FulltextArenaRef>,
            > = {
                let per_graph = super::fulltext::build_and_upload_fulltext_arenas(
                    &fulltext_entries,
                    &string_merge,
                    &mut shared.languages,
                    &ledger_id,
                    &content_store,
                )
                .await?;
                per_graph.into_iter().collect()
            };

            let spatial_by_graph: std::collections::BTreeMap<
                fluree_db_core::GraphId,
                Vec<fluree_db_binary_index::SpatialArenaRef>,
            > = super::spatial::build_and_upload_spatial_indexes(
                &spatial_entries,
                &shared.predicates,
                &ledger_id,
                &content_store,
                |_, _| {},
            )
            .await?
            .into_iter()
            .collect();

            // Datatype and language tag lists for the root. Re-snapshot
            // `language_tags` AFTER the fulltext build so any lang_id
            // allocated by the builder (notably `"en"`) is persisted.
            //
            // `LanguageTagDict` is 1-based: `resolve(0)` is `None` (the "no
            // literal lang tag" sentinel), real tags start at id 1.
            let datatype_iris = uploaded_dicts.datatype_iris.clone();
            let language_tags: Vec<String> = {
                let mut tags: Vec<(u16, String)> = shared
                    .languages
                    .iter()
                    .map(|(id, tag)| (id, tag.to_string()))
                    .collect();
                tags.sort_by_key(|(id, _)| *id);
                tags.into_iter().map(|(_, tag)| tag).collect()
            };

            // Graph arenas (numbig, vectors, spatial, fulltext).
            let graph_arenas: Vec<GraphArenaRefs> = {
                let mut graph_ids = std::collections::BTreeSet::new();
                for g_id_str in uploaded_dicts.numbig.keys() {
                    if let Ok(g_id) = g_id_str.parse::<fluree_db_core::GraphId>() {
                        graph_ids.insert(g_id);
                    }
                }
                for g_id_str in uploaded_dicts.vectors.keys() {
                    if let Ok(g_id) = g_id_str.parse::<fluree_db_core::GraphId>() {
                        graph_ids.insert(g_id);
                    }
                }
                for g_id in fulltext_by_graph.keys().chain(spatial_by_graph.keys()) {
                    graph_ids.insert(*g_id);
                }
                graph_ids
                    .into_iter()
                    .map(|g_id| {
                        let g_id_str = g_id.to_string();
                        let numbig: Vec<fluree_db_binary_index::NumBigArenaRef> = uploaded_dicts
                            .numbig
                            .get(&g_id_str)
                            .map(|m| m.values().cloned().collect())
                            .unwrap_or_default();
                        let vectors: Vec<VectorDictRef> = uploaded_dicts
                            .vectors
                            .get(&g_id_str)
                            .map(|m| m.values().cloned().collect())
                            .unwrap_or_default();
                        let fulltext = fulltext_by_graph.get(&g_id).cloned().unwrap_or_default();
                        GraphArenaRefs {
                            g_id,
                            numbig,
                            vectors,
                            spatial: spatial_by_graph.get(&g_id).cloned().unwrap_or_default(),
                            fulltext,
                        }
                    })
                    .collect()
            };

            // Compute total_rows for stats.
            let total_rows = v3_result.total_rows;

            let fir6_inputs = super::root_assembly::Fir6Inputs {
                ledger_id: ledger_id.clone(),
                index_t: commit_t,
                namespace_codes: ns_codes,
                // Namespace reconciliation at publish time: `shared.ns_prefixes` is the
                // commit-derived namespace table at `commit_t` (after applying all
                // commit namespace deltas in forward order with bimap conflict validation).
                // Root assembly will diff this against the root's materialized table
                // and fail fast on divergence (indexer/publisher bug).
                commit_derived_ns: shared.ns_prefixes.clone(),
                ns_split_mode: ledger_split_mode,
                predicate_sids,
                uploaded_dicts,
                v3_uploaded,
                pooled_graphs: pooled_g_ids,
                graph_arenas,
                datatype_iris,
                language_tags,
                total_commit_size,
                total_asserts,
                total_retracts,
                saw_list_meta: shared.saw_list_meta,
                db_stats: Some(db_stats),
                db_schema,
                stats_store: Some(stats_store),
                class_store,
                // Same source as the resolver above: the root version must match
                // how decimals were just encoded.
                decimal_encoding: shared.decimal_encoding,
                prev_index: prev_index.clone(),
                term_dict,
                graph_drops: {
                    let mut drops = std::collections::BTreeMap::new();
                    crate::run_index::build::incremental_resolve::apply_lifecycles(
                        &mut drops,
                        &lifecycles,
                        &shared,
                    );
                    drops.into_iter().collect()
                },
            };

            let result = super::root_assembly::encode_and_write_root_v6(
                &content_store,
                fir6_inputs,
                IndexStats {
                    flake_count: total_rows as usize,
                    leaf_count: v3_result
                        .order_results
                        .iter()
                        .flat_map(|(_, r)| r.graphs.iter())
                        .map(|g| g.leaf_infos.len())
                        .sum(),
                    branch_count: v3_result.order_results.len(),
                    total_bytes: 0, // Will be filled from root_bytes.
                },
            )
            .await?;

            drop(_span_v3);

            Ok(IndexResult {
                retention_input_from_t: shared.retention_input_from_t,
                ..result
            })
        })
    })
    .await
    .map_err(|e| IndexerError::from_join("index build task", e))?
}

#[cfg(all(test, unix))]
mod residue_tests {
    use super::clear_rebuild_residue;

    /// A process that has ended.
    fn ended() -> u32 {
        let mut child = std::process::Command::new("true").spawn().unwrap();
        let pid = child.id();
        child.wait().unwrap();
        pid
    }

    /// A rebuild's session directory is residue once its process has ended;
    /// this process's, and one not named for a process, stay.
    #[test]
    fn only_sessions_of_ended_processes_are_cleared() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("docs/main");
        let dead = root.join("tmp_import").join(format!("{}-a", ended()));
        let ours = root.join("index").join(format!("{}-b", std::process::id()));
        let legacy = root.join("index").join("7c1d0f3e-uuid");
        for d in [&dead, &ours, &legacy] {
            std::fs::create_dir_all(d).unwrap();
        }

        assert_eq!(
            clear_rebuild_residue(Some(dir.path()), "docs:main").unwrap(),
            1
        );
        assert!(!dead.exists() && ours.exists() && legacy.exists());
    }
}
