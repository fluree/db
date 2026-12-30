//! Bulk import pipeline: TTL → commits → spool → merge → remap → runs → indexes → CAS → publish.
//!
//! Provides `.create("mydb").import("/path/to/chunks/").execute().await` API
//! on [`Fluree`] for high-throughput bulk import of Turtle data.
//!
//! ## Pipeline overview (Tier 2: parallel local IDs + remap)
//!
//! 1. **Create ledger** — claim the name; the ledger is published at the end
//! 2. **Parse + commit** — parallel chunk parsing with chunk-local IDs written
//!    to spool files, serial commit finalization
//! 3. **Dict merge** — merge chunk-local subject/string dicts into global dicts,
//!    produce per-chunk remap tables
//! 4. **Parallel remap** — N threads read spool files, remap IDs to global,
//!    write sorted run files
//! 5. **Build indexes** — `build_all_indexes()` from completed run files
//! 6. **CAS upload** — dicts + indexes uploaded to content-addressed storage
//! 7. **FIR6 root** — `IndexRoot` encoded and written to CAS
//! 8. **Publish** — `nameservice.publish_index_allow_equal()`
//! 9. **Cleanup** — remove tmp session directory (only on full success)
//!
//! ## Architecture
//!
//! Parse workers resolve subjects/strings to **chunk-local IDs** via per-chunk
//! dictionaries (`ChunkSubjectDict`, `ChunkStringDict`), while predicates,
//! datatypes, and graphs use globally-assigned IDs via `SharedDictAllocator`.
//! After all chunks are parsed, a merge pass deduplicates across chunks and
//! builds remap tables. Parallel remap threads then convert chunk-local IDs to
//! global IDs and produce sorted run files for the index builder.
//!
//! Commits are finalized in strict serial order (`t` increments by 1 per chunk)
//! even though chunk parsing is parallel.

use crate::error::ApiError;
use fluree_db_core::task::TaskFailure;
use fluree_db_core::{
    ContentId, ContentKind, ContentStore, FuelExceededError, RemoteObject, Storage,
    StorageNamespace, StorageRead, Tracker, TrackingTally,
};
use std::collections::HashMap;
use std::path::{Path, PathBuf};

use fluree_graph_json_ld::ndjson_splitter::{FirstLineContextPolicy, NdjsonReader};
use std::sync::Arc;
use std::time::Instant;
use tracing::Instrument;

/// Publish the import's commit head by fast-forwarding the ref directly.
///
/// Bulk import is a one-shot admin flow: nothing is staged on the
/// per-branch transaction queue, so `publish_commit` — whose contract on
/// queue-backed nameservices (the raft data plane) is "apply the staged
/// queue front" — fails there with "per-branch queue is empty". A
/// ref-level fast-forward carries the exact strictly-newer semantics the
/// file/S3 nameservices give `publish_commit`, and every nameservice
/// implements it via `RefPublisher`, so the bulk importer works under
/// all data planes without touching the transactor's queue contract.
///
/// Import runs against a fresh ledger and publishes serially, so the one
/// benign conflict is the final publish restating the last checkpoint's
/// exact `(t, commit_id)`. Any other conflict is surfaced as an error:
/// a head at a different `t`/id means a foreign writer got ahead of the
/// import, and a head still behind `t` means the CAS retry budget ran
/// out under contention.
async fn publish_import_commit_head(
    nameservice: &dyn crate::NameServicePublisher,
    alias: &str,
    basis: fluree_db_nameservice::WriteBasis,
    t: i64,
    commit_id: &ContentId,
) -> std::result::Result<(), ImportError> {
    use fluree_db_nameservice::{CasResult, RefValue};

    let new_ref = RefValue {
        id: Some(commit_id.clone()),
        t,
    };
    match nameservice
        .fast_forward_commit_fenced(alias, basis, &new_ref, 5)
        .await
        .map_err(|e| ImportError::Storage(e.to_string()))?
    {
        CasResult::Updated => Ok(()),
        CasResult::Conflict { actual }
            if actual
                .as_ref()
                .is_some_and(|a| a.t == t && a.id.as_ref() == Some(commit_id)) =>
        {
            Ok(())
        }
        CasResult::Conflict { actual } => Err(ImportError::Storage(match actual.as_ref() {
            // `fast_forward_commit` returns the same `Conflict` shape when
            // its retry budget runs out while the fast-forward is still
            // valid — the head never reached `t`, so this is contention,
            // not divergence.
            None => format!(
                "import commit-head publish for {alias} gave up after contended CAS \
                 attempts: head is still unborn, wanted t={t}"
            ),
            Some(a) if a.t < t => format!(
                "import commit-head publish for {alias} gave up after contended CAS \
                 attempts: head is at t={}, wanted t={t}",
                a.t
            ),
            Some(a) => format!(
                "import commit-head publish for {alias} found a diverged head: \
                 head is t={} id={:?}, wanted t={t} id={commit_id}",
                a.t, a.id
            ),
        })),
    }
}

const IMPORT_PIPELINE_WAIT_LOG_THRESHOLD_MS: u128 = 50;
const LOCAL_RECHUNK_EVENT_CHANNEL_CAPACITY: usize = 2;

fn log_ttl_chunk(idx: usize, ttl: &str) {
    tracing::debug!(
        chunk_idx = idx,
        chunk_text_len = ttl.len(),
        starts_with = ttl.chars().take(200).collect::<String>(),
        "about to parse chunk"
    );
}

// ============================================================================
// Configuration
// ============================================================================

/// Progress event emitted at key points during the import pipeline.
#[derive(Debug, Clone)]
pub enum ImportPhase {
    /// Reader thread is scanning through the file (emitted periodically).
    Scanning {
        /// Bytes of data read so far (excludes prefix block header).
        bytes_read: u64,
        /// Total data bytes in the file.
        total_bytes: u64,
    },
    /// Chunk parsing started (emitted before chunk 0 serial parse).
    Parsing {
        chunk: usize,
        total: usize,
        chunk_bytes: u64,
    },
    /// Chunk committed during phase 2.
    Committing {
        chunk: usize,
        total: usize,
        cumulative_flakes: u64,
        elapsed_secs: f64,
    },
    /// Index preparation stage (Tier 2): merge/persist/remap/link runs.
    ///
    /// Emitted before `Indexing` begins so the CLI doesn't appear to "hang" at 0%.
    PreparingIndex {
        /// Human-readable stage label (static string for cheap cloning).
        stage: &'static str,
    },
    /// Index build in progress for a specific subphase.
    Indexing {
        /// Human-readable stage label.
        stage: &'static str,
        /// Records/rows processed so far in this stage.
        processed_flakes: u64,
        /// Total records/rows expected in this stage.
        total_flakes: u64,
        /// Seconds elapsed since this stage started.
        stage_elapsed_secs: f64,
    },
    /// Pipeline complete.
    Done,
}

/// Callback type for import progress events.
pub type ProgressFn = Arc<dyn Fn(ImportPhase) + Send + Sync>;

/// Configuration for the bulk import pipeline.
///
/// `#[non_exhaustive]` (#1529 review, minor): this struct gained a `pub(crate)`
/// field (`virtual_source`), so external crates can no longer build it with a
/// struct literal. Marking it non-exhaustive makes that contract explicit — a
/// clearer compile error than a bare E0451 — and reserves the right to add fields
/// without a breaking change. Construct it via [`ImportConfig::default`] + the
/// builder setters; in-crate literals are unaffected.
#[derive(Clone)]
#[non_exhaustive]
pub struct ImportConfig {
    /// Number of parallel TTL parse threads. `0` = auto: the machine's logical
    /// cores, capped so peak parse memory fits the budget (see
    /// [`effective_parse_threads`](Self::effective_parse_threads)). Explicit
    /// values are honored as-is (uncapped), with a hard floor of 1.
    pub parse_threads: usize,
    /// Whether to build multi-order indexes after runs. Default: true.
    pub build_index: bool,
    /// Whether to publish to nameservice after index build. Default: true.
    pub publish: bool,
    /// Whether to delete session tmp dir on success. Default: true.
    pub cleanup_local_files: bool,
    /// Whether to zstd-compress commit blobs. Default: true.
    pub compress_commits: bool,
    /// Publish nameservice head every N chunks during import. Default: 50.
    /// 0 disables periodic checkpoints.
    pub publish_every: usize,
    /// Overall memory budget in MB for the import pipeline. 0 = auto-detect (80% of RAM).
    ///
    /// Used to derive `chunk_size_mb` and `max_inflight_chunks` when those fields
    /// are left at 0.
    pub memory_budget_mb: usize,
    /// Chunk size in MB for splitting a single large Turtle file. 0 = derive from budget.
    pub chunk_size_mb: usize,
    /// Maximum flakes per chunk. When importing a single large file, the chunk is
    /// split at `chunk_size_mb` OR `chunk_max_flakes`, whichever triggers first.
    /// 0 = no flake-count limit (use byte size only). Default: 20_000_000.
    ///
    /// This bounds per-commit buffer memory: 20M flakes × 40 bytes ≈ 800 MB.
    /// When importing from a directory (each file = one commit), this limit is
    /// not applied — files are never split.
    pub chunk_max_flakes: usize,
    /// Maximum number of chunk texts materialized in memory simultaneously.
    /// 0 = derive from budget.
    pub max_inflight_chunks: usize,
    /// When importing a directory of many small Turtle/N-Triples files, coalesce
    /// consecutive sub-`chunk_size` files into ~`chunk_size` work items once the
    /// directory holds more than this many small files. This bounds the number of
    /// import chunks `k` (and therefore commit objects + sorted run files) so that
    /// a directory of N tiny files does not behave like N separate imports.
    ///
    /// Coalescing is conservative: a file that contains a labeled blank node
    /// (`_:`) or an `@base` directive is never merged with others (it would
    /// change RDF document scope) — such files pass through as their own chunk.
    ///
    /// Files larger than `chunk_size` are always sub-split regardless of this
    /// setting. `0` disables coalescing entirely (every file is its own chunk,
    /// the legacy behavior). Default: 64.
    pub coalesce_small_files_threshold: usize,
    /// Number of records per leaflet in the index. Default:
    /// [`fluree_db_indexer::config::IMPORT_LEAFLET_ROWS`].
    /// Larger values produce fewer, bigger leaflets (less I/O, more memory per read).
    pub leaflet_rows: usize,
    /// Target rows per leaf. Default:
    /// [`fluree_db_indexer::config::DEFAULT_LEAF_ROWS`].
    pub leaf_rows: usize,
    /// Where the statistics store puts what the import collects, and when
    /// class tables leave the index root, as a build's
    /// `IndexerConfig::stats_compaction` decides for it.
    pub stats_compaction: fluree_db_indexer::StatsCompactionPolicy,
    /// Optional progress callback invoked at key pipeline milestones.
    pub progress: Option<ProgressFn>,
    /// Optional execution tracker. When enabled, fuel is charged per chunk
    /// using the same formula as `stage_transaction`: 10 fuel baseline per
    /// commit plus 1 micro-fuel per encoded flake. If the tracker carries a
    /// `max_fuel` limit, the import aborts with `ImportError::FuelExceeded`
    /// as soon as the limit is exceeded. Default: `Tracker::disabled()`.
    pub tracker: Tracker,
    /// First-line interpretation for ndjson/jsonl imports: whether line 1 is a
    /// shared `@context` map or already the first node. No effect on other
    /// formats. Default: [`FirstLineContextPolicy::Auto`].
    pub ndjson_first_line_context: FirstLineContextPolicy,
    /// When set, the import materializes a virtual R2RML graph source into a
    /// native ledger instead of parsing files (DEC-003 Deliverable 1). Carries
    /// the provider + graph-source id; `None` for every file/remote import, so
    /// those paths are unaffected.
    pub(crate) virtual_source: Option<VirtualSource>,
    /// Namespace that salts blank-node ids minted by this import.
    ///
    /// `None` (the default) salts with the normalized ledger id, so importing
    /// one source tree into two ledgers mints two disjoint sets of ids —
    /// blank nodes are local to the graph that holds them, and nothing should
    /// make them look shared across ledgers by accident.
    ///
    /// Set it to make that sharing deliberate: two ledgers imported from the
    /// same tree under the same namespace mint *identical* ids, so a blank
    /// node can be matched across them (a rebuild-and-diff, a sharded load of
    /// one logical dataset, a staging/production pair). It is a plain string
    /// with no interpretation — any two imports that agree on it, agree on
    /// their ids.
    pub skolem_namespace: Option<String>,
    /// The instance's index staging directory, which the import stages under
    /// when `FLUREE_IMPORT_DIR` is unset; see [`sessions_dir`].
    pub(crate) staging_dir: Option<PathBuf>,
}

/// A virtual (R2RML-over-Iceberg) graph source to materialize into a native
/// twin: the combined provider handle plus the graph-source id to scan.
#[derive(Clone)]
pub(crate) struct VirtualSource {
    pub provider: Arc<dyn crate::materialize::R2rmlBuildProvider>,
    pub graph_source_id: String,
}

impl std::fmt::Debug for ImportConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ImportConfig")
            .field("parse_threads", &self.parse_threads)
            .field("memory_budget_mb", &self.memory_budget_mb)
            .field("chunk_size_mb", &self.chunk_size_mb)
            .field("chunk_max_flakes", &self.chunk_max_flakes)
            .field("progress", &self.progress.as_ref().map(|_| "..."))
            .field("tracker_enabled", &self.tracker.is_enabled())
            .finish_non_exhaustive()
    }
}

impl Default for ImportConfig {
    fn default() -> Self {
        Self {
            // 0 = auto: resolved by `effective_parse_threads()` to (most of) the
            // machine's cores, memory-capped. Explicit values bypass the cap.
            parse_threads: 0,
            build_index: true,
            publish: true,
            cleanup_local_files: true,
            compress_commits: true,
            publish_every: 50,
            memory_budget_mb: 0,
            chunk_size_mb: 0,
            chunk_max_flakes: 20_000_000,
            max_inflight_chunks: 0,
            coalesce_small_files_threshold: 64,
            leaflet_rows: fluree_db_indexer::config::IMPORT_LEAFLET_ROWS,
            leaf_rows: fluree_db_indexer::config::DEFAULT_LEAF_ROWS,
            stats_compaction: Default::default(),
            progress: None,
            tracker: Tracker::disabled(),
            ndjson_first_line_context: FirstLineContextPolicy::Auto,
            virtual_source: None,
            skolem_namespace: None,
            staging_dir: None,
        }
    }
}

// ============================================================================
// Memory budget derivation
// ============================================================================

/// Detect the memory-budget basis in MB: host RAM clamped to the cgroup limit
/// (so a container/cgroup-limited import sizes to its real limit, not host RAM).
/// Falls back to 16 GB if detection fails.
#[cfg(feature = "native")]
pub fn detect_system_memory_mb() -> usize {
    use sysinfo::{MemoryRefreshKind, System};

    let mut sys = System::new();
    sys.refresh_memory_specifics(MemoryRefreshKind::everything());
    let total_bytes = fluree_db_core::sysmem::effective_memory_limit_bytes(sys.total_memory());

    if total_bytes == 0 {
        tracing::warn!("could not detect system memory, falling back to 16 GB");
        16 * 1024
    } else {
        (total_bytes / (1024 * 1024)) as usize
    }
}

/// Fallback: assume 16 GB when native feature is off.
#[cfg(not(feature = "native"))]
pub fn detect_system_memory_mb() -> usize {
    16 * 1024
}

/// Charge the per-commit fuel cost: 10 fuel baseline + 1 micro-fuel
/// per flake. No-op when tracking is disabled. Used by every commit
/// loop (parallel, remote-serial, local-serial) to keep the import
/// fuel formula identical to the per-transaction `stage.rs` path.
fn charge_commit_fuel(tracker: &Tracker, flake_count: u64) -> Result<(), FuelExceededError> {
    if tracker.is_enabled() {
        tracker.consume_fuel(fluree_db_core::tracking::schedule::TXN_BASELINE_MICRO_FUEL)?;
        tracker.consume_fuel(flake_count)?;
    }
    Ok(())
}

fn env_flag(name: &str) -> bool {
    std::env::var(name)
        .map(|value| {
            matches!(
                value.trim().to_ascii_lowercase().as_str(),
                "1" | "true" | "yes" | "on"
            )
        })
        .unwrap_or(false)
}

impl ImportConfig {
    /// Effective memory budget in MB (auto-detected if 0).
    pub fn effective_memory_budget_mb(&self) -> usize {
        if self.memory_budget_mb > 0 {
            self.memory_budget_mb
        } else {
            // Default: assume the import owns the box and use most of it. `ram` is
            // already cgroup-clamped (detect_system_memory_mb), so this respects
            // a container limit automatically; pass --memory-budget-mb to curtail
            // for shared environments. 80% leaves headroom for OS page cache +
            // disk-spill writeback (the pipeline spills scratch to disk).
            let ram = detect_system_memory_mb();
            (ram as f64 * 0.80) as usize
        }
    }

    /// Effective max inflight chunks (derived from budget if 0).
    pub fn effective_max_inflight(&self) -> usize {
        if let Ok(v) = std::env::var("FLUREE_IMPORT_MAX_INFLIGHT") {
            if let Ok(n) = v.parse::<usize>() {
                return n.max(1);
            }
        }
        if self.max_inflight_chunks > 0 {
            return self.max_inflight_chunks;
        }
        let budget = self.effective_memory_budget_mb();
        if budget >= 20 * 1024 {
            3
        } else {
            2
        }
    }

    /// Effective file-descriptor budget for this import: the live soft
    /// `RLIMIT_NOFILE` (read fresh, so it reflects the pipeline's best-effort
    /// raise) minus a reserve, overridable via `FLUREE_FD_BUDGET`. The index
    /// build plans every fan-in/fan-out stage within it.
    pub fn effective_fd_budget(&self) -> fluree_db_core::fd_limit::FdBudget {
        fluree_db_core::fd_limit::FdBudget::detect()
    }

    /// Effective coalesce threshold (number of small files above which the local
    /// directory rechunk producer merges sub-`chunk_size` files into larger work
    /// items). Overridable via `FLUREE_IMPORT_COALESCE_THRESHOLD`; `0` disables.
    pub fn effective_coalesce_threshold(&self) -> usize {
        if let Ok(v) = std::env::var("FLUREE_IMPORT_COALESCE_THRESHOLD") {
            if let Ok(n) = v.parse::<usize>() {
                return n;
            }
        }
        self.coalesce_small_files_threshold
    }

    /// Effective local-directory rechunk worker count.
    ///
    /// This is intentionally not a CLI knob. The local rechunk stage only exists
    /// to feed parser workers, so auto-size it conservatively from parser
    /// parallelism and the existing inflight memory budget. Operators can use
    /// `FLUREE_IMPORT_RECHUNK_THREADS=<n>` while validating large imports.
    pub fn effective_rechunk_threads(&self) -> usize {
        if let Ok(v) = std::env::var("FLUREE_IMPORT_RECHUNK_THREADS") {
            if let Ok(n) = v.parse::<usize>() {
                return n.max(1);
            }
        }
        let parser_threads = self.effective_parse_threads();
        let inflight = self.effective_max_inflight();
        parser_threads
            .div_ceil(4)
            .max(1)
            .min(inflight.saturating_mul(2).max(1))
            .min(8)
    }

    /// Effective chunk size in MB (derived from budget if 0).
    pub fn effective_chunk_size_mb(&self) -> usize {
        if self.chunk_size_mb > 0 {
            return self.chunk_size_mb;
        }
        let budget_mb = self.effective_memory_budget_mb();
        let max_inflight = self.effective_max_inflight();
        let denominator = max_inflight as f64 * 2.5 + 1.0;
        if budget_mb >= 2048 {
            // Large budget: subtract the ~2GB fixed overhead (index build, dict
            // merge, OS cache) and divide the rest across the in-flight working
            // set, clamped to [128, 768] MB. Unchanged behavior.
            let numerator = (budget_mb - 2048) as f64;
            (numerator / denominator).floor().clamp(128.0, 768.0) as usize
        } else {
            // Sub-2GB budgets (O6): the flat 2GB overhead term underflowed to 0 and
            // the 128MB clamp floor then applied REGARDLESS of budget — so a
            // 512MB-budget import used the same 128MB chunk as a 2GB one, and a
            // 128MB chunk under a 512MB budget blows the budget once the ~2.5x
            // parse/inflight expansion is counted. Instead reserve ~40% for run
            // buffers + index build and divide the rest across the working set;
            // floor at 16MB (still worth a commit), cap at 128MB (continuous with
            // the large-budget floor at the 2GB boundary).
            //
            // SHARED-PATH BLAST RADIUS: this branch resizes chunks for EVERY text
            // import (Turtle/TriG/JSON-LD), not just materialize — a 512MB budget
            // goes 128MB → ~51MB chunks (≈2.5× the commit count, a different ledger
            // shape for the same input). The default budget is ~80% of RAM, so most
            // hosts land ≥2048MB (the branch above) and are unaffected; what changes
            // is containers under ~2.5GB and any explicit `--memory-budget-mb` below
            // 2GB (which every finalizer-touching test in this repo passes, e.g.
            // 256MB). Sizing only — never correctness.
            let working = budget_mb as f64 * 0.6 / denominator;
            (working.floor() as usize).clamp(16, 128)
        }
    }

    /// Effective parse/worker thread count.
    ///
    /// Resolution order:
    /// 1. `FLUREE_IMPORT_THREADS=<n>` env override (trusted, only floored at 1).
    /// 2. Explicit `parse_threads > 0` from the builder/CLI (trusted, floored at 1).
    /// 3. Auto (`parse_threads == 0`): use the machine's logical cores, then cap
    ///    so the pipeline's peak memory stays within budget.
    ///
    /// The memory cap matters because each parse worker holds an in-flight chunk
    /// plus its parse expansion, and each heavy/remap worker holds a run buffer
    /// (`effective_run_budget_mb / workers`). Auto-detect therefore never returns
    /// more threads than the memory budget can feed — but an explicit value is
    /// honored as-is (the operator owns the trade-off), with a hard floor of 1 so
    /// imports still run on a 1–2 core box (just slower).
    pub fn effective_parse_threads(&self) -> usize {
        if let Ok(v) = std::env::var("FLUREE_IMPORT_THREADS") {
            if let Ok(n) = v.parse::<usize>() {
                return n.max(1);
            }
        }
        if self.parse_threads > 0 {
            return self.parse_threads;
        }
        // Auto: start from logical cores.
        let cores = std::thread::available_parallelism()
            .map(std::num::NonZero::get)
            .unwrap_or(4);
        // Memory guard: peak parse-side memory ≈ threads × chunk_size × ~2.5
        // (raw chunk + token/parse expansion). Keep that under ~half the budget
        // so dict merge, run buffers, and OS cache have room. This bounds auto
        // detection on small-RAM boxes without penalizing big ones.
        let budget_mb = self.effective_memory_budget_mb();
        let chunk_mb = self.effective_chunk_size_mb().max(1);
        let mem_cap = ((budget_mb / 2) as f64 / (chunk_mb as f64 * 2.5)).floor() as usize;
        cores.min(mem_cap.max(1)).max(1)
    }

    /// Effective run budget in MB (always auto-derived from budget and parallelism).
    pub fn effective_run_budget_mb(&self) -> usize {
        let budget_mb = self.effective_memory_budget_mb();
        let chunk_size = self.effective_chunk_size_mb();
        let threads = self.effective_parse_threads();
        // IMPORTANT: In Tier 2, we have N independent run writers (one per remap worker),
        // so the *total* run budget must scale with parallelism. Otherwise each writer
        // gets a tiny slice and flushes many small run files, exploding disk I/O.
        //
        // Heuristic:
        // - target total run budget ≈ chunk_size × threads (so each worker can buffer ~1 chunk)
        // - cap at ~50% of the overall memory budget (leave room for dicts, parsing, etc.)
        let desired_total = chunk_size.saturating_mul(threads);
        let cap = (budget_mb / 2).max(256);
        desired_total.min(cap).max(256)
    }

    /// Cap the number of concurrent "heavy" indexing workers.
    ///
    /// These workers remap sorted-commit artifacts to per-order run files and
    /// then merge those runs into final index artifacts.
    /// Memory per worker is bounded by `per_thread_budget_bytes` (derived from
    /// `effective_run_budget_mb() / worker_count`), so we can safely run as many
    /// workers as we have parse threads. This count also bounds concurrent
    /// secondary-order index builds (`BuildAllConfig::max_concurrency`).
    ///
    /// Override with `FLUREE_IMPORT_HEAVY_WORKERS=<n>`.
    pub fn effective_heavy_workers(&self) -> usize {
        if let Ok(v) = std::env::var("FLUREE_IMPORT_HEAVY_WORKERS") {
            if let Ok(n) = v.parse::<usize>() {
                return n.max(1);
            }
        }
        self.effective_parse_threads()
    }

    /// Log all computed import settings.
    pub fn log_effective_settings(&self) {
        let budget = self.effective_memory_budget_mb();
        let chunk_size = self.effective_chunk_size_mb();
        let max_inflight = self.effective_max_inflight();
        let run_budget = self.effective_run_budget_mb();
        let parallelism = self.effective_parse_threads();
        let rechunk_threads = self.effective_rechunk_threads();
        let max_inflight_source = if std::env::var("FLUREE_IMPORT_MAX_INFLIGHT").is_ok() {
            "env"
        } else if self.max_inflight_chunks > 0 {
            "config"
        } else {
            "auto"
        };

        tracing::info!(
            memory_budget_mb = budget,
            chunk_size_mb = chunk_size,
            max_inflight = max_inflight,
            max_inflight_source,
            run_budget_mb = run_budget,
            parallelism = parallelism,
            rechunk_threads = rechunk_threads,
            "import pipeline computed settings"
        );
    }

    /// Effective settings that will be used for the import (auto-derived when not set).
    /// Callers can use this to report to the user what resources the import will use.
    pub fn effective_import_settings(&self) -> EffectiveImportSettings {
        EffectiveImportSettings {
            memory_budget_mb: self.effective_memory_budget_mb(),
            parallelism: self.effective_parse_threads(),
            chunk_size_mb: self.effective_chunk_size_mb(),
            max_inflight_chunks: self.effective_max_inflight(),
        }
    }

    /// Emit a progress event (no-op when no callback is set).
    fn emit_progress(&self, phase: ImportPhase) {
        if let Some(ref cb) = self.progress {
            cb(phase);
        }
    }
}

/// Effective import resource settings (memory budget, parallelism, chunk size, etc.).
/// Used to report to the user what the import pipeline will use when values are auto-detected.
#[derive(Debug, Clone)]
pub struct EffectiveImportSettings {
    /// Memory budget in MB (80% of system RAM when not set).
    pub memory_budget_mb: usize,
    /// Number of parallel parse threads (auto: logical cores, memory-capped, when not set).
    pub parallelism: usize,
    /// Chunk size in MB for large-file splitting (derived from budget when not set).
    pub chunk_size_mb: usize,
    /// Max inflight chunks (derived from budget when not set).
    pub max_inflight_chunks: usize,
}

// ============================================================================
// Result
// ============================================================================

/// Result of a successful bulk import.
#[derive(Debug)]
pub struct ImportResult {
    /// Ledger ID.
    pub ledger_id: String,
    /// Final commit t: the number of imported chunks for a new ledger, or
    /// the ledger's new head for an import into one of its graphs.
    pub t: i64,
    /// Total flake count across all commits.
    pub flake_count: u64,
    /// Content identifier of the head commit.
    pub commit_head_id: fluree_db_core::ContentId,
    /// Content identifier of the index root. `None` if `build_index == false`.
    pub root_id: Option<fluree_db_core::ContentId>,
    /// Index t (same as `t`). 0 if `build_index == false`.
    pub index_t: i64,
    /// Optional summary of top classes, properties, and connections.
    pub summary: Option<ImportSummary>,
    /// Whether the imported dataset contains at least one edge annotation.
    /// `false` when `build_index == false`.
    ///
    /// For an import into a graph of an existing ledger, whether that graph
    /// holds annotations.
    pub has_annotations: bool,
    /// Tracking tally (fuel, time) when a tracker was supplied via
    /// `ImportBuilder::tracker(...)`. `None` when tracking was disabled.
    pub tally: Option<TrackingTally>,
    /// Duplicate input statements collapsed out of the index. `flake_count`
    /// reports the raw commit operations (the commit blobs keep every op),
    /// so when this is non-zero the indexed triple count is
    /// `flake_count - duplicates_removed`. 0 when `build_index == false`
    /// (no index, nothing collapsed).
    pub duplicates_removed: u64,
    /// The graph an import into an existing ledger filled; `None` for an
    /// import that created its ledger.
    pub graph: Option<ImportedGraph>,
}

/// The new named graph an import into an existing ledger filled.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ImportedGraph {
    /// The graph's IRI.
    pub iri: String,
    /// The graph id the ledger gave it.
    pub g_id: fluree_db_core::GraphId,
    /// The ledger's `t` before the import: its commits are `base_t + 1..=t`.
    pub base_t: i64,
}

/// Lightweight summary of the imported dataset for CLI display.
#[derive(Debug)]
pub struct ImportSummary {
    /// Top classes by instance count: `(class_iri, count)`.
    pub top_classes: Vec<(String, u64)>,
    /// Top properties by flake count: `(property_iri, count)`.
    pub top_properties: Vec<(String, u64)>,
    /// Top connections by count: `(source_class, property, target_class, count)`.
    pub top_connections: Vec<(String, String, String, u64)>,
}

// ============================================================================
// Error
// ============================================================================

/// Errors from the bulk import pipeline.
#[derive(Debug)]
pub enum ImportError {
    /// Ledger creation / nameservice error.
    Api(ApiError),
    /// The data holds a value the ledger refuses, refused as a transaction
    /// of it is: an `Invalid vector`, or more datatypes than a ledger holds.
    Invalid(fluree_db_transact::TransactError),
    /// The import cannot run as asked — into a graph the ledger already
    /// has, from a source that names graphs of its own, over a ledger whose
    /// index trails its head — and wrote nothing. The message says why.
    Refused(String),
    /// Storage I/O error.
    Storage(String),
    /// TTL parse / commit error.
    Transact(String),
    /// Run generation / resolver error.
    RunGeneration(String),
    /// Index build error.
    IndexBuild(String),
    /// CAS upload error.
    Upload(String),
    /// Filesystem I/O error.
    Io(std::io::Error),
    /// Chunk discovery error.
    NoChunks(String),
    /// Reading or validating an import source failed: unreadable, malformed,
    /// or truncated input (e.g. a bad ndjson line). The message names the
    /// source and, where known, the offending line.
    Source(String),
    /// Directory contains both Turtle and JSON-LD files.
    MixedFormats(String),
    /// Tracker max-fuel limit exceeded mid-import.
    FuelExceeded(FuelExceededError),
    /// A virtual (R2RML materialize) import was attempted on a single-threaded
    /// tokio runtime. Its producer drives an async scan via `Handle::block_on`
    /// off a dedicated thread, which deadlocks on a current-thread runtime.
    UnsupportedRuntime(String),
    /// The process open-file limit was exhausted (or is demonstrably too low)
    /// during an import phase with a per-chunk descriptor cost, such as the
    /// dictionary merge. Carries the observed limit and the remedy.
    FdLimit(String),
    /// An import into a graph of an existing ledger published its commits,
    /// through `t`, and then failed to publish its index. Unlike every other
    /// error, the import is in the ledger: it reads from the commits until an
    /// index covers them, which the next index build or `fluree reindex`
    /// writes.
    PublishedWithoutIndex { t: i64, reason: String },
}

/// A TriG or N-Quads source names graphs of its own, so it cannot be imported
/// into one graph of an existing ledger.
fn refuse_quads_into_graph() -> ImportError {
    ImportError::Refused(
        "a TriG or N-Quads source names graphs of its own; an import into one graph \
         of an existing ledger takes Turtle, N-Triples or JSON-LD"
            .to_string(),
    )
}

/// Wrap an index-build I/O failure, upgrading descriptor exhaustion
/// (`EMFILE`/`ENFILE`) into an actionable message carrying the observed limit.
fn index_build_error(e: &std::io::Error) -> ImportError {
    if fluree_db_core::fd_limit::is_fd_exhaustion(e) {
        let soft = fluree_db_core::fd_limit::nofile_limits()
            .map_or_else(|| "unknown".to_string(), |l| l.soft.to_string());
        ImportError::IndexBuild(format!(
            "{e}. The process open-file limit (currently {soft}) was exhausted \
             despite descriptor budgeting; raise it (`ulimit -n <n>`, or \
             launchd/systemd LimitNOFILE) or lower import parallelism"
        ))
    } else {
        ImportError::IndexBuild(e.to_string())
    }
}

impl std::fmt::Display for ImportError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Api(e) => write!(f, "api: {e}"),
            Self::Invalid(e) => write!(f, "{e}"),
            Self::Refused(msg) => write!(f, "{msg}"),
            Self::Storage(msg) => write!(f, "storage: {msg}"),
            Self::Transact(msg) => write!(f, "transact: {msg}"),
            Self::RunGeneration(msg) => write!(f, "run generation: {msg}"),
            Self::IndexBuild(msg) => write!(f, "index build: {msg}"),
            Self::Upload(msg) => write!(f, "upload: {msg}"),
            Self::Io(e) => write!(f, "I/O: {e}"),
            Self::NoChunks(msg) => write!(f, "no chunks: {msg}"),
            Self::Source(msg) => write!(f, "import source: {msg}"),
            Self::MixedFormats(msg) => write!(f, "mixed formats: {msg}"),
            Self::FuelExceeded(e) => write!(
                f,
                "fuel limit exceeded: used {} of {} fuel",
                e.used_fuel(),
                e.limit_fuel()
            ),
            Self::UnsupportedRuntime(msg) => write!(f, "unsupported runtime: {msg}"),
            Self::FdLimit(msg) => write!(f, "open-file limit: {msg}"),
            Self::PublishedWithoutIndex { t, reason } => write!(
                f,
                "the import is published through t={t}, but publishing its index failed \
                 ({reason}); the ledger reads the import from its commits until an index \
                 covers them, which `fluree reindex` builds"
            ),
        }
    }
}

impl std::error::Error for ImportError {}

impl From<ApiError> for ImportError {
    fn from(e: ApiError) -> Self {
        Self::Api(e)
    }
}

/// A value the ledger refuses keeps its type; any other failure is
/// reported by its message, as before.
impl From<fluree_db_transact::TransactError> for ImportError {
    fn from(e: fluree_db_transact::TransactError) -> Self {
        use fluree_db_transact::TransactError as TE;
        match e {
            TE::InvalidVector(_) | TE::DatatypeLimitExceeded { .. } => Self::Invalid(e),
            TE::LifetimeImportUnsupported { .. } => Self::Refused(e.to_string()),
            e => Self::Transact(e.to_string()),
        }
    }
}

/// A parse worker's failure on chunk `idx`. A refusal names its property
/// and graph, so only other failures name the chunk.
fn chunk_failure(idx: usize, e: fluree_db_transact::TransactError) -> ImportError {
    match ImportError::from(e) {
        ImportError::Transact(msg) => {
            ImportError::Transact(format!("parse chunk {idx} failed: {msg}"))
        }
        refused => refused,
    }
}

impl From<std::io::Error> for ImportError {
    fn from(e: std::io::Error) -> Self {
        Self::Io(e)
    }
}

impl From<fluree_db_core::Error> for ImportError {
    fn from(e: fluree_db_core::Error) -> Self {
        Self::Storage(e.to_string())
    }
}

impl From<FuelExceededError> for ImportError {
    fn from(e: FuelExceededError) -> Self {
        Self::FuelExceeded(e)
    }
}

// ============================================================================
// Remote source types
// ============================================================================

/// How to enumerate objects in a remote `StorageRead` source.
///
/// `OrderedObjects` is recommended for production because the caller controls
/// commit ordering exactly. `Prefix` lists addresses lexicographically and
/// is convenient for ad-hoc imports.
#[derive(Debug, Clone)]
pub enum RemoteSource {
    /// Caller-supplied ordered list of objects to import. Production-recommended.
    OrderedObjects(Vec<RemoteObject>),
    /// Lex-sorted prefix listing via `StorageRead::list_prefix_with_metadata`.
    Prefix { prefix: String },
}

/// Where the import driver pulls bytes from.
pub(crate) enum ImportSource {
    Local(PathBuf),
    Remote {
        storage: Arc<dyn StorageRead>,
        source: RemoteSource,
    },
    /// Materialize a virtual R2RML graph source into a native ledger. The
    /// provider + graph-source id ride on [`ImportConfig::virtual_source`]; this
    /// marker only routes `run_import_pipeline` past file resolution to the
    /// virtual producer arm.
    Virtual,
}

/// Format of an import file or remote object, derived from its extension by
/// [`FileFormat::of`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum FileFormat {
    /// Turtle or N-Triples (a Turtle subset, parsed as Turtle).
    Ttl,
    Trig,
    Nquads,
    JsonLd,
    /// Newline-delimited JSON-LD (`.jsonl`/`.ndjson`). Routed to the streaming
    /// `JsonLdStream` source rather than the whole-object producer.
    Ndjson,
    /// RDF/XML (`.rdf`/`.owl`). It has no statement boundaries a splitter
    /// could cut at, so each file is read whole as one chunk.
    RdfXml,
}

impl FileFormat {
    /// The format an import path names by its effective extension (an outer
    /// `.gz`/`.zst` stripped), or `None` for a file the import does not read.
    /// The RDF extensions are [`RdfFormat::from_extension`]'s, so the import
    /// recognizes exactly the files every other RDF reader does; only the
    /// newline-delimited JSON-LD family is import-specific.
    ///
    /// [`RdfFormat::from_extension`]: crate::rdf::RdfFormat::from_extension
    fn of(path: &Path) -> Option<Self> {
        use crate::rdf::RdfFormat;
        let ext = effective_extension(path).0?;
        if NDJSON_EXTENSIONS.contains(&ext.as_str()) {
            return Some(Self::Ndjson);
        }
        Some(match RdfFormat::from_extension(&ext)? {
            RdfFormat::Turtle | RdfFormat::NTriples => Self::Ttl,
            RdfFormat::TriG => Self::Trig,
            RdfFormat::NQuads => Self::Nquads,
            RdfFormat::JsonLd => Self::JsonLd,
            RdfFormat::RdfXml => Self::RdfXml,
        })
    }
}

/// Which document a chunk came from, and where inside it.
///
/// RDF scopes blank-node labels to a document, and only the producer knows how
/// chunks map onto input files — a large file is sub-split into many chunks,
/// several small files can share one chunk. This travels with every chunk so
/// the parse worker can scope labels to their source document.
///
/// `Copy` and two scalars wide on purpose: it rides the chunk channel, which
/// stays allocation-free (the skolem base is rendered once per chunk in the
/// worker, not once per document in the producer).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct DocChunk {
    /// Hashed identity of the source document — see [`fluree_db_core::skolem`].
    /// Every chunk cut from one document carries the same value, and no two
    /// documents in an import share one (enforced by [`DocIds::new`]).
    doc: u64,
    /// Index of this chunk within its source document, from 0.
    ///
    /// Labeled blank nodes ignore it (they unify across the whole document);
    /// *anonymous* nodes need it, because their mint counter restarts in every
    /// sink. See `ImportSink::term_blank`.
    sub_chunk: u32,
    /// The document was cut into chunks, so a list written out as triples may
    /// span them (see `ImportSink::set_split_document`).
    split: bool,
}

impl DocChunk {
    /// A chunk that is a whole document by itself.
    fn whole(doc: u64) -> Self {
        Self {
            doc,
            sub_chunk: 0,
            split: false,
        }
    }

    /// The `{base}` in the parser's `fdb-{base}-{label}` skolem key.
    fn skolem_base(self) -> String {
        fluree_db_core::skolem::doc_scope(self.doc)
    }
}

/// Assigns each payload its sub-chunk index within its source document.
///
/// Producers emit a document's chunks contiguously and in document order, so a
/// counter that resets whenever the document changes is enough to make
/// `(doc, sub_chunk)` unique across the import. `next_for` debug-asserts that
/// contiguity rather than trusting it silently — a producer that interleaved
/// documents would otherwise re-issue sub-chunk 0 and merge two documents'
/// anonymous nodes.
///
/// Debug-only, unlike the analogous guard in [`DocIds::new`], because the two
/// watch different things. `DocIds::new` validates *caller-supplied input* — a
/// `Remote` `OrderedObjects` list names the addresses, and a caller can repeat
/// one — so no amount of testing this crate rules it out and the check has to
/// hold in release. This one guards an invariant of an internal producer loop,
/// which no external input can perturb: whether a producer walks its documents
/// contiguously is fixed by the code, so a violation is a bug in this file that
/// a debug build catches before it ships, not a condition to re-check per chunk
/// on the hot path.
#[derive(Default)]
struct SubChunkCounter {
    current: Option<u64>,
    next: u32,
    #[cfg(debug_assertions)]
    seen: std::collections::HashSet<u64>,
}

impl SubChunkCounter {
    fn next_for(&mut self, doc: u64, split: bool) -> DocChunk {
        if self.current != Some(doc) {
            #[cfg(debug_assertions)]
            debug_assert!(
                self.seen.insert(doc),
                "producer emitted document {doc:x} in two separate runs; \
                 sub-chunk indexes would repeat"
            );
            self.current = Some(doc);
            self.next = 0;
        }
        let sub_chunk = self.next;
        self.next += 1;
        DocChunk {
            doc,
            sub_chunk,
            split,
        }
    }
}

/// `(chunk_index, doc_chunk, raw_bytes)` payload sent from a chunk producer to
/// the parser workers.
type RemoteChunk = (usize, DocChunk, Vec<u8>);

/// Every document in one import, in source order: its key and its hashed id.
///
/// Built at the two places where the document set and the import root are both
/// in scope — [`discover_chunks`] for local sources, [`resolve_remote_objects`]
/// for remote ones — so every arm agrees on what a document key is. Indexed the
/// same way `per_chunk_format` and the rechunk `sizes` are.
///
/// Doubles as the import manifest: [`DocIds::manifest`] hands the
/// `scope → key` mapping to the `txn-meta` graph builder, which is what makes a
/// minted `_:fdb-d…` id traceable back to the document it came from.
///
#[derive(Debug)]
pub(crate) struct DocIds {
    /// Salt for every id in this import — the normalized ledger id unless the
    /// caller overrode it. Retained because the ndjson arm discovers extra
    /// documents (context segments) mid-read, after this table is built.
    namespace: String,
    /// Document keys in source order — paths relative to the import root, or
    /// remote addresses relative to the listing prefix.
    keys: Vec<String>,
    /// `skolem::doc_id` of each key at segment 0, same order.
    ids: Vec<u64>,
}

impl DocIds {
    /// Hash every key under `namespace`, refusing an import whose documents do
    /// not have distinct ids.
    ///
    /// A duplicate is nearly always a duplicate *key* — the `Remote`
    /// `OrderedObjects` arm takes a caller-supplied list, which can name one
    /// address twice — and much more rarely an `xxh64` collision between two
    /// genuinely different keys. Both are fatal for the same reason: two
    /// documents sharing a scope silently merge their `_:x` nodes into one
    /// subject. Aborting up front costs nothing; discovering it after a
    /// multi-hour import costs the whole import.
    fn new(namespace: &str, keys: Vec<String>) -> std::result::Result<Self, ImportError> {
        let mut ids = Vec::with_capacity(keys.len());
        let mut seen: HashMap<u64, usize> = HashMap::with_capacity(keys.len());
        for (idx, key) in keys.iter().enumerate() {
            let id = fluree_db_core::skolem::doc_id(namespace, key, 0);
            if let Some(&first) = seen.get(&id) {
                return Err(ImportError::Source(format!(
                    "two import documents share the blank-node scope \
                     '{}': {:?} and {:?}. Blank-node labels in the two would \
                     merge into one subject. Remove the duplicate, or import \
                     them separately.",
                    fluree_db_core::skolem::doc_scope(id),
                    keys[first],
                    key,
                )));
            }
            seen.insert(id, idx);
            ids.push(id);
        }
        Ok(Self {
            namespace: namespace.to_string(),
            keys,
            ids,
        })
    }

    /// Hashed id of document `idx`.
    ///
    /// Out-of-range indexes fall back to `0`: the caller has already sized its
    /// document list, so this is unreachable, and a wrong-but-stable scope is a
    /// better failure than a panic mid-import.
    ///
    /// The fallback is nonetheless the one silent way this table can go wrong:
    /// *several* out-of-range documents would all land on scope `0` and merge
    /// their `_:x` nodes — the failure `DocIds::new` refuses up front, arriving
    /// through the back door. The assertion turns that into a test failure and
    /// costs nothing in release.
    fn id(&self, idx: usize) -> u64 {
        debug_assert!(
            idx < self.ids.len(),
            "document index {idx} is out of range ({} documents); every \
             out-of-range index shares scope 0",
            self.ids.len()
        );
        self.ids.get(idx).copied().unwrap_or(0)
    }

    /// Hashed ids in source order, for handing to a producer thread.
    fn ids(&self) -> Vec<u64> {
        self.ids.clone()
    }

    /// Document keys in source order, for the ndjson producers, which hash
    /// their own per-segment ids.
    fn keys(&self) -> Vec<String> {
        self.keys.clone()
    }

    /// The import manifest: `(blank-node local name of the scope, document
    /// key)` for every document.
    ///
    /// The subject is the scope's own blank node — `fdb-d<scope>`, the prefix
    /// every id minted from that document shares — so a reader holding an
    /// opaque `_:fdb-d…-label` recovers the source with
    /// `fluree_db_core::skolem::split_doc_scope` and one lookup.
    ///
    /// `extra_segments` names `(document index, segment ordinal)` pairs beyond
    /// segment 0 — the ndjson arm cuts one file into several documents at its
    /// `@context` switches, and which ones exist is only known once the file
    /// has been read. Each gets its own row against the same document key, so
    /// every minted scope resolves even though the manifest does not say which
    /// segment of the file it was.
    fn manifest(&self, extra_segments: &[(usize, u32)]) -> Vec<(String, String)> {
        let scope_row = |id: u64, key: &str| {
            (
                format!(
                    "{}{}",
                    fluree_db_core::ns_encoding::STABLE_BLANK_NODE_LABEL_PREFIX,
                    fluree_db_core::skolem::doc_scope(id)
                ),
                key.to_string(),
            )
        };
        let mut rows: Vec<(String, String)> = self
            .ids
            .iter()
            .zip(&self.keys)
            .map(|(&id, key)| scope_row(id, key))
            .collect();
        for &(idx, segment) in extra_segments {
            if segment == 0 {
                continue; // already covered above
            }
            let Some(key) = self.keys.get(idx) else {
                continue;
            };
            let id = fluree_db_core::skolem::doc_id(&self.namespace, key, segment);
            rows.push(scope_row(id, key));
        }
        rows
    }
}

/// Derive a document key for a local path: its location relative to the import
/// root, or its file name when the root *is* the file.
///
/// Relative rather than absolute so that ids depend on the shape of the import,
/// not on where the tree happens to be mounted — the same directory imported
/// from `/tmp/x` and `/data/x` mints the same ids.
///
/// [`discover_chunks`] does not recurse, so a local key is a bare file name in
/// practice; the relative form is what remote `Prefix` listings need, and what
/// keeps the two arms describing documents the same way.
fn local_doc_key(root: &Path, path: &Path) -> String {
    path.strip_prefix(root)
        .ok()
        .or_else(|| path.file_name().map(Path::new))
        .unwrap_or(path)
        .to_string_lossy()
        .into_owned()
}

type RemoteChunkRx = Arc<std::sync::Mutex<std::sync::mpsc::Receiver<RemoteChunk>>>;

/// Bridge handle for the remote-fetch pipeline: workers receive whole-object
/// payloads from `rx`, the producer task is owned by `_producer_task`, and
/// final completion (or producer error) is signaled via `error_rx`.
///
/// **EOF semantics:** `rx` closing alone does NOT mean "import finished
/// successfully" — the import driver must await `error_rx` after parsers
/// exit to distinguish clean completion from producer failure.
pub struct RemoteChunkProducer {
    pub(crate) rx: RemoteChunkRx,
    /// `(document index, segment ordinal)` for every context segment an ndjson
    /// source actually opened, filled by the producer as it reads. Empty for
    /// whole-object sources, which are one document each.
    ///
    /// Read after the producer thread is joined; that is the only point at
    /// which it is known to be complete.
    pub(crate) segments: Arc<std::sync::Mutex<Vec<(usize, u32)>>>,
    /// Take-once handles, accessible through `&self` via Mutex<Option<_>>.
    /// `error_rx` carries `Some(err)` on producer failure, `None` on success.
    pub(crate) error_rx:
        std::sync::Mutex<Option<tokio::sync::oneshot::Receiver<Option<ImportError>>>>,
    pub(crate) bridge_handle: std::sync::Mutex<Option<std::thread::JoinHandle<()>>>,
    pub(crate) estimated_count: usize,
    /// Per-object format, indexed by chunk_idx. Chunks arrive in the producer's
    /// input order, so chunk_idx == position in this vec.
    pub(crate) per_chunk_format: Vec<FileFormat>,
}

/// Channel-fed producer for **local directory** imports of Turtle/N-Triples files.
///
/// Walks a sorted list of `.ttl`/`.nt` files (incl. `.gz`/`.zst`) on a background
/// thread and emits ~`chunk_size`-sized, self-contained TTL payloads to the parse
/// workers — the same worker shape as [`RemoteChunkProducer`]. This decouples the
/// number of import chunks `k` from the number of input files:
///
/// - **Large files** (effective uncompressed size > `chunk_size`) are sub-split at
///   statement boundaries via [`StreamingTurtleReader`], with the file's prefix
///   block prepended to each emitted chunk so every chunk is self-contained.
/// - **Small files** are read whole and, when coalescing is enabled, concatenated
///   up to ~`chunk_size` into a single chunk. A file containing a labeled blank
///   node (`_:`) or an `@base`/`BASE` directive is never coalesced (doing so would
///   change RDF document scope) — it passes through as its own chunk.
///
/// Because workers pull directly from `rx` (one mutex-guarded receiver shared
/// across workers), this path keeps **all** parse threads busy — unlike the
/// legacy file-by-index path, which throttled to `max_inflight` (2–3) concurrent
/// chunks regardless of thread count.
///
/// **EOF semantics:** identical to [`RemoteChunkProducer`] — `rx` closing alone is
/// not "success"; the driver must await `error_rx` after parsers exit.
pub struct LocalChunkProducer {
    pub(crate) rx: RemoteChunkRx,
    pub(crate) error_rx:
        std::sync::Mutex<Option<tokio::sync::oneshot::Receiver<Option<ImportError>>>>,
    pub(crate) producer_handle: std::sync::Mutex<Option<std::thread::JoinHandle<()>>>,
    pub(crate) estimated_count: usize,
}

impl RemoteChunkProducer {
    fn format_at(&self, idx: usize) -> Option<FileFormat> {
        self.per_chunk_format.get(idx).copied()
    }

    /// True iff every chunk in this producer is `.ttl` (the parallel hot path).
    fn all_ttl(&self) -> bool {
        self.per_chunk_format
            .iter()
            .all(|f| matches!(f, FileFormat::Ttl))
    }
}

// ============================================================================
// ChunkSource
// ============================================================================

/// Abstraction over the source of import chunks.
///
/// Three shapes:
/// - `Files`: pre-split local files, index-based access.
/// - `Streaming`: a single large local Turtle file, channel-fed by a background reader.
/// - `Remote`: a directory of remote objects, channel-fed by an async producer task.
pub enum ChunkSource {
    /// Pre-split Turtle/TriG/JSON-LD files from a directory (sorted lexicographically).
    Files(Vec<PathBuf>),
    /// Streaming reader for a single large Turtle file. Chunks are emitted
    /// through a channel as the file is read — no full pre-scan needed.
    Streaming(fluree_graph_turtle::splitter::StreamingTurtleReader),
    /// Remote-fetched whole objects (one chunk per object). Each object's
    /// prelude is auto-extracted at parse time, mirroring the local `Files` path.
    Remote(RemoteChunkProducer),
    /// Local directory of Turtle/N-Triples files, rechunked into ~`chunk_size`
    /// self-contained payloads by a background producer thread (splits large
    /// files, coalesces small ones). Channel-fed, like `Remote`.
    LocalRechunk(LocalChunkProducer),
    /// Newline-delimited JSON-LD (`.jsonl`/`.ndjson`) source — single local
    /// file, local directory, or remote objects — streamed through chained
    /// [`NdjsonReader`]s (one per file/object, so each source's own leading
    /// `@context` is honored) by [`spawn_chained_ndjson_producer`]. Channel-fed
    /// and parsed serially via `parse_jsonld_chunk` using the same channel +
    /// `error_rx` completion protocol as `Remote`.
    JsonLdStream(RemoteChunkProducer),
}

impl ChunkSource {
    /// Estimated number of chunks.
    ///
    /// Exact for `Files` and `Remote`, estimated for `Streaming` (file_size / chunk_size).
    pub fn estimated_len(&self) -> usize {
        match self {
            Self::Files(files) => files.len(),
            Self::Streaming(reader) => reader.estimated_chunk_count(),
            Self::Remote(producer) => producer.estimated_count,
            Self::LocalRechunk(producer) => producer.estimated_count,
            // Estimated from total source bytes / chunk_size (one source →
            // many chunks, so the exact count is unknown upfront).
            Self::JsonLdStream(producer) => producer.estimated_count,
        }
    }

    /// Whether this is a streaming source (no index-based access).
    pub fn is_streaming(&self) -> bool {
        matches!(self, Self::Streaming(_))
    }

    /// Whether this is a remote channel-fed source.
    pub fn is_remote(&self) -> bool {
        matches!(self, Self::Remote(_))
    }

    /// Whether this is the local-directory channel-fed rechunk source.
    pub fn is_local_rechunk(&self) -> bool {
        matches!(self, Self::LocalRechunk(_))
    }

    /// Whether this is the channel-fed ndjson/jsonl streaming source.
    pub fn is_jsonld_stream(&self) -> bool {
        matches!(self, Self::JsonLdStream(_))
    }

    /// Read chunk at `index` as a String (only for `Files` variant).
    ///
    /// Panics if called on `Streaming`/`Remote` — use `recv_next` instead.
    pub fn read_chunk(&self, index: usize) -> std::io::Result<String> {
        match self {
            // Transparently decodes `.gz` / `.zst` wrappers; plain files use
            // the original `read_to_string` fast path inside `read_decoded_to_string`.
            Self::Files(files) => read_decoded_to_string(&files[index]),
            Self::Streaming(_)
            | Self::Remote(_)
            | Self::LocalRechunk(_)
            | Self::JsonLdStream(_) => {
                panic!("read_chunk not supported for channel-fed source; use recv_next")
            }
        }
    }

    /// Receive the next chunk from a streaming source as ready-to-parse TTL text.
    ///
    /// Returns `Ok(Some((index, text)))` for each chunk, `Ok(None)` when done.
    /// The text includes the prefix block prepended to the raw bytes.
    /// Only valid for `Streaming` variant.
    pub fn recv_next(&self) -> std::result::Result<Option<(usize, String)>, ImportError> {
        match self {
            Self::Streaming(reader) => {
                let payload = reader
                    .recv_chunk()
                    .map_err(|e| ImportError::NoChunks(format!("streaming read failed: {e}")))?;
                match payload {
                    Some((idx, raw)) => {
                        // Note: we return only the raw TTL data for this chunk
                        // (no prefix block prepended). The streaming import
                        // path parses with a pre-extracted header prelude to
                        // avoid an extra full-chunk string copy.
                        let data = String::from_utf8(raw).map_err(|e| {
                            ImportError::Transact(format!("chunk {idx} invalid UTF-8: {e}"))
                        })?;
                        Ok(Some((idx, data)))
                    }
                    None => Ok(None),
                }
            }
            Self::Files(_) | Self::Remote(_) | Self::LocalRechunk(_) | Self::JsonLdStream(_) => {
                panic!("recv_next not supported for this source variant")
            }
        }
    }

    /// The format of chunk `index`: a `Files` chunk's by its file's
    /// extension, a remote one's as the producer classified it. `None` for
    /// the channel-fed Turtle sources (`Streaming`, `LocalRechunk`, which
    /// carry only Turtle/N-Triples) and the ndjson stream.
    fn format_at(&self, index: usize) -> Option<FileFormat> {
        match self {
            Self::Files(files) => files.get(index).and_then(|p| FileFormat::of(p)),
            Self::Remote(producer) => producer.format_at(index),
            Self::Streaming(_) | Self::LocalRechunk(_) | Self::JsonLdStream(_) => None,
        }
    }

    /// Whether any chunk is in `format`.
    fn has_format(&self, format: FileFormat) -> bool {
        match self {
            Self::Files(files) => files.iter().any(|p| FileFormat::of(p) == Some(format)),
            Self::Remote(producer) => producer.per_chunk_format.contains(&format),
            Self::Streaming(_) | Self::LocalRechunk(_) | Self::JsonLdStream(_) => false,
        }
    }

    /// Whether chunk at `index` is TriG (`.trig`, also compressed).
    pub fn is_trig(&self, index: usize) -> bool {
        self.format_at(index) == Some(FileFormat::Trig)
    }

    /// Whether chunk at `index` is an N-Quads file (`.nq`, also compressed).
    ///
    /// N-Quads is converted to TriG and dispatched through the same serial
    /// `import_trig_commit` path, so it is handled wherever `is_trig` is.
    pub fn is_nquads(&self, index: usize) -> bool {
        self.format_at(index) == Some(FileFormat::Nquads)
    }

    /// Whether any chunk is N-Quads. Used to force serial import — the parallel
    /// pipeline only handles plain Turtle.
    pub fn has_nquads(&self) -> bool {
        self.has_format(FileFormat::Nquads)
    }

    /// Whether chunk at `index` is RDF/XML (`.rdf`/`.owl`, also compressed):
    /// one whole file, parsed by `parse_rdf_xml_chunk`.
    pub fn is_rdf_xml(&self, index: usize) -> bool {
        self.format_at(index) == Some(FileFormat::RdfXml)
    }

    /// Whether any chunk is RDF/XML. Used to force serial import — the
    /// parallel pipeline only handles plain Turtle.
    pub fn has_rdf_xml(&self) -> bool {
        self.has_format(FileFormat::RdfXml)
    }

    /// Whether chunk at `index` is a JSON-LD file (`.json`/`.jsonld`, also compressed).
    pub fn is_jsonld(&self, index: usize) -> bool {
        matches!(self, Self::JsonLdStream(_)) || self.format_at(index) == Some(FileFormat::JsonLd)
    }

    /// Whether any file in this source is JSON-LD.
    ///
    /// Used to force serial import — the parallel pipeline only handles Turtle.
    pub fn has_jsonld(&self) -> bool {
        matches!(self, Self::JsonLdStream(_)) || self.has_format(FileFormat::JsonLd)
    }
}

// ============================================================================
// Compression: transparent gzip / zstd support for any RDF input format
// ============================================================================

/// Optional outer-extension compression layer detected on an input file.
///
/// `data.ttl.gz` → `Gzip`; `data.nq.zst` → `Zstd`; `data.ttl` → `None`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Compression {
    None,
    Gzip,
    Zstd,
}

/// Return the underlying RDF extension (lowercased) after stripping any
/// outer `.gz`/`.zst`/`.zstd`, along with the detected compression layer.
///
/// Examples:
/// - `foo.ttl.gz`  → `(Some("ttl"), Gzip)`
/// - `foo.nq.zst`  → `(Some("nq"),  Zstd)`
/// - `foo.ttl`     → `(Some("ttl"), None)`
/// - `foo.gz`      → `(None,        Gzip)` (caller will reject — no RDF ext)
/// - `foo`         → `(None,        None)`
pub(crate) fn effective_extension(path: &Path) -> (Option<String>, Compression) {
    let outer = path
        .extension()
        .and_then(|e| e.to_str())
        .map(str::to_ascii_lowercase);
    let comp = match outer.as_deref() {
        Some("gz") => Compression::Gzip,
        Some("zst" | "zstd") => Compression::Zstd,
        _ => return (outer, Compression::None),
    };
    let inner = path
        .file_stem()
        .map(Path::new)
        .and_then(|p| p.extension())
        .and_then(|e| e.to_str())
        .map(str::to_ascii_lowercase);
    (inner, comp)
}

/// Whether `path` names a file the bulk-import pipeline accepts: any RDF
/// extension [`RdfFormat::from_extension`] knows (`.ttl`/`.nt`/`.nq`/`.trig`/
/// `.json`/`.jsonld`/`.rdf`/`.owl`) or newline-delimited JSON-LD (`.jsonl`/
/// `.ndjson`), case-insensitive, optionally compressed with `.gz`/`.zst`.
///
/// Single source of truth shared with the CLI's import-vs-transact routing —
/// keep new formats in [`FileFormat::of`] so callers cannot drift.
///
/// [`RdfFormat::from_extension`]: crate::rdf::RdfFormat::from_extension
pub fn is_bulk_import_file(path: &Path) -> bool {
    FileFormat::of(path).is_some()
}

/// The newline-delimited JSON-LD extensions: the one family only the import
/// reads, beside every [`RdfFormat`](crate::rdf::RdfFormat)'s.
const NDJSON_EXTENSIONS: [&str; 2] = ["jsonl", "ndjson"];

/// Every extension [`is_bulk_import_file`] accepts, lowercase and without the
/// dot, before any `.gz`/`.zst` suffix: for a caller that lists what it takes
/// (a server's discovery document, an error naming the alternatives).
pub fn bulk_import_extensions() -> impl Iterator<Item = &'static str> {
    crate::rdf::RdfFormat::ALL
        .into_iter()
        .flat_map(crate::rdf::RdfFormat::extensions)
        .copied()
        .chain(NDJSON_EXTENSIONS)
}

/// The suffix of `path` the import reads its format and compression from,
/// lowercase (`ttl`, `owl.gz`, `nq.zst`), or `None` when the import does not
/// read the file. A caller that stores the file under another name keeps
/// this suffix, so the stored copy reads exactly as the original would.
pub fn bulk_import_suffix(path: &Path) -> Option<String> {
    FileFormat::of(path)?;
    let (ext, compression) = effective_extension(path);
    let ext = ext?;
    Some(match compression {
        Compression::None => ext,
        Compression::Gzip => format!("{ext}.gz"),
        Compression::Zstd => format!("{ext}.zst"),
    })
}

/// Buffer size for decoded input streams, sized to match the splitter's scan
/// buffer for cache-friendly chunked reads.
const IO_BUF: usize = 256 * 1024;

/// Wrap an already-buffered byte stream in the decoder named by `comp`.
///
/// `Compression::None` returns the stream unchanged (no extra buffer layer).
/// Gzip uses `MultiGzDecoder` (handles concatenated streams from `pigz` /
/// `bgzip`). Both decoders read compressed bytes strictly sequentially, so
/// this composes with any streaming source (local file, remote byte ranges).
fn decode_buffered(
    comp: Compression,
    inner: Box<dyn std::io::BufRead + Send>,
) -> std::io::Result<Box<dyn std::io::BufRead + Send>> {
    Ok(match comp {
        Compression::None => inner,
        Compression::Gzip => Box::new(std::io::BufReader::with_capacity(
            IO_BUF,
            flate2::bufread::MultiGzDecoder::new(inner),
        )),
        Compression::Zstd => Box::new(std::io::BufReader::with_capacity(
            IO_BUF,
            zstd::stream::read::Decoder::with_buffer(inner)?,
        )),
    })
}

/// Open `path` as a buffered byte stream, transparently decoding `.gz` / `.zst`.
fn open_decoded(path: &Path) -> std::io::Result<Box<dyn std::io::BufRead + Send>> {
    let file = std::fs::File::open(path)?;
    let (_, comp) = effective_extension(path);
    decode_buffered(
        comp,
        Box::new(std::io::BufReader::with_capacity(IO_BUF, file)),
    )
}

/// Read the entire (possibly-compressed) file into a `String`.
///
/// Used by the small-file `Files` path. For plain inputs this is just
/// `std::fs::read_to_string`; compressed inputs stream through the decoder.
fn read_decoded_to_string(path: &Path) -> std::io::Result<String> {
    let (_, comp) = effective_extension(path);
    if matches!(comp, Compression::None) {
        return std::fs::read_to_string(path);
    }
    let mut reader = open_decoded(path)?;
    let mut s = String::new();
    std::io::Read::read_to_string(&mut reader, &mut s)?;
    Ok(s)
}

/// Resolve the import path into a `ChunkSource`.
///
/// - If `path` is a directory of only `.ttl`/`.nt` files: rechunk via the
///   channel-fed [`LocalChunkProducer`] (splits large files, coalesces small
///   ones) so the chunk count tracks total bytes, not file count.
/// - If `path` is a directory containing any `.trig`/`.nq`/`.jsonld`: use the
///   index-based `Files` source (the serial named-graph/JSON-LD path).
/// - If `path` is a single large `.ttl` file: auto-split using `StreamingTurtleReader`.
/// - If `path` is a single small `.ttl`/`.nt`/`.nq`/`.trig`/`.jsonld` file: treat as a single-element `Files` source.
/// - All extensions above also accept `.gz` and `.zst` suffixes (e.g. `data.ttl.gz`).
///
/// Returns the source alongside its document identity table.
/// `skolem_namespace` salts the document ids (see [`DocIds`]); it is the
/// normalized ledger id unless the caller overrode it.
fn resolve_chunk_source(
    path: &Path,
    config: &ImportConfig,
    skolem_namespace: &str,
) -> std::result::Result<(ChunkSource, DocIds), ImportError> {
    // Single-file sources key on the file name: a lone file is the import root
    // *and* its only document, so a path relative to the root would be empty.
    let single_file_docs = |p: &Path| -> std::result::Result<DocIds, ImportError> {
        DocIds::new(
            skolem_namespace,
            vec![p.file_name().map_or_else(
                || p.to_string_lossy().into_owned(),
                |n| n.to_string_lossy().into_owned(),
            )],
        )
    };

    if path.is_dir() {
        let files = discover_chunks(path)?;
        let doc_ids = DocIds::new(
            skolem_namespace,
            files.iter().map(|f| local_doc_key(path, f)).collect(),
        )?;

        // A directory of newline-delimited JSON-LD streams via chained
        // NdjsonReaders (one file → many JSON-LD chunks). `.jsonl`/`.ndjson`
        // cannot be parsed as whole documents, so they never take the `Files`
        // path. `scan_directory_format` (run inside `discover_chunks`) has
        // already rejected mixing them with other formats.
        let all_ndjson = !files.is_empty()
            && files
                .iter()
                .all(|p| FileFormat::of(p) == Some(FileFormat::Ndjson));
        if all_ndjson {
            let chunk_size_bytes = config.effective_chunk_size_mb() as u64 * 1024 * 1024;
            let channel_capacity = config.effective_max_inflight();
            let producer = spawn_local_ndjson_producer(
                files,
                doc_ids.keys(),
                skolem_namespace.to_string(),
                config.ndjson_first_line_context,
                chunk_size_bytes,
                channel_capacity,
            );
            return Ok((ChunkSource::JsonLdStream(producer), doc_ids));
        }

        // A directory of purely Turtle/N-Triples files can be rechunked through
        // the channel-fed producer (true N-wide parsing + bounded chunk count).
        // Any TriG/N-Quads/JSON-LD/RDF/XML file forces the index-based `Files`
        // path, which routes those formats through their dedicated serial
        // parsers.
        let all_turtle = files
            .iter()
            .all(|p| FileFormat::of(p) == Some(FileFormat::Ttl));

        if all_turtle && !files.is_empty() {
            let chunk_size_bytes = config.effective_chunk_size_mb() as u64 * 1024 * 1024;
            let channel_capacity = config.effective_max_inflight();
            let coalesce_threshold = config.effective_coalesce_threshold();
            let rechunk_threads = config.effective_rechunk_threads();
            let producer = spawn_local_producer(
                files,
                doc_ids.ids(),
                chunk_size_bytes,
                channel_capacity,
                coalesce_threshold,
                rechunk_threads,
            );
            return Ok((ChunkSource::LocalRechunk(producer), doc_ids));
        }

        return Ok((ChunkSource::Files(files), doc_ids));
    }

    if !path.exists() {
        return Err(ImportError::NoChunks(format!(
            "path does not exist: {}",
            path.display()
        )));
    }

    // Single file — decide whether to auto-split based on size.
    //
    // For a compressed file, `metadata().len()` reports the *compressed* size,
    // which is what we want for the parallel-split threshold (a 200 MB .gz
    // expanding to 2 GB still warrants streaming). The uncompressed size is
    // unknown ahead of time; the streaming reader treats `0` as "unknown" for
    // its progress denominator.
    let file_size = std::fs::metadata(path)?.len();
    let chunk_size_bytes = config.effective_chunk_size_mb() as u64 * 1024 * 1024;

    // `.nt` (N-Triples) is a strict subset of Turtle, so it streams/splits
    // through the same triple-boundary reader as `.ttl`. `.ttl.gz` / `.nt.gz`
    // and the `.zst` variants stream too — via the new factory constructor.
    let compression = effective_extension(path).1;
    let format = FileFormat::of(path);

    // Newline-delimited JSON-LD (`.jsonl`/`.ndjson`) streams via NdjsonReader,
    // which transforms each line group into a standalone JSON-LD document
    // parsed on the serial json-ld path. A single file is just a one-element
    // chained-producer source — same machinery (and completion protocol) as
    // directories and remote objects. `open_decoded` transparently handles
    // `.gz`/`.zst`.
    if format == Some(FileFormat::Ndjson) {
        let chunk_size_bytes = config.effective_chunk_size_mb() as u64 * 1024 * 1024;
        let channel_capacity = config.effective_max_inflight();
        let doc_ids = single_file_docs(path)?;
        let producer = spawn_local_ndjson_producer(
            vec![path.to_path_buf()],
            doc_ids.keys(),
            skolem_namespace.to_string(),
            config.ndjson_first_line_context,
            chunk_size_bytes,
            channel_capacity,
        );
        return Ok((ChunkSource::JsonLdStream(producer), doc_ids));
    }

    let is_ttl = format == Some(FileFormat::Ttl);

    if is_ttl && file_size > chunk_size_bytes {
        // Large file: stream chunks via background reader thread.
        //
        // Reader channel capacity controls how many raw chunks (~chunk_size_mb
        // each) the reader thread can buffer ahead of parsing. This is the
        // primary memory/throughput knob for streaming imports, and is exposed
        // via max_inflight_chunks / --max-inflight so operators can tune it.
        let reader_channel_capacity = config.effective_max_inflight();

        // Build progress callback that forwards to the import progress handler.
        let scan_progress: Option<fluree_graph_turtle::splitter::ScanProgressFn> =
            config.progress.as_ref().map(|cb| {
                let cb = Arc::clone(cb);
                let f: fluree_graph_turtle::splitter::ScanProgressFn =
                    Arc::new(move |bytes_read, total_bytes| {
                        cb(ImportPhase::Scanning {
                            bytes_read,
                            total_bytes,
                        });
                    });
                f
            });

        let reader = if matches!(compression, Compression::None) {
            // Plain file: original seek-backed fast path.
            fluree_graph_turtle::splitter::StreamingTurtleReader::new(
                path,
                chunk_size_bytes,
                reader_channel_capacity,
                scan_progress,
            )
            .map_err(|e| ImportError::NoChunks(format!("turtle file split failed: {e}")))?
        } else {
            // Compressed file: hand the splitter a factory that opens a fresh
            // decoder on demand. Uncompressed size is unknown — pass 0 so
            // the splitter omits a percentage denominator (estimated_chunks
            // will be 0, which is fine for serial-equivalent throughput).
            let path_owned = path.to_path_buf();
            let factory = move || open_decoded(&path_owned);
            fluree_graph_turtle::splitter::StreamingTurtleReader::new_from_factory(
                factory,
                0,
                chunk_size_bytes,
                reader_channel_capacity,
                scan_progress,
            )
            .map_err(|e| ImportError::NoChunks(format!("compressed turtle split failed: {e}")))?
        };
        tracing::info!(
            estimated_chunks = reader.estimated_chunk_count(),
            chunk_size_mb = config.effective_chunk_size_mb(),
            file_size_mb = file_size / (1024 * 1024),
            compression = ?compression,
            "streaming large Turtle file (no pre-scan)"
        );
        Ok((ChunkSource::Streaming(reader), single_file_docs(path)?))
    } else {
        // Small file or non-TTL: treat as a single-element source. The Files
        // variant's `read_chunk` transparently decodes `.gz` / `.zst`. An
        // RDF/XML file of any size lands here: it is read whole, as one chunk.
        Ok((
            ChunkSource::Files(vec![path.to_path_buf()]),
            single_file_docs(path)?,
        ))
    }
}

/// Resolve a remote source (`OrderedObjects` or `Prefix`) into a list of
/// `RemoteObject`s, sorted lex by address for `Prefix` mode.
///
/// Returns the accepted objects, their per-chunk formats (parallel to the
/// objects vec), and their document identity table. Rejects mixing Turtle
/// (`.ttl`/`.trig`) with JSON-LD (`.jsonld`), mirroring the local
/// `scan_directory_format` rule.
///
/// Document keys are addresses relative to the listing prefix, so a prefix
/// import mints the same ids wherever the bucket layout puts it — the local
/// arms' relative-path rule, transposed. `OrderedObjects` supplies no prefix,
/// so its keys are the full addresses. Note that `RemoteObject::address` is
/// backend-opaque by contract (see `fluree_db_core::storage`), so hashing it
/// pins the minted ids to whatever address encoding that backend uses: the
/// same objects re-imported through a different backend mint different ids.
async fn resolve_remote_objects(
    storage: &Arc<dyn StorageRead>,
    source: &RemoteSource,
    skolem_namespace: &str,
) -> std::result::Result<(Vec<RemoteObject>, Vec<FileFormat>, DocIds), ImportError> {
    let all_objects = match source {
        RemoteSource::OrderedObjects(objs) => objs.clone(),
        RemoteSource::Prefix { prefix } => {
            let mut listed = storage
                .list_prefix_with_metadata(prefix)
                .await
                .map_err(|e| {
                    ImportError::Storage(format!(
                        "list_prefix_with_metadata({prefix:?}) failed: {e}; \
                     backend may not support metadata listing — \
                     use RemoteSource::OrderedObjects to supply addresses+sizes directly"
                    ))
                })?;
            listed.sort_by(|a, b| a.address.cmp(&b.address));
            listed
        }
    };

    if all_objects.is_empty() {
        return Err(ImportError::NoChunks(
            "remote source contains no objects".to_string(),
        ));
    }

    // Detect format by *effective* extension (compression suffix stripped,
    // mirroring local discover_chunks rules). The RDF-text family and
    // JSON-LD must not be mixed in a single import.
    let mut has_turtle = false;
    let mut has_jsonld = false;
    let mut has_ndjson = false;
    let mut accepted: Vec<RemoteObject> = Vec::with_capacity(all_objects.len());
    let mut extensions: Vec<FileFormat> = Vec::with_capacity(all_objects.len());
    let mut skipped: Vec<String> = Vec::new();
    for obj in all_objects {
        let path = std::path::Path::new(&obj.address);
        let compressed = !matches!(effective_extension(path).1, Compression::None);
        let format = match FileFormat::of(path) {
            // ndjson decodes through a sequential decoder, so compressed
            // remote objects are supported (mirrors the local path).
            Some(FileFormat::Ndjson) => FileFormat::Ndjson,
            // Whole-object remote fetches do not decode `.gz`/`.zst` yet.
            Some(_) if compressed => {
                skipped.push(obj.address);
                continue;
            }
            Some(format) => format,
            None => {
                skipped.push(obj.address);
                continue;
            }
        };
        match format {
            FileFormat::Ndjson => has_ndjson = true,
            FileFormat::JsonLd => has_jsonld = true,
            _ => has_turtle = true,
        }
        accepted.push(obj);
        extensions.push(format);
    }

    if !skipped.is_empty() {
        // Loud, not silent: a prefix mixing recognized and unrecognized
        // objects would otherwise "succeed" with part of the data missing.
        tracing::warn!(
            skipped = skipped.len(),
            examples = ?skipped.iter().take(5).collect::<Vec<_>>(),
            "remote source objects skipped (unsupported extension; compressed \
             .gz/.zst is supported remotely only for .jsonl/.ndjson)"
        );
    }

    validate_format_families(has_turtle, has_jsonld, has_ndjson, "remote source")?;

    if accepted.is_empty() {
        return Err(ImportError::NoChunks(
            "remote source contains no .ttl/.nt/.nq/.trig/.rdf/.owl/.json/.jsonld/.jsonl/.ndjson \
             objects"
                .into(),
        ));
    }

    // `.trig` import (including named GRAPH blocks) is fully supported: it runs
    // through the same serial `import_trig_commit` path the local `.import(dir)`
    // uses. Default-graph and named-graph flakes are both spooled and indexed,
    // and named graphs are queryable via the `#<graph-iri>` fragment. See the
    // named-graph spool wiring in `import_trig_commit` (fluree-db-transact).

    let doc_keys = accepted
        .iter()
        .map(|o| match source {
            RemoteSource::Prefix { prefix } => o
                .address
                .strip_prefix(prefix.as_str())
                .unwrap_or(&o.address)
                .to_string(),
            RemoteSource::OrderedObjects(_) => o.address.clone(),
        })
        .collect();
    let doc_ids = DocIds::new(skolem_namespace, doc_keys)?;

    Ok((accepted, extensions, doc_ids))
}

/// Spawn the async producer task + bridge thread for a remote source.
///
/// Producer task: runs on the current tokio runtime, fetches each object
/// via `StorageRead::read_bytes` in order, sends `(idx, bytes)` into a
/// bounded tokio channel. On error, sends the error to `error_tx` and
/// drops the channel.
///
/// Bridge thread: blocking_recv from tokio channel, forwards to a
/// `std::sync::mpsc::SyncSender` that parser workers drain. This keeps
/// parser workers entirely off the tokio runtime (no `block_on`).
fn spawn_remote_producer(
    storage: Arc<dyn StorageRead>,
    objects: Vec<RemoteObject>,
    per_chunk_format: Vec<FileFormat>,
    doc_ids: Vec<u64>,
    in_flight: usize,
) -> RemoteChunkProducer {
    let estimated_count = objects.len();
    debug_assert_eq!(estimated_count, per_chunk_format.len());
    debug_assert_eq!(estimated_count, doc_ids.len());
    let in_flight = in_flight.max(1);

    // tokio mpsc — async producer side.
    let (tokio_tx, mut tokio_rx) = tokio::sync::mpsc::channel::<RemoteChunk>(in_flight);
    // std mpsc — sync worker side. Capacity 2 (small handoff buffer; tokio
    // channel is the real backpressure knob).
    let (std_tx, std_rx) = std::sync::mpsc::sync_channel::<RemoteChunk>(2);
    let (error_tx, error_rx) = tokio::sync::oneshot::channel::<Option<ImportError>>();

    // Producer task — async on tokio.
    tokio::spawn(async move {
        for (idx, obj) in objects.into_iter().enumerate() {
            let bytes = match storage.read_bytes(&obj.address).await {
                Ok(b) => b,
                Err(e) => {
                    let _ = error_tx.send(Some(ImportError::Storage(format!(
                        "remote read failed for {} ({} bytes expected): {e}",
                        obj.address, obj.size_bytes
                    ))));
                    return;
                }
            };
            // Sanity check vs reported size — log on mismatch but continue.
            if obj.size_bytes != 0 && bytes.len() as u64 != obj.size_bytes {
                tracing::warn!(
                    address = %obj.address,
                    expected = obj.size_bytes,
                    actual = bytes.len(),
                    "remote object size differs from listing metadata"
                );
            }
            // One remote object == one whole document.
            let doc = DocChunk::whole(doc_ids.get(idx).copied().unwrap_or(0));
            if tokio_tx.send((idx, doc, bytes)).await.is_err() {
                // Bridge dropped — pipeline aborted upstream. Exit cleanly.
                let _ = error_tx.send(None);
                return;
            }
        }
        // Normal EOF: signal success.
        let _ = error_tx.send(None);
    });

    // Bridge thread — blocking_recv → sync channel.
    let bridge_handle = std::thread::Builder::new()
        .name("ttl-remote-bridge".into())
        .spawn(move || {
            while let Some(payload) = tokio_rx.blocking_recv() {
                if std_tx.send(payload).is_err() {
                    break;
                }
            }
        })
        .expect("spawn remote bridge thread");

    RemoteChunkProducer {
        rx: Arc::new(std::sync::Mutex::new(std_rx)),
        // One whole object is one document; nothing segments it.
        segments: Arc::default(),
        error_rx: std::sync::Mutex::new(Some(error_rx)),
        bridge_handle: std::sync::Mutex::new(Some(bridge_handle)),
        estimated_count,
        per_chunk_format,
    }
}

// ============================================================================
// Remote ndjson streaming
// ============================================================================

/// Bytes fetched per `read_byte_range` request when streaming a remote ndjson
/// object. This is the dominant request-count/latency knob for remote
/// streaming: a 10 GB object issues `size / window` sequential range requests,
/// each paying one round trip.
const REMOTE_NDJSON_RANGE_WINDOW: usize = 8 * 1024 * 1024;

/// A synchronous [`std::io::BufRead`] over a remote object's byte ranges,
/// backed by an async [`StorageRead`]. Each refill pulls the next window via
/// `read_byte_range`, `block_on`'d on the calling thread — which is the
/// [`NdjsonReader`]'s own (non-runtime) reader thread, so blocking is safe.
/// Reads are bounded by the object's known size, so it never depends on
/// past-EOF range semantics.
///
/// Callers must check [`StorageRead::supports_ranged_reads`] first: on a
/// backend with the default full-fetch `read_byte_range`, every window refill
/// would re-download the entire object.
struct StorageRangeReader {
    storage: Arc<dyn StorageRead>,
    address: String,
    size: u64,
    offset: u64,
    handle: tokio::runtime::Handle,
    buf: Vec<u8>,
    buf_pos: usize,
}

impl StorageRangeReader {
    fn new(
        storage: Arc<dyn StorageRead>,
        address: String,
        size: u64,
        handle: tokio::runtime::Handle,
    ) -> Self {
        Self {
            storage,
            address,
            size,
            offset: 0,
            handle,
            buf: Vec::new(),
            buf_pos: 0,
        }
    }
}

impl std::io::BufRead for StorageRangeReader {
    fn fill_buf(&mut self) -> std::io::Result<&[u8]> {
        if self.buf_pos >= self.buf.len() {
            if self.offset >= self.size {
                return Ok(&[]); // EOF
            }
            let end = (self.offset + REMOTE_NDJSON_RANGE_WINDOW as u64).min(self.size);
            let bytes = self
                .handle
                .block_on(
                    self.storage
                        .read_byte_range(&self.address, self.offset..end),
                )
                .map_err(|e| {
                    std::io::Error::other(format!("read_byte_range({}) failed: {e}", self.address))
                })?;
            if bytes.is_empty() {
                // Defensive: storage returned nothing though offset < size
                // (object shorter than its listed size) — treat as EOF.
                return Ok(&[]);
            }
            self.offset += bytes.len() as u64;
            self.buf = bytes;
            self.buf_pos = 0;
        }
        Ok(&self.buf[self.buf_pos..])
    }

    fn consume(&mut self, amt: usize) {
        self.buf_pos = (self.buf_pos + amt).min(self.buf.len());
    }
}

impl std::io::Read for StorageRangeReader {
    fn read(&mut self, out: &mut [u8]) -> std::io::Result<usize> {
        use std::io::BufRead;
        let available = self.fill_buf()?;
        let n = out.len().min(available.len());
        out[..n].copy_from_slice(&available[..n]);
        self.consume(n);
        Ok(n)
    }
}

/// A lazily-opened ndjson byte source: returns a fresh `BufRead` when called on
/// the producer thread. Defers S3 range reads / file opens to that thread.
type NdjsonSourceFactory =
    Box<dyn FnOnce() -> std::io::Result<Box<dyn std::io::BufRead + Send>> + Send>;

/// Estimated chunk count for an ndjson source: total source bytes divided by
/// chunk size (floor 1). Compressed sources undercount — it is only a progress
/// denominator.
fn estimate_ndjson_chunks(total_bytes: u64, chunk_size_bytes: u64) -> usize {
    total_bytes.div_ceil(chunk_size_bytes.max(1)).max(1) as usize
}

/// One ndjson byte source for [`spawn_chained_ndjson_producer`].
struct NdjsonSource {
    /// Human-readable name — a path or remote address — for error text.
    label: String,
    /// Position of this source in the import's document list.
    doc_idx: usize,
    /// The key this source's documents hash under (see [`DocIds`]). Each of
    /// its context segments is a document in its own right, so the id is
    /// derived per chunk rather than precomputed.
    doc_key: String,
    factory: NdjsonSourceFactory,
}

/// Spawn a producer that streams ndjson from a sequence of byte sources,
/// chaining one [`NdjsonReader`] per source and forwarding their JSON-LD chunks
/// into a shared channel with a global chunk index. The readers are
/// independent, so each source's own leading `@context` is honored.
/// Reuses [`RemoteChunkProducer`]'s channel + `error_rx` machinery;
/// `per_chunk_format` is empty because the chunks ride the
/// [`ChunkSource::JsonLdStream`] path, which always parses them as JSON-LD.
fn spawn_chained_ndjson_producer(
    sources: Vec<NdjsonSource>,
    skolem_namespace: String,
    policy: FirstLineContextPolicy,
    chunk_size_bytes: u64,
    in_flight: usize,
    estimated_count: usize,
) -> RemoteChunkProducer {
    let in_flight = in_flight.max(1);
    let segments: Arc<std::sync::Mutex<Vec<(usize, u32)>>> = Arc::default();
    let segment_log = Arc::clone(&segments);
    let (std_tx, std_rx) = std::sync::mpsc::sync_channel::<RemoteChunk>(in_flight);
    let (error_tx, error_rx) = tokio::sync::oneshot::channel::<Option<ImportError>>();

    // A dedicated std thread: each NdjsonReader spawns its own reader thread,
    // and remote sources `block_on` byte-range reads, so this must NOT be a
    // tokio worker.
    let producer_handle = std::thread::Builder::new()
        .name("ndjson-producer".into())
        .spawn(move || {
            let mut global_idx = 0usize;
            for source in sources {
                let NdjsonSource {
                    label,
                    doc_idx,
                    doc_key,
                    factory,
                } = source;
                let mut last_segment: Option<u32> = None;
                let byte_source = match factory() {
                    Ok(r) => r,
                    Err(e) => {
                        let _ = error_tx.send(Some(ImportError::Source(format!(
                            "open ndjson source {label}: {e}"
                        ))));
                        return;
                    }
                };
                // Inner channel capacity 1: the outer channel below already
                // provides the `in_flight` pipelining bound. A larger inner
                // capacity would buffer up to a second `in_flight × chunk_size`
                // of chunk text beyond the documented max_inflight budget.
                let mut reader =
                    match NdjsonReader::new_from_reader(byte_source, chunk_size_bytes, 1, policy) {
                        Ok(r) => r,
                        Err(e) => {
                            let _ = error_tx.send(Some(ImportError::Source(format!(
                                "ndjson reader init for {label}: {e}"
                            ))));
                            return;
                        }
                    };
                loop {
                    match reader.recv_chunk() {
                        Ok(Some((local_idx, segment, bytes))) => {
                            // One CONTEXT SEGMENT is one document. Within a
                            // segment the nodes share an `@context` and are
                            // emitted as members of one `@graph`, which is
                            // what makes them co-document; a `@context` switch
                            // seals that document and opens the next, so
                            // `cat a.jsonl b.jsonl` keeps the two files' `_:x`
                            // labels apart. Neither the chunk nor the line is
                            // the unit: a chunk is a cut of a segment, and a
                            // line is a node.
                            //
                            // `local_idx` is the reader's own chunk counter,
                            // monotonic across the whole file and never reset
                            // at a switch, so it is distinct within every
                            // segment — which is all the sub-chunk index has
                            // to be.
                            if last_segment != Some(segment) {
                                last_segment = Some(segment);
                                segment_log.lock().unwrap().push((doc_idx, segment));
                            }
                            let doc = DocChunk {
                                doc: fluree_db_core::skolem::doc_id(
                                    &skolem_namespace,
                                    &doc_key,
                                    segment,
                                ),
                                sub_chunk: u32::try_from(local_idx).unwrap_or(u32::MAX),
                                split: true,
                            };
                            if std_tx.send((global_idx, doc, bytes)).is_err() {
                                // Consumer aborted upstream — exit cleanly.
                                let _ = error_tx.send(None);
                                return;
                            }
                            global_idx += 1;
                        }
                        Ok(None) => break,
                        Err(e) => {
                            let _ = error_tx.send(Some(ImportError::Source(format!(
                                "ndjson read of {label}: {e}"
                            ))));
                            return;
                        }
                    }
                }
                // Malformed-line errors surface here (channel close alone is
                // not sufficient).
                if let Err(e) = reader.join() {
                    let _ = error_tx.send(Some(ImportError::Source(format!(
                        "ndjson read of {label}: {e}"
                    ))));
                    return;
                }
            }
            let _ = error_tx.send(None); // success
        })
        .expect("spawn ndjson producer thread");

    RemoteChunkProducer {
        rx: Arc::new(std::sync::Mutex::new(std_rx)),
        segments,
        error_rx: std::sync::Mutex::new(Some(error_rx)),
        bridge_handle: std::sync::Mutex::new(Some(producer_handle)),
        estimated_count,
        per_chunk_format: Vec::new(),
    }
}

/// Stream remote ndjson objects (S3 byte-range) through the chained producer.
///
/// Objects are range-streamed in bounded memory when the backend supports
/// native ranged reads and the object's size is known. Otherwise — a backend
/// whose `read_byte_range` is the full-fetch default (proxy, encrypted), or a
/// caller-supplied object list with `size_bytes` 0 = unknown (matching the
/// whole-object path's interpretation) — the object is fetched whole exactly
/// once instead of once per window.
fn spawn_remote_ndjson_producer(
    storage: Arc<dyn StorageRead>,
    objects: Vec<RemoteObject>,
    doc_keys: Vec<String>,
    skolem_namespace: String,
    policy: FirstLineContextPolicy,
    chunk_size_bytes: u64,
    in_flight: usize,
) -> RemoteChunkProducer {
    let handle = tokio::runtime::Handle::current();
    let ranged = storage.supports_ranged_reads();
    let total_bytes: u64 = objects.iter().map(|o| o.size_bytes).sum();
    let estimated_count = estimate_ndjson_chunks(total_bytes, chunk_size_bytes);
    let sources: Vec<NdjsonSource> = objects
        .into_iter()
        .enumerate()
        .map(|(idx, obj)| {
            let doc_key = doc_keys.get(idx).cloned().unwrap_or_default();
            let storage = Arc::clone(&storage);
            let handle = handle.clone();
            let label = obj.address.clone();
            // Compressed objects (`.jsonl.gz`/`.zst`) decode through the same
            // sequential decoder as local files — byte-range streaming reads
            // the compressed bytes strictly in order, so the two compose.
            let comp = effective_extension(std::path::Path::new(&obj.address)).1;
            let factory: NdjsonSourceFactory = if ranged && obj.size_bytes > 0 {
                Box::new(move || {
                    let raw = Box::new(StorageRangeReader::new(
                        storage,
                        obj.address,
                        obj.size_bytes,
                        handle,
                    )) as Box<dyn std::io::BufRead + Send>;
                    decode_buffered(comp, raw)
                })
            } else {
                Box::new(move || {
                    let bytes = handle
                        .block_on(storage.read_bytes(&obj.address))
                        .map_err(|e| {
                            std::io::Error::other(format!(
                                "read_bytes({}) failed: {e}",
                                obj.address
                            ))
                        })?;
                    decode_buffered(comp, Box::new(std::io::Cursor::new(bytes)))
                })
            };
            NdjsonSource {
                label,
                doc_idx: idx,
                doc_key,
                factory,
            }
        })
        .collect();
    spawn_chained_ndjson_producer(
        sources,
        skolem_namespace,
        policy,
        chunk_size_bytes,
        in_flight,
        estimated_count,
    )
}

/// Stream a local directory of ndjson files through the chained producer.
/// `open_decoded` handles `.gz`/`.zst` transparently.
fn spawn_local_ndjson_producer(
    files: Vec<PathBuf>,
    doc_keys: Vec<String>,
    skolem_namespace: String,
    policy: FirstLineContextPolicy,
    chunk_size_bytes: u64,
    in_flight: usize,
) -> RemoteChunkProducer {
    // On-disk (compressed) size — an undercount for `.gz`/`.zst`, but this is
    // only a progress denominator.
    let total_bytes: u64 = files
        .iter()
        .filter_map(|f| std::fs::metadata(f).ok())
        .map(|m| m.len())
        .sum();
    let estimated_count = estimate_ndjson_chunks(total_bytes, chunk_size_bytes);
    let sources: Vec<NdjsonSource> = files
        .into_iter()
        .enumerate()
        .map(|(idx, f)| {
            let doc_key = doc_keys.get(idx).cloned().unwrap_or_default();
            let label = f.display().to_string();
            let factory: NdjsonSourceFactory = Box::new(move || open_decoded(&f));
            NdjsonSource {
                label,
                doc_idx: idx,
                doc_key,
                factory,
            }
        })
        .collect();
    spawn_chained_ndjson_producer(
        sources,
        skolem_namespace,
        policy,
        chunk_size_bytes,
        in_flight,
        estimated_count,
    )
}

// ============================================================================
// Local directory rechunk producer
// ============================================================================

/// Find the first occurrence of `needle` in `haystack`.
fn find_subsequence(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    if needle.is_empty() || haystack.len() < needle.len() {
        return None;
    }
    haystack.windows(needle.len()).position(|w| w == needle)
}

/// Detect a Turtle/SPARQL **base** directive: a case-insensitive `base`
/// keyword (left-bounded by start-of-input or a non-alphanumeric byte, so
/// `database` does not match) immediately followed — after optional ASCII
/// whitespace — by `<`. Matches both `@base <…>` and SPARQL-style `BASE <…>`.
fn contains_base_directive(bytes: &[u8]) -> bool {
    let n = bytes.len();
    if n < 5 {
        return false;
    }
    let mut i = 0;
    while i + 4 <= n {
        if bytes[i].eq_ignore_ascii_case(&b'b')
            && bytes[i + 1].eq_ignore_ascii_case(&b'a')
            && bytes[i + 2].eq_ignore_ascii_case(&b's')
            && bytes[i + 3].eq_ignore_ascii_case(&b'e')
        {
            let left_ok = i == 0 || !bytes[i - 1].is_ascii_alphanumeric();
            if left_ok {
                let mut j = i + 4;
                while j < n && bytes[j].is_ascii_whitespace() {
                    j += 1;
                }
                if j < n && bytes[j] == b'<' {
                    return true;
                }
            }
        }
        i += 1;
    }
    false
}

/// Conservative check: is it unsafe to **coalesce** this file's text with other
/// files into a single parse chunk?
///
/// Coalescing concatenates whole files into one chunk parsed as a single Turtle
/// document, which changes RDF document scope. Two constructs make that unsafe:
/// - **Labeled blank nodes** (`_:`): blank-node labels are document-scoped, so
///   `_:b1` in file A and `_:b1` in file B are distinct nodes. Merging the files
///   into one parse would unify them — wrong.
/// - **Base directives** (`@base` / `BASE`): a set base leaks forward into a
///   following concatenated file that relies on the document base for relative
///   IRI resolution.
///
/// False positives only force the file to be emitted as its own chunk (still
/// correct — just slightly more chunks), so the scan errs toward "unsafe".
fn coalesce_unsafe(bytes: &[u8]) -> bool {
    find_subsequence(bytes, b"_:").is_some() || contains_base_directive(bytes)
}

/// Conservative lower bound on the decompression ratio of a compressed RDF file.
///
/// Used to decide whether a *compressed* small-on-disk file might decode to more
/// than `chunk_size` and should therefore be streamed/split rather than read
/// whole. Turtle/N-Triples compress very well (often 8–12×); a conservative 6×
/// errs toward splitting, which is always safe (the splitter handles small
/// inputs as a single chunk). Underestimating only risks reading whole; the
/// real-world risk we are guarding against (e.g. a 438 MB `.ttl.gz` decoding to
/// ~4 GB) is caught comfortably.
const COMPRESSED_DECODE_RATIO: u64 = 6;

/// Should this file be routed to the streaming **split** path (vs. read whole)?
///
/// - Plain files: split when the on-disk size exceeds `chunk_size`.
/// - Compressed files: split when the *estimated decoded* size
///   (`on_disk × COMPRESSED_DECODE_RATIO`) exceeds `chunk_size`, so a small
///   compressed file that explodes on decode is sub-split instead of
///   materialized whole.
fn should_stream_split(path: &Path, on_disk: u64, chunk_size_bytes: u64) -> bool {
    let (_inner, comp) = effective_extension(path);
    let est_decoded = match comp {
        Compression::None => on_disk,
        _ => on_disk.saturating_mul(COMPRESSED_DECODE_RATIO),
    };
    est_decoded > chunk_size_bytes
}

/// Background rechunk loop for a local directory of plain Turtle/N-Triples
/// files. Walks `files` in order, emitting contiguous `(idx, doc, bytes)`
/// chunks: large files are sub-split at statement boundaries; small files are
/// read whole and (when `coalesce_enabled`) concatenated up to ~`chunk_size`.
///
/// Every chunk carries the identity of the file it came from, so the parse
/// workers can scope blank-node labels to their source document (see
/// [`DocChunk`]). A coalesced payload reports its *first* file — sound because
/// [`coalesce_unsafe`] refuses to coalesce any file containing a `_:` label, so
/// a coalesced payload has no labeled blank nodes to scope.
///
/// Returns `Ok(())` on completion **or** on a closed receiver (consumer aborted
/// upstream — not this producer's error). Returns `Err` only for an actual
/// read/split failure.
fn local_rechunk_loop(
    files: &[PathBuf],
    sizes: &[u64],
    doc_ids: &[u64],
    chunk_size_bytes: u64,
    coalesce_enabled: bool,
    tx: &std::sync::mpsc::SyncSender<RemoteChunk>,
) -> std::result::Result<(), ImportError> {
    let mut next_idx = 0usize;
    // Accumulated self-contained TTL text for coalesced small files, and the
    // index of the first file that contributed to it.
    let mut buf: Vec<u8> = Vec::new();
    let mut buf_doc = 0usize;
    let mut sub_chunks = SubChunkCounter::default();

    macro_rules! emit {
        ($doc:expr, $payload:expr) => {
            emit!($doc, $payload, false)
        };
        ($doc:expr, $payload:expr, $split:expr) => {{
            let payload = $payload;
            let payload_len = payload.len();
            let send_start = Instant::now();
            let doc = sub_chunks.next_for(doc_ids.get($doc).copied().unwrap_or(0), $split);
            if tx.send((next_idx, doc, payload)).is_err() {
                // Consumer dropped the receiver — pipeline aborted upstream.
                return Ok(());
            }
            let send_wait_ms = send_start.elapsed().as_millis();
            if send_wait_ms >= IMPORT_PIPELINE_WAIT_LOG_THRESHOLD_MS {
                tracing::info!(
                    chunk_idx = next_idx,
                    payload_bytes = payload_len,
                    send_wait_ms,
                    "local rechunk producer waited to hand off chunk"
                );
            }
            tracing::debug!(
                chunk_idx = next_idx,
                payload_bytes = payload_len,
                send_wait_ms,
                "local rechunk producer handed off chunk"
            );
            next_idx += 1;
        }};
    }

    for (fi, path) in files.iter().enumerate() {
        let on_disk = sizes[fi];
        let (_inner_ext, comp) = effective_extension(path);

        if should_stream_split(path, on_disk, chunk_size_bytes) {
            // ---- Large file (or compressed file that decodes large): sub-split
            // at statement boundaries. ----
            // Flush any pending coalesce buffer first to preserve ordering.
            if !buf.is_empty() {
                emit!(buf_doc, std::mem::take(&mut buf));
            }

            let mut reader = if matches!(comp, Compression::None) {
                fluree_graph_turtle::splitter::StreamingTurtleReader::new(
                    path,
                    chunk_size_bytes,
                    2,
                    None,
                )
                .map_err(|e| {
                    ImportError::NoChunks(format!(
                        "turtle split failed for {}: {e}",
                        path.display()
                    ))
                })?
            } else {
                let path_owned = path.to_path_buf();
                let factory = move || open_decoded(&path_owned);
                fluree_graph_turtle::splitter::StreamingTurtleReader::new_from_factory(
                    factory,
                    0,
                    chunk_size_bytes,
                    2,
                    None,
                )
                .map_err(|e| {
                    ImportError::NoChunks(format!(
                        "compressed turtle split failed for {}: {e}",
                        path.display()
                    ))
                })?
            };

            // The splitter strips the prefix block from each chunk's bytes;
            // prepend it so every emitted chunk is a self-contained document
            // parseable with `prelude: None`.
            let prefix = reader.prefix_block().as_bytes().to_vec();
            loop {
                match reader.recv_chunk() {
                    Ok(Some((_sub_idx, raw))) => {
                        let payload_start = Instant::now();
                        let mut payload = Vec::with_capacity(prefix.len() + 1 + raw.len());
                        payload.extend_from_slice(&prefix);
                        payload.push(b'\n');
                        payload.extend_from_slice(&raw);
                        let payload_build_ms = payload_start.elapsed().as_millis();
                        if payload_build_ms >= IMPORT_PIPELINE_WAIT_LOG_THRESHOLD_MS {
                            tracing::info!(
                                file = %path.display(),
                                raw_bytes = raw.len(),
                                payload_bytes = payload.len(),
                                payload_build_ms,
                                "local rechunk built split-file payload"
                            );
                        }
                        // Every sub-chunk of this file shares its document
                        // scope — that is the whole point of `doc`.
                        emit!(fi, payload, true);
                    }
                    Ok(None) => break,
                    Err(e) => {
                        return Err(ImportError::NoChunks(format!(
                            "streaming read failed for {}: {e}",
                            path.display()
                        )));
                    }
                }
            }
            // Join the reader thread to surface any error it hit (a reader
            // failure also closes the channel, which `recv_chunk` reports as a
            // benign `Ok(None)` — so without this join the error is lost).
            reader.join().map_err(|e| {
                ImportError::NoChunks(format!(
                    "turtle reader thread failed for {}: {e}",
                    path.display()
                ))
            })?;
        } else {
            // ---- Small file: read whole (decodes .gz/.zst). ----
            let read_start = Instant::now();
            let text = read_decoded_to_string(path).map_err(|e| {
                ImportError::NoChunks(format!("failed to read {}: {e}", path.display()))
            })?;
            let read_ms = read_start.elapsed().as_millis();
            let bytes = text.into_bytes();
            if read_ms >= IMPORT_PIPELINE_WAIT_LOG_THRESHOLD_MS {
                tracing::info!(
                    file = %path.display(),
                    bytes = bytes.len(),
                    read_ms,
                    "local rechunk read/decompressed file"
                );
            }

            if !coalesce_enabled || coalesce_unsafe(&bytes) {
                // Emit standalone (flush any pending buffer first).
                if !buf.is_empty() {
                    emit!(buf_doc, std::mem::take(&mut buf));
                }
                emit!(fi, bytes);
            } else {
                // Coalesce: flush first if adding would overflow the target.
                if !buf.is_empty() && (buf.len() + 1 + bytes.len()) as u64 > chunk_size_bytes {
                    emit!(buf_doc, std::mem::take(&mut buf));
                }
                if buf.is_empty() {
                    buf_doc = fi;
                } else {
                    buf.push(b'\n');
                }
                buf.extend_from_slice(&bytes);
                if buf.len() as u64 >= chunk_size_bytes {
                    emit!(buf_doc, std::mem::take(&mut buf));
                }
            }
        }
    }

    // Final flush.
    if !buf.is_empty() {
        let payload = std::mem::take(&mut buf);
        let payload_len = payload.len();
        let send_start = Instant::now();
        let doc = sub_chunks.next_for(doc_ids.get(buf_doc).copied().unwrap_or(0), false);
        if tx.send((next_idx, doc, payload)).is_err() {
            // Consumer dropped the receiver — pipeline aborted upstream.
            return Ok(());
        }
        let send_wait_ms = send_start.elapsed().as_millis();
        if send_wait_ms >= IMPORT_PIPELINE_WAIT_LOG_THRESHOLD_MS {
            tracing::info!(
                chunk_idx = next_idx,
                payload_bytes = payload_len,
                send_wait_ms,
                "local rechunk producer waited to hand off chunk"
            );
        }
        tracing::debug!(
            chunk_idx = next_idx,
            payload_bytes = payload_len,
            send_wait_ms,
            "local rechunk producer handed off chunk"
        );
    }
    Ok(())
}

struct LocalRechunkJob {
    file_idx: usize,
    path: PathBuf,
    on_disk: u64,
    event_tx: std::sync::mpsc::SyncSender<LocalRechunkEvent>,
}

enum LocalRechunkEvent {
    SplitChunk(Vec<u8>),
    SmallFile {
        bytes: Vec<u8>,
        unsafe_to_coalesce: bool,
    },
    Done,
    Error(ImportError),
}

fn send_local_rechunk_event(
    tx: &std::sync::mpsc::SyncSender<LocalRechunkEvent>,
    event: LocalRechunkEvent,
) -> bool {
    tx.send(event).is_ok()
}

fn process_local_rechunk_job(
    job: LocalRechunkJob,
    chunk_size_bytes: u64,
) -> std::result::Result<(), ImportError> {
    let LocalRechunkJob {
        file_idx,
        path,
        on_disk,
        event_tx,
    } = job;

    let (_inner_ext, comp) = effective_extension(&path);
    if should_stream_split(&path, on_disk, chunk_size_bytes) {
        let mut reader = if matches!(comp, Compression::None) {
            fluree_graph_turtle::splitter::StreamingTurtleReader::new(
                &path,
                chunk_size_bytes,
                2,
                None,
            )
            .map_err(|e| {
                ImportError::NoChunks(format!("turtle split failed for {}: {e}", path.display()))
            })?
        } else {
            let path_owned = path.to_path_buf();
            let factory = move || open_decoded(&path_owned);
            fluree_graph_turtle::splitter::StreamingTurtleReader::new_from_factory(
                factory,
                0,
                chunk_size_bytes,
                2,
                None,
            )
            .map_err(|e| {
                ImportError::NoChunks(format!(
                    "compressed turtle split failed for {}: {e}",
                    path.display()
                ))
            })?
        };

        let prefix = reader.prefix_block().as_bytes().to_vec();
        loop {
            match reader.recv_chunk() {
                Ok(Some((_sub_idx, raw))) => {
                    let payload_start = Instant::now();
                    let mut payload = Vec::with_capacity(prefix.len() + 1 + raw.len());
                    payload.extend_from_slice(&prefix);
                    payload.push(b'\n');
                    payload.extend_from_slice(&raw);
                    let payload_build_ms = payload_start.elapsed().as_millis();
                    if payload_build_ms >= IMPORT_PIPELINE_WAIT_LOG_THRESHOLD_MS {
                        tracing::info!(
                            file_idx,
                            file = %path.display(),
                            raw_bytes = raw.len(),
                            payload_bytes = payload.len(),
                            payload_build_ms,
                            "local rechunk built split-file payload"
                        );
                    }
                    if !send_local_rechunk_event(&event_tx, LocalRechunkEvent::SplitChunk(payload))
                    {
                        return Ok(());
                    }
                }
                Ok(None) => break,
                Err(e) => {
                    return Err(ImportError::NoChunks(format!(
                        "streaming read failed for {}: {e}",
                        path.display()
                    )));
                }
            }
        }
        reader.join().map_err(|e| {
            ImportError::NoChunks(format!(
                "turtle reader thread failed for {}: {e}",
                path.display()
            ))
        })?;
    } else {
        let read_start = Instant::now();
        let text = read_decoded_to_string(&path).map_err(|e| {
            ImportError::NoChunks(format!("failed to read {}: {e}", path.display()))
        })?;
        let read_ms = read_start.elapsed().as_millis();
        let bytes = text.into_bytes();
        if read_ms >= IMPORT_PIPELINE_WAIT_LOG_THRESHOLD_MS {
            tracing::info!(
                file_idx,
                file = %path.display(),
                bytes = bytes.len(),
                read_ms,
                "local rechunk read/decompressed file"
            );
        }
        let unsafe_to_coalesce = coalesce_unsafe(&bytes);
        if !send_local_rechunk_event(
            &event_tx,
            LocalRechunkEvent::SmallFile {
                bytes,
                unsafe_to_coalesce,
            },
        ) {
            return Ok(());
        }
    }

    let _ = send_local_rechunk_event(&event_tx, LocalRechunkEvent::Done);
    Ok(())
}

fn emit_local_rechunk_payload(
    tx: &std::sync::mpsc::SyncSender<RemoteChunk>,
    next_idx: &mut usize,
    doc: DocChunk,
    payload: Vec<u8>,
) -> bool {
    let payload_len = payload.len();
    let chunk_idx = *next_idx;
    let send_start = Instant::now();
    if tx.send((chunk_idx, doc, payload)).is_err() {
        // Consumer dropped the receiver — pipeline aborted upstream.
        return false;
    }
    let send_wait_ms = send_start.elapsed().as_millis();
    if send_wait_ms >= IMPORT_PIPELINE_WAIT_LOG_THRESHOLD_MS {
        tracing::info!(
            chunk_idx,
            payload_bytes = payload_len,
            send_wait_ms,
            "local rechunk producer waited to hand off chunk"
        );
    }
    tracing::debug!(
        chunk_idx,
        payload_bytes = payload_len,
        send_wait_ms,
        "local rechunk producer handed off chunk"
    );
    *next_idx += 1;
    true
}

fn local_rechunk_loop_parallel(
    files: Vec<PathBuf>,
    sizes: Vec<u64>,
    doc_ids: Vec<u64>,
    chunk_size_bytes: u64,
    coalesce_enabled: bool,
    tx: &std::sync::mpsc::SyncSender<RemoteChunk>,
    rechunk_threads: usize,
) -> std::result::Result<(), ImportError> {
    let worker_count = rechunk_threads.min(files.len()).max(1);
    if worker_count <= 1 {
        return local_rechunk_loop(
            &files,
            &sizes,
            &doc_ids,
            chunk_size_bytes,
            coalesce_enabled,
            tx,
        );
    }

    let (job_tx, job_rx) = std::sync::mpsc::sync_channel::<LocalRechunkJob>(worker_count);
    let job_rx = Arc::new(std::sync::Mutex::new(job_rx));
    let mut worker_handles = Vec::with_capacity(worker_count);
    for worker_idx in 0..worker_count {
        let job_rx = Arc::clone(&job_rx);
        let handle = std::thread::Builder::new()
            .name(format!("ttl-local-rechunk-worker-{worker_idx}"))
            .spawn(move || loop {
                let job = match job_rx.lock().unwrap().recv() {
                    Ok(job) => job,
                    Err(_) => break,
                };
                let error_tx = job.event_tx.clone();
                if let Err(err) = process_local_rechunk_job(job, chunk_size_bytes) {
                    let _ = error_tx.send(LocalRechunkEvent::Error(err));
                }
            })
            .map_err(|e| ImportError::Transact(format!("spawn local rechunk worker: {e}")))?;
        worker_handles.push(handle);
    }

    let mut file_iter = files.into_iter().zip(sizes).enumerate();
    let mut event_rxs: std::collections::VecDeque<(
        usize,
        std::sync::mpsc::Receiver<LocalRechunkEvent>,
    )> = std::collections::VecDeque::with_capacity(worker_count);

    let mut schedule_next = |event_rxs: &mut std::collections::VecDeque<(
        usize,
        std::sync::mpsc::Receiver<LocalRechunkEvent>,
    )>|
     -> bool {
        let Some((file_idx, (path, on_disk))) = file_iter.next() else {
            return false;
        };
        let (event_tx, event_rx) =
            std::sync::mpsc::sync_channel(LOCAL_RECHUNK_EVENT_CHANNEL_CAPACITY);
        let job = LocalRechunkJob {
            file_idx,
            path,
            on_disk,
            event_tx,
        };
        if job_tx.send(job).is_err() {
            return false;
        }
        event_rxs.push_back((file_idx, event_rx));
        true
    };

    for _ in 0..worker_count {
        if !schedule_next(&mut event_rxs) {
            break;
        }
    }

    let mut result: std::result::Result<(), ImportError> = Ok(());
    let mut output_open = true;
    let mut next_idx = 0usize;
    // Coalesce buffer plus the index of the first file that contributed to it,
    // so a flushed payload reports the document it started in (see
    // `local_rechunk_loop` for why that is sound for coalesced payloads).
    let mut buf: Vec<u8> = Vec::new();
    let mut buf_doc = 0usize;
    let mut sub_chunks = SubChunkCounter::default();
    let doc_chunk = |sub_chunks: &mut SubChunkCounter, file_idx: usize| {
        sub_chunks.next_for(doc_ids.get(file_idx).copied().unwrap_or(0), false)
    };
    let split_chunk = |sub_chunks: &mut SubChunkCounter, file_idx: usize| {
        sub_chunks.next_for(doc_ids.get(file_idx).copied().unwrap_or(0), true)
    };

    while let Some((file_idx, event_rx)) = event_rxs.pop_front() {
        loop {
            let event = match event_rx.recv() {
                Ok(event) => event,
                Err(_) => {
                    if result.is_ok() {
                        result = Err(ImportError::NoChunks(format!(
                            "local rechunk worker ended before completing file index {file_idx}"
                        )));
                    }
                    output_open = false;
                    break;
                }
            };

            match event {
                LocalRechunkEvent::SplitChunk(payload) => {
                    if output_open && result.is_ok() {
                        if !buf.is_empty() {
                            let pending = std::mem::take(&mut buf);
                            if !emit_local_rechunk_payload(
                                tx,
                                &mut next_idx,
                                doc_chunk(&mut sub_chunks, buf_doc),
                                pending,
                            ) {
                                output_open = false;
                                buf.clear();
                            }
                        }
                        if output_open
                            && !emit_local_rechunk_payload(
                                tx,
                                &mut next_idx,
                                split_chunk(&mut sub_chunks, file_idx),
                                payload,
                            )
                        {
                            output_open = false;
                            buf.clear();
                        }
                    }
                }
                LocalRechunkEvent::SmallFile {
                    bytes,
                    unsafe_to_coalesce,
                } => {
                    if output_open && result.is_ok() {
                        if !coalesce_enabled || unsafe_to_coalesce {
                            if !buf.is_empty() {
                                let pending = std::mem::take(&mut buf);
                                if !emit_local_rechunk_payload(
                                    tx,
                                    &mut next_idx,
                                    doc_chunk(&mut sub_chunks, buf_doc),
                                    pending,
                                ) {
                                    output_open = false;
                                    buf.clear();
                                }
                            }
                            if output_open
                                && !emit_local_rechunk_payload(
                                    tx,
                                    &mut next_idx,
                                    doc_chunk(&mut sub_chunks, file_idx),
                                    bytes,
                                )
                            {
                                output_open = false;
                                buf.clear();
                            }
                        } else {
                            if !buf.is_empty()
                                && (buf.len() + 1 + bytes.len()) as u64 > chunk_size_bytes
                            {
                                let pending = std::mem::take(&mut buf);
                                if !emit_local_rechunk_payload(
                                    tx,
                                    &mut next_idx,
                                    doc_chunk(&mut sub_chunks, buf_doc),
                                    pending,
                                ) {
                                    output_open = false;
                                    buf.clear();
                                }
                            }
                            if output_open {
                                if buf.is_empty() {
                                    buf_doc = file_idx;
                                } else {
                                    buf.push(b'\n');
                                }
                                buf.extend_from_slice(&bytes);
                                if buf.len() as u64 >= chunk_size_bytes {
                                    let pending = std::mem::take(&mut buf);
                                    if !emit_local_rechunk_payload(
                                        tx,
                                        &mut next_idx,
                                        doc_chunk(&mut sub_chunks, buf_doc),
                                        pending,
                                    ) {
                                        output_open = false;
                                        buf.clear();
                                    }
                                }
                            }
                        }
                    }
                }
                LocalRechunkEvent::Done => break,
                LocalRechunkEvent::Error(err) => {
                    if result.is_ok() {
                        result = Err(err);
                    }
                    output_open = false;
                    buf.clear();
                    break;
                }
            }
        }

        // Sliding-window backpressure: only schedule the next file after the
        // next ordered file has been fully drained. This bounds decoded
        // read-ahead to `worker_count` files instead of the whole directory.
        if output_open && result.is_ok() {
            schedule_next(&mut event_rxs);
        }
    }

    drop(job_tx);
    for handle in worker_handles {
        handle
            .join()
            .map_err(|_| ImportError::Transact("local rechunk worker panicked".into()))?;
    }

    if output_open && result.is_ok() && !buf.is_empty() {
        let pending = std::mem::take(&mut buf);
        if !emit_local_rechunk_payload(
            tx,
            &mut next_idx,
            doc_chunk(&mut sub_chunks, buf_doc),
            pending,
        ) {
            return Ok(());
        }
    }

    result
}

/// Spawn the local-directory rechunk producer (see [`LocalChunkProducer`]).
///
/// `files` must be the sorted list of plain `.ttl`/`.nt` files (incl. `.gz`/
/// `.zst`). `channel_capacity` bounds in-flight buffered chunks (memory knob,
/// like the streaming reader's channel). Coalescing of small files engages only
/// when the directory holds more than `coalesce_threshold` sub-`chunk_size`
/// files (`0` disables it).
fn spawn_local_producer(
    files: Vec<PathBuf>,
    doc_ids: Vec<u64>,
    chunk_size_bytes: u64,
    channel_capacity: usize,
    coalesce_threshold: usize,
    rechunk_threads: usize,
) -> LocalChunkProducer {
    let estimated_count = files.len();
    let channel_capacity = channel_capacity.max(1);

    // Stat every file once: drives both the coalesce gate and the per-file
    // split-vs-read decision in the loop.
    let sizes: Vec<u64> = files
        .iter()
        .map(|p| std::fs::metadata(p).map(|m| m.len()).unwrap_or(0))
        .collect();
    // "Small" = read-whole candidate (not routed to the splitter). A compressed
    // file that decodes large is a split candidate, not a small file.
    let small_count = files
        .iter()
        .zip(&sizes)
        .filter(|(p, &sz)| !should_stream_split(p, sz, chunk_size_bytes))
        .count();
    let coalesce_enabled = coalesce_threshold > 0 && small_count > coalesce_threshold;

    tracing::info!(
        files = files.len(),
        small_files = small_count,
        coalesce_threshold,
        coalesce_enabled,
        chunk_size_mb = chunk_size_bytes / (1024 * 1024),
        channel_capacity,
        rechunk_threads = rechunk_threads.min(files.len()).max(1),
        rechunk_file_window = rechunk_threads.min(files.len()).max(1),
        per_file_event_capacity = LOCAL_RECHUNK_EVENT_CHANNEL_CAPACITY,
        "local directory rechunk producer"
    );

    let (tx, rx) = std::sync::mpsc::sync_channel::<RemoteChunk>(channel_capacity);
    let (error_tx, error_rx) = tokio::sync::oneshot::channel::<Option<ImportError>>();

    let producer_handle = std::thread::Builder::new()
        .name("ttl-local-rechunk".into())
        .spawn(move || {
            let result = local_rechunk_loop_parallel(
                files,
                sizes,
                doc_ids,
                chunk_size_bytes,
                coalesce_enabled,
                &tx,
                rechunk_threads,
            );
            // Drop tx so workers see EOF, then signal success/failure.
            drop(tx);
            let _ = error_tx.send(result.err());
        })
        .expect("spawn local rechunk producer thread");

    LocalChunkProducer {
        rx: Arc::new(std::sync::Mutex::new(rx)),
        error_rx: std::sync::Mutex::new(Some(error_rx)),
        producer_handle: std::sync::Mutex::new(Some(producer_handle)),
        estimated_count,
    }
}

// ============================================================================
// Builder
// ============================================================================

/// Builder for a bulk import operation.
///
/// Created via `fluree.create("mydb").import("/path/to/chunks")`.
///
/// # Example
///
/// ```ignore
/// let result = fluree.create("mydb")
///     .import("/data/chunks/")
///     .memory_budget_mb(24000)
///     .execute()
///     .await?;
/// ```
pub struct ImportBuilder<'a> {
    fluree: &'a super::Fluree,
    ledger_id: String,
    source: ImportSource,
    config: ImportConfig,
    /// The new named graph of an existing ledger the import fills, or
    /// `None` to create the ledger.
    into_graph: Option<String>,
}

impl<'a> ImportBuilder<'a> {
    pub(crate) fn new(fluree: &'a super::Fluree, ledger_id: String, import_path: PathBuf) -> Self {
        Self {
            fluree,
            ledger_id,
            source: ImportSource::Local(import_path),
            config: ImportConfig::default(),
            into_graph: None,
        }
    }

    pub(crate) fn new_remote(
        fluree: &'a super::Fluree,
        ledger_id: String,
        storage: Arc<dyn StorageRead>,
        source: RemoteSource,
    ) -> Self {
        Self {
            fluree,
            ledger_id,
            source: ImportSource::Remote { storage, source },
            config: ImportConfig::default(),
            into_graph: None,
        }
    }

    pub(crate) fn new_virtual(
        fluree: &'a super::Fluree,
        ledger_id: String,
        provider: Arc<dyn crate::materialize::R2rmlBuildProvider>,
        graph_source_id: String,
    ) -> Self {
        let config = ImportConfig {
            virtual_source: Some(VirtualSource {
                provider,
                graph_source_id,
            }),
            ..ImportConfig::default()
        };
        Self {
            fluree,
            ledger_id,
            source: ImportSource::Virtual,
            config,
            into_graph: None,
        }
    }

    /// Set the number of parallel TTL parse threads. `0` = auto (use the
    /// machine's logical cores, memory-capped). Explicit values are honored
    /// as-is (not capped to core count) with a hard floor of 1.
    pub fn threads(mut self, n: usize) -> Self {
        self.config.parse_threads = n;
        self
    }

    /// Set the overall memory budget in MB. 0 = auto-detect (80% of RAM).
    pub fn memory_budget_mb(mut self, mb: usize) -> Self {
        self.config.memory_budget_mb = mb;
        self
    }

    /// Set the chunk size in MB for large-file splitting. 0 = derive from budget.
    pub fn chunk_size_mb(mut self, mb: usize) -> Self {
        self.config.chunk_size_mb = mb;
        self
    }

    /// Set the maximum number of chunks held in flight (the memory-budget
    /// backpressure knob). `0` = derive from the budget. Forcing `1` makes the
    /// remote producer re-park between chunks, exercising the single-worker
    /// runtime handoff path; used by regression tests for that path.
    pub fn max_inflight_chunks(mut self, n: usize) -> Self {
        self.config.max_inflight_chunks = n;
        self
    }

    /// Set the maximum flakes per chunk. 0 = no limit. Default: 20_000_000.
    pub fn chunk_max_flakes(mut self, n: usize) -> Self {
        self.config.chunk_max_flakes = n;
        self
    }

    /// Set the small-file coalesce threshold for directory imports. When a
    /// directory holds more than `n` sub-`chunk_size` files, consecutive small
    /// files are merged into ~`chunk_size` work items to bound the chunk count.
    /// `0` disables coalescing (every file is its own chunk). Default: 64.
    pub fn coalesce_small_files_threshold(mut self, n: usize) -> Self {
        self.config.coalesce_small_files_threshold = n;
        self
    }

    /// Set the parallelism (alias for [`threads`](Self::threads)). `0` = auto.
    pub fn parallelism(mut self, n: usize) -> Self {
        self.config.parse_threads = n;
        self
    }

    /// Has no effect. A virtual (materialize) import once refused a source whose
    /// parent join key matched more than one parent row unless this was set; it now
    /// emits one edge per distinct parent subject, as R2RML specifies, so there is
    /// nothing to allow.
    #[deprecated(note = "has no effect: a duplicate parent key now gives one edge per parent")]
    pub fn allow_duplicate_parent_keys(self, _allow: bool) -> Self {
        self
    }

    /// Whether to build indexes after import. Default: true.
    pub fn build_index(mut self, v: bool) -> Self {
        self.config.build_index = v;
        self
    }

    /// Whether to publish to nameservice. Default: true.
    pub fn publish(mut self, v: bool) -> Self {
        self.config.publish = v;
        self
    }

    /// Whether to clean up tmp files on success. Default: true.
    pub fn cleanup(mut self, v: bool) -> Self {
        self.config.cleanup_local_files = v;
        self
    }

    /// Whether to zstd-compress commit blobs. Default: true.
    pub fn compress(mut self, v: bool) -> Self {
        self.config.compress_commits = v;
        self
    }

    /// First-line interpretation for ndjson/jsonl sources: whether line 1 is a
    /// shared `@context` map or the first node. No effect on other formats.
    /// Default: [`FirstLineContextPolicy::Auto`].
    /// Salt this import's blank-node ids with `namespace` instead of the
    /// ledger id.
    ///
    /// Two imports of the same source tree mint identical blank-node ids iff
    /// they agree on this value. See [`ImportConfig::skolem_namespace`].
    #[must_use]
    pub fn skolem_namespace(mut self, namespace: impl Into<String>) -> Self {
        self.config.skolem_namespace = Some(namespace.into());
        self
    }

    pub fn ndjson_first_line_context(mut self, policy: FirstLineContextPolicy) -> Self {
        self.config.ndjson_first_line_context = policy;
        self
    }

    /// Publish nameservice checkpoint every N chunks. Default: 50. 0 disables.
    pub fn publish_every(mut self, n: usize) -> Self {
        self.config.publish_every = n;
        self
    }

    /// Set the number of records per leaflet. Default:
    /// [`fluree_db_indexer::config::IMPORT_LEAFLET_ROWS`]. Larger values
    /// produce fewer, bigger leaflets (less per-leaflet overhead, more decode
    /// per point read).
    pub fn leaflet_rows(mut self, n: usize) -> Self {
        self.config.leaflet_rows = n;
        self
    }

    /// Set the target rows per leaf. Default:
    /// [`fluree_db_indexer::config::DEFAULT_LEAF_ROWS`].
    pub fn leaf_rows(mut self, n: usize) -> Self {
        self.config.leaf_rows = n;
        self
    }

    /// Set the statistics store's compaction policy, which also holds the
    /// class tables' inline budgets. Default:
    /// [`fluree_db_indexer::StatsCompactionPolicy::default`].
    pub fn stats_compaction(mut self, policy: fluree_db_indexer::StatsCompactionPolicy) -> Self {
        self.config.stats_compaction = policy;
        self
    }

    /// Set a progress callback invoked at key pipeline milestones.
    pub fn on_progress(mut self, f: impl Fn(ImportPhase) + Send + Sync + 'static) -> Self {
        self.config.progress = Some(Arc::new(f));
        self
    }

    /// Attach an execution tracker for fuel accounting. Mirrors transaction
    /// fuel charging: 10 fuel baseline per commit + 1 micro-fuel per flake.
    /// When the tracker carries a `max_fuel` limit, the import aborts with
    /// `ImportError::FuelExceeded` as soon as the limit is hit. The final
    /// tally is returned on `ImportResult::tally`.
    pub fn tracker(mut self, tracker: Tracker) -> Self {
        self.config.tracker = tracker;
        self
    }

    /// Effective resource settings that will be used for this import (auto-derived when not set).
    /// Use this to report to the user what memory budget and parallelism the import will use.
    pub fn effective_import_settings(&self) -> EffectiveImportSettings {
        self.config.effective_import_settings()
    }

    /// Execute the bulk import pipeline.
    pub async fn execute(mut self) -> std::result::Result<ImportResult, ImportError> {
        // An import moves its ledger's heads itself, outside the branch's
        // replicated write queue: a cluster member has no way to order it
        // with the cluster's writes, its erasures or its collection.
        #[cfg(feature = "native")]
        if self.fluree.in_cluster() {
            return Err(ImportError::Refused(String::from(
                "bulk import is not supported on a Raft cluster member: it moves the \
                 ledger's heads outside the replicated write queue; restore a .flpack instead",
            )));
        }
        let storage = self
            .fluree
            .backend()
            .admin_storage_cloned()
            .ok_or_else(|| {
                ImportError::Storage("bulk import requires a managed storage backend".into())
            })?;
        self.config.staging_dir = self
            .fluree
            .index_staging_dir()
            .map(std::path::Path::to_path_buf);
        if let Some(graph_iri) = &self.into_graph {
            return crate::graph_import::import_into_graph(
                self.fluree,
                &storage,
                &self.ledger_id,
                graph_iri,
                self.source,
                &self.config,
            )
            .await;
        }
        run_import_pipeline(
            &storage,
            self.fluree.publisher()?,
            &self.ledger_id,
            self.source,
            &self.config,
            None,
        )
        .await
    }
}

// ============================================================================
// Graph import builder (intermediate)
// ============================================================================

/// Intermediate builder returned by `fluree.import_into_graph("mydb", graph_iri)`.
///
/// Bulk-imports into a new named graph of an existing ledger: `.import(path)`
/// or `.import_from_storage(...)`, then the usual [`ImportBuilder`] tuning.
/// The graph must not exist yet, and the source must be default-graph data
/// (Turtle, N-Triples or JSON-LD): every statement lands in the graph. The
/// ledger is indexed up to its head first, and held for the import — writes
/// wait, reads go on against the head it started from — until its commit
/// head and index are published together. `publish_every` checkpoints do
/// not apply.
pub struct GraphImportTarget<'a> {
    fluree: &'a super::Fluree,
    ledger_id: String,
    graph_iri: String,
}

impl<'a> GraphImportTarget<'a> {
    pub(crate) fn new(fluree: &'a super::Fluree, ledger_id: String, graph_iri: String) -> Self {
        Self {
            fluree,
            ledger_id,
            graph_iri,
        }
    }

    /// Import local files: a directory of `.ttl`/`.nt`/`.jsonld` files
    /// (sorted lexicographically), or a single file.
    pub fn import(self, path: impl AsRef<Path>) -> ImportBuilder<'a> {
        ImportBuilder {
            into_graph: Some(self.graph_iri),
            ..ImportBuilder::new(self.fluree, self.ledger_id, path.as_ref().to_path_buf())
        }
    }

    /// Import source bytes streamed from a remote `StorageRead` backend, as
    /// [`CreateBuilder::import_from_storage`] does.
    pub fn import_from_storage(
        self,
        storage: Arc<dyn StorageRead>,
        source: RemoteSource,
    ) -> ImportBuilder<'a> {
        ImportBuilder {
            into_graph: Some(self.graph_iri),
            ..ImportBuilder::new_remote(self.fluree, self.ledger_id, storage, source)
        }
    }
}

// ============================================================================
// Create builder (intermediate)
// ============================================================================

/// Intermediate builder returned by `fluree.create("mydb")`.
///
/// Supports `.import(path)` for bulk import, or `.execute()` for empty ledger creation.
pub struct CreateBuilder<'a> {
    fluree: &'a super::Fluree,
    ledger_id: String,
}

impl<'a> CreateBuilder<'a> {
    pub(crate) fn new(fluree: &'a super::Fluree, ledger_id: String) -> Self {
        Self { fluree, ledger_id }
    }

    /// Attach a bulk import to this create operation.
    ///
    /// `path` can be a directory containing `.ttl`/`.nt`/`.nq`/`.trig`/`.jsonld` files
    /// (sorted lexicographically), or a single `.ttl`/`.jsonld` file.
    pub fn import(self, path: impl AsRef<Path>) -> ImportBuilder<'a> {
        ImportBuilder::new(self.fluree, self.ledger_id, path.as_ref().to_path_buf())
    }

    /// Materialize a virtual R2RML graph source into this native ledger
    /// (DEC-003 Deliverable 1). `provider` scans the source and compiles its
    /// mapping; `graph_source_id` selects which registered source to read. The
    /// returned [`ImportBuilder`] accepts the usual tuning.
    ///
    /// MACHINE-SAFETY: set explicit `.parallelism(...)` and
    /// `.memory_budget_mb(...)` — the auto (own-the-box) defaults can OOM a
    /// co-resident machine, and the memory budget also drives the chunk size.
    pub fn import_r2rml<P: crate::materialize::R2rmlBuildProvider + 'static>(
        self,
        provider: Arc<P>,
        graph_source_id: impl Into<String>,
    ) -> ImportBuilder<'a> {
        ImportBuilder::new_virtual(
            self.fluree,
            self.ledger_id,
            provider,
            graph_source_id.into(),
        )
    }

    /// Attach a bulk import that streams source bytes from a remote
    /// `StorageRead` backend (e.g. S3) instead of local disk.
    ///
    /// Each remote object is fetched whole into memory by an async producer
    /// task and parsed by the existing pipeline — no input is staged to
    /// local disk. **Scratch (spool/runs/index) still uses local disk**, under
    /// `FLUREE_IMPORT_DIR` or the instance's index staging directory; size
    /// your runtime accordingly.
    ///
    /// Supports either all-`.ttl` or all-`.jsonld` per import. Pure `.ttl`
    /// imports take a parallel parser pool; `.jsonld` takes a serial path —
    /// same as the local fallback — because the JSON-LD parser does not
    /// parallelize across chunks. Mixing `.ttl` with `.jsonld` in a single
    /// import is rejected, matching the local `.import` rule.
    ///
    /// `.trig` is currently rejected with an explicit error: the underlying
    /// TriG-via-import path has a known upstream limitation (named-graph
    /// flakes are not captured by the Tier 2 spool pipeline, and even
    /// default-graph TriG content does not become queryable). When that
    /// upstream issue is resolved, `.trig` will be enabled here without
    /// further API changes — the serial remote arm already dispatches it
    /// correctly.
    pub fn import_from_storage(
        self,
        storage: Arc<dyn StorageRead>,
        source: RemoteSource,
    ) -> ImportBuilder<'a> {
        ImportBuilder::new_remote(self.fluree, self.ledger_id, storage, source)
    }
}

// ============================================================================
// Directory format detection
// ============================================================================

/// What kind of data files a directory contains.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DirectoryFormat {
    /// Only RDF-text files found: `.ttl` / `.nt` / `.nq` / `.trig`, and
    /// RDF/XML `.rdf` / `.owl`.
    Turtle,
    /// Only `.jsonld` files found.
    JsonLd,
}

/// Enforce the format-family mixing rules shared by local directories and
/// remote sources: the RDF-text family (`.ttl`/`.nt`/`.nq`/`.trig`/`.rdf`/`.owl`) and the
/// JSON-LD family (`.jsonld`/`.jsonl`/`.ndjson`) cannot be mixed, and
/// whole-document `.jsonld` cannot be mixed with newline-delimited
/// `.jsonl`/`.ndjson` (they take different parse paths).
fn validate_format_families(
    has_turtle: bool,
    has_jsonld: bool,
    has_ndjson: bool,
    source_desc: &str,
) -> std::result::Result<(), ImportError> {
    if has_turtle && (has_jsonld || has_ndjson) {
        return Err(ImportError::MixedFormats(format!(
            "{source_desc} contains both RDF text (Turtle, N-Triples, N-Quads, TriG or \
             RDF/XML: .ttl/.nt/.nq/.trig/.rdf/.owl) and JSON-LD-family \
             (.jsonld/.jsonl/.ndjson) files; use a single format family per import"
        )));
    }
    if has_jsonld && has_ndjson {
        return Err(ImportError::MixedFormats(format!(
            "{source_desc} mixes whole-object .jsonld with newline-delimited \
             .jsonl/.ndjson files; import them separately"
        )));
    }
    Ok(())
}

/// Scan a directory and determine its data format.
///
/// Returns [`DirectoryFormat::Turtle`] if all supported files are `.ttl`/`.nt`/`.nq`/`.trig`/`.rdf`/`.owl`,
/// [`DirectoryFormat::JsonLd`] if all are `.jsonld`.
/// Returns [`ImportError::MixedFormats`] on mixed formats,
/// [`ImportError::NoChunks`] on empty directories or directories with no supported files.
pub fn scan_directory_format(dir: &Path) -> std::result::Result<DirectoryFormat, ImportError> {
    let mut has_turtle = false;
    let mut has_jsonld = false;
    let mut has_ndjson = false;

    for entry in std::fs::read_dir(dir)? {
        let entry = match entry {
            Ok(e) => e,
            Err(_) => continue,
        };
        if !entry.file_type().is_ok_and(|ft| ft.is_file()) {
            continue;
        }
        // `effective_extension` strips an outer `.gz`/`.zst` so compressed
        // RDF files (`foo.ttl.gz`, `foo.nq.zst`, …) classify identically.
        match FileFormat::of(&entry.path()) {
            Some(FileFormat::Ndjson) => has_ndjson = true,
            Some(FileFormat::JsonLd) => has_jsonld = true,
            Some(_) => has_turtle = true,
            _ => {}
        }
    }

    validate_format_families(
        has_turtle,
        has_jsonld,
        has_ndjson,
        &format!("directory {}", dir.display()),
    )?;
    let has_jsonld_family = has_jsonld || has_ndjson;

    match (has_turtle, has_jsonld_family) {
        // All-ndjson directories also report JsonLd here (ndjson is a JSON-LD
        // family); the resolver distinguishes them by extension.
        (true, _) => Ok(DirectoryFormat::Turtle),
        (false, true) => Ok(DirectoryFormat::JsonLd),
        (false, false) => Err(ImportError::NoChunks(format!(
            "no supported data files (.ttl, .nt, .nq, .trig, .rdf, .owl, .json, .jsonld, .jsonl, \
             .ndjson) found in {}",
            dir.display()
        ))),
    }
}

// ============================================================================
// Chunk discovery
// ============================================================================

/// Discover and sort the import files of a directory (see [`is_bulk_import_file`]; case-insensitive).
///
/// Returns an error if the directory contains a mix of Turtle (`.ttl`/`.trig`) and
/// JSON-LD (`.jsonld`) files — all files must be the same format family.
fn discover_chunks(dir: &Path) -> std::result::Result<Vec<PathBuf>, ImportError> {
    if !dir.is_dir() {
        // Single file import
        if dir.exists() {
            return Ok(vec![dir.to_path_buf()]);
        }
        return Err(ImportError::NoChunks(format!(
            "path does not exist: {}",
            dir.display()
        )));
    }

    // Validate format consistency (also catches empty directories).
    scan_directory_format(dir)?;

    let mut chunks: Vec<PathBuf> = std::fs::read_dir(dir)?
        .filter_map(std::result::Result::ok)
        .filter(|e| e.file_type().is_ok_and(|ft| ft.is_file()))
        .map(|e| e.path())
        // `effective_extension` strips compression suffixes, so `.ttl.gz`,
        // `.nq.zst`, etc. are accepted alongside their plain counterparts.
        .filter(|p| is_bulk_import_file(p))
        .collect();

    chunks.sort();
    Ok(chunks)
}

// ============================================================================
// Import pipeline
// ============================================================================

/// Core import pipeline. Orchestrates all phases.
pub(crate) async fn run_import_pipeline<S>(
    storage: &S,
    nameservice: &dyn crate::NameServicePublisher,
    alias: &str,
    import_source: ImportSource,
    config: &ImportConfig,
    seed: Option<&crate::graph_import::GraphImportSeed>,
) -> std::result::Result<ImportResult, ImportError>
where
    S: Storage + Clone + Send + Sync + 'static,
{
    let pipeline_start = Instant::now();
    let span = tracing::debug_span!("bulk_import", alias = %alias);

    async {
        // ---- FD preflight ----
        // Best-effort raise (idempotent — covers library embedders that never
        // ran a CLI/server entry point), then warn early on low limits. The
        // warnings read the OBSERVED kernel limit, deliberately not
        // `effective_fd_budget()`: the FLUREE_FD_BUDGET override shapes how
        // the build *plans*, but only the real limit describes the
        // environment. No hard refusal here — a small single-chunk import
        // can succeed at limits the worst multi-chunk phase could not, so
        // refusing on a fixed floor would regress imports that used to work;
        // if exhaustion does happen, the EMFILE errors now carry the
        // observed limit and the remedy.
        let fd_raise = fluree_db_core::fd_limit::raise_nofile_soft_to_hard();
        fluree_db_core::fd_limit::log_raise_outcome(&fd_raise);
        if let Some(limits) = fluree_db_core::fd_limit::nofile_limits() {
            if limits.soft < 96 {
                tracing::warn!(
                    soft = limits.soft,
                    "open-file limit is very low; small imports may succeed but \
                     multi-chunk imports are likely to exhaust it — raise it with \
                     `ulimit -n <n>` or launchd/systemd LimitNOFILE"
                );
            } else if limits.soft < 256 {
                tracing::warn!(
                    soft = limits.soft,
                    "open-file limit is low; import will conserve descriptors \
                     (bounded scatter pool, cascaded merges)"
                );
            }
        }

        // ---- Log effective settings and resolve chunk source ----
        config.log_effective_settings();

        // Normalize before anything derives an identity from the alias.
        // `create my/ledger --import` and `create my/ledger:main --import` name
        // the SAME ledger, so they must salt blank-node ids identically —
        // otherwise re-importing under the other spelling would mint a
        // different id for every blank node in the source.
        let normalized_alias = fluree_db_core::LedgerId::parse(alias)
            .and_then(|id| {
                fluree_db_core::validate_ledger_name(id.name())?;
                fluree_db_core::validate_branch_name(id.branch())?;
                Ok(id)
            })
            .map_err(|e| ImportError::Api(ApiError::from(e)))?
            .to_string();
        // Into one graph of an existing ledger, the graph salts it too: a
        // document imported into two graphs keeps two sets of blank nodes.
        let skolem_namespace = config
            .skolem_namespace
            .clone()
            .unwrap_or_else(|| match seed {
                Some(seed) => format!("{normalized_alias} {}", seed.graph_iri),
                None => normalized_alias.clone(),
            });

        let (chunk_source, doc_ids) = match &import_source {
            ImportSource::Local(path) => {
                let (cs, doc_ids) = resolve_chunk_source(path, config, &skolem_namespace)?;
                tracing::info!(
                    estimated_chunks = cs.estimated_len(),
                    streaming = cs.is_streaming(),
                    path = %path.display(),
                    "resolved import chunks"
                );
                (cs, doc_ids)
            }
            ImportSource::Remote { storage, source } => {
                let (objects, per_chunk_format, doc_ids) =
                    resolve_remote_objects(storage, source, &skolem_namespace).await?;
                let count = objects.len();
                let total_bytes: u64 = objects.iter().map(|o| o.size_bytes).sum();
                let in_flight = config.effective_max_inflight();
                let chunk_size_bytes = config.effective_chunk_size_mb() as u64 * 1024 * 1024;

                // ndjson objects are streamed per-object via byte ranges (one
                // source → many JSON-LD chunks), in bounded memory; other
                // formats are fetched whole.
                let all_ndjson = !per_chunk_format.is_empty()
                    && per_chunk_format
                        .iter()
                        .all(|f| matches!(f, FileFormat::Ndjson));

                if all_ndjson {
                    let producer = spawn_remote_ndjson_producer(
                        Arc::clone(storage),
                        objects,
                        doc_ids.keys(),
                        skolem_namespace.clone(),
                        config.ndjson_first_line_context,
                        chunk_size_bytes,
                        in_flight,
                    );
                    tracing::info!(
                        objects = count,
                        total_bytes,
                        in_flight,
                        "resolved remote ndjson import (streamed)"
                    );
                    (ChunkSource::JsonLdStream(producer), doc_ids)
                } else {
                    // Each remote object is fetched whole into memory by the
                    // producer. Warn if any object exceeds the configured chunk
                    // size — peak memory will be `largest_object × in_flight`.
                    if let Some(largest) = objects.iter().max_by_key(|o| o.size_bytes) {
                        if largest.size_bytes > chunk_size_bytes {
                            tracing::warn!(
                                address = %largest.address,
                                size_mb = largest.size_bytes / (1024 * 1024),
                                chunk_size_mb = config.effective_chunk_size_mb(),
                                in_flight,
                                "remote object exceeds configured chunk size; \
                                 single-object byte-range splitting is not yet \
                                 supported — object will be materialized whole. \
                                 Pre-split large objects or raise chunk_size_mb \
                                 to silence this warning."
                            );
                        }
                    }
                    let producer = spawn_remote_producer(
                        Arc::clone(storage),
                        objects,
                        per_chunk_format,
                        doc_ids.ids(),
                        in_flight,
                    );
                    tracing::info!(
                        estimated_chunks = count,
                        total_bytes,
                        in_flight,
                        "resolved remote import chunks"
                    );
                    (ChunkSource::Remote(producer), doc_ids)
                }
            }
            // Virtual (R2RML) source: the provider rides on
            // `config.virtual_source`; the chunk source is an empty placeholder
            // and `run_import_chunks` routes to the virtual producer arm when
            // `config.virtual_source` is set.
            //
            // A virtual source has no source *documents* — it scans a mapped
            // table, not a tree of files — so its document table is empty. That
            // is the honest value, not a placeholder: the manifest it feeds
            // gains no `importSource` rows (there is no file to name), and any
            // `DocIds::id` call on this path would be indexing a document list
            // that was never populated, which the `debug_assert` there reports.
            ImportSource::Virtual => (
                ChunkSource::Files(Vec::new()),
                DocIds::new(&skolem_namespace, Vec::new())?,
            ),
        };

        // ---- Phase 1: Create the ledger, or take the empty one there ----
        // A new ledger stays invisible until the import has published it. An
        // import into one of an existing ledger's graphs was handed the
        // ledger's head instead.
        let (namespace, basis, mut pending) = match seed {
            Some(seed) => (seed.namespace.clone(), seed.basis.clone(), None),
            None => match nameservice
                .lookup(&normalized_alias)
                .await
                .map_err(|e| ImportError::Storage(e.to_string()))?
            {
                Some(record) if record.commit_t > 0 || record.commit_head_id.is_some() => {
                    return Err(ImportError::Transact(format!(
                        "import requires a fresh ledger, but '{}' already has commits (t={})",
                        normalized_alias, record.commit_t
                    )));
                }
                Some(record) if !record.retracted => (record.storage_namespace(), record.write_basis(), None),
                _ => {
                    let id = fluree_db_core::LedgerId::parse(&normalized_alias)
                        .map_err(|e| ImportError::Storage(e.to_string()))?;
                    let pending = crate::ledger::claim_name(nameservice, &id)
                        .await
                        .map_err(|e| ImportError::Storage(e.to_string()))?;
                    tracing::info!(alias = %normalized_alias, instance = %pending.instance, "claimed the name for a new ledger");
                    (
                        pending.record.storage_namespace(),
                        pending.record.write_basis(),
                        Some(pending),
                    )
                }
            },
        };
        // Garbage collection stays out of the ledger's storage until a
        // published head names the commits this stores: an empty ledger's
        // folders are collected like any other. An import into a graph holds
        // it itself, through its own publish.
        let _uncollected = match (seed, storage.blob_pins()) {
            (None, Some(pins)) => Some(pins.hold_root(namespace.root()).await),
            _ => None,
        };

        // ---- Set up session directory for runs/indexes ----
        // A local scratch directory keyed by the ledger id, not a storage key.
        let alias_prefix = match fluree_db_core::LedgerId::parse(&normalized_alias) {
            Ok(id) => format!("{}/{}", id.name(), id.branch()),
            Err(_) => normalized_alias.replace(':', "/"),
        };

        // Session dir under the import scratch base (see `derive_session_dir`).
        let sid = session_id();
        let session_dir = derive_session_dir(
            storage,
            config.staging_dir.as_deref(),
            &alias_prefix,
            &sid,
        );
        let run_dir = session_dir.join("runs");
        let index_dir = session_dir.join("index");
        std::fs::create_dir_all(&run_dir)?;

        tracing::info!(
            session_dir = %session_dir.display(),
            run_dir = %run_dir.display(),
            "import session directory created"
        );

        // ---- Phases 2-6: Import, build, upload, publish ----
        // Wrapped in a helper to ensure cleanup semantics:
        // - On success or failure + cleanup_local_files=true → delete session dir
        // - If cleanup itself fails → log warning, do not fail import
        let paths = PipelinePaths {
            run_dir: &run_dir,
            index_dir: &index_dir,
        };
        let chunk_source = std::sync::Arc::new(chunk_source);
        let pipeline = run_pipeline_phases(
            storage,
            nameservice,
            &normalized_alias,
            &namespace,
            basis,
            &chunk_source,
            &doc_ids,
            paths,
            config,
            pipeline_start,
            seed,
        );
        // A new ledger's claim is renewed while the import runs, which can
        // take hours, so housekeeping does not take it for abandoned.
        let pipeline_result = match pending.as_mut() {
            Some(claim) => crate::ledger::while_claimed(nameservice, claim, pipeline)
                .await
                .unwrap_or_else(|| {
                    Err(ImportError::Storage(
                        fluree_db_nameservice::lifecycle::create_rolled_back(&claim.record.name)
                            .to_string(),
                    ))
                }),
            None => pipeline.await,
        };

        // Cleanup session dir on both success and failure to avoid accumulating
        // hundreds of GB of orphaned temp files from failed imports.
        if config.cleanup_local_files {
            if let Err(e) = std::fs::remove_dir_all(&session_dir) {
                tracing::warn!(
                    session_dir = %session_dir.display(),
                    error = %e,
                    "failed to clean up import session directory"
                );
            } else {
                tracing::info!(
                    session_dir = %session_dir.display(),
                    "import session directory cleaned up"
                );
            }
        } else {
            tracing::info!(
                session_dir = %session_dir.display(),
                "cleanup disabled; import artifacts retained"
            );
        }

        let pipeline_result = match (pipeline_result, &pending) {
            (Ok(result), Some(pending)) => {
                fluree_db_nameservice::lifecycle::activate(nameservice, pending)
                    .await
                    .map(|()| result)
                    .map_err(|e| ImportError::Storage(e.to_string()))
            }
            (result, _) => result,
        };
        if let (Err(_), Some(pending)) = (&pipeline_result, &pending) {
            // Release the claim, then delete what the import wrote: nothing
            // references the instance once the claim is gone. A claim that
            // could not be released may hold a live ledger: its data stays.
            match fluree_db_nameservice::lifecycle::abandon(nameservice, pending).await {
                Ok(()) => {
                    let mut report = crate::admin::DropReport::default();
                    crate::admin::purge_instance_root(storage, &pending.root, &[], &mut report)
                        .await;
                    for warning in &report.warnings {
                        tracing::warn!(alias = %normalized_alias, %warning, "a failed import's data left behind");
                    }
                }
                Err(e) => {
                    tracing::warn!(alias = %normalized_alias, error = %e, "failed to release a failed import's claim on the name; its data is kept");
                }
            }
        }

        match pipeline_result {
            Ok(result) => {
                let total_elapsed = pipeline_start.elapsed();
                tracing::info!(
                    alias = %normalized_alias,
                    t = result.t,
                    flakes = result.flake_count,
                    root_id = ?result.root_id,
                    elapsed = ?total_elapsed,
                    "bulk import pipeline complete"
                );

                Ok(result)
            }
            Err(e) => Err(e),
        }
    }
    .instrument(span)
    .await
}

// ============================================================================
// Pipeline phases 2-6
// ============================================================================

/// Paths used by the import pipeline.
struct PipelinePaths<'a> {
    /// Directory for run files.
    run_dir: &'a Path,
    /// Directory for index files.
    index_dir: &'a Path,
}

/// Input parameters for index building and uploading.
struct IndexBuildInput<'a> {
    /// Directory containing run files.
    run_dir: &'a Path,
    /// Directory for index output.
    index_dir: &'a Path,
    /// Final transaction t value.
    final_t: i64,
    /// Namespace code to prefix mappings.
    namespace_codes: &'a HashMap<u16, String>,
    /// Total flakes from commit resolution (used for indexing progress).
    cumulative_flakes: u64,
    /// V2-native sorted commit artifacts for the index build.
    sorted_commit_infos: Vec<fluree_db_indexer::run_index::SortedCommitInfo>,
    /// Unified language dict (global lang_id → tag string), built from per-chunk
    /// lang vocab files. All indexes use this mapping.
    unified_lang_dict: fluree_db_indexer::run_index::LanguageTagDict,
    /// Per-chunk language remap tables (chunk-local lang_id → global lang_id).
    /// Built from per-chunk lang vocab files and reused during the run-generation stage.
    lang_remaps: Vec<Vec<u16>>,
    // Kept for: future import stats/index metadata expansion.
    // Use when: import pipeline is extended with per-property stats + class tracking.
    /// Predicate field width in bytes (1, 2, or 4). Pre-computed from predicate
    /// dict size to avoid re-reading predicates.json in build_and_upload.
    #[expect(dead_code)]
    p_width: u8,
    /// Datatype field width in bytes (1 or 2). Pre-computed from datatype dict
    /// size to avoid re-reading datatypes.dict in build_and_upload.
    #[expect(dead_code)]
    dt_width: u8,
    /// Predicate ID for rdf:type (for inline class stats during index build).
    rdf_type_p_id: u32,
    /// Turtle @prefix IRI → short prefix name, for IRI compaction in display.
    prefix_map: &'a HashMap<String, String>,
    /// User-defined named graph g_ids (>= 2) to build index segments for.
    /// Empty for single-graph imports.
    named_g_ids: Vec<fluree_db_core::GraphId>,
    /// Actual split mode the import used; written into the root and predicate sids.
    ns_split_mode: fluree_db_core::ns_encoding::NsSplitMode,
    /// Whether any imported record carried an RDF-list position (OR'd across
    /// every parse chunk via `SpoolConfig::saw_list_meta`). Written into
    /// `IndexRoot.has_list_meta`.
    saw_list_meta: bool,
    /// How an import into an existing ledger grew its dictionaries.
    seeded_dicts: Option<crate::graph_import::SeededDicts>,
}

/// Run phases 2-6: import chunks, build indexes, upload to CAS, write V4 root, publish.
///
/// Separated from `run_import_pipeline` to enable clean error-path handling:
/// on failure, the caller keeps the session dir for debugging.
#[allow(clippy::too_many_arguments)]
async fn run_pipeline_phases<S>(
    storage: &S,
    nameservice: &dyn crate::NameServicePublisher,
    alias: &str,
    namespace: &StorageNamespace,
    basis: fluree_db_nameservice::WriteBasis,
    chunk_source: &std::sync::Arc<ChunkSource>,
    doc_ids: &DocIds,
    paths: PipelinePaths<'_>,
    config: &ImportConfig,
    pipeline_start: Instant,
    seed: Option<&crate::graph_import::GraphImportSeed>,
) -> std::result::Result<ImportResult, ImportError>
where
    S: Storage + Clone + Send + Sync + 'static,
{
    // ---- Phase 2: Import TTL → commits + streaming runs ----
    let import_result = run_import_chunks(
        storage,
        nameservice,
        alias,
        namespace,
        basis.clone(),
        chunk_source,
        doc_ids,
        paths.run_dir,
        config,
        seed,
    )
    .await?;

    tracing::info!(
        t = import_result.final_t,
        flakes = import_result.cumulative_flakes,
        commit_head = %import_result.commit_head_id,
        elapsed = ?pipeline_start.elapsed(),
        "import + run generation complete"
    );

    // ---- Phases 3-6: Build index, upload, root, publish ----
    let root_id;
    let index_t;
    let summary;
    let mut has_annotations = false;
    let mut duplicates_removed = 0u64;

    if config.build_index {
        let build_input = IndexBuildInput {
            run_dir: paths.run_dir,
            index_dir: paths.index_dir,
            final_t: import_result.final_t,
            namespace_codes: &import_result.namespace_codes,
            cumulative_flakes: import_result.cumulative_flakes,
            sorted_commit_infos: import_result.sorted_commit_infos,
            unified_lang_dict: import_result.unified_lang_dict,
            lang_remaps: import_result.lang_remaps,
            p_width: import_result.p_width,
            dt_width: import_result.dt_width,
            rdf_type_p_id: import_result.rdf_type_p_id,
            prefix_map: &import_result.prefix_map,
            named_g_ids: import_result.named_g_ids,
            ns_split_mode: import_result.ns_split_mode,
            saw_list_meta: import_result.saw_list_meta,
            seeded_dicts: import_result.seeded_dicts,
        };
        let index_result = build_and_upload(
            storage,
            nameservice,
            alias,
            namespace,
            build_input,
            config,
            import_result.total_commit_size,
            import_result.total_asserts,
            import_result.total_retracts,
            seed,
        )
        .await?;

        // Publish index CID to nameservice so the server can find the root.
        // The artifacts go to the device first: the pointer is durable and
        // must never name files that did not make it. An import into an
        // existing ledger leaves both heads to its caller, which publishes
        // them together.
        if config.publish && seed.is_none() {
            storage
                .sync()
                .await
                .map_err(|e| ImportError::Storage(format!("flush index artifacts: {e}")))?;
            nameservice
                .publish_index_fenced(
                    alias,
                    basis.clone(),
                    index_result.index_t,
                    &index_result.root_id,
                )
                .await
                .map_err(|e| ImportError::Storage(format!("publish index: {e}")))?;
            tracing::info!(
                index_t = index_result.index_t,
                root_id = %index_result.root_id,
                "published index root to nameservice"
            );
        }

        root_id = Some(index_result.root_id);
        index_t = index_result.index_t;
        summary = index_result.summary;
        has_annotations = index_result.has_annotations;
        duplicates_removed = index_result.duplicates_removed;
    } else {
        root_id = None;
        index_t = 0;
        summary = None;
    }

    // ---- Phase 7: Persist default context from turtle prefixes ----
    // An existing ledger keeps the context it has.
    if seed.is_none() {
        if let Err(e) = store_default_context(
            storage,
            nameservice,
            alias,
            basis,
            namespace,
            &import_result.prefix_map,
        )
        .await
        {
            tracing::warn!(%e, "failed to persist default context (non-fatal)");
        }
    }

    config.emit_progress(ImportPhase::Done);

    Ok(ImportResult {
        ledger_id: alias.to_string(),
        t: import_result.final_t,
        flake_count: import_result.cumulative_flakes,
        commit_head_id: import_result.commit_head_id,
        root_id,
        index_t,
        summary,
        has_annotations,
        tally: config.tracker.tally(),
        duplicates_removed,
        graph: None,
    })
}

// ============================================================================
// Phase 2: Import chunks
// ============================================================================

/// Lightweight per-commit metadata collected during the serial commit loop.
/// Used to generate the txn-meta "meta chunk" without re-reading commit blobs.
struct CommitMeta {
    /// ContentId hex digest (64-char SHA-256 hex).
    commit_hash_hex: String,
    /// Transaction number.
    t: i64,
    /// Commit blob size in bytes.
    blob_bytes: usize,
    /// Number of flakes (= asserts for fresh import).
    flake_count: u32,
    /// Epoch milliseconds (parsed once at collection time). `None` if no timestamp.
    time_epoch_ms: Option<i64>,
    /// Previous commit's hex digest (for db:previous), `None` for first commit.
    previous_commit_hex: Option<String>,
}

/// Internal result from the import phase (before index build).
struct ChunkImportResult {
    final_t: i64,
    cumulative_flakes: u64,
    commit_head_id: fluree_db_core::ContentId,
    namespace_codes: HashMap<u16, String>,
    /// Total size of all commit blobs in bytes.
    total_commit_size: u64,
    /// Total number of assertions across all commits.
    total_asserts: u64,
    /// Total number of retractions across all commits.
    total_retracts: u64,
    /// Turtle @prefix short names accumulated across all chunks: IRI → short prefix.
    prefix_map: HashMap<String, String>,
    /// V2-native sorted commit artifacts for the index build.
    sorted_commit_infos: Vec<fluree_db_indexer::run_index::SortedCommitInfo>,
    /// Unified language dict (global lang_id → tag string), built from per-chunk
    /// lang vocab files. All indexes use this mapping.
    unified_lang_dict: fluree_db_indexer::run_index::LanguageTagDict,
    /// Per-chunk language remap tables (chunk-local lang_id → global lang_id).
    lang_remaps: Vec<Vec<u16>>,
    /// Predicate field width in bytes (1, 2, or 4).
    p_width: u8,
    /// Datatype field width in bytes (1 or 2).
    dt_width: u8,
    /// Predicate ID for rdf:type (for inline class stats during SPOT merge).
    rdf_type_p_id: u32,
    /// User-defined named graph g_ids (>= 2) to build index segments for.
    /// Empty for single-graph imports.
    named_g_ids: Vec<fluree_db_core::GraphId>,
    /// Split mode the allocator actually used (the ns preflight may coarsen it to
    /// `HostPlusN`). Recorded into the root, predicate sids, and genesis commit so
    /// reads split IRIs the same way the dictionary was keyed.
    ns_split_mode: fluree_db_core::ns_encoding::NsSplitMode,
    /// Whether any imported record carried an RDF-list position, OR'd across
    /// every parse chunk. Recorded into `IndexRoot.has_list_meta`.
    saw_list_meta: bool,
    /// How an import into an existing ledger grew its dictionaries; `None`
    /// for a fresh ledger, whose dictionaries are written to `run_dir`.
    seeded_dicts: Option<crate::graph_import::SeededDicts>,
}

/// Call `named` with the name of every blank node chunk `chunk_idx`'s
/// subject dictionary holds: nodes a triple the chunk wrote names. The
/// dictionary is sorted by namespace code, so the read stops past the
/// blank-node one.
fn for_each_blank_written(
    vocab_dir: &Path,
    chunk_idx: usize,
    named: &mut dyn FnMut(&[u8]),
) -> std::io::Result<()> {
    use fluree_db_indexer::run_index::vocab::vocab_file::SubjectVocabReader;
    use fluree_vocab::namespaces::BLANK_NODE;
    let path = vocab_dir.join(format!("chunk_{chunk_idx:05}.subjects.voc"));
    let mut reader = SubjectVocabReader::open(&path)?;
    while let Some(entry) = reader.next_entry()? {
        match entry.ns_code.cmp(&BLANK_NODE) {
            std::cmp::Ordering::Less => continue,
            std::cmp::Ordering::Greater => break,
            std::cmp::Ordering::Equal => named(&entry.suffix),
        }
    }
    Ok(())
}

/// Import all TTL chunks: parallel parse + serial commit + streaming runs.
#[allow(clippy::too_many_arguments)]
async fn run_import_chunks<S>(
    storage: &S,
    nameservice: &dyn crate::NameServicePublisher,
    alias: &str,
    namespace: &StorageNamespace,
    basis: fluree_db_nameservice::WriteBasis,
    chunk_source: &std::sync::Arc<ChunkSource>,
    doc_ids: &DocIds,
    run_dir: &Path,
    config: &ImportConfig,
    seed: Option<&crate::graph_import::GraphImportSeed>,
) -> std::result::Result<ChunkImportResult, ImportError>
where
    S: Storage + Clone + Send + Sync + 'static,
{
    use fluree_db_indexer::run_index::{persist_namespaces, SortedCommitInfo};
    use fluree_db_transact::import::{
        finalize_parsed_chunk, import_trig_commit, parse_chunk, parse_chunk_with_prelude,
        parse_jsonld_chunk, parse_rdf_xml_chunk, ImportState, JsonLdChunk, ParsedChunk,
    };
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    /// The custom datatype IRIs allocated so far, or an error once there
    /// are more than the index can store.
    ///
    /// Import assigns datatype IDs directly rather than through a commit, so
    /// the limit is enforced here, before any of them reaches an `OType`.
    fn current_custom_datatype_iris(
        datatype_alloc: &fluree_db_indexer::run_index::global_dict::SharedDictAllocator,
    ) -> std::io::Result<Vec<String>> {
        use fluree_db_transact::datatype_limit::MAX_NON_RESERVED_DATATYPES;
        let dict = datatype_alloc.to_predicate_dict();
        let reserved = fluree_db_core::DatatypeDictId::RESERVED_COUNT as u32;
        let custom = dict.len().saturating_sub(reserved) as usize;
        if custom > MAX_NON_RESERVED_DATATYPES {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!(
                    "datatype limit exceeded: the import uses {custom} non-reserved datatypes \
                     and a ledger can hold at most {MAX_NON_RESERVED_DATATYPES}"
                ),
            ));
        }
        Ok((reserved..dict.len())
            .filter_map(|id| dict.resolve(id).map(String::from))
            .collect())
    }

    async fn spawn_sorted_commit_write(
        sort_write_handles: &mut Vec<
            tokio::task::JoinHandle<
                std::io::Result<fluree_db_indexer::run_index::SortedCommitInfo>,
            >,
        >,
        sort_write_semaphore: &Arc<tokio::sync::Semaphore>,
        vocab_dir: &Path,
        spool_dir: &Path,
        rdf_type_p_id: u32,
        datatype_alloc: &Arc<fluree_db_indexer::run_index::global_dict::SharedDictAllocator>,
        sr: fluree_db_transact::import_sink::BufferedSpoolResult,
    ) {
        let ci = sr.chunk_idx;
        let record_count = sr.records.len();
        let vd = vocab_dir.to_path_buf();
        let sd = spool_dir.to_path_buf();
        let datatype_alloc = Arc::clone(datatype_alloc);
        let permit_wait_start = std::time::Instant::now();
        let permit = sort_write_semaphore
            .clone()
            .acquire_owned()
            .await
            .expect("semaphore closed");
        tracing::info!(
            chunk = ci,
            record_count,
            wait_elapsed_ms = permit_wait_start.elapsed().as_millis(),
            "acquired sort/write permit"
        );
        let parent_span = tracing::Span::current();
        sort_write_handles.push(tokio::task::spawn_blocking(move || {
            let _guard = parent_span.enter();
            let task_start = std::time::Instant::now();
            tracing::info!(chunk = ci, record_count, "starting sorted-commit write");
            let custom_datatype_iris = current_custom_datatype_iris(&datatype_alloc)?;
            let otype_registry = fluree_db_core::OTypeRegistry::new(&custom_datatype_iris);
            let r = fluree_db_indexer::run_index::spool::sort_remap_and_write_sorted_commit(
                sr.records,
                sr.terms,
                sr.subjects,
                sr.strings,
                &vd.join(format!("chunk_{ci:05}.subjects.voc")),
                &vd.join(format!("chunk_{ci:05}.strings.voc")),
                &sd.join(format!("commit_{ci:05}.fsv2")),
                ci,
                Some((
                    &sr.languages,
                    &vd.join(format!("chunk_{ci:05}.languages.voc")),
                )),
                Some(fluree_db_indexer::run_index::TypesMapConfig {
                    rdf_type_p_id,
                    output_dir: &sd,
                }),
                &otype_registry,
            );
            tracing::info!(
                chunk = ci,
                record_count,
                elapsed_ms = task_start.elapsed().as_millis(),
                ok = r.is_ok(),
                "finished sorted-commit write"
            );
            drop(permit);
            r
        }));
    }

    /// Shared immutable environment for the serial commit pipeline.
    struct CommitPipelineEnv<'a, S> {
        estimated_total: usize,
        run_start: Instant,
        storage: &'a S,
        nameservice: &'a dyn crate::NameServicePublisher,
        alias: &'a str,
        basis: fluree_db_nameservice::WriteBasis,
        namespace: &'a StorageNamespace,
        config: &'a ImportConfig,
        sort_write_semaphore: &'a Arc<tokio::sync::Semaphore>,
        vocab_dir: &'a Path,
        spool_dir: &'a Path,
        datatype_alloc: &'a Arc<fluree_db_indexer::run_index::global_dict::SharedDictAllocator>,
        /// Allocator whose actual split mode is mirrored into the genesis commit
        /// (so a later reindex agrees with the index root).
        shared_alloc: &'a Arc<fluree_db_transact::SharedNamespaceAllocator>,
        rdf_type_p_id: u32,
        import_time_epoch_ms: Option<i64>,
        /// The commit the first chunk's commit chains onto, when the import
        /// continues an existing ledger (its txn-meta `db:previous`).
        chain_parent_hex: Option<String>,
        /// Whether to publish the commit head every `publish_every` chunks.
        publish_checkpoints: bool,
    }

    #[allow(clippy::too_many_arguments)]
    async fn commit_parsed_chunks_in_order<S>(
        result_rx: std::sync::mpsc::Receiver<
            std::result::Result<(usize, ParsedChunk), ImportError>,
        >,
        env: &CommitPipelineEnv<'_, S>,
        state: &mut ImportState,
        published_codes: &mut rustc_hash::FxHashSet<u16>,
        compute_ns_delta: impl Fn(
            &rustc_hash::FxHashSet<u16>,
            &mut rustc_hash::FxHashSet<u16>,
        ) -> std::collections::HashMap<u16, String>,
        sort_write_handles: &mut Vec<
            tokio::task::JoinHandle<
                std::io::Result<fluree_db_indexer::run_index::SortedCommitInfo>,
            >,
        >,
        total_commit_size: &mut u64,
        commit_metas: &mut Vec<CommitMeta>,
    ) -> std::result::Result<usize, ImportError>
    where
        S: Storage,
    {
        // Serial commit loop: receive parsed chunks, reorder, finalize in order.
        // Parsed chunks arrive out of order from parallel workers.
        let mut next_expected: usize = 0;
        let mut pending: std::collections::BTreeMap<usize, ParsedChunk> =
            std::collections::BTreeMap::new();

        // Receive parsed chunks off the runtime worker. A direct blocking
        // `recv()` on this `std` channel would park the single current-thread
        // runtime worker, starving the spawned remote producer task (which
        // drives storage reads and may be re-parked waiting for channel
        // capacity) and the sort/write tasks — deadlocking the whole import on
        // a single-worker runtime. The serial arm below documents and avoids
        // the same hazard via `spawn_blocking`.
        let result_rx = Arc::new(std::sync::Mutex::new(result_rx));
        loop {
            let recv_result = {
                let rx = Arc::clone(&result_rx);
                tokio::task::spawn_blocking(move || rx.lock().unwrap().recv())
                    .await
                    .map_err(|e| {
                        ImportError::Transact(
                            TaskFailure::from(e).describe("parsed-chunk receive task"),
                        )
                    })?
            };
            let (idx, parsed) = match recv_result {
                Ok(chunk) => chunk?,
                Err(_) => break, // All parse workers dropped their senders.
            };
            pending.insert(idx, parsed);

            while let Some(parsed) = pending.remove(&next_expected) {
                let ns_delta = compute_ns_delta(&parsed.new_codes, published_codes);

                // Capture previous commit hex BEFORE finalize advances state.
                let previous_commit_hex = commit_metas
                    .last()
                    .map(|m| m.commit_hash_hex.clone())
                    .or_else(|| env.chain_parent_hex.clone());

                // The genesis commit records the registry's split mode, but the
                // preflight flips only the allocator — mirror it so reindex agrees.
                if state.parent.is_none() {
                    state
                        .ns_registry
                        .set_split_mode(env.shared_alloc.split_mode());
                }

                let finalize_start = Instant::now();
                let result = finalize_parsed_chunk(
                    state,
                    parsed,
                    ns_delta,
                    env.storage,
                    env.alias,
                    env.namespace,
                )
                .await
                .map_err(ImportError::from)?;
                let finalize_ms = finalize_start.elapsed().as_millis();

                // Fuel: 10 fuel baseline per commit + 1 micro-fuel per flake,
                // matching the per-chunk-as-transaction model in `stage.rs`.
                charge_commit_fuel(&env.config.tracker, result.flake_count as u64)?;

                // Collect txn-meta for this commit (no I/O, just captures data already in scope).
                commit_metas.push(CommitMeta {
                    commit_hash_hex: result.commit_id.address_digest(),
                    t: result.t,
                    blob_bytes: result.blob_bytes,
                    flake_count: result.flake_count,
                    time_epoch_ms: env.import_time_epoch_ms,
                    previous_commit_hex,
                });

                let sort_handoff_start = Instant::now();
                let mut sort_handoff_ms = 0;
                if let Some(sr) = result.spool_result {
                    spawn_sorted_commit_write(
                        sort_write_handles,
                        env.sort_write_semaphore,
                        env.vocab_dir,
                        env.spool_dir,
                        env.rdf_type_p_id,
                        env.datatype_alloc,
                        sr,
                    )
                    .await;
                    sort_handoff_ms = sort_handoff_start.elapsed().as_millis();
                }

                *total_commit_size += result.blob_bytes as u64;

                let total_elapsed = env.run_start.elapsed().as_secs_f64();
                tracing::info!(
                    chunk = next_expected + 1,
                    total = env.estimated_total,
                    t = result.t,
                    flakes = result.flake_count,
                    finalize_ms,
                    sort_handoff_ms,
                    pending_chunks = pending.len(),
                    cumulative_flakes = state.cumulative_flakes,
                    flakes_per_sec = format!(
                        "{:.2}M",
                        state.cumulative_flakes as f64 / total_elapsed / 1_000_000.0
                    ),
                    "chunk committed"
                );
                env.config.emit_progress(ImportPhase::Committing {
                    chunk: next_expected + 1,
                    total: env.estimated_total,
                    cumulative_flakes: state.cumulative_flakes,
                    elapsed_secs: total_elapsed,
                });

                // Periodic nameservice checkpoint
                if env.publish_checkpoints
                    && env.config.publish_every > 0
                    && (next_expected + 1).is_multiple_of(env.config.publish_every)
                {
                    publish_import_commit_head(
                        env.nameservice,
                        env.alias,
                        env.basis.clone(),
                        result.t,
                        &result.commit_id,
                    )
                    .await?;
                    tracing::info!(
                        t = result.t,
                        chunk = next_expected + 1,
                        "published nameservice checkpoint"
                    );
                }

                next_expected += 1;
            }
        }

        Ok(next_expected)
    }

    let is_streaming = chunk_source.is_streaming();
    let is_remote = chunk_source.is_remote();
    // Remote takes the parallel TTL hot path only when every object is `.ttl`.
    // Otherwise it falls into a serial remote arm that handles `.trig` /
    // `.jsonld` per-chunk, mirroring the local serial fallback.
    let remote_all_ttl = match &**chunk_source {
        ChunkSource::Remote(producer) => producer.all_ttl(),
        _ => false,
    };
    let is_remote_parallel = is_remote && remote_all_ttl;
    let is_remote_serial = is_remote && !remote_all_ttl;
    let is_local_rechunk = chunk_source.is_local_rechunk();
    let is_jsonld_stream = chunk_source.is_jsonld_stream();
    // Virtual (R2RML) materialization is signaled on the config, not the chunk
    // source (an empty placeholder). Its own bounded chunk channel provides
    // backpressure, so it counts as channel-fed (skips the permit channel).
    let is_virtual = config.virtual_source.is_some();
    let is_channel_fed = is_streaming || is_remote_parallel || is_local_rechunk || is_virtual;
    let estimated_total = chunk_source.estimated_len();
    let compress = config.compress_commits;
    let num_threads = config.effective_parse_threads();
    let mut state = match seed {
        Some(seed) => ImportState::continuing(
            seed.head_t,
            seed.head_commit.clone(),
            seed.ns_registry.clone(),
            seed.graph_ids(),
        ),
        None => ImportState::new(),
    };
    // Parse workers stamp each chunk's `t` themselves: chunk `idx` commits
    // at `base_t + idx + 1`, after the ledger's head when there is one.
    let base_t = state.t;
    let chain_parent_hex = seed.map(|seed| seed.head_commit.address_digest());
    let run_start = Instant::now();

    // ---- Inflight permit channel (memory budget enforcement) ----
    // For Files mode: limits the number of chunk texts materialized in memory.
    // For Streaming/Remote modes: backpressure is handled by the bounded channel
    // in the producer (StreamingTurtleReader / remote bridge), so permits are not needed.
    let (permit_tx, permit_rx) = if !is_channel_fed {
        let max_inflight = config.effective_max_inflight();
        let (tx, rx) = std::sync::mpsc::sync_channel::<()>(max_inflight);
        for _ in 0..max_inflight {
            tx.send(()).unwrap();
        }
        (
            Some(tx),
            Some(std::sync::Arc::new(std::sync::Mutex::new(rx))),
        )
    } else {
        (None, None)
    };

    // ---- Pipeline infrastructure ----
    std::fs::create_dir_all(run_dir)?;

    // Spool directory for chunk-local spool files (Tier 2 pipeline).
    let spool_dir = run_dir.join("spool");
    std::fs::create_dir_all(&spool_dir)?;

    // Background sort/write pipeline: V2 sorted-commit files (.fsv2) + vocab files (.voc)
    // are produced asynchronously after commit-v2 finalization. The serial commit loop
    // hands off records+dicts to spawn_blocking tasks, then continues immediately.
    // Semaphore bounds memory: each inflight job holds a Vec<RunRecord>.
    // Scale permits inversely with chunk size — smaller chunks need less memory per job,
    // so we can safely run more concurrently without RSS explosion.
    // Target: ~3GB total inflight sort/write memory.
    let chunk_mb = config.effective_chunk_size_mb();
    let sort_write_permits = match chunk_mb {
        0..=256 => 8,
        257..=512 => 6,
        513..=768 => 4,
        _ => 3,
    };
    tracing::info!(
        sort_write_permits,
        chunk_mb,
        "background sort/write semaphore"
    );
    let sort_write_semaphore = std::sync::Arc::new(tokio::sync::Semaphore::new(sort_write_permits));
    let mut sort_write_handles: Vec<tokio::task::JoinHandle<std::io::Result<SortedCommitInfo>>> =
        Vec::new();
    let vocab_dir = run_dir.join("vocab");
    std::fs::create_dir_all(&vocab_dir)?;

    // Track commit metadata across all chunks (previously tracked by resolver).
    let mut total_commit_size: u64 = 0;
    let mut commit_metas: Vec<CommitMeta> = Vec::new();
    // Parse import timestamp once (it's constant for the whole import).
    let import_time_epoch_ms: Option<i64> =
        chrono::DateTime::parse_from_rfc3339(&state.import_time)
            .ok()
            .map(|dt| dt.timestamp_millis());
    // In fresh import, all ops are assertions (no retractions).
    // total_asserts = state.cumulative_flakes at the end.

    // ---- Phase 2a: Create shared allocators, then parse all chunks in parallel ----
    //
    // Create shared allocators before any parsing so all chunks can produce
    // spool output concurrently. For streaming, register prelude prefixes first
    // so the shared allocator knows about the data's namespace IRIs.
    use fluree_db_transact::SharedNamespaceAllocator;
    use rustc_hash::FxHashSet;

    let streaming_prelude = if is_streaming {
        match &**chunk_source {
            ChunkSource::Streaming(reader) => Some(reader.prelude().clone()),
            _ => None,
        }
    } else {
        None
    };

    // Codes the ledger already has, which earlier commits published. The
    // prelude's below are new to this import even though the registry holds
    // them: they stay in its pending delta, so the shared allocator counts
    // them as still to publish, and the first commit to use each publishes it.
    let mut published_codes: FxHashSet<u16> = state.ns_registry.all_codes();

    // For streaming: pre-register prelude prefixes so the shared allocator
    // includes them (they won't appear as @prefix directives in chunk data).
    if let Some(ref prelude) = streaming_prelude {
        for (short, ns_iri) in &prelude.prefixes {
            state.ns_registry.get_or_allocate(ns_iri);
            if !short.is_empty() {
                state.prefix_map.insert(ns_iri.clone(), short.clone());
            }
        }
    }

    let shared_alloc = Arc::new(SharedNamespaceAllocator::from_registry(&state.ns_registry));

    // Create shared allocators for the spool pipeline (Tier 2).
    // These are the same seed values as GlobalDicts::new(), but wrapped in
    // thread-safe SharedDictAllocator so parse workers can allocate IDs
    // concurrently without the resolver bottleneck.
    use fluree_db_indexer::run_index::global_dict::SharedDictAllocator;
    use fluree_db_indexer::run_index::shared_pool::{SharedNumBigPool, SharedVectorArenaPool};
    use fluree_db_transact::import_sink::SpoolConfig;

    // Over an existing ledger, its predicates, datatypes and graphs keep
    // their ids and new ones follow.
    let (predicate_alloc, datatype_alloc, graph_alloc) = match seed {
        Some(seed) => (
            SharedDictAllocator::from_predicate_dict(&seed.base_dicts.predicates),
            SharedDictAllocator::from_predicate_dict(&seed.base_dicts.datatypes),
            SharedDictAllocator::from_predicate_dict(&seed.base_dicts.graphs),
        ),
        None => (
            SharedDictAllocator::new_predicate(),
            SharedDictAllocator::new_datatype(),
            SharedDictAllocator::new_graph(alias),
        ),
    };
    if let Some(seed) = seed {
        let g_id = graph_alloc.get_or_insert(&seed.graph_iri) + 1;
        if g_id != seed.g_id {
            return Err(ImportError::Transact(format!(
                "graph <{}> would get g_id {g_id}, not the {} its import planned",
                seed.graph_iri, seed.g_id
            )));
        }
    }
    // A split document's list passes, in its parse workers and at the end of
    // the import, use no more threads than the import's parallelism.
    let list_pool = Arc::new(fluree_db_transact::import_sink::ListPassPool::new(
        num_threads,
    ));
    let spool_config = Arc::new(SpoolConfig {
        predicate_alloc: Arc::new(predicate_alloc),
        datatype_alloc: Arc::new(datatype_alloc),
        graph_alloc: Arc::new(graph_alloc),
        numbig_pool: Arc::new(SharedNumBigPool::new()),
        vector_pool: Arc::new(SharedVectorArenaPool::new()),
        ns_alloc: Arc::clone(&shared_alloc),
        decimal_encoding: IMPORT_DECIMAL_ENCODING,
        // Parse workers OR their per-chunk observation in here at finish;
        // read once at root assembly (after every worker has joined) to
        // record `IndexRoot.has_list_meta` exactly.
        saw_list_meta: Arc::new(std::sync::atomic::AtomicBool::new(false)),
        list_owners: Default::default(),
        target_graph: seed.map(|seed| Arc::from(seed.graph_iri.as_str())),
        list_storage: seed.map_or(Default::default(), |seed| seed.list_storage),
        list_pool: Some(Arc::clone(&list_pool)),
    });

    // Pre-insert rdf:type so we know the predicate ID before Phase A begins.
    // This allows sort_remap_and_write_sorted_commit to extract rdf:type edges
    // into a types-map sidecar for building the subject→class bitset table.
    let rdf_type_p_id = spool_config
        .predicate_alloc
        .get_or_insert(fluree_vocab::rdf::TYPE);

    // Pre-insert txn-meta predicates so they get stable IDs in predicates.json
    // and are included in p_width calculation. These match the predicates used
    // by `CommitResolver::emit_txn_meta` in the non-import indexing path.
    {
        use fluree_vocab::{db, fluree};
        for &(prefix, name) in &[
            (fluree::DB, db::ADDRESS),
            (fluree::DB, db::TIME),
            (fluree::DB, db::T),
            (fluree::DB, db::SIZE),
            (fluree::DB, db::ASSERTS),
            (fluree::DB, db::RETRACTS),
            (fluree::DB, db::PREVIOUS),
            (fluree::DB, db::IMPORT_SOURCE),
        ] {
            spool_config
                .predicate_alloc
                .get_or_insert_parts(prefix, name);
        }
    }

    // Helper: compute ns_delta for a parsed chunk and advance published_codes.
    let compute_ns_delta = |new_codes: &FxHashSet<u16>,
                            published: &mut FxHashSet<u16>|
     -> std::collections::HashMap<u16, String> {
        shared_alloc.unpublished_delta(new_codes, |code| published.insert(code))
    };

    /// Shared context for parsing TTL chunks.
    struct ParseChunkContext<'a> {
        shared_alloc: &'a Arc<SharedNamespaceAllocator>,
        prelude: Option<&'a fluree_graph_turtle::splitter::TurtlePrelude>,
        compress: bool,
        spool_dir: &'a Path,
        spool_config: &'a Arc<SpoolConfig>,
    }

    /// `doc` says which source document this chunk was cut from and where
    /// inside it (see [`DocChunk`]). It is deliberately a separate argument
    /// from `idx`/`t`: the two coincide only when a chunk is a whole document.
    fn parse_ttl_chunk(
        ttl: &str,
        ctx: &ParseChunkContext<'_>,
        t: i64,
        idx: usize,
        doc: DocChunk,
    ) -> std::result::Result<ParsedChunk, fluree_db_transact::TransactError> {
        let base = doc.skolem_base();
        if let Some(prelude) = ctx.prelude {
            parse_chunk_with_prelude(
                ttl,
                ctx.shared_alloc,
                prelude,
                t,
                &base,
                doc.sub_chunk,
                doc.split,
                ctx.compress,
                Some(ctx.spool_dir),
                Some(ctx.spool_config),
                idx,
            )
        } else {
            parse_chunk(
                ttl,
                ctx.shared_alloc,
                t,
                &base,
                doc.sub_chunk,
                doc.split,
                ctx.compress,
                Some(ctx.spool_dir),
                Some(ctx.spool_config),
                idx,
            )
        }
    }

    // ---- Parse all chunks in parallel, commit serially in order ----
    //
    // All chunks (including chunk 0) go through the parallel pipeline.
    // SharedNamespaceAllocator + SharedDictAllocator are created above,
    // so no chunk needs to "establish namespaces" before others can start.

    let commit_env = CommitPipelineEnv {
        estimated_total,
        run_start,
        storage,
        nameservice,
        alias,
        basis: basis.clone(),
        namespace,
        config,
        sort_write_semaphore: &sort_write_semaphore,
        vocab_dir: &vocab_dir,
        spool_dir: &spool_dir,
        datatype_alloc: &spool_config.datatype_alloc,
        shared_alloc: &shared_alloc,
        rdf_type_p_id,
        import_time_epoch_ms,
        chain_parent_hex: chain_parent_hex.clone(),
        publish_checkpoints: seed.is_none(),
    };

    if is_streaming {
        // Streaming path: workers receive chunk data from the reader thread's
        // channel. No worker I/O — the reader is the only entity reading from disk.
        // This avoids double I/O that would kill throughput on external drives.
        let (reader_rx, prelude, ns_preflight_cell) = match &**chunk_source {
            ChunkSource::Streaming(reader) => (
                reader.shared_receiver(),
                reader.prelude().clone(),
                reader.namespace_preflight_cell(),
            ),
            _ => unreachable!(),
        };

        // Forward raw chunk payloads from the reader thread to parse workers.
        // This lets the main thread apply one-time policy decisions (e.g. namespace fallback)
        // before any chunk is parsed, without adding an extra I/O pass.
        //
        // This is a handoff buffer, not a read-ahead buffer — the reader
        // channel (ch1) is the memory knob. Capacity 2 here is enough to
        // keep workers fed at startup (they drain instantly) and in
        // steady-state (reader is always faster than parsing). Keeping this
        // tight avoids duplicating the raw-chunk buffering already in ch1.
        let (work_tx, work_rx) =
            std::sync::mpsc::sync_channel::<fluree_graph_turtle::splitter::ChunkPayload>(2);
        let work_rx = Arc::new(std::sync::Mutex::new(work_rx));

        // One slot per worker is sufficient: the serial commit loop drains
        // in-order via a BTreeMap reorder buffer, so out-of-order arrivals
        // don't need extra channel depth — they just wait in the map.
        let (result_tx, result_rx) = std::sync::mpsc::sync_channel::<
            std::result::Result<(usize, ParsedChunk), ImportError>,
        >(num_threads);

        // One streamed file is one document; every chunk shares its scope.
        let streaming_doc = doc_ids.id(0);

        let mut parse_handles = Vec::with_capacity(num_threads);
        for thread_idx in 0..num_threads {
            let work_rx = Arc::clone(&work_rx);
            let result_tx = result_tx.clone();
            let shared_alloc = Arc::clone(&shared_alloc);
            let prelude = prelude.clone();
            let spool_dir = spool_dir.clone();
            let spool_config = Arc::clone(&spool_config);

            let handle = std::thread::Builder::new()
                .name(format!("ttl-parser-{thread_idx}"))
                .spawn(move || {
                    let ctx = ParseChunkContext {
                        shared_alloc: &shared_alloc,
                        prelude: Some(&prelude),
                        compress,
                        spool_dir: &spool_dir,
                        spool_config: &spool_config,
                    };
                    loop {
                        // Pull next chunk data from the main-thread forwarder (no I/O here).
                        let (idx, raw_bytes) = match work_rx.lock().unwrap().recv() {
                            Ok(payload) => payload,
                            Err(_) => break, // Reader thread finished.
                        };

                        // Convert raw bytes to String (CPU-only; no copy on success).
                        let ttl = match String::from_utf8(raw_bytes) {
                            Ok(s) => s,
                            Err(e) => {
                                let _ = result_tx.send(Err(ImportError::Transact(format!(
                                    "chunk {idx} invalid UTF-8: {e}"
                                ))));
                                break;
                            }
                        };

                        let t = base_t + (idx + 1) as i64;
                        log_ttl_chunk(idx, &ttl);
                        // This arm streams a SINGLE local file, so every chunk
                        // belongs to the same document; `idx` is its sub-chunk
                        // index inside that document.
                        let doc = DocChunk {
                            doc: streaming_doc,
                            sub_chunk: u32::try_from(idx).unwrap_or(u32::MAX),
                            split: true,
                        };
                        match parse_ttl_chunk(&ttl, &ctx, t, idx, doc) {
                            Ok(parsed) => {
                                if result_tx.send(Ok((idx, parsed))).is_err() {
                                    break;
                                }
                            }
                            Err(e) => {
                                let _ = result_tx.send(Err(chunk_failure(idx, e)));
                                break;
                            }
                        }
                    }
                })
                .map_err(|e| ImportError::Transact(format!("spawn parser: {e}")))?;

            parse_handles.push(handle);
        }
        drop(result_tx); // main thread's copy

        // Forwarder thread: receive from reader thread, apply any one-time namespace
        // fallback mode before chunk 0 is parsed, then dispatch to workers.
        let forward_shared_alloc = Arc::clone(&shared_alloc);
        // An existing ledger's split mode is fixed: its dictionary is keyed by it.
        let split_mode_fixed = seed.is_some();
        let forward_handle = std::thread::Builder::new()
            .name("ttl-forwarder".into())
            .spawn(move || {
                use fluree_db_core::NsSplitMode;
                let mut ns_mode_set = split_mode_fixed;
                loop {
                    let payload = match reader_rx.lock().unwrap().recv() {
                        Ok(p) => p,
                        Err(_) => break,
                    };
                    if !ns_mode_set && payload.0 == 0 {
                        if let Some(pre) = ns_preflight_cell.get() {
                            if pre.exceeded_budget {
                                forward_shared_alloc.set_split_mode(NsSplitMode::HostPlusN(1));
                                ns_mode_set = true;
                                tracing::info!(
                                    distinct_prefixes = pre.distinct_prefixes,
                                    http_host_prefixes = pre.http_host_prefixes,
                                    http_host_seg1_prefixes = pre.http_host_seg1_prefixes,
                                    "namespace preflight exceeded budget; enabling HostPlusN(1) split mode"
                                );
                            }
                        } else {
                            tracing::warn!(
                                "chunk 0 received but namespace preflight not available; using default namespace fallback"
                            );
                        }
                    }
                    if work_tx.send(payload).is_err() {
                        break;
                    }
                }
                // Drop sender so workers exit when queue drained.
                drop(work_tx);
            })
            .map_err(|e| ImportError::Transact(format!("spawn forwarder: {e}")))?;

        let next_expected = commit_parsed_chunks_in_order(
            result_rx,
            &commit_env,
            &mut state,
            &mut published_codes,
            compute_ns_delta,
            &mut sort_write_handles,
            &mut total_commit_size,
            &mut commit_metas,
        )
        .await?;

        // Wait for parse threads.
        for handle in parse_handles {
            handle.join().expect("parse thread panicked");
        }
        forward_handle.join().expect("forwarder thread panicked");

        // Note: The reader thread finishes when all chunks are consumed (channel
        // drained). Any reader errors would have manifested as channel closure,
        // which the parse workers handle by breaking their loop.
        tracing::info!(
            committed_chunks = next_expected,
            "streaming import phase complete"
        );
    } else if is_virtual {
        // Virtual (R2RML) source: one materializer thread scans the graph source,
        // enumerates triples, and encodes byte-budgeted ParsedChunks that feed the
        // SAME commit_parsed_chunks_in_order consumer + index/publish downstream as
        // the text paths. Chunk byte-size derives from the memory budget
        // (machine-safety); the sync-channel capacity bounds in-flight chunks. The
        // scan is async, so the producer thread drives it via the ambient runtime
        // handle — Handle::block_on off a DEDICATED thread (never a runtime worker),
        // so the blocking channel sends inside it are safe.
        let vs = config
            .virtual_source
            .clone()
            .expect("is_virtual implies virtual_source is set");
        let (result_tx, result_rx) = std::sync::mpsc::sync_channel::<
            std::result::Result<(usize, ParsedChunk), ImportError>,
        >(num_threads);
        let chunk_size_bytes = config.effective_chunk_size_mb() * 1024 * 1024;
        // The parallelism knob bounds the produce side's concurrent scans (O5:
        // pin-all + Pass-1 pre-index) inside the materializer.
        let producer_parallelism = num_threads.max(1);
        // Import memory budget in bytes, so the materializer can charge the resident
        // FK parent index against it and fail loud on overflow (O6).
        let memory_budget_bytes = config.effective_memory_budget_mb() * 1024 * 1024;
        let shared_alloc = Arc::clone(&shared_alloc);
        let spool_config = Arc::clone(&spool_config);
        let spool_dir = spool_dir.clone();
        let ledger = alias.to_string();
        let runtime = tokio::runtime::Handle::current();
        // Fail loud, not deadlock: the producer drives its async scan via
        // `runtime.block_on` off a dedicated thread, which hangs on a
        // single-threaded runtime. Production servers and the CLI both run
        // multi-thread. FUTURE: a remote-style two-stage producer (async tokio
        // task → bridge thread → sync ParsedChunk channel) would be
        // runtime-flavor-agnostic; deferred until a customer needs it.
        if matches!(
            runtime.runtime_flavor(),
            tokio::runtime::RuntimeFlavor::CurrentThread
        ) {
            return Err(ImportError::UnsupportedRuntime(
                "materialize (virtual R2RML import) requires a multi-thread tokio runtime; \
                 the current runtime is single-threaded"
                    .to_string(),
            ));
        }

        let producer = std::thread::Builder::new()
            .name("virtual-materializer".into())
            .spawn(move || {
                let ctx = crate::materialize::VirtualChunkContext {
                    shared_alloc: &shared_alloc,
                    ledger_id: &ledger,
                    compress,
                    spool_dir: &spool_dir,
                    spool_config: Some(&spool_config),
                };
                // The driver + its worker pool send chunks on this cloned sender;
                // keep the outer `result_tx` in this closure so a build error can
                // still be surfaced to the consumer AFTER the driver drops its copy.
                let drive_tx = result_tx.clone();
                let outcome = runtime.block_on(crate::materialize::drive_virtual_import(
                    &*vs.provider,
                    &vs.graph_source_id,
                    chunk_size_bytes,
                    producer_parallelism,
                    memory_budget_bytes,
                    &ctx,
                    drive_tx,
                ));
                if let Err(e) = outcome {
                    let _ = result_tx.send(Err(ImportError::Transact(e.to_string())));
                }
                // result_tx dropped here → the consumer sees EOF.
            })
            .map_err(|e| ImportError::Transact(format!("spawn virtual materializer: {e}")))?;

        let next_expected = commit_parsed_chunks_in_order(
            result_rx,
            &commit_env,
            &mut state,
            &mut published_codes,
            compute_ns_delta,
            &mut sort_write_handles,
            &mut total_commit_size,
            &mut commit_metas,
        )
        .await?;

        producer
            .join()
            .map_err(|_| ImportError::Transact("virtual materializer thread panicked".into()))?;
        tracing::info!(
            committed_chunks = next_expected,
            "virtual import phase complete"
        );
    } else if is_remote_parallel || is_local_rechunk {
        // Channel-fed parallel path. Two sources share this arm:
        //
        // - **Remote, all-`.ttl`**: workers receive whole-object payloads from an
        //   async tokio fetch task, bridged into a sync channel.
        // - **Local directory rechunk**: workers receive ~`chunk_size`,
        //   self-contained TTL payloads from the local producer thread (large
        //   files split, small files coalesced).
        //
        // In both cases the payload is a self-contained Turtle document parsed
        // with an auto-extracted per-chunk prelude (`prelude: None`) — identical
        // parser semantics to the local `Files` path, but bytes arrive via a
        // shared channel that keeps every parse worker busy (no `max_inflight`
        // throttle). At least one worker is always used — zero would deadlock the
        // producer sending into an unread channel.
        let num_threads = num_threads.max(1);

        // Both producers expose `(rx, error_rx, join_handle)` with identical EOF
        // semantics: the channel closing is not "success" on its own — we must
        // await `error_rx` after parsers drain to distinguish clean completion
        // from a producer error.
        let (remote_rx, error_rx, bridge_handle) = match &**chunk_source {
            ChunkSource::Remote(producer) => {
                let error_rx = producer.error_rx.lock().unwrap().take().ok_or_else(|| {
                    ImportError::Transact(
                        "remote producer error_rx already taken (import re-entered?)".into(),
                    )
                })?;
                let bridge = producer.bridge_handle.lock().unwrap().take();
                (Arc::clone(&producer.rx), error_rx, bridge)
            }
            ChunkSource::LocalRechunk(producer) => {
                let error_rx = producer.error_rx.lock().unwrap().take().ok_or_else(|| {
                    ImportError::Transact(
                        "local rechunk producer error_rx already taken (import re-entered?)".into(),
                    )
                })?;
                let producer_handle = producer.producer_handle.lock().unwrap().take();
                (Arc::clone(&producer.rx), error_rx, producer_handle)
            }
            _ => unreachable!("is_remote_parallel || is_local_rechunk guard"),
        };

        // One slot per worker is sufficient (same logic as streaming arm).
        let (result_tx, result_rx) = std::sync::mpsc::sync_channel::<
            std::result::Result<(usize, ParsedChunk), ImportError>,
        >(num_threads);

        let mut parse_handles = Vec::with_capacity(num_threads);
        for thread_idx in 0..num_threads {
            let work_rx = Arc::clone(&remote_rx);
            let result_tx = result_tx.clone();
            let shared_alloc = Arc::clone(&shared_alloc);
            let spool_dir = spool_dir.clone();
            let spool_config = Arc::clone(&spool_config);

            let handle = std::thread::Builder::new()
                .name(format!("ttl-remote-parser-{thread_idx}"))
                .spawn(move || {
                    let ctx = ParseChunkContext {
                        shared_alloc: &shared_alloc,
                        // Remote objects are whole files with embedded preludes —
                        // parse_chunk extracts prelude per-chunk.
                        prelude: None,
                        compress,
                        spool_dir: &spool_dir,
                        spool_config: &spool_config,
                    };
                    loop {
                        let recv_start = Instant::now();
                        let (idx, doc, raw_bytes) = match work_rx.lock().unwrap().recv() {
                            Ok(payload) => payload,
                            Err(_) => break, // Bridge dropped — channel closed.
                        };
                        let recv_wait_ms = recv_start.elapsed().as_millis();
                        if recv_wait_ms >= IMPORT_PIPELINE_WAIT_LOG_THRESHOLD_MS {
                            tracing::info!(
                                thread_idx,
                                chunk_idx = idx,
                                payload_bytes = raw_bytes.len(),
                                recv_wait_ms,
                                "parser waited for chunk input"
                            );
                        }

                        let ttl = match String::from_utf8(raw_bytes) {
                            Ok(s) => s,
                            Err(e) => {
                                let _ = result_tx.send(Err(ImportError::Transact(format!(
                                    "chunk {idx} invalid UTF-8: {e}"
                                ))));
                                break;
                            }
                        };

                        let t = base_t + (idx + 1) as i64;
                        let parse_start = Instant::now();
                        match parse_ttl_chunk(&ttl, &ctx, t, idx, doc) {
                            Ok(parsed) => {
                                let parse_ms = parse_start.elapsed().as_millis();
                                let send_start = Instant::now();
                                if result_tx.send(Ok((idx, parsed))).is_err() {
                                    break;
                                }
                                let result_send_wait_ms = send_start.elapsed().as_millis();
                                if result_send_wait_ms >= IMPORT_PIPELINE_WAIT_LOG_THRESHOLD_MS {
                                    tracing::info!(
                                        thread_idx,
                                        chunk_idx = idx,
                                        parse_ms,
                                        result_send_wait_ms,
                                        "parser waited to hand off parsed chunk"
                                    );
                                }
                                tracing::debug!(
                                    thread_idx,
                                    chunk_idx = idx,
                                    parse_ms,
                                    recv_wait_ms,
                                    result_send_wait_ms,
                                    "parser completed chunk"
                                );
                            }
                            Err(e) => {
                                let _ = result_tx.send(Err(chunk_failure(idx, e)));
                                break;
                            }
                        }
                    }
                })
                .map_err(|e| ImportError::Transact(format!("spawn parser: {e}")))?;

            parse_handles.push(handle);
        }
        drop(result_tx); // main thread's copy

        let next_expected = commit_parsed_chunks_in_order(
            result_rx,
            &commit_env,
            &mut state,
            &mut published_codes,
            compute_ns_delta,
            &mut sort_write_handles,
            &mut total_commit_size,
            &mut commit_metas,
        )
        .await?;

        for handle in parse_handles {
            handle.join().expect("parse thread panicked");
        }
        if let Some(producer_thread) = bridge_handle {
            producer_thread
                .join()
                .expect("channel-fed producer thread panicked");
        }

        // CRITICAL: distinguish clean EOF from producer failure.
        // Channel closing alone is not sufficient — a producer crash also
        // closes the channel, but means partial import.
        match error_rx.await {
            Ok(None) => {
                // Producer reported success.
            }
            Ok(Some(err)) => return Err(err),
            Err(_) => {
                return Err(ImportError::Storage(
                    "channel-fed producer dropped without signaling completion".into(),
                ));
            }
        }

        tracing::info!(
            committed_chunks = next_expected,
            source = if is_local_rechunk {
                "local-rechunk"
            } else {
                "remote"
            },
            "channel-fed import phase complete"
        );
    } else if is_remote_serial || is_jsonld_stream {
        // Serial channel-fed path: chunks arrive one at a time on a shared
        // channel and are dispatched to the format-specific parser
        // (`import_trig_commit` for `.trig`, `parse_jsonld_chunk` for
        // `.jsonld`/ndjson, `parse_rdf_xml_chunk` for `.rdf`/`.owl`,
        // `parse_chunk` otherwise). Used whenever the source
        // contains any `.trig`/`.jsonld` objects, or is an ndjson/jsonl stream.
        // Single-threaded by design (TriG/JSON-LD parsers do not parallelize
        // across chunks today).
        //
        // The remote and ndjson producers expose the same
        // `Arc<Mutex<Receiver<(usize, Vec<u8>)>>>` chunk channel and the same
        // `error_rx` completion protocol.
        let (remote_rx, error_rx, bridge_handle) = match &**chunk_source {
            ChunkSource::Remote(producer) | ChunkSource::JsonLdStream(producer) => {
                let error_rx = producer.error_rx.lock().unwrap().take().ok_or_else(|| {
                    ImportError::Transact(
                        "producer error_rx already taken (import re-entered?)".into(),
                    )
                })?;
                let bridge_handle = producer.bridge_handle.lock().unwrap().take();
                (Arc::clone(&producer.rx), error_rx, bridge_handle)
            }
            _ => unreachable!("is_remote_serial || is_jsonld_stream guard"),
        };

        let mut next_expected: i64 = 0;
        loop {
            // The blocking recv must not park a runtime worker: the producer
            // side `block_on`s storage reads from its own threads and relies
            // on this runtime to drive the IO driver. On a current_thread (or
            // single-worker) runtime, a sync recv here would deadlock the
            // whole import — so receive on the blocking pool.
            let payload = {
                let rx = Arc::clone(&remote_rx);
                tokio::task::spawn_blocking(move || rx.lock().unwrap().recv())
                    .await
                    .map_err(|e| {
                        ImportError::Transact(TaskFailure::from(e).describe("chunk receive task"))
                    })?
            };
            let (idx, doc, raw_bytes) = match payload {
                Ok(payload) => payload,
                Err(_) => break, // Channel closed — producer thread exited.
            };

            let content = String::from_utf8(raw_bytes)
                .map_err(|e| ImportError::Transact(format!("chunk {idx} invalid UTF-8: {e}")))?;
            let t = base_t + (idx + 1) as i64;

            let result = if chunk_source.is_trig(idx) || chunk_source.is_nquads(idx) {
                if seed.is_some() {
                    return Err(refuse_quads_into_graph());
                }
                // N-Quads is converted to TriG up front; TriG passes through.
                let nq_converted;
                let trig_content: &str = if chunk_source.is_nquads(idx) {
                    nq_converted = fluree_db_transact::parse::nquads_to_trig(&content)
                        .map_err(ImportError::from)?;
                    &nq_converted
                } else {
                    &content
                };
                let r = import_trig_commit(
                    &mut state,
                    trig_content,
                    storage,
                    alias,
                    namespace,
                    &doc.skolem_base(),
                    compress,
                    Some(&spool_dir),
                    Some(&spool_config),
                    idx,
                )
                .await
                .map_err(ImportError::from)?;
                shared_alloc
                    .sync_from_registry(&state.ns_registry)
                    .map_err(|e| ImportError::Transact(format!("namespace sync conflict: {e}")))?;
                published_codes.extend(state.ns_registry.all_codes());
                r
            } else {
                let skolem_base = doc.skolem_base();
                let parsed = if chunk_source.is_jsonld(idx) {
                    parse_jsonld_chunk(
                        &content,
                        &shared_alloc,
                        t,
                        &skolem_base,
                        doc.sub_chunk,
                        doc.split,
                        compress,
                        Some(&spool_dir),
                        Some(&spool_config),
                        idx,
                        alias,
                        if chunk_source.is_jsonld_stream() {
                            JsonLdChunk::Lines
                        } else {
                            JsonLdChunk::Document
                        },
                    )
                } else if chunk_source.is_rdf_xml(idx) {
                    parse_rdf_xml_chunk(
                        &content,
                        &shared_alloc,
                        t,
                        &skolem_base,
                        doc.sub_chunk,
                        compress,
                        Some(&spool_dir),
                        Some(&spool_config),
                        idx,
                    )
                } else {
                    parse_chunk(
                        &content,
                        &shared_alloc,
                        t,
                        &skolem_base,
                        doc.sub_chunk,
                        doc.split,
                        compress,
                        Some(&spool_dir),
                        Some(&spool_config),
                        idx,
                    )
                }
                .map_err(ImportError::from)?;

                let ns_delta = compute_ns_delta(&parsed.new_codes, &mut published_codes);
                finalize_parsed_chunk(&mut state, parsed, ns_delta, storage, alias, namespace)
                    .await
                    .map_err(ImportError::from)?
            };

            // Fuel: 10 fuel baseline per commit + 1 micro-fuel per flake.
            charge_commit_fuel(&config.tracker, result.flake_count as u64)?;

            // Collect txn-meta for this commit.
            {
                let previous_commit_hex = commit_metas
                    .last()
                    .map(|m| m.commit_hash_hex.clone())
                    .or_else(|| chain_parent_hex.clone());
                commit_metas.push(CommitMeta {
                    commit_hash_hex: result.commit_id.address_digest(),
                    t: result.t,
                    blob_bytes: result.blob_bytes,
                    flake_count: result.flake_count,
                    time_epoch_ms: import_time_epoch_ms,
                    previous_commit_hex,
                });
            }

            if let Some(sr) = result.spool_result {
                spawn_sorted_commit_write(
                    &mut sort_write_handles,
                    &sort_write_semaphore,
                    &vocab_dir,
                    &spool_dir,
                    rdf_type_p_id,
                    &spool_config.datatype_alloc,
                    sr,
                )
                .await;
            }
            total_commit_size += result.blob_bytes as u64;
            next_expected = result.t;

            config.emit_progress(ImportPhase::Committing {
                chunk: idx + 1,
                total: estimated_total,
                cumulative_flakes: state.cumulative_flakes,
                elapsed_secs: run_start.elapsed().as_secs_f64(),
            });
            if seed.is_none()
                && config.publish_every > 0
                && (idx + 1).is_multiple_of(config.publish_every)
            {
                publish_import_commit_head(
                    nameservice,
                    alias,
                    basis.clone(),
                    result.t,
                    &result.commit_id,
                )
                .await?;
            }
        }

        // Completion: the closed channel above is not sufficient to detect a
        // producer error (e.g. a malformed ndjson line) — that signal arrives
        // via `error_rx`.
        if let Some(bridge) = bridge_handle {
            bridge.join().expect("producer thread panicked");
        }
        match error_rx.await {
            Ok(None) => {}
            Ok(Some(err)) => return Err(err),
            Err(_) => {
                return Err(ImportError::Storage(
                    "producer task dropped without signaling completion".into(),
                ));
            }
        }

        // The producer finished cleanly but emitted nothing (e.g. an empty or
        // context-only .jsonl source). Fail here with a clear error — the
        // alternative is an opaque "no commit head after import" much later.
        if next_expected == 0 {
            return Err(ImportError::NoChunks(
                "source contained no data records (no chunks were produced)".into(),
            ));
        }

        tracing::info!(
            committed_chunks = next_expected,
            "serial import phase complete"
        );
    } else {
        // File-based path: index-based access to chunk files.
        // TriG and N-Quads (converted to TriG) both use the serial path.
        let has_trig = (0..estimated_total).any(|i| chunk_source.is_trig(i));
        let has_nquads = chunk_source.has_nquads();
        let has_jsonld = chunk_source.has_jsonld();
        let has_rdf_xml = chunk_source.has_rdf_xml();
        if estimated_total > 0
            && num_threads > 0
            && !has_trig
            && !has_nquads
            && !has_jsonld
            && !has_rdf_xml
        {
            let next_chunk = Arc::new(AtomicUsize::new(0));
            // One whole file per chunk, so chunk index == document index.
            let file_doc_ids: Arc<Vec<u64>> = Arc::new(doc_ids.ids());
            let (result_tx, result_rx) = std::sync::mpsc::sync_channel::<
                std::result::Result<(usize, ParsedChunk), ImportError>,
            >(num_threads);

            let permit_rx = permit_rx.expect("permit_rx must exist for file-based path");
            let permit_tx = permit_tx.expect("permit_tx must exist for file-based path");

            // Spawn parse worker threads
            let mut parse_handles = Vec::with_capacity(num_threads);
            for thread_idx in 0..num_threads {
                let next_chunk = Arc::clone(&next_chunk);
                let result_tx = result_tx.clone();
                let shared_alloc = Arc::clone(&shared_alloc);
                let file_doc_ids = Arc::clone(&file_doc_ids);
                let chunk_source = Arc::clone(chunk_source);
                let permit_rx_ref = Arc::clone(&permit_rx);
                let permit_tx_ref = permit_tx.clone();
                let total = estimated_total;
                let spool_dir = spool_dir.clone();
                let spool_config = Arc::clone(&spool_config);

                let handle = std::thread::Builder::new()
                    .name(format!("ttl-parser-{thread_idx}"))
                    .spawn(move || {
                        let ctx = ParseChunkContext {
                            shared_alloc: &shared_alloc,
                            prelude: None,
                            compress,
                            spool_dir: &spool_dir,
                            spool_config: &spool_config,
                        };
                        loop {
                            let idx = next_chunk.fetch_add(1, Ordering::Relaxed);
                            if idx >= total {
                                break;
                            }

                            // Acquire inflight permit (blocks if at max_inflight).
                            let permit_result = permit_rx_ref.lock().unwrap().recv();
                            if permit_result.is_err() {
                                break;
                            }

                            let ttl = match chunk_source.read_chunk(idx) {
                                Ok(s) => s,
                                Err(e) => {
                                    let _ = permit_tx_ref.send(()); // release permit
                                    let _ = result_tx.send(Err(ImportError::Transact(format!(
                                        "failed to read chunk {idx}: {e}"
                                    ))));
                                    break;
                                }
                            };

                            // `Files` reads one whole file per chunk.
                            let t = base_t + (idx + 1) as i64;
                            let doc = DocChunk::whole(file_doc_ids[idx]);
                            match parse_ttl_chunk(&ttl, &ctx, t, idx, doc) {
                                Ok(parsed) => {
                                    let _ = permit_tx_ref.send(());
                                    if result_tx.send(Ok((idx, parsed))).is_err() {
                                        break;
                                    }
                                }
                                Err(e) => {
                                    let _ = permit_tx_ref.send(());
                                    let _ = result_tx.send(Err(chunk_failure(idx, e)));
                                    break;
                                }
                            }
                        }
                    })
                    .map_err(|e| ImportError::Transact(format!("spawn parser: {e}")))?;

                parse_handles.push(handle);
            }
            drop(result_tx); // main thread's copy

            let _committed_chunks = commit_parsed_chunks_in_order(
                result_rx,
                &commit_env,
                &mut state,
                &mut published_codes,
                compute_ns_delta,
                &mut sort_write_handles,
                &mut total_commit_size,
                &mut commit_metas,
            )
            .await?;

            // Wait for parse threads
            for handle in parse_handles {
                handle.join().expect("parse thread panicked");
            }
        } else if estimated_total > 0 {
            // Serial fallback (0 threads, or TriG / N-Quads / JSON-LD /
            // RDF/XML files present).
            //
            // Uses parse_chunk / parse_jsonld_chunk + finalize_parsed_chunk
            // (same as the parallel path) so that namespace codes are allocated
            // in shared_alloc — the spool pipeline reads prefixes from
            // shared_alloc, so they must be in sync during the parse pass.
            for i in 0..estimated_total {
                let content = chunk_source.read_chunk(i)?;
                let t = base_t + (i + 1) as i64;

                let result = if chunk_source.is_trig(i) || chunk_source.is_nquads(i) {
                    if seed.is_some() {
                        return Err(refuse_quads_into_graph());
                    }
                    // TriG (and N-Quads, converted to TriG) use the dedicated
                    // commit function for named-graph handling. It allocates
                    // codes through spool_config.ns_alloc (spool prefix
                    // lookups happen mid-parse); the sync below is a
                    // belt-and-braces consistency check.
                    let nq_converted;
                    let trig_content: &str = if chunk_source.is_nquads(i) {
                        nq_converted = fluree_db_transact::parse::nquads_to_trig(&content)
                            .map_err(ImportError::from)?;
                        &nq_converted
                    } else {
                        &content
                    };
                    let r = import_trig_commit(
                        &mut state,
                        trig_content,
                        storage,
                        alias,
                        namespace,
                        &DocChunk::whole(doc_ids.id(i)).skolem_base(),
                        compress,
                        Some(&spool_dir),
                        Some(&spool_config),
                        i,
                    )
                    .await
                    .map_err(ImportError::from)?;
                    shared_alloc
                        .sync_from_registry(&state.ns_registry)
                        .map_err(|e| {
                            ImportError::Transact(format!("namespace sync conflict: {e}"))
                        })?;
                    published_codes.extend(state.ns_registry.all_codes());
                    r
                } else {
                    // TTL, JSON-LD and RDF/XML: parse via shared allocator, then
                    // finalize. `Files` reads one whole file per chunk.
                    let skolem_base = DocChunk::whole(doc_ids.id(i)).skolem_base();
                    let parsed = if chunk_source.is_jsonld(i) {
                        parse_jsonld_chunk(
                            &content,
                            &shared_alloc,
                            t,
                            &skolem_base,
                            0,
                            false,
                            compress,
                            Some(&spool_dir),
                            Some(&spool_config),
                            i,
                            alias,
                            JsonLdChunk::Document,
                        )
                    } else if chunk_source.is_rdf_xml(i) {
                        parse_rdf_xml_chunk(
                            &content,
                            &shared_alloc,
                            t,
                            &skolem_base,
                            0,
                            compress,
                            Some(&spool_dir),
                            Some(&spool_config),
                            i,
                        )
                    } else {
                        parse_chunk(
                            &content,
                            &shared_alloc,
                            t,
                            &skolem_base,
                            0,
                            false,
                            compress,
                            Some(&spool_dir),
                            Some(&spool_config),
                            i,
                        )
                    }
                    .map_err(ImportError::from)?;

                    let ns_delta = compute_ns_delta(&parsed.new_codes, &mut published_codes);

                    finalize_parsed_chunk(&mut state, parsed, ns_delta, storage, alias, namespace)
                        .await
                        .map_err(ImportError::from)?
                };

                // Fuel: 10 fuel baseline per commit + 1 micro-fuel per flake.
                charge_commit_fuel(&config.tracker, result.flake_count as u64)?;

                // Collect txn-meta for this commit.
                {
                    let previous_commit_hex = commit_metas
                        .last()
                        .map(|m| m.commit_hash_hex.clone())
                        .or_else(|| chain_parent_hex.clone());
                    commit_metas.push(CommitMeta {
                        commit_hash_hex: result.commit_id.address_digest(),
                        t: result.t,
                        blob_bytes: result.blob_bytes,
                        flake_count: result.flake_count,
                        time_epoch_ms: import_time_epoch_ms,
                        previous_commit_hex,
                    });
                }

                // Hand off sort + remap + write to a background task.
                if let Some(sr) = result.spool_result {
                    spawn_sorted_commit_write(
                        &mut sort_write_handles,
                        &sort_write_semaphore,
                        &vocab_dir,
                        &spool_dir,
                        rdf_type_p_id,
                        &spool_config.datatype_alloc,
                        sr,
                    )
                    .await;
                }
                total_commit_size += result.blob_bytes as u64;

                config.emit_progress(ImportPhase::Committing {
                    chunk: i + 1,
                    total: estimated_total,
                    cumulative_flakes: state.cumulative_flakes,
                    elapsed_secs: run_start.elapsed().as_secs_f64(),
                });
                if seed.is_none()
                    && config.publish_every > 0
                    && (i + 1).is_multiple_of(config.publish_every)
                {
                    publish_import_commit_head(
                        nameservice,
                        alias,
                        basis.clone(),
                        result.t,
                        &result.commit_id,
                    )
                    .await?;
                }
            }
        }
    }

    // ---- Lists that split documents write out as triples ----
    // A chunk of a document cut into several stores the lists it folds from
    // labeled blank nodes in a batch of their own, encoded by its parse
    // worker and kept back: another chunk may name one of their cells. Once
    // every chunk is in, each chunk's subject dictionary, written by its sort
    // task, says which blank nodes it wrote something about. A batch none of
    // the document's other parts names a cell of is committed as it is; any
    // other is stored as the triples it was folded from. Those, and what the
    // chunks still hold back, are decided as a transaction of the whole
    // document decides them, and stored in one more commit; the held-back
    // edges no list takes in follow, in commits of their own.
    let mut sorted_before_lists: Vec<SortedCommitInfo> = Vec::new();
    let side_batches = std::mem::take(&mut state.side_batches);
    if !side_batches.is_empty() || state.list_carries.iter().any(|c| !c.is_empty()) {
        macro_rules! await_sort_writes {
            () => {
                for handle in sort_write_handles.drain(..) {
                    let info = handle
                        .await
                        .map_err(|e| {
                            ImportError::RunGeneration(
                                TaskFailure::from(e).describe("sort/write task"),
                            )
                        })?
                        .map_err(ImportError::Io)?;
                    sorted_before_lists.push(info);
                }
            };
        }
        macro_rules! commit_list_chunk {
            ($parsed:expr, $what:literal) => {{
                let parsed = $parsed;
                let ns_delta = compute_ns_delta(&parsed.new_codes, &mut published_codes);
                let previous_commit_hex = commit_metas
                    .last()
                    .map(|m| m.commit_hash_hex.clone())
                    .or_else(|| chain_parent_hex.clone());
                let result =
                    finalize_parsed_chunk(&mut state, parsed, ns_delta, storage, alias, namespace)
                        .await
                        .map_err(ImportError::from)?;
                charge_commit_fuel(&config.tracker, result.flake_count as u64)?;
                commit_metas.push(CommitMeta {
                    commit_hash_hex: result.commit_id.address_digest(),
                    t: result.t,
                    blob_bytes: result.blob_bytes,
                    flake_count: result.flake_count,
                    time_epoch_ms: import_time_epoch_ms,
                    previous_commit_hex,
                });
                if let Some(sr) = result.spool_result {
                    spawn_sorted_commit_write(
                        &mut sort_write_handles,
                        &sort_write_semaphore,
                        &vocab_dir,
                        &spool_dir,
                        rdf_type_p_id,
                        &spool_config.datatype_alloc,
                        sr,
                    )
                    .await;
                }
                total_commit_size += result.blob_bytes as u64;
                tracing::info!(t = result.t, flakes = result.flake_count, $what);
            }};
        }
        // The passes below read vocab files and decode commits: they run off
        // the async runtime, in the import's list pool.
        macro_rules! list_passes {
            ($what:literal, $work:expr) => {{
                let pool = Arc::clone(&list_pool);
                let work = $work;
                let parent_span = tracing::Span::current();
                tokio::task::spawn_blocking(move || {
                    let _guard = parent_span.enter();
                    pool.install(work)
                })
                .await
                .map_err(|e| ImportError::RunGeneration(TaskFailure::from(e).describe($what)))??
            }};
        }
        await_sort_writes!();
        let mut carries = std::mem::take(&mut state.list_carries);
        let dir = vocab_dir.clone();
        let (clean, mut carries) = list_passes!("held-back lists task", move || {
            let dirty = fluree_db_transact::import::dirty_side_batches(
                &side_batches,
                &carries,
                |chunk, named| for_each_blank_written(&dir, chunk, named),
            )
            .map_err(ImportError::Io)?;
            if !dirty.is_empty() {
                tracing::info!(
                    batches = dirty.len(),
                    "held-back lists named elsewhere in their documents"
                );
            }
            let mut clean = Vec::new();
            for (i, batch) in side_batches.into_iter().enumerate() {
                if dirty.contains(&i) {
                    carries.push(batch.rebuild().map_err(ImportError::from)?);
                } else {
                    clean.push(batch);
                }
            }
            fluree_db_transact::import::load_side_batches(&mut clean).map_err(ImportError::from)?;
            Ok::<_, ImportError>((clean, carries))
        });
        let mut committed = Vec::new();
        for batch in clean {
            let chunk_idx = sorted_before_lists.len() + sort_write_handles.len();
            let skolem_base = batch.skolem_base().to_string();
            commit_list_chunk!(
                batch
                    .into_chunk(state.t + 1, chunk_idx)
                    .map_err(ImportError::from)?,
                "held-back lists committed"
            );
            committed.push((skolem_base, chunk_idx));
        }
        if carries.iter().any(|c| !c.is_empty()) {
            // A committed batch's dictionary rules out cells as any chunk's.
            await_sort_writes!();
            carries.extend(committed.into_iter().map(|(base, idx)| {
                fluree_db_transact::import_sink::ListCarry::of_chunk(base, idx)
            }));
            let chunk_idx = sorted_before_lists.len() + sort_write_handles.len();
            let t = state.t + 1;
            let dir = vocab_dir.clone();
            let alloc = Arc::clone(&shared_alloc);
            let spool = spool_dir.clone();
            let config = Arc::clone(&spool_config);
            let (parsed, plain) = list_passes!("split documents' lists task", move || {
                let decided = fluree_db_transact::import_sink::decide_carried_lists(
                    carries,
                    |chunk, named| for_each_blank_written(&dir, chunk, named),
                )
                .map_err(ImportError::Io)?;
                let plain = fluree_db_transact::import::plain_edge_groups(decided.plain);
                if decided.flakes.is_empty() && decided.lists.is_empty() {
                    return Ok((None, plain));
                }
                fluree_db_transact::import::list_batch_chunk(
                    decided.flakes,
                    decided.lists,
                    &alloc,
                    t,
                    compress,
                    &spool,
                    &config,
                    chunk_idx,
                )
                .map(|parsed| (Some(parsed), plain))
                .map_err(ImportError::from)
            });
            if let Some(parsed) = parsed {
                commit_list_chunk!(parsed, "split documents' lists committed");
            }
            // The carried edges no list takes in, which wait on disk: as many
            // commits built at once as the list pool has threads.
            let mut plain = plain.into_iter().peekable();
            while plain.peek().is_some() {
                let groups: Vec<_> = plain.by_ref().take(list_pool.threads()).collect();
                let chunk_idx = sorted_before_lists.len() + sort_write_handles.len();
                let t = state.t + 1;
                let alloc = Arc::clone(&shared_alloc);
                let spool = spool_dir.clone();
                let config = Arc::clone(&spool_config);
                let chunks = list_passes!("carried edges task", move || {
                    fluree_db_transact::import::plain_edge_chunks(
                        groups, &alloc, t, compress, &spool, &config, chunk_idx,
                    )
                    .map_err(ImportError::from)
                });
                for parsed in chunks {
                    commit_list_chunk!(parsed, "carried edges committed");
                }
            }
        }
    }

    // Final commit head publish
    let commit_head_id = state
        .parent
        .clone()
        .ok_or_else(|| ImportError::Storage("no commit head after import".to_string()))?;

    // An import into an existing ledger publishes its head with the index.
    if seed.is_none() {
        publish_import_commit_head(nameservice, alias, basis, state.t, &commit_head_id).await?;
        tracing::info!(t = state.t, "published final commit head");
    }

    // ---- Spawn txn-meta "meta chunk" build in background ----
    // Build a tiny extra chunk containing commit metadata records (g_id=1).
    // Runs in spawn_blocking concurrently with the sort_write_handles await below,
    // so it adds zero wall-clock time. The meta chunk participates in dict merge
    // and the import index build so `ledger#txn-meta` queries work after import.
    let meta_chunk_handle = if !commit_metas.is_empty() {
        use fluree_vocab::{db, fluree};

        // Resolve predicate/graph IDs while spool_config is still accessible.
        // These were pre-inserted in Phase 2a, so these are pure lookups.
        let p_address = spool_config
            .predicate_alloc
            .get_or_insert_parts(fluree::DB, db::ADDRESS);
        let p_time = spool_config
            .predicate_alloc
            .get_or_insert_parts(fluree::DB, db::TIME);
        let p_t = spool_config
            .predicate_alloc
            .get_or_insert_parts(fluree::DB, db::T);
        let p_size = spool_config
            .predicate_alloc
            .get_or_insert_parts(fluree::DB, db::SIZE);
        let p_asserts = spool_config
            .predicate_alloc
            .get_or_insert_parts(fluree::DB, db::ASSERTS);
        let p_retracts = spool_config
            .predicate_alloc
            .get_or_insert_parts(fluree::DB, db::RETRACTS);
        let p_previous = spool_config
            .predicate_alloc
            .get_or_insert_parts(fluree::DB, db::PREVIOUS);
        let p_import_source = spool_config
            .predicate_alloc
            .get_or_insert_parts(fluree::DB, db::IMPORT_SOURCE);
        // The ndjson producer discovers documents as it reads (a `@context`
        // switch opens a new one), and it has been joined by now, so its log
        // is complete.
        let observed_segments = match &**chunk_source {
            ChunkSource::Remote(producer) | ChunkSource::JsonLdStream(producer) => {
                producer.segments.lock().unwrap().clone()
            }
            _ => Vec::new(),
        };
        let manifest = doc_ids.manifest(&observed_segments);

        // txn-meta is always pre-seeded as dict_id=0 in the graph allocator
        // (via SharedDictAllocator::new_graph), so g_id = dict_id + 1 = 1.
        let g_id: fluree_db_core::GraphId = 1;

        // meta_chunk_idx = number of data chunks (next sequential index).
        let meta_chunk_idx = sorted_before_lists.len() + sort_write_handles.len();
        let vocab_dir = vocab_dir.clone();
        let spool_dir = spool_dir.clone();
        let meta_spool_config = Arc::clone(&spool_config);

        let parent_span = tracing::Span::current();
        Some(tokio::task::spawn_blocking(move || {
            let _guard = parent_span.enter();
            use fluree_db_binary_index::format::run_record::LIST_INDEX_NONE;
            use fluree_db_binary_index::RunRecord;
            use fluree_db_core::value_id::{ObjKey, ObjKind};
            use fluree_db_core::{DatatypeDictId, SubjectId};
            use fluree_db_indexer::run_index::{
                sort_remap_and_write_sorted_commit, ChunkStringDict, ChunkSubjectDict,
            };
            use fluree_vocab::namespaces;

            let mut meta_subjects = ChunkSubjectDict::new();
            let mut meta_strings = ChunkStringDict::new();
            let mut records: Vec<RunRecord> = Vec::with_capacity(commit_metas.len() * 8);

            let record = |s_id: u64,
                          p_id: u32,
                          o_kind: ObjKind,
                          o_key: ObjKey,
                          dt: DatatypeDictId,
                          t: u32| RunRecord {
                g_id,
                s_id: SubjectId::from_u64(s_id),
                p_id,
                dt: dt.as_u16(),
                o_kind: o_kind.as_u8(),
                op: 1, // assert
                o_key: o_key.as_u64(),
                t,
                lang_id: 0,
                i: LIST_INDEX_NONE,
            };

            for cm in &commit_metas {
                let commit_s = meta_subjects
                    .get_or_insert(namespaces::FLUREE_COMMIT, cm.commit_hash_hex.as_bytes());
                let t = cm.t as u32;

                let mut push =
                    |s_id: u64, p_id: u32, o_kind: ObjKind, o_key: ObjKey, dt: DatatypeDictId| {
                        records.push(record(s_id, p_id, o_kind, o_key, dt, t));
                    };

                // db:address — commit hash hex as LEX_ID string
                let addr_str_id = meta_strings.get_or_insert(cm.commit_hash_hex.as_bytes());
                push(
                    commit_s,
                    p_address,
                    ObjKind::LEX_ID,
                    ObjKey::encode_u32_id(addr_str_id),
                    DatatypeDictId::STRING,
                );

                // db:time — epoch_ms as LONG (pre-parsed at collection time)
                if let Some(epoch_ms) = cm.time_epoch_ms {
                    push(
                        commit_s,
                        p_time,
                        ObjKind::NUM_INT,
                        ObjKey::encode_i64(epoch_ms),
                        DatatypeDictId::LONG,
                    );
                }

                // db:t — INTEGER
                push(
                    commit_s,
                    p_t,
                    ObjKind::NUM_INT,
                    ObjKey::encode_i64(cm.t),
                    DatatypeDictId::INTEGER,
                );

                // db:size — LONG (blob bytes)
                push(
                    commit_s,
                    p_size,
                    ObjKind::NUM_INT,
                    ObjKey::encode_i64(cm.blob_bytes as i64),
                    DatatypeDictId::LONG,
                );

                // db:asserts — INTEGER
                push(
                    commit_s,
                    p_asserts,
                    ObjKind::NUM_INT,
                    ObjKey::encode_i64(cm.flake_count as i64),
                    DatatypeDictId::INTEGER,
                );

                // db:retracts — INTEGER (always 0 for fresh import)
                push(
                    commit_s,
                    p_retracts,
                    ObjKind::NUM_INT,
                    ObjKey::encode_i64(0),
                    DatatypeDictId::INTEGER,
                );

                // db:previous — REF_ID (only if this commit has a predecessor)
                if let Some(ref prev_hex) = cm.previous_commit_hex {
                    let prev_s =
                        meta_subjects.get_or_insert(namespaces::FLUREE_COMMIT, prev_hex.as_bytes());
                    push(
                        commit_s,
                        p_previous,
                        ObjKind::REF_ID,
                        ObjKey::encode_sid64(prev_s),
                        DatatypeDictId::ID,
                    );
                }
            }

            // Import manifest: one triple per source document, mapping the
            // blank-node scope every id from that document shares back to the
            // document itself. Without it a minted `_:fdb-d…` is unresolvable
            // — the scope is a hash, and nothing else in the ledger records
            // what was hashed.
            //
            // Stamped at the import's first commit: the manifest describes
            // the import as a whole, and that is the first commit of it any
            // reader of the ledger can see.
            let manifest_t = (base_t + 1) as u32;
            let manifest_count = manifest.len();
            for (scope_label, doc_key) in &manifest {
                let scope_s =
                    meta_subjects.get_or_insert(namespaces::BLANK_NODE, scope_label.as_bytes());
                let key_str_id = meta_strings.get_or_insert(doc_key.as_bytes());
                records.push(record(
                    scope_s,
                    p_import_source,
                    ObjKind::LEX_ID,
                    ObjKey::encode_u32_id(key_str_id),
                    DatatypeDictId::STRING,
                    manifest_t,
                ));
            }

            let meta_records_count = records.len();
            let commit_count = commit_metas.len();

            let subj_voc_path = vocab_dir.join(format!("chunk_{meta_chunk_idx:05}.subjects.voc"));
            let str_voc_path = vocab_dir.join(format!("chunk_{meta_chunk_idx:05}.strings.voc"));
            let commit_path = spool_dir.join(format!("commit_{meta_chunk_idx:05}.fsv2"));

            // Write empty language vocab for uniformity.
            let lang_voc_path = vocab_dir.join(format!("chunk_{meta_chunk_idx:05}.languages.voc"));
            let empty_lang = fluree_db_indexer::run_index::LanguageTagDict::new();
            let lang_bytes =
                fluree_db_indexer::run_index::run_file::serialize_lang_dict(&empty_lang);
            std::fs::write(&lang_voc_path, &lang_bytes)?;

            let meta_custom_datatype_iris =
                current_custom_datatype_iris(&meta_spool_config.datatype_alloc)?;
            let meta_otype_registry =
                fluree_db_core::OTypeRegistry::new(&meta_custom_datatype_iris);
            let meta_sorted_info = sort_remap_and_write_sorted_commit(
                records,
                Vec::new(),
                meta_subjects,
                meta_strings,
                &subj_voc_path,
                &str_voc_path,
                &commit_path,
                meta_chunk_idx,
                None, // no language tags
                None, // no types-map sidecar
                &meta_otype_registry,
            )?;

            tracing::info!(
                meta_chunk_idx,
                commit_count,
                manifest_count,
                meta_records_count,
                "txn-meta meta chunk built"
            );

            Ok::<_, std::io::Error>(meta_sorted_info)
        }))
    } else {
        None
    };

    // ---- Collect background sort/write results ----
    // Wait for all background sort_remap_and_write_sorted_commit tasks to complete.
    // Their .fsv2 and .voc files must exist before dictionary merge can begin.
    // The meta chunk build (above) runs concurrently with this await loop.
    let mut sorted_commit_infos: Vec<SortedCommitInfo> = sorted_before_lists;
    sorted_commit_infos.reserve(sort_write_handles.len() + 1);
    let collect_sorted_start = Instant::now();
    for handle in sort_write_handles {
        let await_start = Instant::now();
        let info = handle
            .await
            .map_err(|e| {
                ImportError::RunGeneration(TaskFailure::from(e).describe("sort/write task"))
            })?
            .map_err(ImportError::Io)?;
        tracing::info!(
            chunk = info.chunk_idx,
            record_count = info.record_count,
            await_elapsed_ms = await_start.elapsed().as_millis(),
            "collected sorted-commit write result"
        );
        sorted_commit_infos.push(info);
    }
    tracing::info!(
        chunks = sorted_commit_infos.len(),
        elapsed_ms = collect_sorted_start.elapsed().as_millis(),
        "all data-chunk sorted-commit writes collected"
    );

    // Await meta chunk (already running in background, likely finished by now).
    if let Some(handle) = meta_chunk_handle {
        let meta_sorted_info = handle
            .await
            .map_err(|e| {
                ImportError::RunGeneration(TaskFailure::from(e).describe("meta chunk task"))
            })?
            .map_err(ImportError::Io)?;
        sorted_commit_infos.push(meta_sorted_info);
    }

    // ---- Phase 3: Merge chunk dictionaries via k-way sorted merge ----
    //
    // Sorted .voc files were written alongside each commit (one per chunk).
    // Now k-way merge them to produce global forward dicts + mmap'd remap tables.
    // Memory: O(K) where K = number of chunks (no hash maps).
    config.emit_progress(ImportPhase::PreparingIndex {
        stage: "Merging dictionaries",
    });

    // Sort sorted_commit_infos by chunk_idx so downstream remap phase sees them in order.
    sorted_commit_infos.sort_by_key(|si| si.chunk_idx);

    let total_sorted_commit_records: u64 = sorted_commit_infos.iter().map(|s| s.record_count).sum();
    tracing::info!(
        chunks = sorted_commit_infos.len(),
        total_records = total_sorted_commit_records,
        "sorted commit files written"
    );

    tracing::info!(
        chunks = sorted_commit_infos.len(),
        "starting dictionary merge"
    );
    let merge_start = Instant::now();

    // Get namespace codes for IRI reconstruction (subjects.fwd needs full IRIs).
    //
    // Use Arc so Phase B parallel tasks can borrow without cloning the whole map.
    let namespace_codes: Arc<HashMap<u16, String>> =
        Arc::new(shared_alloc.lookup_codes(&published_codes));

    // Diagnostics: namespace explosion investigation.
    //
    // This is intentionally cheap (single pass over the ns_code→prefix map) and
    // only visible when logs are enabled (CLI --verbose).
    {
        let ns_total = namespace_codes.len();
        let mut dblp_pid_deep: usize = 0;
        let mut dblp_pid_shallow: usize = 0;
        let mut doi_deep: usize = 0;
        let mut samples: Vec<(u16, String)> = Vec::new();

        for (&code, prefix) in namespace_codes.iter() {
            if let Some(rest) = prefix.strip_prefix("https://dblp.org/pid/") {
                // Expecting either ".../pid/" (shallow) in coarse mode,
                // or ".../pid/<bucket>/" (deep) in legacy mode.
                if rest.is_empty() {
                    dblp_pid_shallow += 1;
                } else if rest.as_bytes().iter().filter(|&&b| b == b'/').count() >= 1 {
                    dblp_pid_deep += 1;
                    if samples.len() < 8 {
                        samples.push((code, prefix.clone()));
                    }
                } else {
                    dblp_pid_shallow += 1;
                }
            } else if let Some(rest) = prefix.strip_prefix("https://doi.org/") {
                // Deep DOI prefixes like https://doi.org/10.1007/... indicate over-splitting.
                if rest.as_bytes().iter().filter(|&&b| b == b'/').count() >= 2 {
                    doi_deep += 1;
                    if samples.len() < 8 {
                        samples.push((code, prefix.clone()));
                    }
                }
            }
        }

        tracing::info!(
            namespaces_total = ns_total,
            dblp_pid_shallow,
            dblp_pid_deep,
            doi_deep,
            sample_prefixes = ?samples,
            "namespace code table summary"
        );
    }

    let remap_dir = run_dir.join("remap");
    std::fs::create_dir_all(&remap_dir)?;

    // Build vocab file paths + chunk_ids from sorted_commit_infos (deterministic naming).
    let chunk_ids: Vec<usize> = sorted_commit_infos.iter().map(|si| si.chunk_idx).collect();
    let subject_vocab_paths: Vec<std::path::PathBuf> = sorted_commit_infos
        .iter()
        .map(|si| vocab_dir.join(format!("chunk_{:05}.subjects.voc", si.chunk_idx)))
        .collect();
    let string_vocab_paths: Vec<std::path::PathBuf> = sorted_commit_infos
        .iter()
        .map(|si| vocab_dir.join(format!("chunk_{:05}.strings.voc", si.chunk_idx)))
        .collect();
    let lang_vocab_paths: Vec<std::path::PathBuf> = sorted_commit_infos
        .iter()
        .map(|si| vocab_dir.join(format!("chunk_{:05}.languages.voc", si.chunk_idx)))
        .collect();

    use fluree_db_indexer::run_index::vocab_merge;

    // Phase B can use more CPU: subject, string, and language merges are independent.
    // Run them concurrently to better utilize cores while this phase is otherwise I/O-bound —
    // unless the FD budget can't cover the concurrent peak. Each merge holds
    // one reader per chunk, the subject/string merges additionally hold one
    // remap writer per chunk, plus a handful of output streams: ~5 descriptors
    // per chunk when all three run at once, ~2 per chunk serialized. This was
    // the import's first unbudgeted EMFILE site on multi-chunk imports at low
    // limits — before the index build even starts.
    let run_dir_path = run_dir.to_path_buf();
    let remap_dir_path = remap_dir.to_path_buf();

    let vocab_chunks = sorted_commit_infos.len();
    let vocab_concurrent_peak = 5 * vocab_chunks + 16;
    let vocab_serial_peak = 2 * vocab_chunks + 8;
    let fd_available = config.effective_fd_budget().available();
    let vocab_merge_serial = fd_available < vocab_concurrent_peak;
    if vocab_merge_serial {
        tracing::info!(
            chunks = vocab_chunks,
            fd_available,
            vocab_concurrent_peak,
            "serializing dictionary merges to fit fd budget"
        );
        // Warn against the KERNEL limit, not the plan: a deliberately
        // shrunken FLUREE_FD_BUDGET plan can serialize the merges while the
        // real limit still fits them comfortably.
        let kernel_headroom = fluree_db_core::fd_limit::nofile_limits().map_or(fd_available, |l| {
            fluree_db_core::fd_limit::FdBudget::from_soft(l.soft).available()
        });
        if kernel_headroom < vocab_serial_peak {
            tracing::warn!(
                chunks = vocab_chunks,
                kernel_headroom,
                vocab_serial_peak,
                "dictionary merge may exceed the open-file limit even serialized; \
                 raise the limit or import fewer/larger chunks"
            );
        }
    }

    /// Map a vocab-merge failure, upgrading descriptor exhaustion into the
    /// actionable open-file-limit error.
    fn vocab_merge_error(e: std::io::Error) -> ImportError {
        if fluree_db_core::fd_limit::is_fd_exhaustion(&e) {
            let soft = fluree_db_core::fd_limit::nofile_limits()
                .map_or_else(|| "unknown".to_string(), |l| l.soft.to_string());
            ImportError::FdLimit(format!(
                "{e} during dictionary merge; the process open-file limit (currently \
                 {soft}) is too low for this many import chunks — raise it \
                 (`ulimit -n <n>`, LimitNOFILE) or use fewer/larger chunks"
            ))
        } else {
            ImportError::Io(e)
        }
    }

    let subj_vocab_paths_for_task = subject_vocab_paths.clone();
    let chunk_ids_for_subj = chunk_ids.clone();
    let namespace_codes_for_subj = Arc::clone(&namespace_codes);
    let run_dir_for_subj = run_dir_path.clone();
    let remap_dir_for_subj = remap_dir_path.clone();
    // Over an existing ledger, its dictionaries name the terms they already
    // hold, and only the rest are numbered, written to `run_dir` as the
    // terms to add to them.
    let subject_seed = seed.map(|seed| {
        (
            Arc::clone(&seed.subject_tree),
            seed.base_root.subject_watermarks.clone(),
        )
    });
    let merge_parent_span = tracing::Span::current();
    let subj_span = merge_parent_span.clone();
    let subj_handle = tokio::task::spawn_blocking(move || {
        let _guard = subj_span.enter();
        match subject_seed {
            None => vocab_merge::merge_subject_vocabs(
                &subj_vocab_paths_for_task,
                &chunk_ids_for_subj,
                &remap_dir_for_subj,
                &run_dir_for_subj,
                namespace_codes_for_subj.as_ref(),
            )
            .map(|stats| (stats, None)),
            Some((tree, watermarks)) => {
                let mut lookup =
                    |keys: &[Vec<u8>]| tree.reverse_lookup_many(keys.iter().map(Vec::as_slice));
                vocab_merge::merge_subject_vocabs_seeded(
                    &subj_vocab_paths_for_task,
                    &chunk_ids_for_subj,
                    &remap_dir_for_subj,
                    &run_dir_for_subj.join(crate::graph_import::NEW_SUBJECTS_FILE),
                    &watermarks,
                    &mut lookup,
                )
                .map(|merged| {
                    let stats = vocab_merge::SubjectMergeStats {
                        total_unique: merged.total_unique,
                        needs_wide: merged.needs_wide,
                    };
                    (stats, Some(merged))
                })
            }
        }
    });
    // Serial mode: drain each merge before spawning the next, so only one
    // merge's per-chunk descriptors are live at a time.
    let (subj_stats_serial, subj_handle) = if vocab_merge_serial {
        let stats = subj_handle
            .await
            .map_err(|e| {
                ImportError::RunGeneration(TaskFailure::from(e).describe("subject vocab merge"))
            })?
            .map_err(vocab_merge_error)?;
        (Some(stats), None)
    } else {
        (None, Some(subj_handle))
    };

    let str_vocab_paths_for_task = string_vocab_paths.clone();
    let chunk_ids_for_str = chunk_ids.clone();
    let run_dir_for_str = run_dir_path.clone();
    let remap_dir_for_str = remap_dir_path.clone();
    let string_seed = seed.map(|seed| {
        (
            Arc::clone(&seed.string_tree),
            seed.base_root.string_watermark,
        )
    });
    let str_span = merge_parent_span.clone();
    let str_handle = tokio::task::spawn_blocking(move || {
        let _guard = str_span.enter();
        match string_seed {
            None => vocab_merge::merge_string_vocabs(
                &str_vocab_paths_for_task,
                &chunk_ids_for_str,
                &remap_dir_for_str,
                &run_dir_for_str,
            )
            .map(|stats| (stats, None)),
            Some((tree, watermark)) => {
                let mut lookup =
                    |keys: &[Vec<u8>]| tree.reverse_lookup_many(keys.iter().map(Vec::as_slice));
                vocab_merge::merge_string_vocabs_seeded(
                    &str_vocab_paths_for_task,
                    &chunk_ids_for_str,
                    &remap_dir_for_str,
                    &run_dir_for_str.join(crate::graph_import::NEW_STRINGS_FILE),
                    watermark,
                    &mut lookup,
                )
                .map(|merged| {
                    let stats = vocab_merge::StringMergeStats {
                        total_unique: merged.total_unique as u32,
                    };
                    (stats, Some(merged))
                })
            }
        }
    });
    let (str_stats_serial, str_handle) = if vocab_merge_serial {
        let stats = str_handle
            .await
            .map_err(|e| {
                ImportError::RunGeneration(TaskFailure::from(e).describe("string vocab merge"))
            })?
            .map_err(vocab_merge_error)?;
        (Some(stats), None)
    } else {
        (None, Some(str_handle))
    };

    let lang_vocab_paths_for_task = lang_vocab_paths.clone();
    let lang_base = seed.map(|seed| seed.base_dicts.languages.clone());
    let lang_span = merge_parent_span;
    let lang_handle = tokio::task::spawn_blocking(move || {
        let _guard = lang_span.enter();
        match lang_base {
            None => fluree_db_indexer::run_index::build_lang_remap_from_vocabs(
                &lang_vocab_paths_for_task,
            ),
            Some(base) => fluree_db_indexer::run_index::build_lang_remap_over(
                base,
                &lang_vocab_paths_for_task,
            ),
        }
    });

    let (subj_stats, seeded_subjects) = match (subj_stats_serial, subj_handle) {
        (Some(stats), _) => stats,
        (None, Some(handle)) => handle
            .await
            .map_err(|e| {
                ImportError::RunGeneration(TaskFailure::from(e).describe("subject vocab merge"))
            })?
            .map_err(vocab_merge_error)?,
        (None, None) => unreachable!("serial mode stores stats, concurrent mode stores handle"),
    };
    let (str_stats, seeded_strings) = match (str_stats_serial, str_handle) {
        (Some(stats), _) => stats,
        (None, Some(handle)) => handle
            .await
            .map_err(|e| {
                ImportError::RunGeneration(TaskFailure::from(e).describe("string vocab merge"))
            })?
            .map_err(vocab_merge_error)?,
        (None, None) => unreachable!("serial mode stores stats, concurrent mode stores handle"),
    };
    let (unified_lang_dict, lang_remaps) = lang_handle
        .await
        .map_err(|e| {
            ImportError::RunGeneration(TaskFailure::from(e).describe("language vocab merge"))
        })?
        .map_err(|e| ImportError::RunGeneration(format!("lang remap: {e}")))?;

    let total_unique_subjects = subj_stats.total_unique;
    let needs_wide = subj_stats.needs_wide;
    let next_string_id = str_stats.total_unique;

    tracing::info!(
        tags = unified_lang_dict.len(),
        chunks = lang_remaps.len(),
        "built unified language dict"
    );

    // Delete .voc files now that all merges (subject, string, language) are complete.
    let _ = std::fs::remove_dir_all(&vocab_dir);

    // Over an existing dictionary the remaps are not monotone, and the index
    // build's merges need every remapped chunk stream to stay sorted:
    // renumber each chunk's local ids by global order first.
    let (sorted_commit_infos, lang_remaps) = if seed.is_some() {
        let relocalize_start = Instant::now();
        let permits = Arc::new(tokio::sync::Semaphore::new(sort_write_permits));
        let mut handles = Vec::with_capacity(sorted_commit_infos.len());
        for (info, lang_remap) in sorted_commit_infos.into_iter().zip(lang_remaps) {
            let permit = Arc::clone(&permits)
                .acquire_owned()
                .await
                .expect("semaphore closed");
            let subject_remap = remap_dir.join(format!("subjects_{:05}.rmp", info.chunk_idx));
            let string_remap = remap_dir.join(format!("strings_{:05}.rmp", info.chunk_idx));
            let span = tracing::Span::current();
            handles.push(tokio::task::spawn_blocking(move || {
                let _guard = span.enter();
                let _permit = permit;
                fluree_db_indexer::run_index::relocalize_sorted_commit(
                    &info,
                    &subject_remap,
                    &string_remap,
                    &lang_remap,
                )
            }));
        }
        let mut infos = Vec::with_capacity(handles.len());
        let mut remaps = Vec::with_capacity(handles.len());
        for handle in handles {
            let (info, lang_remap) = handle
                .await
                .map_err(|e| {
                    ImportError::RunGeneration(TaskFailure::from(e).describe("relocalize task"))
                })?
                .map_err(ImportError::Io)?;
            infos.push(info);
            remaps.push(lang_remap);
        }
        tracing::info!(
            chunks = infos.len(),
            elapsed_ms = relocalize_start.elapsed().as_millis(),
            "relocalized sorted commits to the existing dictionary's order"
        );
        (infos, remaps)
    } else {
        (sorted_commit_infos, lang_remaps)
    };

    tracing::info!(
        unique_subjects = total_unique_subjects,
        unique_strings = next_string_id,
        needs_wide,
        elapsed_ms = merge_start.elapsed().as_millis(),
        "dictionary merge + persistence complete"
    );

    // Unwrap the spool_config Arc (parse workers are done, only this thread holds it).
    let spool_config = Arc::try_unwrap(spool_config).unwrap_or_else(|_| {
        panic!("spool_config Arc still shared after all parse workers completed")
    });

    // Write predicates.json (JSON array of IRI strings, indexed by predicate ID).
    {
        let pred_alloc = &spool_config.predicate_alloc;
        let pred_count = pred_alloc.len();
        let preds: Vec<String> = (0..pred_count)
            .map(|id| pred_alloc.resolve(id).unwrap_or_default())
            .collect();
        std::fs::write(
            run_dir.join("predicates.json"),
            serde_json::to_vec(&preds).map_err(|e| {
                ImportError::Io(std::io::Error::new(std::io::ErrorKind::InvalidData, e))
            })?,
        )?;
    }

    // Write graphs.dict and datatypes.dict (FRD1 binary format).
    {
        use fluree_db_indexer::run_index::dict_io::write_predicate_dict;
        let graphs_dict = spool_config.graph_alloc.to_predicate_dict();
        write_predicate_dict(&run_dir.join("graphs.dict"), &graphs_dict)?;
        let datatypes_dict = spool_config.datatype_alloc.to_predicate_dict();
        write_predicate_dict(&run_dir.join("datatypes.dict"), &datatypes_dict)?;
    }

    // User-defined named graphs to build index segments for. Allocator
    // convention is `graph dict_id + 1 = g_id`; the graph allocator is always
    // seeded with txn-meta (g_id 1) and config (g_id 2), so user graphs occupy
    // g_ids `FIRST_USER_GRAPH_ID..=graph_count` (g_id 3+). This is EMPTY for
    // single-graph imports (graph_count == 2), so the named-graph build loop is
    // skipped entirely and the optimized default-graph path pays nothing. g_id 1
    // (txn-meta) is built separately; g_id 2 (config) is not populated by bulk
    // RDF import.
    // An import into one graph of an existing ledger builds that graph as
    // its primary pass instead (see `build_and_upload`).
    let v3_named_g_ids: Vec<fluree_db_core::GraphId> = if seed.is_some() {
        Vec::new()
    } else {
        let graph_count = spool_config.graph_alloc.len();
        (fluree_db_core::graph_registry::FIRST_USER_GRAPH_ID..=graph_count)
            .map(|g| g as fluree_db_core::GraphId)
            .collect()
    };

    // Persist namespaces.json from shared allocator.
    persist_namespaces(namespace_codes.as_ref(), run_dir)?;

    // Persist numbig arenas from shared pool (per-graph subdirectories).
    {
        let numbig_arenas = Arc::try_unwrap(spool_config.numbig_pool)
            .unwrap_or_else(|_| panic!("numbig_pool still shared after import"))
            .into_arenas();
        if !numbig_arenas.is_empty() {
            let mut total_predicates = 0usize;
            let mut total_entries = 0usize;
            for (&g_id, per_pred) in &numbig_arenas {
                if per_pred.is_empty() {
                    continue;
                }
                let nb_dir = run_dir.join(format!("g_{g_id}")).join("numbig");
                std::fs::create_dir_all(&nb_dir)?;
                for (&p_id, arena) in per_pred {
                    fluree_db_binary_index::arena::numbig::write_numbig_arena(
                        &nb_dir.join(format!("p_{p_id}.nba")),
                        arena,
                    )?;
                    total_predicates += 1;
                    total_entries += arena.len();
                }
            }
            if total_predicates > 0 {
                tracing::info!(
                    graphs = numbig_arenas.len(),
                    predicates = total_predicates,
                    total_entries,
                    "numbig arenas persisted"
                );
            }
        }
    }

    // Persist vector arenas from shared pool (per-graph subdirectories).
    {
        let vector_arenas = Arc::try_unwrap(spool_config.vector_pool)
            .unwrap_or_else(|_| panic!("vector_pool still shared after import"))
            .into_arenas();
        if !vector_arenas.is_empty() {
            let mut total_predicates = 0usize;
            let mut total_vectors = 0usize;
            for (&g_id, per_pred) in &vector_arenas {
                if per_pred.is_empty() {
                    continue;
                }
                let vec_dir = run_dir.join(format!("g_{g_id}")).join("vectors");
                std::fs::create_dir_all(&vec_dir)?;
                for (&p_id, arena) in per_pred {
                    if arena.is_empty() {
                        continue;
                    }
                    let shard_paths = fluree_db_binary_index::arena::vector::write_vector_shards(
                        &vec_dir, p_id, arena,
                    )?;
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
                    )?;
                    total_predicates += 1;
                    total_vectors += arena.len() as usize;
                }
            }
            if total_predicates > 0 {
                tracing::info!(
                    graphs = vector_arenas.len(),
                    predicates = total_predicates,
                    total_vectors,
                    "vector arenas persisted"
                );
            }
        }
    }

    tracing::info!(
        subjects = total_unique_subjects,
        predicates = spool_config.predicate_alloc.len(),
        strings = next_string_id,
        "all dictionaries persisted"
    );

    // rdf_type_p_id was pre-inserted before Phase A (used for types-map sidecar +
    // SPOT merge class stats tracking).

    // In a fresh import, all ops are assertions (no retractions).
    let total_asserts = state.cumulative_flakes;
    let total_retracts = 0u64;

    // p_width/dt_width are fixed in the current format.
    // Keep the values as zero sentinels for the ChunkImportResult struct.
    let p_width: u8 = 0;
    let dt_width: u8 = 0;

    let seeded_dicts = match (seeded_subjects, seeded_strings) {
        (Some(subjects), Some(strings)) => {
            let all = |alloc: &SharedDictAllocator| -> Vec<String> {
                (0..alloc.len())
                    .map(|id| alloc.resolve(id).unwrap_or_default())
                    .collect()
            };
            Some(crate::graph_import::SeededDicts {
                new_subjects: subjects.new_subjects,
                subject_watermarks: subjects.watermarks,
                needs_wide: subjects.needs_wide,
                new_strings: strings.new_strings,
                string_watermark: strings.watermark,
                predicate_iris: all(&spool_config.predicate_alloc),
                datatype_iris: all(&spool_config.datatype_alloc),
                graph_iris: all(&spool_config.graph_alloc),
            })
        }
        _ => None,
    };

    Ok(ChunkImportResult {
        final_t: state.t,
        cumulative_flakes: state.cumulative_flakes,
        commit_head_id,
        // Phase B parallel tasks borrow `namespace_codes` via Arc. By this point
        // they are complete, so we should be able to unwrap without cloning.
        namespace_codes: Arc::try_unwrap(namespace_codes).unwrap_or_else(|arc| (*arc).clone()),
        total_commit_size,
        total_asserts,
        total_retracts,
        prefix_map: state.prefix_map,
        sorted_commit_infos,
        unified_lang_dict,
        lang_remaps,
        p_width,
        dt_width,
        rdf_type_p_id,
        named_g_ids: v3_named_g_ids,
        // Forwarder thread joined above, so this reflects any preflight coarsening.
        ns_split_mode: shared_alloc.split_mode(),
        // Every parse worker has finished its `SpoolContext` by now, so this
        // read sees every chunk's contribution.
        saw_list_meta: spool_config
            .saw_list_meta
            .load(std::sync::atomic::Ordering::Relaxed),
        seeded_dicts,
    })
}

// ============================================================================
// Phase 3-6: Build indexes, upload to CAS, write V4 root, publish
// ============================================================================

struct IndexUploadResult {
    root_id: fluree_db_core::ContentId,
    index_t: i64,
    summary: Option<ImportSummary>,
    /// Sticky bit: at least one annotation predicate landed in the
    /// imported dataset. Surfaced as `ImportResult.has_annotations`.
    has_annotations: bool,
    /// Duplicate input statements collapsed out of the index (chunk-level
    /// dedup + cross-chunk merge dedup). The commit blobs keep the raw ops.
    duplicates_removed: u64,
}

/// Decimal-encoding policy for a fresh bulk import. Like a full reindex, a new
/// import adopts the inline-decimal (v3) format. This is the single source for
/// BOTH the spool object resolution ([`SpoolConfig::decimal_encoding`]) and the
/// written root version — they must agree or decimal identity would split.
const IMPORT_DECIMAL_ENCODING: fluree_db_core::DecimalEncoding =
    fluree_db_core::DecimalEncoding::InlineWhenFits;

#[allow(clippy::too_many_arguments)]
async fn build_and_upload<S>(
    storage: &S,
    _nameservice: &dyn crate::NameServicePublisher,
    alias: &str,
    namespace: &StorageNamespace,
    input: IndexBuildInput<'_>,
    config: &ImportConfig,
    total_commit_size: u64,
    total_asserts: u64,
    total_retracts: u64,
    seed: Option<&crate::graph_import::GraphImportSeed>,
) -> std::result::Result<IndexUploadResult, ImportError>
where
    S: Storage + Clone + Send + Sync + 'static,
{
    use fluree_db_binary_index::RunSortOrder;
    use fluree_db_indexer::upload_dicts_from_disk;

    // ---- Import index build + dictionary upload ----
    //
    // Pipeline overlap:
    //   - Start dictionary upload (CoW tree building + CAS writes)
    //   - Remap sorted-commit artifacts to per-order runs
    //   - Merge those runs into FLI3/FBR3 artifacts
    //   - Upload index segments to CAS
    //   - Wait for dictionary upload to finish (may already be done)
    let secondary_orders = RunSortOrder::secondary_orders();

    tracing::info!(
        secondary_orders = ?secondary_orders.iter().map(|o| o.dir_name()).collect::<Vec<_>>(),
        sorted_commits = input.sorted_commit_infos.len(),
        run_dir = %input.run_dir.display(),
        index_dir = %input.index_dir.display(),
        "starting import index build + dictionary upload"
    );
    config.emit_progress(ImportPhase::PreparingIndex {
        stage: "Generating per-order runs",
    });

    // Write the authoritative unified language dict to languages.dict so
    // upload_dicts_from_disk can include it. This dict was built from per-chunk
    // lang vocab files — all indexes use these global lang_ids.
    {
        let lang_dict_path = input.run_dir.join("languages.dict");
        fluree_db_indexer::run_index::dict_io::write_language_dict(
            &lang_dict_path,
            &input.unified_lang_dict,
        )?;
        tracing::info!(
            tags = input.unified_lang_dict.len(),
            path = %lang_dict_path.display(),
            "wrote authoritative unified language dict"
        );
    }

    // Shared content store for dict upload, index upload, and other CAS
    // operations. An existing ledger's also reads the artifacts it inherits.
    let content_store: std::sync::Arc<dyn fluree_db_core::ContentStore> = match seed {
        Some(seed) => Arc::clone(&seed.content_store),
        None => std::sync::Arc::new(fluree_db_core::storage::content_store_for(
            storage.clone(),
            namespace,
        )),
    };

    // Start dict upload (reads flat files from run_dir, builds CoW trees, uploads to CAS).
    // This runs concurrently with the index builds below. An existing
    // ledger's dictionaries grow once the graph is built instead.
    let dict_upload_handle = seed.is_none().then(|| {
        let content_store = content_store.clone();
        let run_dir = input.run_dir.to_path_buf();
        let namespace_codes = input.namespace_codes.clone();
        tokio::spawn(async move {
            upload_dicts_from_disk(content_store.as_ref(), &run_dir, &namespace_codes, true).await
        })
    });

    let remap_counter = std::sync::Arc::new(std::sync::atomic::AtomicU64::new(0));
    let build_counter = std::sync::Arc::new(std::sync::atomic::AtomicU64::new(0));
    let stage_marker = std::sync::Arc::new(std::sync::atomic::AtomicU8::new(
        fluree_db_indexer::BUILD_STAGE_REMAP,
    ));

    // ---- V3 (FLI3/FIR6) index build ----
    //
    // Only V3 format is supported. Builds FLI3 columnar leaves, FBR3 branches,
    // assembles an FIR6 root, and returns early.
    {
        let lang_remaps = input.lang_remaps;
        // V3 path: remap → V2 run files → k-way merge → FLI3/FBR3 for all 4 orders.
        let v3_index_dir = input.index_dir.to_path_buf();
        let v3_run_dir = input.run_dir.to_path_buf();
        let v3_leaflet_target_rows = config.leaflet_rows;
        let v3_leaf_target_rows = config.leaf_rows;
        let v3_run_budget = config.effective_run_budget_mb() * 1024 * 1024;
        let v3_worker_count = config.effective_heavy_workers();
        let v3_sorted_commit_infos = input.sorted_commit_infos;
        let chunk_duplicates_removed: u64 = v3_sorted_commit_infos
            .iter()
            .map(|info| info.duplicates_removed)
            .sum();
        let v3_lang_remaps: Vec<Vec<u16>> = lang_remaps.clone();
        let v3_remap_counter = remap_counter.clone();
        let v3_build_counter = build_counter.clone();
        let v3_stage_marker = stage_marker.clone();
        // Place each user named graph: a large one keeps its own tree (its own
        // per-graph pass), the rest share the pooled tree (one pass for all).
        let (v3_dedicated_g_ids, v3_named_g_ids) =
            fluree_db_indexer::run_index::build::graph_scope::place_named_graphs(
                &fluree_db_indexer::run_index::build::graph_scope::PlacementPolicy::automatic(),
                &input.named_g_ids,
                &v3_sorted_commit_infos,
            );
        let pooled_g_ids = v3_named_g_ids.clone();
        // The graph the main pass builds: the default graph, or the one graph
        // an import into an existing ledger fills. Only a fresh ledger's
        // txn-meta is built here; an existing one's is merged into its index.
        let v3_primary_g_id = seed.map_or(0, |seed| seed.g_id);
        let v3_base_terms = seed.and_then(|seed| seed.base_terms.clone());
        let v3_base_term_watermarks = seed
            .and_then(|seed| seed.base_root.term_dict.as_ref())
            .map(|terms| terms.watermarks.clone())
            .unwrap_or_default();
        let v3_build_txn_meta = seed.is_none();
        let commits: Vec<fluree_db_indexer::CommitInput> = v3_sorted_commit_infos
            .iter()
            .enumerate()
            .map(|(i, info)| {
                let remap_dir = v3_run_dir.join("remap");
                fluree_db_indexer::CommitInput {
                    commit_path: info.path.clone(),
                    record_count: info.record_count,
                    subject_remap_path: remap_dir.join(format!("subjects_{i:05}.rmp")),
                    string_remap_path: remap_dir.join(format!("strings_{i:05}.rmp")),
                    lang_remap: v3_lang_remaps.get(i).cloned().unwrap_or_default(),
                    types_map_path: info.types_map_path.clone(),
                    term_table: info.term_table.clone(),
                }
            })
            .collect();
        if let Some(seed) = seed {
            seed.refuse_terms_without_links(commits.iter().any(|c| c.term_table.is_some()))?;
        }
        // The meta chunk is always the last chunk when present.
        let txn_meta_commit = commits.last().cloned();

        config.emit_progress(ImportPhase::PreparingIndex {
            stage: "Generating per-order runs",
        });

        // ID-based property and class stats, collected while generating runs.
        // Always: a ledger published without them would have no class union,
        // and a class-scoped view policy would cover only `@id` and `rdf:type`.
        let disable_import_ref_target_stats = env_flag("FLUREE_IMPORT_DISABLE_REF_TARGET_STATS");
        let v3_rdf_type_p_id = input.rdf_type_p_id;

        if disable_import_ref_target_stats {
            tracing::warn!(
            "ref-target class stats disabled for import via FLUREE_IMPORT_DISABLE_REF_TARGET_STATS"
        );
        }

        // Type alias for the aggregate stats output from finalize_with_aggregate_properties.
        // (IdStatsResult, agg_props, class_counts, class_properties, class_ref_targets)
        type StatsOutput = (
            fluree_db_indexer::stats::IdStatsResult,
            Vec<fluree_db_core::GraphPropertyStatEntry>,
            Vec<(fluree_db_core::GraphId, u64, u64)>,
            std::collections::HashMap<
                (fluree_db_core::GraphId, u64),
                std::collections::HashSet<u32>,
            >,
            std::collections::HashMap<
                (fluree_db_core::GraphId, u64),
                std::collections::HashMap<u32, std::collections::HashMap<u64, i64>>,
            >,
        );
        type BuildStatsOutput = (
            StatsOutput,
            Option<fluree_db_indexer::stats::SpotClassStats>,
            Vec<fluree_db_indexer::stats::EncodedSegment>,
        );

        let segment_target_entries = config.stats_compaction.segment_target_entries;
        let mut v3_handle = tokio::task::spawn_blocking(
            move || -> std::result::Result<
                (
                    _,
                    Option<BuildStatsOutput>,
                    std::sync::Arc<std::sync::Mutex<fluree_db_binary_index::dict::TermDictBuilder>>,
                ),
                ImportError,
            > {
                let mut stats_hook = Some({
                    let mut hook = fluree_db_indexer::stats::IdStatsHook::new();
                    hook.set_rdf_type_p_id(v3_rdf_type_p_id);
                    if disable_import_ref_target_stats {
                        hook.set_track_ref_targets(false);
                    }
                    hook
                });

                // Build V3 indexes for:
                // - g_id=0 (default graph) across all chunks
                // - g_id=1 (txn-meta) from the dedicated meta chunk
                //
                // The meta chunk is appended as the final "chunk" during import so that
                // `ledger#txn-meta` queries work immediately after import without re-reading
                // commit blobs. We build g_id=1 separately to avoid a full second pass.
                let v3_runs_g0 = v3_run_dir.join(format!("v3_runs_g{v3_primary_g_id}"));
                let v3_runs_g1 = v3_run_dir.join("v3_runs_g1");

                // One FD budget for every graph's build in this import: the
                // builds are sequential and plan against the same process
                // limit (post best-effort raise at startup/preflight).
                let fd_budget = fluree_db_core::fd_limit::FdBudget::detect();

                // Build-wide triple-term interner shared by every graph's build.
                // Over an existing ledger it continues the ledger's dictionary:
                // a term the ledger holds keeps its handle, found before the
                // build so the build's lookups are all hits.
                let mut builder =
                    fluree_db_binary_index::dict::TermDictBuilder::above_watermarks(
                        &v3_base_term_watermarks,
                    );
                if let Some(base) = &v3_base_terms {
                    fluree_db_indexer::intern_term_tables_over(&commits, base, &mut builder)
                        .map_err(|e| index_build_error(&e))?;
                }
                let term_builder = std::sync::Arc::new(std::sync::Mutex::new(builder));
                let cfg_g0 = fluree_db_indexer::BuildConfig {
                    run_dir: v3_runs_g0,
                    index_dir: v3_index_dir.clone(),
                    g_id: v3_primary_g_id,
                    leaflet_target_rows: v3_leaflet_target_rows,
                    leaf_target_rows: v3_leaf_target_rows,
                    zstd_level: 1,
                    run_budget_bytes: v3_run_budget,
                    worker_count: v3_worker_count,
                    fd_budget,
                    remap_progress: Some(v3_remap_counter),
                    build_progress: Some(v3_build_counter),
                    stage_marker: Some(v3_stage_marker),
                    term_builder: Some(std::sync::Arc::clone(&term_builder)),
                    history_drop: None,
                    pool: None,
                };
                std::fs::create_dir_all(&cfg_g0.run_dir).map_err(|e| index_build_error(&e))?;

                let (g0_result, mut spot_class_stats) =
                    fluree_db_indexer::build_indexes_from_commits(
                        &commits,
                        &cfg_g0,
                        stats_hook.as_mut(),
                    )
                    .map_err(|e| index_build_error(&e))?;

                // Meta chunk is always the last chunk when present. We build
                // it BEFORE stats finalize and share the IdStatsHook so the
                // g_id=1 records contribute to graph_flakes (otherwise the
                // per-graph stats entry for txn-meta is missing entirely).
                let g1_result = if let Some(meta_commit) =
                    commits.last().filter(|_| v3_build_txn_meta)
                {
                    let cfg_g1 = fluree_db_indexer::BuildConfig {
                        run_dir: v3_runs_g1,
                        index_dir: v3_index_dir.clone(),
                        g_id: 1,
                        leaflet_target_rows: v3_leaflet_target_rows,
                        leaf_target_rows: v3_leaf_target_rows,
                        zstd_level: 1,
                        run_budget_bytes: v3_run_budget,
                        worker_count: 1,
                        fd_budget,
                        remap_progress: None,
                        build_progress: None,
                        stage_marker: None,
                        term_builder: Some(std::sync::Arc::clone(&term_builder)),
                        history_drop: None,
                        pool: None,
                    };
                    std::fs::create_dir_all(&cfg_g1.run_dir).map_err(|e| index_build_error(&e))?;

                    Some(
                        fluree_db_indexer::build_indexes_from_commits(
                            std::slice::from_ref(meta_commit),
                            &cfg_g1,
                            stats_hook.as_mut(),
                        )
                        .map_err(|e| index_build_error(&e))?,
                    )
                } else {
                    None
                };

                // Every user-defined named graph (g_id >= FIRST_USER_GRAPH_ID)
                // goes into the pooled tree, built in one pass over the commit
                // blobs: its rows keep their graphs, so the SPOT stream comes
                // out in GSPO order and the other orders carry the graph last.
                // Empty for single-graph imports — zero cost on that hot path.
                // Done before stats finalize so named-graph flakes contribute
                // to the shared IdStatsHook (per-graph stats).
                let mut v3_named_results: Vec<fluree_db_indexer::BuildResult> = Vec::new();
                // Large named graphs: a separate pass over the commit blobs per
                // graph, filtered to its g_id, mirroring the g_id=1 build.
                for &ng_id in &v3_dedicated_g_ids {
                    let cfg_ng = fluree_db_indexer::BuildConfig {
                        run_dir: v3_run_dir.join(format!("v3_runs_g{ng_id}")),
                        index_dir: v3_index_dir.clone(),
                        g_id: ng_id,
                        pool: None,
                        leaflet_target_rows: v3_leaflet_target_rows,
                        leaf_target_rows: v3_leaf_target_rows,
                        zstd_level: 1,
                        run_budget_bytes: v3_run_budget,
                        worker_count: 1,
                        fd_budget,
                        remap_progress: None,
                        build_progress: None,
                        stage_marker: None,
                        term_builder: Some(std::sync::Arc::clone(&term_builder)),
                        history_drop: None,
                    };
                    std::fs::create_dir_all(&cfg_ng.run_dir).map_err(|e| index_build_error(&e))?;
                    let (ng_result, ng_spot) = fluree_db_indexer::build_indexes_from_commits(
                        &commits,
                        &cfg_ng,
                        stats_hook.as_mut(),
                    )
                    .map_err(|e| index_build_error(&e))?;
                    if let Some(ng) = ng_spot {
                        match &mut spot_class_stats {
                            Some(acc) => acc.merge(ng),
                            slot => *slot = Some(ng),
                        }
                    }
                    v3_named_results.push(ng_result);
                }
                if !v3_named_g_ids.is_empty() {
                    let cfg_pool = fluree_db_indexer::BuildConfig {
                        run_dir: v3_run_dir.join("v3_runs_pool"),
                        index_dir: v3_index_dir.clone(),
                        g_id: 0,
                        pool: Some(std::sync::Arc::new(
                            fluree_db_indexer::run_index::build::graph_scope::PoolGraphs::new(
                                v3_named_g_ids.iter().copied(),
                            ),
                        )),
                        leaflet_target_rows: v3_leaflet_target_rows,
                        leaf_target_rows:
                            fluree_db_indexer::run_index::build::graph_scope::pooled_leaf_rows(
                                v3_leaflet_target_rows,
                            ),
                        zstd_level: 1,
                        run_budget_bytes: v3_run_budget,
                        worker_count: v3_worker_count,
                        fd_budget,
                        remap_progress: None,
                        build_progress: None,
                        stage_marker: None,
                        term_builder: Some(std::sync::Arc::clone(&term_builder)),
                        history_drop: None,
                    };
                    std::fs::create_dir_all(&cfg_pool.run_dir).map_err(|e| index_build_error(&e))?;

                    // Per-class SPOT stats are keyed by `(g_id, class_sid)` over
                    // one global id space, and the pool's graphs are disjoint
                    // from the default graph's, so the merge is a key-wise union.
                    let (pool_result, pool_spot) = fluree_db_indexer::build_indexes_from_commits(
                        &commits,
                        &cfg_pool,
                        stats_hook.as_mut(),
                    )
                    .map_err(|e| index_build_error(&e))?;
                    if let Some(ng) = pool_spot {
                        match &mut spot_class_stats {
                            Some(acc) => acc.merge(ng),
                            slot => *slot = Some(ng),
                        }
                    }
                    v3_named_results.push(pool_result);
                }

                let stats_output = match stats_hook {
                    Some(h) => {
                        let stats_finalize_start = Instant::now();
                        tracing::info!("finalizing import id stats");
                        let mut output = h.finalize_with_aggregate_properties();
                        // The statistics store's base segments, encoded here
                        // so the HLL registers are freed where finalize
                        // always freed them: only the compressed segments
                        // stay for the upload.
                        let registers = std::mem::take(&mut output.0.registers);
                        let segments = fluree_db_indexer::stats::encode_stats_segments(
                            &output.0.graphs,
                            &registers,
                            segment_target_entries,
                        )
                        .map_err(|e| ImportError::IndexBuild(e.to_string()))?;
                        drop(registers);
                        tracing::info!(
                            elapsed_ms = stats_finalize_start.elapsed().as_millis(),
                            stats_segments = segments.len(),
                            "finalized import id stats"
                        );
                        Some((output, spot_class_stats, segments))
                    }
                    None => None,
                };

                // Merge g_id=0 and g_id=1 results for upload/root assembly.
                let mut order_results = g0_result.order_results;
                let mut total_rows = g0_result.total_rows;
                let mut total_remapped = g0_result.total_remapped;
                let mut remap_elapsed = g0_result.remap_elapsed;
                let mut build_elapsed = g0_result.build_elapsed;
                let mut duplicates_removed = g0_result.duplicates_removed;

                // g1 (txn-meta) is a system graph; its per-class SPOT stats are
                // intentionally not merged into the user-facing class stats.
                if let Some((g1, _)) = g1_result {
                    total_rows += g1.total_rows;
                    total_remapped += g1.total_remapped;
                    remap_elapsed += g1.remap_elapsed;
                    build_elapsed += g1.build_elapsed;
                    duplicates_removed += g1.duplicates_removed;

                    for (order, g1_order) in g1.order_results {
                        if let Some((_, existing)) =
                            order_results.iter_mut().find(|(o, _)| *o == order)
                        {
                            existing.graphs.extend(g1_order.graphs);
                            existing.total_rows += g1_order.total_rows;
                        } else {
                            order_results.push((order, g1_order));
                        }
                    }
                }

                // Merge each user-defined named graph's results (same pattern).
                for ng in v3_named_results {
                    total_rows += ng.total_rows;
                    total_remapped += ng.total_remapped;
                    remap_elapsed += ng.remap_elapsed;
                    build_elapsed += ng.build_elapsed;
                    duplicates_removed += ng.duplicates_removed;

                    for (order, ng_order) in ng.order_results {
                        if let Some((_, existing)) =
                            order_results.iter_mut().find(|(o, _)| *o == order)
                        {
                            existing.graphs.extend(ng_order.graphs);
                            existing.total_rows += ng_order.total_rows;
                        } else {
                            order_results.push((order, ng_order));
                        }
                    }
                }

                let result = fluree_db_indexer::BuildResult {
                    order_results,
                    total_rows,
                    total_remapped,
                    remap_elapsed,
                    build_elapsed,
                    duplicates_removed,
                };

                tracing::info!(
                    total_rows = result.total_rows,
                    total_remapped = result.total_remapped,
                    remap_elapsed = ?result.remap_elapsed,
                    build_elapsed = ?result.build_elapsed,
                    orders = result.order_results.len(),
                    "V3 index build complete"
                );

                Ok((result, stats_output, term_builder))
            },
        );

        // Chunk-level dedup already shrank the sorted commits the remap and
        // build phases consume; cross-chunk merge dedup self-corrects because
        // the pumps advance progress by consumed (pre-collapse) records.
        let deduped_flakes = input.cumulative_flakes - chunk_duplicates_removed;
        let remap_total_flakes = deduped_flakes;
        let build_total_flakes = deduped_flakes * 4;

        let emit_index_progress =
            |stage: u8, current_stage: &mut u8, stage_start: &mut std::time::Instant| {
                if stage != *current_stage {
                    *current_stage = stage;
                    *stage_start = std::time::Instant::now();
                }

                if stage == fluree_db_indexer::BUILD_STAGE_LINK_RUNS {
                    config.emit_progress(ImportPhase::PreparingIndex {
                        stage: "Linking secondary runs",
                    });
                    return;
                }

                if stage == fluree_db_indexer::BUILD_STAGE_MERGE {
                    config.emit_progress(ImportPhase::Indexing {
                        stage: "Building indexes",
                        processed_flakes: build_counter.load(std::sync::atomic::Ordering::Relaxed),
                        total_flakes: build_total_flakes,
                        stage_elapsed_secs: stage_start.elapsed().as_secs_f64(),
                    });
                    return;
                }

                let remapped = remap_counter.load(std::sync::atomic::Ordering::Relaxed);
                if remapped >= remap_total_flakes {
                    config.emit_progress(ImportPhase::PreparingIndex {
                        stage: "Finalizing run files",
                    });
                } else {
                    config.emit_progress(ImportPhase::Indexing {
                        stage: "Generating per-order runs",
                        processed_flakes: remapped,
                        total_flakes: remap_total_flakes,
                        stage_elapsed_secs: stage_start.elapsed().as_secs_f64(),
                    });
                }
            };

        // Poll the build counters periodically so the CLI progress bar tracks the
        // actual import subphase while the work runs on a blocking thread.
        let index_start = std::time::Instant::now();
        let mut current_stage = fluree_db_indexer::BUILD_STAGE_REMAP;
        let mut stage_start = index_start;
        let (v3_result, stats_output, term_dict_builder) = loop {
            tokio::select! {
                result = &mut v3_handle => {
                    let stage = stage_marker.load(std::sync::atomic::Ordering::Relaxed);
                    emit_index_progress(stage, &mut current_stage, &mut stage_start);
                    break result
                        .map_err(|e| ImportError::IndexBuild(TaskFailure::from(e).describe("build task")))??;
                }
                () = tokio::time::sleep(std::time::Duration::from_millis(250)) => {
                    let stage = stage_marker.load(std::sync::atomic::Ordering::Relaxed);
                    emit_index_progress(stage, &mut current_stage, &mut stage_start);
                }
            }
        };

        if let Some(seed) = seed {
            let (new_terms, term_watermarks) = {
                let builder = term_dict_builder
                    .lock()
                    .map_err(|_| ImportError::IndexBuild("term dictionary lock poisoned".into()))?;
                (builder.new_term_entries(), builder.watermarks())
            };
            config.emit_progress(ImportPhase::PreparingIndex {
                stage: "Merging into the ledger's index",
            });
            let dicts = input.seeded_dicts.ok_or_else(|| {
                ImportError::IndexBuild("a graph import left no dictionary growth".into())
            })?;
            let txn_meta = txn_meta_commit.ok_or_else(|| {
                ImportError::IndexBuild("a graph import wrote no commit metadata".into())
            })?;
            let mut language_tags: Vec<(u16, String)> = input
                .unified_lang_dict
                .iter()
                .map(|(id, tag)| (id, tag.to_string()))
                .collect();
            language_tags.sort_unstable_by_key(|(id, _)| *id);
            let (stats, stats_segments) = match stats_output {
                Some(((id_stats, ..), class_stats, segments)) => {
                    (Some((id_stats, class_stats)), segments)
                }
                None => (None, Vec::new()),
            };
            let spliced = crate::graph_import::splice_graph_into_index(
                seed,
                crate::graph_import::GraphBuild {
                    ledger_id: alias,
                    run_dir: input.run_dir,
                    build: &v3_result,
                    stats_segments,
                    stats,
                    dicts,
                    new_terms,
                    term_watermarks,
                    namespace_codes: input.namespace_codes,
                    language_tags: language_tags.into_iter().map(|(_, tag)| tag).collect(),
                    txn_meta,
                    final_t: input.final_t,
                    total_commit_size,
                    total_asserts,
                    saw_list_meta: input.saw_list_meta,
                    stats_compaction: config.stats_compaction,
                },
            )
            .await?;
            return Ok(IndexUploadResult {
                root_id: spliced.root_id,
                index_t: spliced.index_t,
                summary: None,
                has_annotations: spliced.has_annotations,
                duplicates_removed: chunk_duplicates_removed + v3_result.duplicates_removed,
            });
        }

        // Persist the triple-term dictionary the build interned, if any.
        let term_dict_refs = {
            let builder =
                std::mem::take(&mut *term_dict_builder.lock().map_err(|_| {
                    ImportError::IndexBuild("term dictionary lock poisoned".into())
                })?);
            if builder.is_empty() {
                None
            } else {
                let term_count = builder.len();
                let started = Instant::now();
                let refs = builder
                    .upload(content_store.as_ref())
                    .await
                    .map_err(|e| ImportError::Upload(format!("triple-term dictionary: {e}")))?;
                tracing::info!(
                    term_count,
                    predicates = refs.forward_packs.len(),
                    elapsed_ms = started.elapsed().as_millis(),
                    "triple-term dictionary uploaded"
                );
                Some(refs)
            }
        };

        // Upload V3 artifacts to CAS.
        config.emit_progress(ImportPhase::PreparingIndex {
            stage: "Uploading index artifacts",
        });
        // The statistics store's segments go up beside the index artifacts.
        let (stats_output, stats_segments) = match stats_output {
            Some((output, spot, segments)) => (Some((output, spot)), segments),
            None => (None, Vec::new()),
        };
        let upload_indexes_start = Instant::now();
        let (v3_uploaded, stats_store) = tokio::try_join!(
            async {
                fluree_db_indexer::upload_indexes_to_cas(content_store.as_ref(), &v3_result)
                    .await
                    .map_err(|e| ImportError::Upload(e.to_string()))
            },
            async {
                fluree_db_indexer::stats::put_build_store(
                    content_store.as_ref(),
                    stats_segments,
                    &config.stats_compaction,
                )
                .await
                .map(|(refs, _)| refs)
                .map_err(|e| ImportError::Upload(e.to_string()))
            },
        )?;
        tracing::info!(
            elapsed_ms = upload_indexes_start.elapsed().as_millis(),
            default_orders = v3_uploaded.default_graph_orders.len(),
            named_graphs = v3_uploaded.named_graphs.len(),
            "index artifact upload complete"
        );

        // Wait for dict upload to complete (shared with V2 path).
        if dict_upload_handle
            .as_ref()
            .is_some_and(|handle| !handle.is_finished())
        {
            config.emit_progress(ImportPhase::PreparingIndex {
                stage: "Waiting for dictionary upload",
            });
        }
        let dict_wait_start = Instant::now();
        let uploaded_dicts = dict_upload_handle
            .expect("a fresh import uploads its dictionaries")
            .await
            .map_err(|e| ImportError::Upload(format!("dict upload join: {e}")))?
            .map_err(|e| ImportError::Upload(e.to_string()))?;
        tracing::info!(
            elapsed_ms = dict_wait_start.elapsed().as_millis(),
            graph_iris = uploaded_dicts.graph_iris.len(),
            datatype_iris = uploaded_dicts.datatype_iris.len(),
            language_tags = uploaded_dicts.language_tags.len(),
            "dictionary upload complete"
        );

        // ── V3 FIR6 root assembly ──────────────────────────────────
        use fluree_db_binary_index::format::index_root::DefaultGraphOrder;
        use fluree_db_binary_index::IndexRoot;

        config.emit_progress(ImportPhase::PreparingIndex {
            stage: "Assembling index root",
        });
        tracing::info!("V3 path: assembling FIR6 root");
        let root_assembly_start = Instant::now();

        // Extract DictRefs from uploaded dicts (arena refs are separate fields).
        let dict_refs_v6 = uploaded_dicts.dict_refs;

        let graph_arenas_v6 = graph_arena_refs(&uploaded_dicts.numbig, &uploaded_dicts.vectors);

        let ns_codes_v6: std::collections::BTreeMap<u16, String> = input
            .namespace_codes
            .iter()
            .map(|(&k, v)| (k, v.clone()))
            .collect();

        // Build predicate_sids (done inline here since
        // the shared code runs after V3 would have already returned).
        let ns_reverse_v6: std::collections::HashMap<String, u16> = input
            .namespace_codes
            .iter()
            .map(|(&code, prefix)| (prefix.clone(), code))
            .collect();
        let pred_path = input.run_dir.join("predicates.json");
        let predicate_sids_v6: Vec<(u16, String)> = if pred_path.exists() {
            let bytes = std::fs::read(&pred_path)?;
            let by_id: Vec<String> = serde_json::from_slice(&bytes).map_err(|e| {
                ImportError::Io(std::io::Error::new(std::io::ErrorKind::InvalidData, e))
            })?;
            by_id
                .iter()
                .map(|iri| {
                    let (prefix, suffix) =
                        fluree_db_core::canonical_split(iri, input.ns_split_mode);
                    match ns_reverse_v6.get(prefix) {
                        Some(&code) => (code, suffix.to_string()),
                        None => (0u16, iri.clone()),
                    }
                })
                .collect()
        } else {
            Vec::new()
        };

        // Destructure the aggregate stats output for both IndexStats (root) and CLI summary.
        let (
            id_stats_result,
            summary_agg_props,
            id_hook_class_counts,
            id_hook_class_ref_targets,
            spot_class_stats,
        ) = match stats_output {
            Some(((ids, agg_props, class_counts, _class_props, class_ref_targets), spot_stats)) => {
                (
                    Some(ids),
                    agg_props,
                    class_counts,
                    class_ref_targets,
                    spot_stats,
                )
            }
            None => (None, Vec::new(), Vec::new(), HashMap::new(), None),
        };

        #[allow(clippy::type_complexity)]
        let (summary_class_counts, summary_class_ref_targets): (
            Vec<(fluree_db_core::GraphId, u64, u64)>,
            HashMap<(fluree_db_core::GraphId, u64), HashMap<u32, HashMap<u64, i64>>>,
        ) = if let Some(ref cs) = spot_class_stats {
            let mut class_counts: Vec<(fluree_db_core::GraphId, u64, u64)> = cs
                .class_counts
                .iter()
                .map(|(&(g_id, class_sid64), &count)| (g_id, class_sid64, count))
                .collect();
            class_counts.sort_by_key(|&(g_id, class_sid64, _)| (g_id, class_sid64));

            let mut class_ref_targets: HashMap<
                (fluree_db_core::GraphId, u64),
                HashMap<u32, HashMap<u64, i64>>,
            > = HashMap::new();
            for (&(g_id, class_sid64), prop_map) in &cs.class_prop_refs {
                let mut converted_props: HashMap<u32, HashMap<u64, i64>> = HashMap::new();
                for (&p_id, target_map) in prop_map {
                    let mut converted_targets: HashMap<u64, i64> = HashMap::new();
                    for (&target_sid, &count) in target_map {
                        converted_targets.insert(target_sid, count as i64);
                    }
                    converted_props.insert(p_id, converted_targets);
                }
                class_ref_targets.insert((g_id, class_sid64), converted_props);
            }

            (class_counts, class_ref_targets)
        } else {
            // No SPOT class stats (no rdf:type data) — fall back to the id-hook
            // maps. These are empty in the import path now that worker hooks no
            // longer build per-subject maps, which is correct: no classes ⇒ no
            // class ref-targets.
            (id_hook_class_counts, id_hook_class_ref_targets)
        };

        let stats_v6: Option<fluree_db_core::IndexStats> = id_stats_result.map(|id_stats| {
            use fluree_db_core::index_stats as is;

            // Aggregate across graphs by p_id (deprecated SID-keyed view).
            // Shared with the incremental and rebuild pipelines so
            // `observed_datatypes` — which is fail-closed, and so goes wrong
            // quietly — has one producer rather than one per pipeline.
            let properties: Vec<is::PropertyStatEntry> =
                fluree_db_indexer::stats::aggregate_property_entries_by_sid(
                    &id_stats.graphs,
                    |p_id| {
                        predicate_sids_v6
                            .get(p_id as usize)
                            .cloned()
                            .unwrap_or((0u16, String::new()))
                    },
                );

            // Class tables stay in the root, per graph; the per-graph
            // property stats are the statistics store's, or inline (below).
            let mut graph_classes = Vec::new();
            if let Some(ref cs) = spot_class_stats {
                let mut per_graph_classes = fluree_db_indexer::stats::build_class_stat_entries(
                    cs,
                    &predicate_sids_v6,
                    &uploaded_dicts.language_tags,
                    // `cs.class_prop_refs` is now uncapped (ClassMembership
                    // promotes past 64 classes to a sparse map), so it is the
                    // authoritative source. The import no longer builds the
                    // expensive per-subject IdStatsHook maps for ref-targets.
                    None,
                    input.run_dir,
                    input.namespace_codes,
                )
                .map_err(ImportError::Io)
                .ok()
                .unwrap_or_default();
                graph_classes = fluree_db_indexer::stats::graph_class_tables(
                    &id_stats.graphs,
                    &mut per_graph_classes,
                );
            }

            let reifies = fluree_db_core::rdf_reifies_sid();
            let reifies_p_id = predicate_sids_v6
                .iter()
                .position(|(ns, name)| *ns == reifies.namespace_code && *name == *reifies.name)
                .map(|p_id| p_id as u32);
            let links = fluree_db_indexer::stats::link_stat_entries(
                &id_stats.term_rows,
                reifies_p_id,
                |p_id| {
                    predicate_sids_v6
                        .get(p_id as usize)
                        .cloned()
                        .unwrap_or((0u16, String::new()))
                },
            );
            let mut stats = is::IndexStats {
                classes: fluree_db_indexer::stats::union_graph_class_tables(&graph_classes),
                graph_classes: Some(
                    graph_classes
                        .into_iter()
                        .map(|(g_id, classes)| (g_id, classes.into()))
                        .collect(),
                ),
                flakes: id_stats.total_flakes,
                size: 0,
                properties: Some(properties),
                graphs: None,
                // An import replays its entire input as the ledger's full
                // history, so the stats hook has observed the tag of every
                // record at every `t` — historical coverage is complete from
                // genesis.
                historical_since_t: Some(0),
                links: Some(links),
                class_placement: Default::default(),
            };
            if fluree_db_indexer::stats::inline_graph_stats(&stats_store.segments) {
                stats.fill_graphs(fluree_db_indexer::stats::finalized_graph_stats(
                    &id_stats.graphs,
                ));
            }
            // Wire `total_commit_size` into `stats.size` and per-graph sizes,
            // mirroring `root_assembly::compose_root_v6` for the normal indexing
            // path. Without this, `info` reports `size: 0` everywhere even
            // though the IndexRoot itself carries `total_commit_size`.
            stats.distribute_total_size_by_flakes(total_commit_size);
            stats
        });
        // Class tables past the root's budget go to the statistics store.
        let mut stats_v6 = stats_v6;
        let class_store = match stats_v6.as_mut() {
            Some(stats) => fluree_db_indexer::stats::place_class_tables(
                content_store.as_ref(),
                stats,
                &config.stats_compaction,
            )
            .await
            .map_err(|e| ImportError::Upload(e.to_string()))?
            .map(|(refs, _)| refs),
            None => None,
        };

        // Build CLI import summary before IndexRoot consumes predicate_sids_v6.
        let summary = if summary_agg_props.is_empty() && summary_class_counts.is_empty() {
            None
        } else {
            Some(build_import_summary(
                &summary_agg_props,
                &summary_class_counts,
                &summary_class_ref_targets,
                &predicate_sids_v6,
                input.namespace_codes,
                input.run_dir,
                input.prefix_map,
            ))
        };

        let pool = v3_uploaded.pool_routing(&pooled_g_ids);
        // Build default_graph_orders from V3 upload result.
        let default_graph_orders: Vec<DefaultGraphOrder> = v3_uploaded
            .default_graph_orders
            .into_iter()
            .map(|(order, leaves)| DefaultGraphOrder { order, leaves })
            .collect();

        // Custom datatype IRIs (non-reserved only, for o_type table).
        let custom_dt_iris: Vec<String> = uploaded_dicts
            .datatype_iris
            .iter()
            .skip(fluree_db_core::DatatypeDictId::RESERVED_COUNT as usize)
            .cloned()
            .collect();

        // Sticky bit (computed before move into the struct literal).
        let import_has_annotations = predicate_sids_v6.iter().any(|(ns, name)| {
            fluree_db_core::is_annotation_predicate(&fluree_db_core::Sid::new(*ns, name.as_str()))
        });

        let root_v6 = IndexRoot {
            ledger_id: alias.to_string(),
            index_t: input.final_t,
            base_t: 0,
            subject_id_encoding: uploaded_dicts.subject_id_encoding,
            namespace_codes: ns_codes_v6,
            predicate_sids: predicate_sids_v6,
            graph_iris: uploaded_dicts.graph_iris,
            datatype_iris: uploaded_dicts.datatype_iris,
            language_tags: uploaded_dicts.language_tags.clone(),
            dict_refs: dict_refs_v6,
            subject_watermarks: uploaded_dicts.subject_watermarks,
            string_watermark: uploaded_dicts.string_watermark,
            // Bulk import assigns global string IDs via k-way merge over per-chunk
            // sorted vocab files, so StringId order is lexicographic by UTF-8 bytes.
            lex_sorted_string_ids: true,
            import_ordered_string_ids: 0,
            total_commit_size,
            total_asserts,
            total_retracts,
            graph_arenas: graph_arenas_v6,
            o_type_table: IndexRoot::build_o_type_table(
                &custom_dt_iris,
                &uploaded_dicts.language_tags,
            ),
            default_graph_orders,
            named_graphs: v3_uploaded.named_graphs,
            stats: stats_v6,
            schema: None,
            prev_index: None,
            garbage: None,
            sketch_ref: None,
            // An import without ID stats has none to store; the empty store
            // still marks the root as of the current format.
            stats_store: Some(stats_store),
            // Detected the same way the indexer does: an annotation
            // predicate in the predicate dict. Computed above before the
            // dict moves into this struct literal.
            has_annotations: import_has_annotations,
            legacy_annotation_arena: None,
            term_dict: term_dict_refs,
            // Every record written through the spool pipeline reports
            // whether it carried an RDF-list position, OR'd into one sticky
            // bit on the shared `SpoolConfig` and read after the parse
            // workers joined — so this is an exact observation, the same
            // grade the full-rebuild resolver produces. `Some(false)` is
            // what lets filtered-DELETE staging skip list-meta hydration on
            // bulk-imported ledgers, which are the large ones.
            //
            // The txn-meta records assembled outside the spool (they hard-code
            // `i: LIST_INDEX_NONE`) are the only other rows in the root, and
            // they are never list rows.
            has_list_meta: Some(input.saw_list_meta),
            graph_drops: Vec::new(),
            ns_split_mode: input.ns_split_mode,
            // Same source as the spool object resolution (SpoolConfig): the root
            // version must match how the import encoded decimals.
            decimal_encoding: IMPORT_DECIMAL_ENCODING,
            num_big_typing: fluree_db_core::NumBigTyping::Declared,
            pool,
            class_store,
        };

        // Encode and upload FIR6 root.
        let root_bytes = root_v6.encode();
        let root_digest = fluree_db_core::sha256_hex(&root_bytes);
        let root_cid = fluree_db_core::ContentId::from_address_digest(
            fluree_db_core::content_kind::CODEC_FLUREE_INDEX_ROOT,
            &root_digest,
        )
        .expect("valid SHA-256 hex digest");

        storage
            .content_write_bytes_with_hash(
                fluree_db_core::ContentKind::IndexRoot,
                namespace,
                &root_digest,
                &root_bytes,
            )
            .await
            .map_err(|e| ImportError::Upload(format!("FIR6 root upload: {e}")))?;

        tracing::info!(
            root_cid = %root_cid,
            root_bytes = root_bytes.len(),
            o_type_entries = root_v6.o_type_table.len(),
            default_orders = root_v6.default_graph_orders.len(),
            named_graphs = root_v6.named_graphs.len(),
            elapsed_ms = root_assembly_start.elapsed().as_millis(),
            "FIR6 root assembled and uploaded"
        );

        Ok(IndexUploadResult {
            root_id: root_cid,
            index_t: input.final_t,
            summary,
            has_annotations: import_has_annotations,
            duplicates_removed: chunk_duplicates_removed + v3_result.duplicates_removed,
        })
    }
}

/// Per-graph arena refs for the numbig and vector arenas an import uploaded,
/// keyed by graph id and then predicate id (both as decimal strings).
pub(crate) fn graph_arena_refs(
    numbig: &std::collections::BTreeMap<
        String,
        std::collections::BTreeMap<String, fluree_db_binary_index::NumBigArenaRef>,
    >,
    vectors: &std::collections::BTreeMap<
        String,
        std::collections::BTreeMap<String, fluree_db_binary_index::VectorDictRef>,
    >,
) -> Vec<fluree_db_binary_index::GraphArenaRefs> {
    use fluree_db_binary_index::{GraphArenaRefs, VectorDictRef};

    let mut graph_ids = std::collections::BTreeSet::new();
    for g_id_str in numbig.keys().chain(vectors.keys()) {
        if let Ok(g_id) = g_id_str.parse::<fluree_db_core::GraphId>() {
            graph_ids.insert(g_id);
        }
    }
    graph_ids
        .into_iter()
        .map(|g_id| {
            let g_id_str = g_id.to_string();
            let numbig: Vec<fluree_db_binary_index::NumBigArenaRef> = numbig
                .get(&g_id_str)
                .map(|m| m.values().cloned().collect())
                .unwrap_or_default();
            let vectors: Vec<VectorDictRef> = vectors
                .get(&g_id_str)
                .map(|m| {
                    m.iter()
                        .map(|(k, v)| VectorDictRef {
                            p_id: k.parse::<u32>().unwrap_or(0),
                            manifest: v.manifest.clone(),
                            shards: v.shards.clone(),
                        })
                        .collect()
                })
                .unwrap_or_default();
            GraphArenaRefs {
                g_id,
                numbig,
                vectors,
                spatial: Vec::new(),
                fulltext: vec![],
            }
        })
        .collect()
}

/// Build a lightweight import summary for CLI display.
///
/// Extracts top-5 classes, properties, and connections from the aggregate
/// stats produced by `IdStatsHook::finalize_with_aggregate_properties()`.
/// Uses the subject dict files on disk for class IRI resolution.
#[allow(clippy::type_complexity)]
fn build_import_summary(
    agg_props: &[fluree_db_core::GraphPropertyStatEntry],
    class_counts: &[(fluree_db_core::GraphId, u64, u64)],
    class_ref_targets: &HashMap<(fluree_db_core::GraphId, u64), HashMap<u32, HashMap<u64, i64>>>,
    predicate_sids: &[(u16, String)],
    namespace_codes: &HashMap<u16, String>,
    run_dir: &Path,
    prefix_map: &HashMap<String, String>,
) -> ImportSummary {
    // Build IRI → compact form using turtle @prefix declarations + well-known builtins.
    let builtin_prefixes: &[(&str, &str)] = &[
        (fluree_vocab::rdf::NS, "rdf"),
        (fluree_vocab::rdfs::NS, "rdfs"),
        (fluree_vocab::xsd::NS, "xsd"),
        (fluree_vocab::owl::NS, "owl"),
        (fluree_vocab::shacl::NS, "sh"),
    ];
    let mut iri_to_short: Vec<(&str, &str)> = prefix_map
        .iter()
        .map(|(iri, short)| (iri.as_str(), short.as_str()))
        .collect();
    for &(iri, short) in builtin_prefixes {
        if !prefix_map.contains_key(iri) {
            iri_to_short.push((iri, short));
        }
    }
    // Sort longest-first so longest match wins.
    iri_to_short.sort_by_key(|b| std::cmp::Reverse(b.0.len()));

    let compact = |full_iri: &str| -> String {
        for &(ns_iri, short) in &iri_to_short {
            if let Some(suffix) = full_iri.strip_prefix(ns_iri) {
                return format!("{short}:{suffix}");
            }
        }
        full_iri.to_string()
    };

    // ---- Top 5 properties by count ----
    let mut props_sorted: Vec<_> = agg_props.iter().collect();
    props_sorted.sort_by_key(|b| std::cmp::Reverse(b.count));
    let top_properties: Vec<(String, u64)> = props_sorted
        .iter()
        .take(5)
        .filter_map(|p| {
            let (ns_code, suffix) = predicate_sids.get(p.p_id as usize)?;
            let ns_iri = namespace_codes
                .get(ns_code)
                .map(std::string::String::as_str)
                .unwrap_or("");
            Some((compact(&format!("{ns_iri}{suffix}")), p.count))
        })
        .collect();

    if class_counts.is_empty() {
        return ImportSummary {
            top_classes: Vec::new(),
            top_properties,
            top_connections: Vec::new(),
        };
    }

    // Build SID resolver from dict files on disk.
    use fluree_db_core::subject_id::SubjectId;
    use fluree_db_indexer::run_index::dict_io;

    let resolve_sid_to_iri = |sid64: u64| -> Option<String> {
        let subj = SubjectId::from_u64(sid64);
        let ns_code = subj.ns_code();
        let prefix = namespace_codes
            .get(&ns_code)
            .map(std::string::String::as_str)
            .unwrap_or("");
        let sids_path = run_dir.join("subjects.sids");
        let idx_path = run_dir.join("subjects.idx");
        let fwd_path = run_dir.join("subjects.fwd");

        let sids_vec = dict_io::read_subject_sid_map(&sids_path).ok()?;
        let (fwd_offsets, fwd_lens) = dict_io::read_forward_index(&idx_path).ok()?;
        let pos = sids_vec.binary_search(&sid64).ok()?;
        let off = fwd_offsets[pos];
        let len = fwd_lens[pos] as usize;
        let mut iri_buf = vec![0u8; len];
        let mut file = std::fs::File::open(&fwd_path).ok()?;
        use std::io::{Read as _, Seek as _, SeekFrom};
        file.seek(SeekFrom::Start(off)).ok()?;
        file.read_exact(&mut iri_buf).ok()?;
        let iri = std::str::from_utf8(&iri_buf).ok()?;
        let suffix = if !prefix.is_empty() && iri.starts_with(prefix) {
            &iri[prefix.len()..]
        } else {
            iri
        };
        Some(format!("{prefix}{suffix}"))
    };

    // Cache resolved IRIs to avoid repeated file I/O.
    let mut iri_cache: HashMap<u64, Option<String>> = HashMap::new();
    let mut resolve_cached = |sid64: u64| -> Option<String> {
        iri_cache
            .entry(sid64)
            .or_insert_with(|| resolve_sid_to_iri(sid64))
            .clone()
    };

    // ---- Top 5 classes by count (union across graphs) ----
    let mut class_totals: HashMap<u64, u64> = HashMap::new();
    for &(_g_id, class_sid64, count) in class_counts {
        *class_totals.entry(class_sid64).or_insert(0) += count;
    }
    let mut classes_sorted: Vec<_> = class_totals.iter().collect();
    classes_sorted.sort_by(|a, b| b.1.cmp(a.1));
    let top_classes: Vec<(String, u64)> = classes_sorted
        .iter()
        .take(5)
        .filter_map(|(&sid, &count)| Some((compact(&resolve_cached(sid)?), count)))
        .collect();

    // ---- Top 5 connections: Class → property → Class (union across graphs) ----
    let mut connections: Vec<(u64, u32, u64, u64)> = Vec::new();
    for (&(_g_id, src_class), prop_map) in class_ref_targets {
        for (&p_id, target_map) in prop_map {
            for (&target_class, &delta) in target_map {
                if delta > 0 {
                    connections.push((src_class, p_id, target_class, delta as u64));
                }
            }
        }
    }
    connections.sort_by_key(|b| std::cmp::Reverse(b.3));
    let top_connections: Vec<(String, String, String, u64)> = connections
        .iter()
        .take(5)
        .filter_map(|&(src, p_id, tgt, count)| {
            let src_iri = compact(&resolve_cached(src)?);
            let tgt_iri = compact(&resolve_cached(tgt)?);
            let (ns_code, suffix) = predicate_sids.get(p_id as usize)?;
            let ns_iri = namespace_codes
                .get(ns_code)
                .map(std::string::String::as_str)
                .unwrap_or("");
            Some((
                src_iri,
                compact(&format!("{ns_iri}{suffix}")),
                tgt_iri,
                count,
            ))
        })
        .collect();

    ImportSummary {
        top_classes,
        top_properties,
        top_connections,
    }
}

// ============================================================================
// Helpers
// ============================================================================

/// Generate a unique session identifier for directory naming.
///
/// Builds a scratch-directory identifier that is unique across every concurrent
/// import, even when several import the same ledger alias at the same instant.
///
/// The id combines three sources so no two live imports can collide:
/// - a nanosecond timestamp (human-readable ordering),
/// - the process id (distinguishes separate processes, e.g. nextest workers,
///   whose clocks can report the same nanosecond),
/// - a per-process atomic counter (distinguishes concurrent imports inside one
///   process, where the clock can be coarser than nanosecond resolution).
///
/// This matters because [`derive_session_dir`] keys the import scratch space on
/// `{alias, session_id}` only. A timestamp-only id let two same-alias imports
/// land in the same `run_dir`/`remap_dir`, where their parallel vocab merges
/// truncated each other's mmap'd remap files (`File::create` on a shared path)
/// and panicked. Not cryptographic — just collision-free for live sessions.
fn session_id() -> String {
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::time::SystemTime;

    static COUNTER: AtomicU64 = AtomicU64::new(0);

    let nanos = SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    let pid = std::process::id();
    let seq = COUNTER.fetch_add(1, Ordering::Relaxed);
    format!("{nanos:032x}-{pid:08x}-{seq:016x}")
}

/// Derive the session directory path, under [`sessions_dir`]. Storage is not
/// consulted. The import removes this directory when it finishes, on success
/// or failure, unless `cleanup_local_files` is off.
fn derive_session_dir<S: Storage>(
    _storage: &S,
    staging_dir: Option<&Path>,
    alias_prefix: &str,
    sid: &str,
) -> PathBuf {
    sessions_dir(staging_dir, alias_prefix).join(sid)
}

/// Where imports of `alias_prefix` keep their session directories:
/// `{FLUREE_IMPORT_DIR}/{alias_prefix}/tmp_import` when that is set, else
/// `{staging_dir}/{alias_prefix}/import` beside a rebuild's session
/// directories when the instance has an index staging directory, else
/// `{temp_dir}/fluree-import/{alias_prefix}/tmp_import`.
fn sessions_dir(staging_dir: Option<&Path>, alias_prefix: &str) -> PathBuf {
    // `FLUREE_IMPORT_DIR` overrides the scratch space for large imports. This
    // matters on macOS, where `std::env::temp_dir()` is often on a small system
    // volume, and a multi-GB import's run and spool files can reach hundreds
    // of GB.
    if let Some(base) = std::env::var_os("FLUREE_IMPORT_DIR") {
        return PathBuf::from(base).join(alias_prefix).join("tmp_import");
    }
    match staging_dir {
        Some(dir) => dir.join(alias_prefix).join("import"),
        None => std::env::temp_dir()
            .join("fluree-import")
            .join(alias_prefix)
            .join("tmp_import"),
    }
}

/// Remove the session directories of `ledger_id`'s imports whose process is
/// no longer running: a crash's, or one kept by `cleanup_local_files`,
/// holding the imported data. Looks where an import stages with
/// `staging_dir`, and where it stages without one. Returns how many it
/// removed.
pub(crate) fn clear_import_residue(
    staging_dir: Option<&Path>,
    ledger_id: &str,
) -> std::io::Result<usize> {
    let alias_prefix = match fluree_db_core::LedgerId::parse(ledger_id) {
        Ok(id) => format!("{}/{}", id.name(), id.branch()),
        Err(_) => ledger_id.replace(':', "/"),
    };
    let mut removed =
        fluree_db_core::process::clear_ended(&sessions_dir(None, &alias_prefix), session_pid)?;
    if staging_dir.is_some() {
        removed += fluree_db_core::process::clear_ended(
            &sessions_dir(staging_dir, &alias_prefix),
            session_pid,
        )?;
    }
    Ok(removed)
}

/// The process a [`session_id`] names. Any other name, such as a rebuild's
/// `{pid}-{uuid}` session in a directory shared with the indexer, names none.
fn session_pid(sid: &str) -> Option<u32> {
    let hex = |field: &str, len: usize| {
        field.len() == len && field.bytes().all(|b| b.is_ascii_hexdigit())
    };
    match sid.split('-').collect::<Vec<_>>()[..] {
        [nanos, pid, seq] if hex(nanos, 32) && hex(pid, 8) && hex(seq, 16) => {
            u32::from_str_radix(pid, 16).ok()
        }
        _ => None,
    }
}

/// Build a JSON-LD @context from turtle prefix declarations + built-in namespaces,
/// write it to CAS, and push it as the ledger's default context via nameservice config.
async fn store_default_context<S>(
    storage: &S,
    nameservice: &dyn crate::NameServicePublisher,
    alias: &str,
    basis: fluree_db_nameservice::WriteBasis,
    namespace: &StorageNamespace,
    turtle_prefix_map: &HashMap<String, String>,
) -> std::result::Result<(), ImportError>
where
    S: Storage + Clone + Send + Sync + 'static,
{
    use fluree_db_nameservice::{ConfigPayload, ConfigValue};

    // Build IRI → short prefix map, starting with well-known built-in prefixes.
    // Turtle-declared prefixes override built-ins if they map the same IRI.
    let builtin_prefixes: &[(&str, &str)] = &[
        (fluree_vocab::rdf::NS, "rdf"),
        (fluree_vocab::rdfs::NS, "rdfs"),
        (fluree_vocab::xsd::NS, "xsd"),
        (fluree_vocab::owl::NS, "owl"),
        (fluree_vocab::shacl::NS, "sh"),
        (fluree_vocab::geo::NS, "geo"),
    ];

    let mut context_map = serde_json::Map::new();

    // Add built-ins first
    for &(iri, short) in builtin_prefixes {
        context_map.insert(
            short.to_string(),
            serde_json::Value::String(iri.to_string()),
        );
    }

    // Overlay turtle-declared prefixes (IRI → short name)
    for (iri, short) in turtle_prefix_map {
        context_map.insert(
            short.clone(),
            fluree_graph_json_ld::context::prefix_definition(iri),
        );
    }

    if context_map.is_empty() {
        return Ok(());
    }

    let context_json = serde_json::Value::Object(context_map);
    let context_bytes = serde_json::to_vec(&context_json)
        .map_err(|e| ImportError::Storage(format!("serialize default context: {e}")))?;

    // Write to CAS via ContentStore (returns CID)
    let cs = fluree_db_core::content_store_for(storage.clone(), namespace);
    let cid = cs
        .put(ContentKind::LedgerConfig, &context_bytes)
        .await
        .map_err(|e| ImportError::Storage(format!("write default context to CAS: {e}")))?;

    tracing::info!(
        cid = %cid,
        prefixes = context_json.as_object().map(serde_json::Map::len).unwrap_or(0),
        "default context written to CAS"
    );

    // Read current config before push (needed for GC of old blob)
    let current_config = nameservice
        .get_config(alias)
        .await
        .map_err(|e| ImportError::Storage(format!("get config: {e}")))?;

    let old_default_context = current_config
        .as_ref()
        .and_then(|c| c.payload.as_ref())
        .and_then(|p| p.default_context.clone());

    // Push new CID to nameservice config
    let new_config = ConfigValue::new(
        current_config.as_ref().map_or(1, |c| c.v + 1),
        Some(ConfigPayload::with_default_context(cid.clone())),
    );

    nameservice
        .push_config_fenced(alias, basis.fence, current_config.as_ref(), &new_config)
        .await
        .map_err(|e| ImportError::Storage(format!("push default context config: {e}")))?;

    tracing::info!("default context published to nameservice config");

    // GC: best-effort delete of the old context blob if CID changed
    if let Some(old_cid) = old_default_context {
        if old_cid != cid {
            let kind = old_cid.content_kind().unwrap_or(ContentKind::LedgerConfig);
            let addr = fluree_db_core::content_address(
                storage.storage_method(),
                kind,
                namespace,
                &old_cid.address_digest(),
            );
            if let Err(e) = storage.delete(&addr).await {
                tracing::debug!(%e, old_addr = %addr, "could not GC old default context blob");
            }
        }
    }

    Ok(())
}

#[cfg(test)]
mod session_tests {
    /// The process a session's directory is named for is the one that made it.
    #[test]
    fn a_session_names_its_process() {
        assert_eq!(
            super::session_pid(&super::session_id()),
            Some(std::process::id())
        );
    }

    /// A rebuild's session, `{pid}-{uuid}`, is not an import's: when the two
    /// share a directory, the import's sweep leaves it to the rebuild's.
    #[test]
    fn a_rebuild_session_names_no_import_process() {
        let rebuild = format!("{}-{}", std::process::id(), uuid::Uuid::new_v4());
        assert_eq!(super::session_pid(&rebuild), None);
    }
}

#[cfg(test)]
mod file_name_tests {
    use super::{bulk_import_extensions, bulk_import_suffix, is_bulk_import_file};
    use std::path::Path;

    /// The listed extensions are the ones read: each is accepted plain and
    /// under every compression, and its suffix is the name's, lowercased.
    #[test]
    fn every_listed_extension_is_read() {
        let listed: Vec<_> = bulk_import_extensions().collect();
        for ext in ["ttl", "nt", "nq", "trig", "jsonld", "json", "rdf", "owl"] {
            assert!(listed.contains(&ext), "{ext} missing from {listed:?}");
        }
        for ext in listed {
            for (name, suffix) in [
                (format!("data.{ext}"), ext.to_string()),
                (
                    format!("DATA.{}.GZ", ext.to_uppercase()),
                    format!("{ext}.gz"),
                ),
                (format!("data.{ext}.zstd"), format!("{ext}.zst")),
            ] {
                assert!(is_bulk_import_file(Path::new(&name)), "{name}");
                assert_eq!(bulk_import_suffix(Path::new(&name)), Some(suffix));
            }
        }
    }

    /// A name the import does not read has no suffix.
    #[test]
    fn an_unread_name_has_no_suffix() {
        for name in ["data.csv", "data.gz", "data", "data.xml.gz"] {
            assert!(!is_bulk_import_file(Path::new(name)), "{name}");
            assert_eq!(bulk_import_suffix(Path::new(name)), None, "{name}");
        }
    }
}

#[cfg(test)]
mod logging_tests {
    use super::log_ttl_chunk;

    #[test]
    fn unicode_chunk_logging_at_byte_200() {
        let subscriber = tracing_subscriber::fmt()
            .with_max_level(tracing::Level::DEBUG)
            .with_writer(std::io::sink)
            .finish();
        fluree_test_support::with_scoped_default(subscriber, || {
            assert!(tracing::enabled!(tracing::Level::DEBUG));
            for character in ['±', '界', '🦀'] {
                let start = "<http://example.org/s> <http://example.org/p> \"";
                let ttl = format!(
                    "{start}{}{character} trailing text\" .\n",
                    "a".repeat(199 - start.len())
                );
                assert!(!ttl.is_char_boundary(200));
                log_ttl_chunk(0, &ttl);
            }
            for ttl in ["", "short ±界🦀", &"a".repeat(201), &"界".repeat(100)] {
                log_ttl_chunk(0, ttl);
            }
        });
    }
}

#[cfg(test)]
mod resource_model_tests {
    use super::*;

    /// Serializes env mutation across these tests (process-global env is shared
    /// by all test threads) and guarantees the import override vars are unset for
    /// the body — so a developer/CI environment that exports
    /// `FLUREE_IMPORT_THREADS` / related hidden import overrides cannot perturb
    /// the resolution logic under test. Vars are restored on drop.
    static ENV_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

    struct EnvGuard {
        _lock: std::sync::MutexGuard<'static, ()>,
        saved: Vec<(&'static str, Option<String>)>,
    }

    impl EnvGuard {
        fn clear_overrides() -> Self {
            let lock = ENV_LOCK
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let vars = [
                "FLUREE_IMPORT_THREADS",
                "FLUREE_IMPORT_HEAVY_WORKERS",
                "FLUREE_IMPORT_MAX_INFLIGHT",
                "FLUREE_IMPORT_RECHUNK_THREADS",
                "FLUREE_IMPORT_COALESCE_THRESHOLD",
            ];
            let saved = vars
                .iter()
                .map(|&k| (k, std::env::var(k).ok()))
                .collect::<Vec<_>>();
            for (k, _) in &saved {
                std::env::remove_var(k);
            }
            Self { _lock: lock, saved }
        }
    }

    impl Drop for EnvGuard {
        fn drop(&mut self) {
            for (k, v) in &self.saved {
                match v {
                    Some(val) => std::env::set_var(k, val),
                    None => std::env::remove_var(k),
                }
            }
        }
    }

    /// Build a config with an explicit memory budget + chunk size so the
    /// memory-cap arithmetic in `effective_parse_threads` is deterministic
    /// (independent of the host's RAM and core count for the explicit cases).
    fn cfg(memory_budget_mb: usize, chunk_size_mb: usize, parse_threads: usize) -> ImportConfig {
        ImportConfig {
            parse_threads,
            memory_budget_mb,
            chunk_size_mb,
            ..Default::default()
        }
    }

    // A duplicate document key is unreachable through `discover_chunks`
    // (`read_dir` yields each entry once), so exercise the guard directly. The
    // one arm that CAN produce it — caller-supplied `OrderedObjects` — is
    // covered end-to-end by `duplicate_remote_addresses_abort_the_import`.
    #[test]
    fn duplicate_document_keys_are_refused_by_name() {
        let err = DocIds::new(
            "l:main",
            vec!["a.ttl".into(), "sub/b.ttl".into(), "a.ttl".into()],
        )
        .expect_err("two documents with one key must not build a DocIds");
        let msg = err.to_string();
        assert!(msg.contains("a.ttl"), "must name the colliding key: {msg}");
        assert!(
            !msg.contains("sub/b.ttl"),
            "must not implicate the innocent document: {msg}"
        );
    }

    #[test]
    fn distinct_document_keys_build_distinct_ids() {
        let docs =
            DocIds::new("l:main", vec!["a.ttl".into(), "sub/a.ttl".into()]).expect("distinct keys");
        assert_ne!(
            docs.id(0),
            docs.id(1),
            "the same file name under a different directory is a different document"
        );
    }

    // Anonymous-node ids are `(doc, sub_chunk, counter)`; the producer supplies
    // the first two. A counter that reset outside its document's run would
    // re-issue sub-chunk 0 and merge two documents' anonymous nodes.
    #[test]
    fn sub_chunk_indexes_restart_per_document() {
        let mut counter = SubChunkCounter::default();
        assert_eq!(
            counter.next_for(7, true),
            DocChunk {
                doc: 7,
                sub_chunk: 0,
                split: true
            }
        );
        assert_eq!(
            counter.next_for(7, true),
            DocChunk {
                doc: 7,
                sub_chunk: 1,
                split: true
            }
        );
        assert_eq!(
            counter.next_for(9, true),
            DocChunk {
                doc: 9,
                sub_chunk: 0,
                split: true
            }
        );
        assert_eq!(
            counter.next_for(9, true),
            DocChunk {
                doc: 9,
                sub_chunk: 1,
                split: true
            }
        );
    }

    #[test]
    fn local_doc_key_is_relative_to_the_import_root() {
        let root = Path::new("/data/corpus");
        assert_eq!(
            local_doc_key(root, Path::new("/data/corpus/a.ttl")),
            "a.ttl"
        );
        assert_eq!(
            local_doc_key(root, Path::new("/data/corpus/sub/a.ttl")),
            format!("sub{}a.ttl", std::path::MAIN_SEPARATOR)
        );
        // Outside the root (never produced by discovery) falls back to the
        // file name rather than leaking an absolute path into the id.
        assert_eq!(local_doc_key(root, Path::new("/elsewhere/a.ttl")), "a.ttl");
    }

    #[test]
    fn explicit_thread_count_is_honored_uncapped() {
        let _env = EnvGuard::clear_overrides();
        // Explicit value must NOT be clamped to core count or the memory cap —
        // the operator owns the trade-off.
        let c = cfg(8192, 256, 64);
        assert_eq!(c.effective_parse_threads(), 64);
        // ...and heavy workers follow it.
        assert_eq!(c.effective_heavy_workers(), 64);
    }

    #[test]
    fn chunk_size_scales_below_2gb_budget_not_floored_at_128() {
        // O6: any sub-2GB budget used to underflow the fixed 2GB overhead term to 0
        // and floor at 128MB REGARDLESS of budget. A 512MB budget must now yield a
        // chunk WELL below 128MB so peak RAM tracks the budget.
        let _env = EnvGuard::clear_overrides();
        let small = cfg(512, 0, 0).effective_chunk_size_mb();
        assert!(
            (16..128).contains(&small),
            "512MB budget must scale the chunk into [16,128), got {small}"
        );
        // Monotone-ish: a smaller budget must not produce a LARGER chunk.
        let tiny = cfg(256, 0, 0).effective_chunk_size_mb();
        assert!(
            tiny <= small,
            "256MB chunk {tiny} must not exceed 512MB chunk {small}"
        );
        // Hard floor at 16MB keeps a chunk worth committing.
        let floor = cfg(64, 0, 0).effective_chunk_size_mb();
        assert!(floor >= 16, "chunk floors at 16MB, got {floor}");
    }

    #[test]
    fn chunk_size_large_budget_behavior_unchanged() {
        // The >=2GB path is untouched: still [128,768], derived from budget-2048.
        let _env = EnvGuard::clear_overrides();
        let big = cfg(8192, 0, 0).effective_chunk_size_mb();
        assert!(
            (128..=768).contains(&big),
            "8GB budget chunk in [128,768], got {big}"
        );
        // An explicit chunk size still wins over the derivation.
        assert_eq!(cfg(512, 200, 0).effective_chunk_size_mb(), 200);
    }

    #[test]
    fn explicit_thread_count_floored_at_one() {
        let _env = EnvGuard::clear_overrides();
        // A 0 means "auto", but the floor guarantees auto never yields 0 either.
        // An explicit 1 stays 1 (serial-ish, works on a 1-CPU box).
        let c = cfg(8192, 256, 1);
        assert_eq!(c.effective_parse_threads(), 1);
    }

    #[test]
    fn auto_is_memory_capped_on_tiny_budget() {
        let _env = EnvGuard::clear_overrides();
        // Auto (parse_threads = 0) with a deliberately tiny budget must shrink
        // to (near) 1 so a small-RAM box does not oversubscribe memory.
        // budget/2 = 768 MB; chunk 512 MB * 2.5 = 1280 MB/thread => cap = 0 -> floored to 1.
        let c = cfg(1536, 512, 0);
        assert_eq!(
            c.effective_parse_threads(),
            1,
            "tiny budget must cap auto threads to 1"
        );
        // A slightly larger budget allows exactly 2 (sanity on the cap formula):
        // budget/2 = 1536 MB; chunk 256 * 2.5 = 640 => cap = 2.
        let c2 = cfg(3072, 256, 0);
        let cap2 = ((3072 / 2) as f64 / (256.0 * 2.5)).floor() as usize;
        assert_eq!(cap2, 2);
        assert!(c2.effective_parse_threads() <= 2);
    }

    #[test]
    fn auto_never_returns_zero() {
        let _env = EnvGuard::clear_overrides();
        // Even with a budget so small the cap arithmetic floors out, the hard
        // floor of 1 keeps the import runnable (just slow).
        let c = cfg(1, 768, 0);
        assert!(c.effective_parse_threads() >= 1);
    }

    #[test]
    fn auto_allows_many_threads_on_large_budget() {
        let _env = EnvGuard::clear_overrides();
        // Large budget + small chunk: the memory cap should be generous enough
        // that auto is bounded by cores, not memory. We can't assert the exact
        // core count, but the cap must be well above a typical core count.
        let c = cfg(256 * 1024, 128, 0);
        let cap = ((256 * 1024 / 2) as f64 / (128.0 * 2.5)).floor() as usize;
        assert!(
            cap >= 64,
            "large-budget memory cap should not bind below cores"
        );
        // Auto result is min(cores, cap); it must be >= 1 and <= cap.
        let t = c.effective_parse_threads();
        assert!((1..=cap).contains(&t));
    }

    #[test]
    fn rechunk_threads_env_override_is_hidden_escape_hatch() {
        let _env = EnvGuard::clear_overrides();
        std::env::set_var("FLUREE_IMPORT_RECHUNK_THREADS", "12");
        let c = cfg(256 * 1024, 128, 32);
        assert_eq!(c.effective_rechunk_threads(), 12);

        std::env::set_var("FLUREE_IMPORT_RECHUNK_THREADS", "0");
        assert_eq!(c.effective_rechunk_threads(), 1);
    }

    // The sub-chunk index a chunk carries only separates anonymous nodes if a
    // document's chunks are emitted as one contiguous run — otherwise the
    // counter resets mid-document and re-issues 0. The mixed shape is where
    // that could break: a split file's sub-chunks interleaving with coalesce
    // buffer flushes. Runs in debug, so `SubChunkCounter`'s contiguity
    // assertion is live, and compares the two producers payload-for-payload
    // (the comparison includes the `DocChunk`).
    #[test]
    fn rechunk_scopes_survive_split_and_coalesced_files_interleaved() {
        let _env = EnvGuard::clear_overrides();
        let dir = tempfile::tempdir().expect("tempdir");
        let chunk_size_bytes = 64 * 1024;

        // 000/001 coalesce, 002 splits into several sub-chunks, 003/004
        // coalesce again behind it.
        let big: String = (0..5_000)
            .map(|i| format!("<http://example/big{i}> <http://example/p> <http://example/o> .\n"))
            .collect();
        let small =
            |i: usize| format!("<http://example/s{i}> <http://example/p> <http://example/o> .\n");
        let inputs: Vec<(String, String)> = vec![
            ("000.nt".into(), small(0)),
            ("001.nt".into(), small(1)),
            ("002.nt".into(), big),
            ("003.nt".into(), small(3)),
            ("004.nt".into(), small(4)),
        ];

        let files: Vec<PathBuf> = inputs
            .iter()
            .map(|(name, contents)| {
                let path = dir.path().join(name);
                std::fs::write(&path, contents).expect("write fixture");
                path
            })
            .collect();
        let sizes: Vec<u64> = files
            .iter()
            .map(|p| std::fs::metadata(p).expect("metadata").len())
            .collect();
        assert!(
            sizes[2] > chunk_size_bytes,
            "fixture must force the split arm"
        );
        let doc_ids: Vec<u64> = (0..files.len() as u64).map(|i| i + 1).collect();

        let (serial_tx, serial_rx) = std::sync::mpsc::sync_channel(64);
        local_rechunk_loop(&files, &sizes, &doc_ids, chunk_size_bytes, true, &serial_tx)
            .expect("serial rechunk");
        drop(serial_tx);
        let serial: Vec<RemoteChunk> = serial_rx.into_iter().collect();

        let (parallel_tx, parallel_rx) = std::sync::mpsc::sync_channel(256);
        local_rechunk_loop_parallel(
            files,
            sizes,
            doc_ids,
            chunk_size_bytes,
            true,
            &parallel_tx,
            4,
        )
        .expect("parallel rechunk");
        drop(parallel_tx);
        let parallel: Vec<RemoteChunk> = parallel_rx.into_iter().collect();

        assert_eq!(parallel, serial);

        // Both loops buffer their whole output here (nothing drains
        // concurrently), so the channel must outrun the chunk count.
        //
        // Note the 64 KB chunk size: `StreamingTurtleReader` does not
        // terminate on a sub-KB chunk size, so the split arm cannot be
        // exercised at the 1 KB the coalescing-only test above uses. That is
        // pre-existing and unreachable in production — `chunk_size_mb` is
        // megabytes — but it is why this fixture is sized the way it is.

        // Every (document, sub-chunk) pair is used once — the invariant the
        // anonymous-node mint rests on.
        let mut seen: Vec<DocChunk> = serial.iter().map(|(_, doc, _)| *doc).collect();
        let total = seen.len();
        seen.sort_by_key(|d| (d.doc, d.sub_chunk));
        seen.dedup();
        assert_eq!(seen.len(), total, "a (doc, sub_chunk) pair was reused");

        let split_chunks = serial.iter().filter(|(_, d, _)| d.doc == 3).count();
        assert!(
            split_chunks > 1,
            "test is vacuous unless 002.nt was sub-split: {split_chunks} chunk(s)"
        );
        assert!(
            serial.iter().all(|(_, d, _)| d.split == (d.doc == 3)),
            "only the sub-split document's chunks are marked split"
        );
    }

    #[test]
    fn parallel_local_rechunk_matches_serial_order_and_coalescing() {
        let _env = EnvGuard::clear_overrides();
        let dir = tempfile::tempdir().expect("tempdir");
        let inputs = [
            (
                "000.nt",
                "<http://example/s0> <http://example/p> <http://example/o> .\n",
            ),
            (
                "001.nt",
                "<http://example/s1> <http://example/p> <http://example/o> .\n",
            ),
            ("002.nt", "_:b0 <http://example/p> <http://example/o> .\n"),
            (
                "003.nt",
                "<http://example/s3> <http://example/p> <http://example/o> .\n",
            ),
        ];

        let files: Vec<PathBuf> = inputs
            .iter()
            .map(|(name, contents)| {
                let path = dir.path().join(name);
                std::fs::write(&path, contents).expect("write fixture");
                path
            })
            .collect();
        let sizes: Vec<u64> = files
            .iter()
            .map(|p| std::fs::metadata(p).expect("metadata").len())
            .collect();
        let doc_ids: Vec<u64> = (0..files.len() as u64).map(|i| i + 1).collect();
        let chunk_size_bytes = 1024;
        let coalesce_enabled = true;

        let (serial_tx, serial_rx) = std::sync::mpsc::sync_channel(16);
        local_rechunk_loop(
            &files,
            &sizes,
            &doc_ids,
            chunk_size_bytes,
            coalesce_enabled,
            &serial_tx,
        )
        .expect("serial rechunk");
        drop(serial_tx);
        let serial: Vec<_> = serial_rx.into_iter().collect();

        let (parallel_tx, parallel_rx) = std::sync::mpsc::sync_channel(16);
        local_rechunk_loop_parallel(
            files,
            sizes,
            doc_ids,
            chunk_size_bytes,
            coalesce_enabled,
            &parallel_tx,
            4,
        )
        .expect("parallel rechunk");
        drop(parallel_tx);
        let parallel: Vec<_> = parallel_rx.into_iter().collect();

        assert_eq!(parallel, serial);
        assert_eq!(parallel.len(), 3, "first two files should coalesce");
        assert_eq!(parallel[0].0, 0);
        assert_eq!(parallel[1].0, 1);
        assert_eq!(parallel[2].0, 2);
    }
}

#[cfg(test)]
mod publish_import_commit_head_tests {
    use super::*;
    use fluree_db_nameservice::memory::MemoryNameService;
    use fluree_db_nameservice::{RefKind, RefLookup};

    fn cid(label: &str) -> ContentId {
        ContentId::new(ContentKind::Commit, label.as_bytes())
    }

    /// The publish shapes the import pipeline produces — creation on a
    /// freshly-initialized ledger, a checkpoint fast-forwarding past the
    /// importer's own head, and the final publish restating the last
    /// checkpoint's exact `(t, commit_id)` — plus the two conflicts it
    /// never produces (equal `t` under a different id, lower `t`), which
    /// must fail loudly instead of reporting success over a foreign head.
    #[tokio::test]
    async fn creates_advances_tolerates_exact_republish_rejects_divergence() {
        let ns = MemoryNameService::new();
        let alias = "importdb:main";

        // The importer creates the ledger before its first publish.
        let basis = fluree_db_nameservice::testing::create(&ns, alias)
            .await
            .expect("create")
            .write_basis();

        publish_import_commit_head(&ns, alias, basis.clone(), 1, &cid("t1"))
            .await
            .expect("initial publish creates the head");
        let head = ns
            .get_ref(alias, RefKind::CommitHead)
            .await
            .expect("get_ref")
            .expect("head exists");
        assert_eq!(head.t, 1);
        assert_eq!(head.id, Some(cid("t1")));

        publish_import_commit_head(&ns, alias, basis.clone(), 5, &cid("t5"))
            .await
            .expect("checkpoint fast-forwards");

        publish_import_commit_head(&ns, alias, basis.clone(), 5, &cid("t5"))
            .await
            .expect("republish of the exact head is a no-op success");

        let err = publish_import_commit_head(&ns, alias, basis.clone(), 5, &cid("other"))
            .await
            .expect_err("equal t under a different id is a divergence");
        assert!(
            err.to_string().contains("diverged"),
            "unexpected error: {err}"
        );

        let err = publish_import_commit_head(&ns, alias, basis, 3, &cid("t3"))
            .await
            .expect_err("a head past the published t is a divergence");
        assert!(
            err.to_string().contains("diverged"),
            "unexpected error: {err}"
        );

        let head = ns
            .get_ref(alias, RefKind::CommitHead)
            .await
            .expect("get_ref")
            .expect("head exists");
        assert_eq!(head.t, 5, "failed publishes leave the head alone");
        assert_eq!(head.id, Some(cid("t5")));
    }
}
