//! Send-safe Parquet file reader.
//!
//! This module provides `SendParquetReader` which mirrors `ParquetReader` but uses
//! `SendIcebergStorage` for AWS SDK integration where futures must be `Send`.
//!
//! This is required because the query engine's `Operator` trait requires Send futures,
//! but the standard `IcebergStorage` trait uses `?Send` for WASM compatibility.
//!
//! # Large File Support
//!
//! For files larger than `MAX_SPARSE_BUFFER_SIZE` (64MB), this reader uses
//! `RangeBackedChunkReader` instead of loading the entire file into memory.
//! This enables processing of large Parquet files in memory-constrained
//! environments like AWS Lambda.

use std::io::{Read, Seek, SeekFrom};
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};

use async_trait::async_trait;
use bytes::Bytes;
use fluree_db_core::disk_cache::DiskArtifactCache;
use tokio::runtime::Handle;
// PR-2 phase-1 (measurement-only): `.instrument()` for the per-file cost
// decomposition sub-spans in `read_task_small_file`. Additive/debug-level;
// no behavior change.
use tracing::Instrument as _;

use crate::error::{IcebergError, Result};
use crate::io::batch::ColumnBatch;
use crate::io::chunk_reader::RangeBackedChunkReader;
use crate::io::name_identity::TableFileKey;
use crate::io::parquet::{
    build_batch_schema, build_batch_schema_with_iceberg, calculate_column_chunk_ranges,
    parse_parquet_metadata_from_bytes, ParquetFooterCache, NULL_COLUMN_SENTINEL,
};
use crate::io::scope::StorageScope;
use crate::io::SendIcebergStorage;
use crate::metadata::Schema;
use crate::scan::predicate::{ExactRowFilter, Expression};
use crate::scan::pruning::row_group_can_contain;
use crate::scan::FileScanTask;

use parquet::file::metadata::ParquetMetaData;
use parquet::file::reader::{ChunkReader, Length};
use std::collections::HashMap;

/// Parquet magic bytes (footer ends with "PAR1").
const PARQUET_MAGIC: [u8; 4] = *b"PAR1";

/// Whether row-group / row-level predicate pushdown is enabled. Read once from
/// `FLUREE_ICEBERG_PREDICATE_PUSHDOWN` (only `0`/`false`/`off` disable it).
pub(crate) fn predicate_pushdown_enabled() -> bool {
    static ENABLED: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *ENABLED.get_or_init(
        || match std::env::var("FLUREE_ICEBERG_PREDICATE_PUSHDOWN") {
            Ok(v) => !matches!(
                v.trim().to_ascii_lowercase().as_str(),
                "0" | "false" | "off"
            ),
            Err(_) => true,
        },
    )
}

/// The row groups to decode: those whose column statistics do not rule out
/// `residual`. Returns every row group (no pruning) when pushdown is disabled or
/// there is no residual filter. Pruning is conservative — a row group is dropped
/// only when its min/max bounds prove no row can match, so results are unchanged.
pub(crate) fn surviving_row_groups(
    metadata: &ParquetMetaData,
    residual: Option<&Expression>,
    field_id_to_leaf: &HashMap<i32, usize>,
) -> Vec<usize> {
    let n = metadata.num_row_groups();
    let Some(expr) = residual.filter(|_| predicate_pushdown_enabled()) else {
        return (0..n).collect();
    };
    let mut keep = Vec::with_capacity(n);
    for rg in 0..n {
        if row_group_can_contain(expr, metadata.row_group(rg), field_id_to_leaf) {
            keep.push(rg);
        }
    }
    let pruned = n - keep.len();
    if pruned > 0 {
        tracing::debug!(
            row_groups_total = n,
            row_groups_pruned = pruned,
            "Row-group pruning skipped non-matching row groups"
        );
    }
    keep
}

/// Maximum file size for sparse buffer allocation (64MB).
///
/// Files smaller than this use sparse buffer approach (efficient range reads
/// assembled into a single buffer). Files larger than this use on-demand
/// range reads via `RangeBackedChunkReader` to avoid excessive memory allocation.
const MAX_SPARSE_BUFFER_SIZE: u64 = 64 * 1024 * 1024;

/// Disk-cache policy (rule 2): a file at or below this size is "obviously cheap"
/// to cache whole rather than range-read.
const WHOLE_FILE_MAX_BYTES: u64 = 32 * 1024 * 1024;

/// Disk-cache policy (rule 2): when the projection touches at least this percent
/// of a file, the read is "broad" enough to cache the whole file.
const WHOLE_FILE_MIN_SHARE_PCT: u64 = 50;

/// Correctness floor: files below this size are always read whole (a sparse
/// buffer can omit chunks the reader dereferences). Applies even without a
/// disk cache.
const MIN_SPARSE_FILE_BYTES: u64 = 1024 * 1024;

/// Ceiling on large-file broad admission. Filling caches the whole file, which
/// transiently holds it in memory once; this bounds that spike (and the per-file
/// cache footprint). Larger broad files keep range-reading from source uncached.
const LARGE_FILE_ADMIT_MAX_BYTES: u64 = 256 * 1024 * 1024;

/// Borrowed handle to the shared on-disk cache plus its directory, used to map an
/// immutable source path to a stable local cache file.
#[derive(Clone, Copy)]
struct DiskCacheRef<'a> {
    cache: &'a Arc<DiskArtifactCache>,
    dir: &'a Path,
    /// The storage identity the bytes are read under: part of every local name,
    /// so a file fetched by one identity is never served to another that names
    /// the same source path (nor joined to its single-flight fill, which is
    /// keyed by the local name).
    scope: &'a StorageScope,
    /// The `table-uuid` of the table whose snapshot lists the files read, if
    /// known: part of the local name of a file whose name is not unique (see
    /// [`TableFileKey`]), so a table written again at the same location is
    /// never served the bytes of the table it replaced.
    table: Option<&'a str>,
}

impl DiskCacheRef<'_> {
    /// Stable local path for an immutable source file, or `None` when the file
    /// cannot be named for good: its name is not unique and its table is not
    /// known ([`TableFileKey`]), so it is not cached. The expected size is part
    /// of the key, so a cached file whose length differs is never even named.
    /// A unique name under the shared scope keeps the name files had before
    /// scopes existed.
    fn local_path(&self, source_path: &str, expected_size: u64) -> Option<PathBuf> {
        let key = TableFileKey::of(source_path, self.table)?;
        let h = xxhash_rust::xxh64::xxh64(key.as_str().as_bytes(), 0);
        // A key within a table is marked, so it never shares a name with a
        // path's own.
        let table = match key {
            TableFileKey::Name(_) => "",
            TableFileKey::InTable(_) => "t",
        };
        Some(if self.scope.is_shared() {
            self.dir
                .join(format!("iceberg-{table}{h:016x}-{expected_size}.parquet"))
        } else {
            self.dir.join(format!(
                "iceberg-{table}{h:016x}-{}-{expected_size}.parquet",
                self.scope.file_segment()
            ))
        })
    }
}

/// Whether the cache file `local` holds exactly `expected_size` bytes.
fn holds_whole_file(local: &Path, expected_size: u64) -> bool {
    std::fs::metadata(local).is_ok_and(|m| m.len() == expected_size)
}

/// Admission decision (policy rule 2): cache + read the whole file when the read
/// is cheap (file at/under [`WHOLE_FILE_MAX_BYTES`]) or broad (projection touches
/// at least [`WHOLE_FILE_MIN_SHARE_PCT`] percent of the file by bytes). A narrow
/// projection of a large file returns `false` and keeps range-reading.
fn admit_whole_file(file_size: u64, projected_bytes: u64) -> bool {
    let cheap = file_size <= WHOLE_FILE_MAX_BYTES;
    let broad =
        projected_bytes.saturating_mul(100) >= file_size.saturating_mul(WHOLE_FILE_MIN_SHARE_PCT);
    cheap || broad
}

/// Read a whole cached file from local disk, returning `None` (so the caller
/// re-fetches from source) unless the byte length matches `expected_size` —
/// guarding against a truncated or otherwise wrong cached file.
async fn read_whole_local(path: &Path, expected_size: u64) -> Option<Bytes> {
    let owned = path.to_path_buf();
    match tokio::task::spawn_blocking(move || std::fs::read(&owned)).await {
        Ok(Ok(bytes)) if bytes.len() as u64 == expected_size => Some(Bytes::from(bytes)),
        _ => None,
    }
}

/// Lever A kill switch (`FLUREE_ICEBERG_FOOTER_FROM_CACHE`, default **on**). When
/// on, a file that is read whole anyway — a disk-cache hit, or a cheap/small file
/// the policy fetches whole — parses its Parquet footer from those in-memory
/// bytes instead of issuing a separate footer round-trip (measured ~190ms of two
/// serial S3 range GETs per file, see `docs/audit/2026-07-virtual-dataset-perf/06-per-file-cost.md`).
/// Off (`0`/`false`/`off`/`no`, trimmed + case-insensitive per the R2RML switch
/// family) restores the byte-identical footer-first path. Read once per process
/// (`OnceLock`, the family idiom — e.g. `catalog_session::cache_enabled` in
/// `fluree-db-api`): set it at startup, not per query.
fn footer_from_cache_enabled() -> bool {
    static ENABLED: OnceLock<bool> = OnceLock::new();
    *ENABLED.get_or_init(|| match std::env::var("FLUREE_ICEBERG_FOOTER_FROM_CACHE") {
        Ok(v) => !matches!(
            v.trim().to_ascii_lowercase().as_str(),
            "0" | "false" | "off" | "no"
        ),
        Err(_) => true,
    })
}

/// T2.3 kill switch (`FLUREE_ICEBERG_ROWGROUP_PARALLELISM`, default **on**). When
/// on, a large file whose scan granted it a row-group concurrency > 1 decodes its
/// surviving row groups across that many blocking tasks instead of one, so a
/// single-file table (which the file-level fan-out pins at concurrency 1) uses the
/// idle cores. Off (`0`/`false`/`off`/`no`) restores the byte-identical sequential
/// single-thread decode. Read once per process (`OnceLock`, the family idiom).
fn rowgroup_parallelism_enabled() -> bool {
    static ENABLED: OnceLock<bool> = OnceLock::new();
    *ENABLED.get_or_init(
        || match std::env::var("FLUREE_ICEBERG_ROWGROUP_PARALLELISM") {
            Ok(v) => !matches!(
                v.trim().to_ascii_lowercase().as_str(),
                "0" | "false" | "off" | "no"
            ),
            Err(_) => true,
        },
    )
}

/// Split `n` row-group indices `0..n` into `parts` contiguous chunks as evenly as
/// possible (earlier chunks get the remainder). Each chunk is decoded by one
/// blocking task; row groups are independently decodable, so the union of the
/// chunks' rows equals a sequential decode's rows (order-independent for a scan).
fn split_row_groups(n: usize, parts: usize) -> Vec<Vec<usize>> {
    let parts = parts.clamp(1, n.max(1));
    let base = n / parts;
    let rem = n % parts;
    let mut chunks = Vec::with_capacity(parts);
    let mut start = 0usize;
    for p in 0..parts {
        let len = base + usize::from(p < rem);
        if len == 0 {
            break;
        }
        chunks.push((start..start + len).collect());
        start += len;
    }
    chunks
}

/// Parse Parquet metadata from a whole-file byte buffer already resident in
/// memory — the footer is sliced out of `bytes`, so this does **no I/O**. Mirrors
/// the validation and parse in [`SendParquetReader::read_metadata`] exactly (same
/// footer slice `file_size - 8 - footer_len .. file_size`, same parser), differing
/// only in that the bytes are already local.
fn metadata_from_whole_bytes(bytes: &Bytes) -> Result<Arc<ParquetMetaData>> {
    let file_size = bytes.len() as u64;
    if file_size < 12 {
        return Err(IcebergError::Storage(format!(
            "File too small to be Parquet: {file_size} bytes"
        )));
    }
    let len = bytes.len();
    if bytes[len - 4..len] != PARQUET_MAGIC {
        return Err(IcebergError::Storage(
            "Invalid Parquet file: missing magic bytes".to_string(),
        ));
    }
    let footer_len = u32::from_le_bytes([
        bytes[len - 8],
        bytes[len - 7],
        bytes[len - 6],
        bytes[len - 5],
    ]) as u64;
    let footer_start = file_size.saturating_sub(8 + footer_len) as usize;
    let footer_bytes = bytes.slice(footer_start..len);
    let metadata = parse_parquet_metadata_from_bytes(&footer_bytes, file_size)?;
    Ok(Arc::new(metadata))
}

/// A [`SendIcebergStorage`] backed by a single local cache file, serving a large
/// file's byte ranges from local disk instead of the remote store. Reads run
/// synchronously; the chunk reader only drives this from a blocking context.
///
/// Because the shared disk cache can evict this file concurrently (eviction is
/// mtime-ordered with no in-use pinning), a local read can fail *after* the file
/// was validated. Rather than failing the query, a failed local read falls back
/// to the `source` store using the original source `path` — turning a mid-read
/// eviction into a (rare) slow read instead of an `IcebergError`.
#[derive(Debug)]
struct LocalFileStorage<S: SendIcebergStorage> {
    path: PathBuf,
    size: u64,
    source: Arc<S>,
}

impl<S: SendIcebergStorage> LocalFileStorage<S> {
    fn read_local(&self) -> std::io::Result<Bytes> {
        std::fs::read(&self.path).map(Bytes::from)
    }

    fn read_range_local(&self, range: &Range<u64>) -> std::io::Result<Bytes> {
        let mut f = std::fs::File::open(&self.path)?;
        f.seek(SeekFrom::Start(range.start))?;
        let len = range.end.saturating_sub(range.start) as usize;
        let mut buf = vec![0u8; len];
        f.read_exact(&mut buf)?;
        Ok(Bytes::from(buf))
    }
}

#[async_trait]
impl<S: SendIcebergStorage + 'static> SendIcebergStorage for LocalFileStorage<S> {
    async fn read(&self, path: &str) -> Result<Bytes> {
        match self.read_local() {
            Ok(bytes) => Ok(bytes),
            Err(e) => {
                tracing::debug!(path, error = %e, "local cache read failed; falling back to source");
                self.source.read(path).await
            }
        }
    }

    async fn read_range(&self, path: &str, range: Range<u64>) -> Result<Bytes> {
        match self.read_range_local(&range) {
            Ok(bytes) => Ok(bytes),
            Err(e) => {
                tracing::debug!(path, error = %e, "local cache range read failed; falling back to source");
                self.source.read_range(path, range).await
            }
        }
    }

    async fn file_size(&self, _path: &str) -> Result<u64> {
        Ok(self.size)
    }
}

/// A small file's bytes, as its decode reads them. It refuses every read once
/// the async read that started the decode is dropped: the small-file twin of
/// [`AbandonableStorage`].
///
/// A small file is fetched whole (or as its projected chunks) before it is
/// decoded, so the decode makes no storage reads for that storage's guard to
/// refuse. It does read every page through its `ChunkReader`, though, so the
/// check sits there, and an abandoned decode ends at its next page.
struct AbandonableChunks<R> {
    inner: R,
    abandoned: Arc<AtomicBool>,
    path: String,
}

impl<R: ChunkReader> AbandonableChunks<R> {
    /// `inner`, refusing reads once the returned guard is dropped.
    fn wrap(inner: R, path: &str) -> (Self, AbandonOnDrop) {
        let abandoned = Arc::new(AtomicBool::new(false));
        let guard = AbandonOnDrop(Arc::clone(&abandoned));
        let chunks = Self {
            inner,
            abandoned,
            path: path.to_string(),
        };
        (chunks, guard)
    }

    fn refuse_if_abandoned(&self) -> parquet::errors::Result<()> {
        if self.abandoned.load(Ordering::Acquire) {
            return Err(parquet::errors::ParquetError::General(format!(
                "read of {} abandoned: the scan that wanted it was dropped",
                self.path
            )));
        }
        Ok(())
    }
}

impl<R: ChunkReader> Length for AbandonableChunks<R> {
    fn len(&self) -> u64 {
        self.inner.len()
    }
}

impl<R: ChunkReader> ChunkReader for AbandonableChunks<R> {
    type T = R::T;

    fn get_read(&self, start: u64) -> parquet::errors::Result<Self::T> {
        self.refuse_if_abandoned()?;
        self.inner.get_read(start)
    }

    fn get_bytes(&self, start: u64, length: usize) -> parquet::errors::Result<Bytes> {
        self.refuse_if_abandoned()?;
        self.inner.get_bytes(start, length)
    }
}

/// Decode a small file's bytes (`chunks`) on a blocking thread, so the decode
/// holds no runtime worker. Dropping the future that awaits it (its scan was
/// dropped, as in [`AbandonableStorage`]) drops the guard, and the decode ends
/// at its next page instead of finishing a file no one wants.
async fn decode_small_file<R: ChunkReader + 'static>(
    chunks: R,
    path: &str,
    projected_field_ids: Vec<i32>,
    residual_filter: Option<Arc<Expression>>,
    exact_filter: Option<ExactRowFilter>,
    iceberg_schema: Option<Arc<Schema>>,
) -> Result<Vec<ColumnBatch>> {
    let (chunks, _abandon_on_drop) = AbandonableChunks::wrap(chunks, path);
    // Created here, so it keeps the read's span as its parent, and entered on
    // the blocking thread, where the decode's time is spent.
    let span = tracing::debug_span!("iceberg.decode");
    tokio::task::spawn_blocking(move || {
        let _decode_guard = span.entered();
        crate::io::arrow_reader::decode_batches_arrow(
            chunks,
            &projected_field_ids,
            residual_filter.as_deref(),
            exact_filter.as_ref(),
            iceberg_schema.as_deref(),
            None,
            None,
        )
    })
    .await
    .map_err(|e| IcebergError::Storage(format!("Blocking task failed: {e}")))?
}

/// The storage a large file's decode reads through. It refuses every read once
/// the async read that started the decode is dropped.
///
/// A large file decodes on blocking threads (see
/// [`SendParquetReader::decode_large_file`]), and dropping or aborting the
/// future that awaits them doesn't stop them. That future is dropped when the
/// file is no longer wanted: the scan's consumer has its rows (a LIMIT), the
/// query is cancelled, or a sibling slice of a row-group-parallel decode
/// failed. Each read checks first, so the decode ends at its next fetch, with
/// an error no one reads.
#[derive(Debug)]
struct AbandonableStorage<S: SendIcebergStorage> {
    inner: Arc<S>,
    abandoned: Arc<AtomicBool>,
}

/// Marks an [`AbandonableStorage`] abandoned when dropped.
struct AbandonOnDrop(Arc<AtomicBool>);

impl Drop for AbandonOnDrop {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Release);
    }
}

impl<S: SendIcebergStorage> AbandonableStorage<S> {
    /// `inner`, refusing reads once the returned guard is dropped.
    fn wrap(inner: Arc<S>) -> (Arc<Self>, AbandonOnDrop) {
        let abandoned = Arc::new(AtomicBool::new(false));
        let guard = AbandonOnDrop(Arc::clone(&abandoned));
        (Arc::new(Self { inner, abandoned }), guard)
    }

    fn refuse_if_abandoned(&self, path: &str) -> Result<()> {
        if self.abandoned.load(Ordering::Acquire) {
            return Err(IcebergError::storage(format!(
                "read of {path} abandoned: the scan that wanted it was dropped"
            )));
        }
        Ok(())
    }
}

#[async_trait]
impl<S: SendIcebergStorage + 'static> SendIcebergStorage for AbandonableStorage<S> {
    async fn read(&self, path: &str) -> Result<Bytes> {
        self.refuse_if_abandoned(path)?;
        self.inner.read(path).await
    }

    async fn read_range(&self, path: &str, range: Range<u64>) -> Result<Bytes> {
        self.refuse_if_abandoned(path)?;
        self.inner.read_range(path, range).await
    }

    async fn read_ranges(&self, path: &str, ranges: Vec<Range<u64>>) -> Result<Vec<Bytes>> {
        self.refuse_if_abandoned(path)?;
        self.inner.read_ranges(path, ranges).await
    }

    async fn file_size(&self, path: &str) -> Result<u64> {
        self.inner.file_size(path).await
    }

    async fn list_dir(&self, prefix: &str) -> Result<Vec<String>> {
        self.inner.list_dir(prefix).await
    }

    async fn list_files(&self, prefix: &str) -> Result<Vec<String>> {
        self.inner.list_files(prefix).await
    }
}

/// Total bytes the projection reads (sum of projected column chunk ranges),
/// used to decide broad-read admission for large files.
fn projected_chunk_bytes(task: &FileScanTask, metadata: &Arc<ParquetMetaData>) -> Result<u64> {
    let (_, column_indices) = if let Some(ref iceberg_schema) = task.iceberg_schema {
        build_batch_schema_with_iceberg(metadata, iceberg_schema, &task.projected_field_ids)?
    } else {
        build_batch_schema(metadata, &task.projected_field_ids)?
    };
    let real: Vec<usize> = column_indices
        .into_iter()
        .filter(|&idx| idx != NULL_COLUMN_SENTINEL)
        .collect();
    Ok(calculate_column_chunk_ranges(metadata, &real)
        .iter()
        .map(|(s, e)| e - s)
        .sum())
}

/// Send-safe Parquet reader with range-read support.
///
/// This is identical to `ParquetReader` but uses `SendIcebergStorage` instead of
/// `IcebergStorage`, producing `Send` futures for use with tokio::spawn and
/// async_trait without ?Send.
pub struct SendParquetReader<'a, S: SendIcebergStorage> {
    storage: &'a S,
    footer_cache: Option<&'a ParquetFooterCache>,
    disk_cache: Option<DiskCacheRef<'a>>,
    /// The `table-uuid` of the table whose snapshot lists the files read (see
    /// [`Self::in_table`]).
    table: Option<&'a str>,
    /// T2.3: how many of this file's row groups to decode CONCURRENTLY. `1`
    /// (the default) is the sequential single-thread decode. The scan sets this
    /// to `max(1, available_parallelism / file_concurrency)` so a single-file
    /// table (file concurrency 1) reclaims the idle cores while a many-file scan
    /// (already saturating cores via the file fan-out) stays at 1 — no
    /// oversubscription.
    rowgroup_concurrency: usize,
}

impl<'a, S: SendIcebergStorage> SendParquetReader<'a, S> {
    /// Create a new Send-safe Parquet reader.
    pub fn new(storage: &'a S) -> Self {
        Self {
            storage,
            footer_cache: None,
            disk_cache: None,
            table: None,
            rowgroup_concurrency: 1,
        }
    }

    /// Create a reader with footer caching.
    pub fn with_cache(storage: &'a S, cache: &'a ParquetFooterCache) -> Self {
        Self {
            storage,
            footer_cache: Some(cache),
            disk_cache: None,
            table: None,
            rowgroup_concurrency: 1,
        }
    }

    /// Create a reader with footer caching and the shared on-disk data-file cache.
    ///
    /// The disk cache participates in the read path's whole-file-vs-range policy:
    /// a whole file already cached is served from disk; otherwise the file is
    /// cached whole only when the read is cheap (small file) or broad (touches a
    /// large share). Narrow projections keep range-reading from source.
    ///
    /// `scope` is the storage identity `storage` reads as
    /// (`ResolvedStorage::scope` in `fluree-db-api`): cached files are keyed by
    /// it, so one identity's files never serve another's reads. The footer
    /// cache needs no scope: a footer is served only after `storage` has
    /// answered the file's size (see [`Self::read_metadata`]).
    pub fn with_caches(
        storage: &'a S,
        footer_cache: &'a ParquetFooterCache,
        disk_cache: &'a Arc<DiskArtifactCache>,
        cache_dir: &'a Path,
        scope: &'a StorageScope,
    ) -> Self {
        Self {
            storage,
            footer_cache: Some(footer_cache),
            disk_cache: Some(DiskCacheRef {
                cache: disk_cache,
                dir: cache_dir,
                scope,
                table: None,
            }),
            table: None,
            rowgroup_concurrency: 1,
        }
    }

    /// Name the table whose snapshot lists the files this reader reads, by its
    /// `table-uuid` (`TableMetadata::table_uuid`). The caches key a file whose
    /// name is not unique by its path within this table ([`TableFileKey`]);
    /// without it such a file is read from the store every time, never from a
    /// cache. A file whose name carries a UUID is cached either way.
    pub fn in_table(mut self, table_uuid: Option<&'a str>) -> Self {
        self.table = table_uuid;
        if let Some(dc) = self.disk_cache.as_mut() {
            dc.table = table_uuid;
        }
        self
    }

    /// The disk cache and the local name it keeps `path` under, when it is
    /// enabled and may keep this file ([`DiskCacheRef::local_path`]).
    fn disk_entry(&self, path: &str, file_size: u64) -> Option<(DiskCacheRef<'a>, PathBuf)> {
        let dc = self.disk_cache.filter(|dc| dc.cache.budget_bytes() > 0)?;
        let local = dc.local_path(path, file_size)?;
        Some((dc, local))
    }

    /// T2.3: set how many of a large file's row groups to decode concurrently.
    /// The scan passes `max(1, available_parallelism / file_concurrency)`; `1`
    /// (or the `FLUREE_ICEBERG_ROWGROUP_PARALLELISM` switch off) keeps the
    /// sequential single-thread decode.
    pub fn with_rowgroup_concurrency(mut self, n: usize) -> Self {
        self.rowgroup_concurrency = n.max(1);
        self
    }

    /// Read the Parquet file metadata (footer) using range reads.
    ///
    /// The footer cache is keyed by path and size alone, which is safe only
    /// because the size comes from `storage` first: a reader whose identity
    /// cannot see the file fails here, before a footer another identity cached
    /// could be served. Keep the HEAD ahead of the cache lookup
    /// (`a_cached_footer_is_served_only_after_the_store_answers_the_head`).
    pub async fn read_metadata(&self, path: &str) -> Result<Arc<ParquetMetaData>> {
        let file_size = self.storage.file_size(path).await?;
        // A file whose name is not unique is cached only within its table.
        let footer_cache = self.footer_cache.zip(TableFileKey::of(path, self.table));

        // Check cache
        if let Some((cache, key)) = &footer_cache {
            if let Some(cached) = cache.get(key.as_str(), file_size).await {
                tracing::debug!(path, "Using cached Parquet footer");
                return Ok(cached);
            }
        }

        // Read footer length (last 8 bytes: 4-byte length + 4-byte magic)
        if file_size < 12 {
            return Err(IcebergError::Storage(format!(
                "File too small to be Parquet: {file_size} bytes"
            )));
        }

        let footer_size_range = (file_size - 8)..file_size;
        let footer_size_bytes = self.storage.read_range(path, footer_size_range).await?;

        // Verify magic bytes
        if footer_size_bytes[4..8] != PARQUET_MAGIC {
            return Err(IcebergError::Storage(
                "Invalid Parquet file: missing magic bytes".to_string(),
            ));
        }

        // Parse footer length
        let footer_len = u32::from_le_bytes([
            footer_size_bytes[0],
            footer_size_bytes[1],
            footer_size_bytes[2],
            footer_size_bytes[3],
        ]) as u64;

        // Read entire footer + magic
        let footer_start = file_size.saturating_sub(8 + footer_len);
        let footer_range = footer_start..file_size;
        let footer_bytes = self.storage.read_range(path, footer_range).await?;

        // Parse using parquet-rs
        let metadata = parse_parquet_metadata_from_bytes(&footer_bytes, file_size)?;
        let metadata = Arc::new(metadata);

        // Cache the footer
        if let Some((cache, key)) = footer_cache {
            cache
                .put(key.as_str().to_string(), file_size, Arc::clone(&metadata))
                .await;
        }

        Ok(metadata)
    }

    /// The error a failed disk-cache fill of `path` reports, typed.
    ///
    /// The fill's leader gets the store's own error back (the fetch wraps it,
    /// it does not stringify it), so a denial stays
    /// [`IcebergError::StorageAccessDenied`] and a 403 surfaces as one. A
    /// waiter that joined the leader's fill is handed only the leader's text,
    /// so it asks the store once (a HEAD) and reports the store's own error
    /// from that: a denial, a refused identity, a deferred store whose build
    /// failed. Only a store that answers the HEAD leaves the fill's message.
    async fn fill_error(&self, path: &str, error: std::io::Error) -> IcebergError {
        let message = error.to_string();
        if let Some(typed) = error
            .into_inner()
            .and_then(|inner| inner.downcast::<IcebergError>().ok())
        {
            return *typed;
        }
        match self.storage.file_size(path).await {
            Err(own) => own,
            Ok(_) => IcebergError::Storage(format!("disk-cache fill: {message}")),
        }
    }

    /// Read a file scan task into column batches.
    ///
    /// Decodes via the Arrow reader (`crate::io::arrow_reader`) with:
    /// - projection pushdown (only the requested columns are read),
    /// - row-group pruning + exact row filtering from `task.residual_filter`.
    ///
    /// For files larger than 64MB, uses `RangeBackedChunkReader` for on-demand
    /// range reads instead of loading the entire file into memory.
    pub async fn read_task(&self, task: &FileScanTask) -> Result<Vec<ColumnBatch>>
    where
        S: Clone + 'static,
    {
        let file_size = task.data_file.file_size_in_bytes as u64;

        // Large files take the on-demand range-read path, which itself serves
        // from / fills the disk cache (rule 1/2) before falling back to source.
        if file_size > MAX_SPARSE_BUFFER_SIZE {
            return self.read_task_large_file(task).await;
        }

        self.read_task_small_file(task).await
    }

    /// Lever A: obtain the whole-file bytes for the cases where the disk-cache /
    /// small-file policy reads the file whole regardless of projection, WITHOUT a
    /// separate footer read. Returns `None` for files that take the sparse-range
    /// path (they keep the footer-first policy in [`Self::read_task_small_file`]).
    ///
    /// - **A2** (disk-cache hit, any size in the small-file range): the whole file
    ///   — and thus its footer — is served from the cached local bytes.
    /// - **A1** (a miss on the cheap tier `<= WHOLE_FILE_MAX_BYTES`, admitted whole
    ///   unconditionally by `admit_whole_file`'s `cheap` branch; or a
    ///   sub-[`MIN_SPARSE_FILE_BYTES`] file with no disk cache): the file is
    ///   fetched whole in one GET (single-flight, cached when a disk cache is
    ///   present), then its footer is parsed from those bytes.
    ///
    /// A larger file with a narrow projection returns `None` — that is the
    /// range-read tier, whose footer path is intentionally unchanged.
    async fn try_whole_bytes_no_footer(&self, path: &str, file_size: u64) -> Result<Option<Bytes>> {
        if let Some((dc, local)) = self.disk_entry(path, file_size) {
            // A2: whole file already local — serve footer + data from disk.
            if let Some(bytes) = read_whole_local(&local, file_size).await {
                tracing::debug!(
                    path,
                    file_size,
                    "Lever A: footer+data from disk cache (whole file)"
                );
                return Ok(Some(bytes));
            }
            // A1 (cheap tier): admitted whole unconditionally, so fetch whole
            // without the footer. Single-flight fill mirrors `read_file_for_task`.
            if file_size <= WHOLE_FILE_MAX_BYTES {
                let data = dc
                    .cache
                    .coalesced_fetch(local, || async {
                        self.storage
                            .read(path)
                            .await
                            .map(|b| b.to_vec())
                            .map_err(std::io::Error::other)
                    })
                    .await;
                let data = match data {
                    Ok(data) => data,
                    Err(e) => return Err(self.fill_error(path, e).await),
                };
                tracing::debug!(
                    path,
                    file_size,
                    "Lever A: footer+data from whole-file fetch (cheap, cached)"
                );
                return Ok(Some(Bytes::from(data)));
            }
            // Larger file, narrow projection: range-read tier (unchanged).
            return Ok(None);
        }
        // No disk cache: only the sub-`MIN_SPARSE_FILE_BYTES` correctness-floor
        // files are read whole (matches `read_file_for_task`).
        if file_size < MIN_SPARSE_FILE_BYTES {
            tracing::debug!(
                path,
                file_size,
                "Lever A: footer+data from whole small file (no disk cache)"
            );
            return Ok(Some(self.storage.read(path).await?));
        }
        Ok(None)
    }

    /// Read a small file (`<= MAX_SPARSE_BUFFER_SIZE`).
    //
    // PR-2: Lever A (footer-from-cache) fast path first — when the file is read
    // whole anyway, parse the footer from the fetched/cached bytes instead of a
    // separate 2-round-trip footer read. Sparse-range files (larger, narrow
    // projection) and the kill-switch-off case fall through to the unchanged
    // footer-first path. The four `iceberg.*` sub-spans (PR-2 phase-1 counters)
    // decompose the per-file wall; in the fast path `iceberg.read_footer` times
    // the in-memory footer parse — the ~190ms round-trip collapsed to a parse.
    async fn read_task_small_file(&self, task: &FileScanTask) -> Result<Vec<ColumnBatch>> {
        let path = &task.data_file.file_path;
        let file_size = task.data_file.file_size_in_bytes as u64;

        // Lever A fast path (default on; FLUREE_ICEBERG_FOOTER_FROM_CACHE=0 skips).
        if footer_from_cache_enabled() {
            let maybe_whole = self
                .try_whole_bytes_no_footer(path, file_size)
                .instrument(tracing::debug_span!("iceberg.fetch_bytes"))
                .await?;
            if let Some(file_bytes) = maybe_whole {
                // Parse+validate the footer from the in-memory bytes (no I/O).
                // `decode_batches_arrow` re-derives it from the same bytes; this
                // parse is the early validation and the footer-cost counter.
                {
                    let _footer_guard = tracing::debug_span!("iceberg.read_footer").entered();
                    metadata_from_whole_bytes(&file_bytes)?;
                }
                return decode_small_file(
                    file_bytes,
                    path,
                    task.projected_field_ids.clone(),
                    task.residual_filter.clone(),
                    task.exact_filter.clone(),
                    task.iceberg_schema.clone(),
                )
                .await;
            }
        }

        // Unchanged path: footer first (range reads), then the policy-driven fetch
        // of the projected column chunks (sparse) or the whole file.
        let metadata = self
            .read_metadata(path)
            .instrument(tracing::debug_span!("iceberg.read_footer"))
            .await?;

        // Resolve the projected Parquet column indices so the sparse-range read
        // fetches exactly the column chunks the Arrow reader will decode.
        let (_, column_indices) = {
            let _plan_guard = tracing::debug_span!("iceberg.plan_columns").entered();
            if let Some(ref iceberg_schema) = task.iceberg_schema {
                build_batch_schema_with_iceberg(
                    &metadata,
                    iceberg_schema,
                    &task.projected_field_ids,
                )?
            } else {
                build_batch_schema(&metadata, &task.projected_field_ids)?
            }
        };

        let real_column_indices: Vec<usize> = column_indices
            .iter()
            .copied()
            .filter(|&idx| idx != NULL_COLUMN_SENTINEL)
            .collect();

        // Read the file bytes via range reads for the needed column chunks.
        let file_bytes = self
            .read_file_for_task(path, task, &real_column_indices, &metadata)
            .instrument(tracing::debug_span!("iceberg.fetch_bytes"))
            .await?;

        // Decode the range-read bytes with native projection + row-group pruning
        // + exact row filtering. `Bytes` is a `ChunkReader`, so the Arrow reader
        // reuses the exact bytes fetched above.
        decode_small_file(
            file_bytes,
            path,
            task.projected_field_ids.clone(),
            task.residual_filter.clone(),
            task.exact_filter.clone(),
            task.iceberg_schema.clone(),
        )
        .await
    }

    /// Read a large file, applying the disk-cache policy before falling back to
    /// on-demand range reads from source:
    ///   1. a validly cached whole file → range-read lazily from local disk;
    ///   2. a broad read of a large file within the fill ceiling → fill once
    ///      (coalesced), then range-read from local;
    ///   3. otherwise → range-read from source on demand, uncached.
    async fn read_task_large_file(&self, task: &FileScanTask) -> Result<Vec<ColumnBatch>>
    where
        S: Clone + 'static,
    {
        let path = task.data_file.file_path.clone();
        let file_size = task.data_file.file_size_in_bytes as u64;
        let projected_field_ids = task.projected_field_ids.clone();
        let residual_filter = task.residual_filter.clone();
        let exact_filter = task.exact_filter.clone();
        let iceberg_schema = task.iceberg_schema.clone();
        let runtime = Handle::current();

        if let Some((dc, local)) = self.disk_entry(&path, file_size) {
            // Rule 1: serve a validly cached whole file as lazy local ranges.
            if holds_whole_file(&local, file_size) {
                tracing::debug!(path = %path, file_size, "Iceberg disk-cache hit (large)");
                let storage = Arc::new(LocalFileStorage {
                    path: local,
                    size: file_size,
                    source: Arc::new(self.storage.clone()),
                });
                return Self::decode_large_file(
                    storage,
                    path,
                    file_size,
                    projected_field_ids,
                    residual_filter,
                    exact_filter,
                    iceberg_schema,
                    runtime,
                    None,
                    self.rowgroup_concurrency,
                )
                .await;
            }
            // Rule 2: admit a broad read of a large file within the fill ceiling.
            // Fill once (coalesced) then serve from local; narrow large reads
            // skip this and range-read from source.
            if file_size <= LARGE_FILE_ADMIT_MAX_BYTES {
                let metadata = self.read_metadata(&path).await?;
                let projected_bytes = projected_chunk_bytes(task, &metadata)?;
                if admit_whole_file(file_size, projected_bytes) {
                    let filled = dc
                        .cache
                        .coalesced_fetch(local.clone(), || async {
                            self.storage
                                .read(&path)
                                .await
                                .map(|b| b.to_vec())
                                .map_err(std::io::Error::other)
                        })
                        .await;
                    if let Err(e) = filled {
                        return Err(self.fill_error(&path, e).await);
                    }
                    tracing::debug!(path = %path, file_size, "Iceberg disk-cache fill (large, broad)");
                    let storage = Arc::new(LocalFileStorage {
                        path: local,
                        size: file_size,
                        source: Arc::new(self.storage.clone()),
                    });
                    return Self::decode_large_file(
                        storage,
                        path,
                        file_size,
                        projected_field_ids,
                        residual_filter,
                        exact_filter,
                        iceberg_schema,
                        runtime,
                        None,
                        self.rowgroup_concurrency,
                    )
                    .await;
                }
            }
        }

        tracing::info!(file_size, path = %path, "Using range-backed chunk reader (source)");
        let storage = Arc::new(self.storage.clone());
        Self::decode_large_file(
            storage,
            path,
            file_size,
            projected_field_ids,
            residual_filter,
            exact_filter,
            iceberg_schema,
            runtime,
            None,
            self.rowgroup_concurrency,
        )
        .await
    }

    /// Decode a large Parquet file by streaming byte ranges from `storage` (the
    /// source store or a local cache file) via `RangeBackedChunkReader`,
    /// projecting only the requested columns. Runs the sync decode on a blocking
    /// thread.
    ///
    /// `max_rows` bounds the decode to a cheap first-row-group "peek" (see
    /// [`crate::io::arrow_reader::decode_batches_arrow`]); `None` decodes the
    /// whole projected file.
    // Params mirror the `FileScanTask` fields already destructured for the
    // `spawn_blocking` move plus the storage/runtime/budget; bundling them would
    // not clarify this internal helper.
    #[expect(clippy::too_many_arguments)]
    async fn decode_large_file<St: SendIcebergStorage + 'static>(
        storage: Arc<St>,
        path: String,
        file_size: u64,
        projected_field_ids: Vec<i32>,
        residual_filter: Option<Arc<Expression>>,
        exact_filter: Option<ExactRowFilter>,
        iceberg_schema: Option<Arc<Schema>>,
        runtime: Handle,
        max_rows: Option<usize>,
        rowgroup_concurrency: usize,
    ) -> Result<Vec<ColumnBatch>> {
        // Every blocking decode below reads through this storage. Dropping this
        // future (its scan was dropped, or a sibling slice failed and returned
        // early) drops the guard, and those decodes stop at their next fetch
        // instead of reading the rest of the file.
        let (storage, _abandon_on_drop) = AbandonableStorage::wrap(storage);

        // T2.3: decode this file's row groups across up to `rowgroup_concurrency`
        // blocking tasks (each a contiguous slice of the row groups) when the scan
        // granted concurrency > 1 — a single-file table otherwise decodes on ONE
        // core while the other vCPUs sit idle. Row groups are independently
        // decodable, so the union of the tasks' rows equals a sequential decode's
        // (order-independent for a scan). Declines to the sequential single-thread
        // decode for: the switch off; a bounded `max_rows` peek (decline (v) — a
        // small budget wants only the first row group, so parallelizing would
        // decode groups a sequential read would skip); and a single row group.
        if rowgroup_concurrency > 1 && max_rows.is_none() && rowgroup_parallelism_enabled() {
            // One footer read to size the fan and honor the single-group decline.
            let num_row_groups = {
                let storage = Arc::clone(&storage);
                let path = path.clone();
                let runtime = runtime.clone();
                tokio::task::spawn_blocking(move || {
                    let cr = RangeBackedChunkReader::new(storage, path, file_size, runtime);
                    crate::io::arrow_reader::read_num_row_groups(cr)
                })
                .await
                .map_err(|e| IcebergError::Storage(format!("Blocking task failed: {e}")))??
            };
            let n_tasks = rowgroup_concurrency.min(num_row_groups);
            if n_tasks > 1 {
                let mut handles = Vec::with_capacity(n_tasks);
                for chunk in split_row_groups(num_row_groups, n_tasks) {
                    let storage = Arc::clone(&storage);
                    let path = path.clone();
                    let projected = projected_field_ids.clone();
                    let residual = residual_filter.clone();
                    let exact = exact_filter.clone();
                    let schema = iceberg_schema.clone();
                    let runtime = runtime.clone();
                    handles.push(tokio::task::spawn_blocking(move || {
                        let cr = RangeBackedChunkReader::new(storage, path, file_size, runtime);
                        crate::io::arrow_reader::decode_batches_arrow(
                            cr,
                            &projected,
                            residual.as_deref(),
                            exact.as_ref(),
                            schema.as_deref(),
                            None,
                            Some(&chunk),
                        )
                    }));
                }
                let mut out = Vec::new();
                for h in handles {
                    out.extend(h.await.map_err(|e| {
                        IcebergError::Storage(format!("Blocking task failed: {e}"))
                    })??);
                }
                return Ok(out);
            }
        }

        // Sequential decode (default / declined): native projection + row-group
        // pruning + row filtering over the range-backed reader (skipped row
        // groups' column chunks are never fetched).
        tokio::task::spawn_blocking(move || {
            let chunk_reader = RangeBackedChunkReader::new(storage, path, file_size, runtime);
            crate::io::arrow_reader::decode_batches_arrow(
                chunk_reader,
                &projected_field_ids,
                residual_filter.as_deref(),
                exact_filter.as_ref(),
                iceberg_schema.as_deref(),
                max_rows,
                None,
            )
        })
        .await
        .map_err(|e| IcebergError::Storage(format!("Blocking task failed: {e}")))?
    }

    /// Read at most `max_rows` rows from the **first row group** of the task's
    /// file — a bounded, cheap "peek" for row previews and the LLM data sampler.
    ///
    /// Unlike [`Self::read_task`], this never reads the whole file: it drives the
    /// range-backed chunk reader against the source store, and the row-group-0
    /// restriction + row budget in
    /// `crate::io::arrow_reader::decode_batches_arrow`
    /// mean only the footer plus the first row group's projected column chunks are
    /// fetched, whatever the file size. It therefore returns at most
    /// `min(max_rows, rows-in-first-row-group)` rows and does **not** fill the
    /// disk cache (a peek should not pull a whole file into it).
    pub async fn read_task_sample(
        &self,
        task: &FileScanTask,
        max_rows: usize,
    ) -> Result<Vec<ColumnBatch>>
    where
        S: Clone + 'static,
    {
        if max_rows == 0 {
            return Ok(Vec::new());
        }
        let path = task.data_file.file_path.clone();
        let file_size = task.data_file.file_size_in_bytes as u64;
        let storage = Arc::new(self.storage.clone());
        Self::decode_large_file(
            storage,
            path,
            file_size,
            task.projected_field_ids.clone(),
            task.residual_filter.clone(),
            task.exact_filter.clone(),
            task.iceberg_schema.clone(),
            Handle::current(),
            Some(max_rows),
            1,
        )
        .await
    }

    /// Read file bytes needed for the task using range reads (small files only).
    async fn read_file_for_task(
        &self,
        path: &str,
        task: &FileScanTask,
        real_column_indices: &[usize],
        metadata: &Arc<ParquetMetaData>,
    ) -> Result<Bytes> {
        let file_size = task.data_file.file_size_in_bytes as u64;

        // Column chunk ranges for the projection (metadata-only, no I/O). These
        // drive the disk-cache whole-file-vs-range decision below.
        let column_ranges = calculate_column_chunk_ranges(metadata, real_column_indices);

        // Disk-cache policy, decided here because the footer metadata now tells us
        // how much of the file this query actually fetches:
        //   1. serve a whole file already cached on disk;
        //   2. otherwise cache + read the whole file when the read is cheap (small
        //      file) or broad (projection touches a large share);
        //   3. otherwise range-read the projected chunks and do not cache.
        if let Some((dc, local)) = self.disk_entry(path, file_size) {
            if let Some(bytes) = read_whole_local(&local, file_size).await {
                tracing::debug!(path, file_size, "Iceberg disk-cache hit (whole file)");
                return Ok(bytes);
            }
            let projected_bytes: u64 = column_ranges.iter().map(|(s, e)| e - s).sum();
            if admit_whole_file(file_size, projected_bytes) {
                tracing::debug!(
                    path,
                    file_size,
                    projected_bytes,
                    "Iceberg disk-cache fill (whole file)"
                );
                // Single-flight: concurrent queries touching the same file share
                // one S3 GET + one cache write instead of each fetching the whole
                // file. `coalesced_fetch` writes the bytes to `local` on success.
                let data = dc
                    .cache
                    .coalesced_fetch(local, || async {
                        self.storage
                            .read(path)
                            .await
                            .map(|b| b.to_vec())
                            .map_err(std::io::Error::other)
                    })
                    .await;
                return match data {
                    Ok(data) => Ok(Bytes::from(data)),
                    Err(e) => Err(self.fill_error(path, e).await),
                };
            }
        } else if file_size < MIN_SPARSE_FILE_BYTES {
            // No disk cache: keep the small-file correctness behavior (read whole
            // to avoid a sparse buffer missing chunks the reader needs).
            tracing::debug!(path, file_size, "Reading entire small Parquet file");
            return self.storage.read(path).await;
        }

        // Rule 3 / sparse path: range-read the projected column chunks + footer.
        // Calculate footer range
        let footer_and_size = self
            .storage
            .read_range(path, (file_size - 8)..file_size)
            .await?;
        let footer_len = u32::from_le_bytes([
            footer_and_size[0],
            footer_and_size[1],
            footer_and_size[2],
            footer_and_size[3],
        ]) as u64;
        let footer_start = file_size.saturating_sub(8 + footer_len);

        // Collect all ranges: column chunks + footer
        let mut all_ranges: Vec<(u64, u64)> = column_ranges;
        all_ranges.push((footer_start, file_size));

        // Coalesce nearby ranges
        let coalesced = coalesce_ranges(&mut all_ranges, 64 * 1024);

        // Calculate total bytes to fetch
        let total_fetch: u64 = coalesced.iter().map(|(s, e)| e - s).sum();

        tracing::debug!(
            file_size,
            num_ranges = coalesced.len(),
            total_fetch_bytes = total_fetch,
            savings_pct = ((file_size - total_fetch) * 100 / file_size.max(1)),
            "Range-reading Parquet file"
        );

        // Item 12 (B1-AppD): fetch the coalesced ranges via `read_ranges` — bounded
        // concurrent GETs on S3 (order-preserving), sequential on other backends
        // (incl. the local-file wrapper, where the default sequential impl already
        // does the right thing). Bytes return in input order → zip to their starts.
        let range_reqs: Vec<std::ops::Range<u64>> = coalesced.iter().map(|(s, e)| *s..*e).collect();
        let range_bytes = self.storage.read_ranges(path, range_reqs).await?;
        let range_data: Vec<(u64, Bytes)> =
            coalesced.iter().map(|(s, _)| *s).zip(range_bytes).collect();

        // Assemble into sparse buffer
        let sparse_buffer = assemble_sparse_buffer(file_size as usize, range_data);

        Ok(Bytes::from(sparse_buffer))
    }
}

/// Coalesce byte ranges that are within `gap_threshold` of each other.
fn coalesce_ranges(ranges: &mut [(u64, u64)], gap_threshold: u64) -> Vec<(u64, u64)> {
    if ranges.is_empty() {
        return Vec::new();
    }

    ranges.sort_by_key(|(start, _)| *start);

    let mut coalesced = Vec::new();
    let mut current_start = ranges[0].0;
    let mut current_end = ranges[0].1;

    for &(start, end) in ranges.iter().skip(1) {
        if start <= current_end + gap_threshold {
            current_end = current_end.max(end);
        } else {
            coalesced.push((current_start, current_end));
            current_start = start;
            current_end = end;
        }
    }
    coalesced.push((current_start, current_end));

    coalesced
}

/// Assemble fetched ranges into a sparse buffer at correct file offsets.
fn assemble_sparse_buffer(file_size: usize, ranges: Vec<(u64, Bytes)>) -> Vec<u8> {
    let mut buffer = vec![0u8; file_size];

    for (offset, data) in ranges {
        let start = offset as usize;
        let end = start + data.len();
        if end <= file_size {
            buffer[start..end].copy_from_slice(&data);
        }
    }

    buffer
}

#[cfg(test)]
mod tests {
    use super::*;

    const MIB: u64 = 1024 * 1024;

    /// In-memory source store standing in for S3, used to prove the local-cache
    /// fallback reads from source when the cache file is gone.
    #[derive(Debug, Clone)]
    struct InMemorySource {
        bytes: Bytes,
    }

    #[async_trait]
    impl SendIcebergStorage for InMemorySource {
        async fn read(&self, _path: &str) -> Result<Bytes> {
            Ok(self.bytes.clone())
        }

        async fn read_range(&self, _path: &str, range: Range<u64>) -> Result<Bytes> {
            let start = (range.start as usize).min(self.bytes.len());
            let end = (range.end as usize).min(self.bytes.len());
            Ok(self.bytes.slice(start..end))
        }

        async fn file_size(&self, _path: &str) -> Result<u64> {
            Ok(self.bytes.len() as u64)
        }
    }

    #[test]
    fn admit_caches_cheap_small_files_for_any_projection() {
        // Rule 2a: a small file is cached whole even for a 1-byte projection.
        assert!(admit_whole_file(8 * MIB, 1));
        assert!(admit_whole_file(WHOLE_FILE_MAX_BYTES, 0));
    }

    #[test]
    fn admit_caches_large_files_only_when_broad() {
        let big = 100 * MIB;
        // Narrow projection of a large file: keep range-reading, do not cache.
        assert!(!admit_whole_file(big, 10 * MIB));
        // Broad projection (>= 50% by bytes): cache the whole file.
        assert!(admit_whole_file(big, 50 * MIB));
        assert!(admit_whole_file(big, 90 * MIB));
    }

    #[test]
    fn admit_share_boundary_is_inclusive() {
        let n = 64 * MIB;
        let at_threshold = n * WHOLE_FILE_MIN_SHARE_PCT / 100;
        assert!(admit_whole_file(n, at_threshold));
        assert!(!admit_whole_file(n, at_threshold - 1));
    }

    fn fresh_cache_dir(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("fluree_iceberg_cache_test_{name}"));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[test]
    fn local_path_keys_on_size() {
        let dir = fresh_cache_dir("key");
        let cache = DiskArtifactCache::for_dir(&dir);
        let shared = StorageScope::shared();
        let dc = DiskCacheRef {
            cache: &cache,
            dir: &dir,
            scope: &shared,
            table: None,
        };
        // The same source path at a different size maps to a different cache
        // file, so a hit can never serve bytes of the wrong length.
        assert_ne!(
            dc.local_path("s3://b/f-04a19799-3782-4e94-86ab-2fad4579b3ba.parquet", 100)
                .unwrap(),
            dc.local_path("s3://b/f-04a19799-3782-4e94-86ab-2fad4579b3ba.parquet", 200)
                .unwrap()
        );
    }

    #[test]
    fn valid_local_requires_a_matching_size_on_disk() {
        let dir = fresh_cache_dir("valid");
        let cache = DiskArtifactCache::for_dir(&dir);
        let shared = StorageScope::shared();
        let dc = DiskCacheRef {
            cache: &cache,
            dir: &dir,
            scope: &shared,
            table: None,
        };
        let src = "s3://b/f-04a19799-3782-4e94-86ab-2fad4579b3ba.parquet";
        let at = |size| dc.local_path(src, size).unwrap();
        assert!(!holds_whole_file(&at(4), 4), "absent file is not valid");
        std::fs::write(at(4), b"abcd").unwrap();
        assert!(holds_whole_file(&at(4), 4), "exact size is a hit");
        assert!(
            !holds_whole_file(&at(5), 5),
            "a different expected size names a different (absent) path"
        );
    }

    #[test]
    fn the_shared_scope_keeps_the_name_cached_files_had_before_scopes() {
        // Pinned literally: every data file an install cached before storage
        // scopes existed is still found under the default configuration.
        let dir = fresh_cache_dir("shared_name");
        let cache = DiskArtifactCache::for_dir(&dir);
        let shared = StorageScope::shared();
        let dc = DiskCacheRef {
            cache: &cache,
            dir: &dir,
            scope: &shared,
            table: None,
        };
        let h = xxhash_rust::xxh64::xxh64(
            b"s3://b/data/f-04a19799-3782-4e94-86ab-2fad4579b3ba.parquet",
            0,
        );
        assert_eq!(
            dc.local_path(
                "s3://b/data/f-04a19799-3782-4e94-86ab-2fad4579b3ba.parquet",
                4096
            ),
            Some(dir.join(format!("iceberg-{h:016x}-4096.parquet")))
        );
        let scoped = StorageScope::of(&[("kind", "google"), ("principal", "a@p.iam")]);
        let dc = DiskCacheRef {
            cache: &cache,
            dir: &dir,
            scope: &scoped,
            table: None,
        };
        assert_ne!(
            dc.local_path(
                "s3://b/data/f-04a19799-3782-4e94-86ab-2fad4579b3ba.parquet",
                4096
            ),
            Some(dir.join(format!("iceberg-{h:016x}-4096.parquet")))
        );
    }

    /// A source store that answers every read with its own bytes, optionally
    /// holding each read until released (to overlap two fills).
    #[derive(Debug, Clone)]
    struct GatedSource {
        bytes: Bytes,
        gate: Option<Arc<tokio::sync::Semaphore>>,
        reads: Arc<std::sync::atomic::AtomicUsize>,
    }

    impl GatedSource {
        fn new(fill: u8, len: usize) -> Self {
            Self {
                bytes: Bytes::from(vec![fill; len]),
                gate: None,
                reads: Arc::default(),
            }
        }
    }

    #[async_trait]
    impl SendIcebergStorage for GatedSource {
        async fn read(&self, _path: &str) -> Result<Bytes> {
            self.reads.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            if let Some(gate) = &self.gate {
                let _permit = gate.acquire().await.expect("gate open");
            }
            Ok(self.bytes.clone())
        }

        async fn read_range(&self, _path: &str, range: Range<u64>) -> Result<Bytes> {
            Ok(self.bytes.slice(range.start as usize..range.end as usize))
        }

        async fn file_size(&self, _path: &str) -> Result<u64> {
            Ok(self.bytes.len() as u64)
        }
    }

    #[tokio::test]
    async fn two_identities_reading_one_path_never_share_a_cached_file() {
        let dir = fresh_cache_dir("cross_identity");
        let cache = DiskArtifactCache::for_dir(&dir);
        let footers = ParquetFooterCache::new(8);
        let path = "gs://lake/data/f-04a19799-3782-4e94-86ab-2fad4579b3ba.parquet";
        let alice = StorageScope::of(&[("kind", "google"), ("principal", "alice@p.iam")]);
        let bob = StorageScope::of(&[("kind", "google"), ("principal", "bob@p.iam")]);
        let alice_store = GatedSource::new(b'A', 64);
        let bob_store = GatedSource::new(b'B', 64);

        let read = |store: &GatedSource, scope: &StorageScope| {
            let store = store.clone();
            let scope = scope.clone();
            let footers = &footers;
            let cache = &cache;
            let dir = &dir;
            async move {
                SendParquetReader::with_caches(&store, footers, cache, dir, &scope)
                    .try_whole_bytes_no_footer(path, 64)
                    .await
                    .unwrap()
                    .unwrap()
            }
        };
        assert!(read(&alice_store, &alice).await.iter().all(|b| *b == b'A'));
        // Bob's read is a miss under his own scope: he gets his store's bytes,
        // and his store was asked.
        assert!(read(&bob_store, &bob).await.iter().all(|b| *b == b'B'));
        assert_eq!(bob_store.reads.load(std::sync::atomic::Ordering::SeqCst), 1);
        // Each is now served from disk under its own scope.
        assert!(read(&alice_store, &alice).await.iter().all(|b| *b == b'A'));
        assert_eq!(
            alice_store.reads.load(std::sync::atomic::Ordering::SeqCst),
            1
        );

        // The control: under one shared scope the second reader IS handed the
        // first one's bytes without its store being asked — what the scope
        // prevents.
        let shared = StorageScope::shared();
        let shared_dir = fresh_cache_dir("cross_identity_control");
        let shared_cache = DiskArtifactCache::for_dir(&shared_dir);
        let first = GatedSource::new(b'A', 64);
        let second = GatedSource::new(b'B', 64);
        for (store, expected) in [(&first, b'A'), (&second, b'A')] {
            let bytes = SendParquetReader::with_caches(
                store,
                &footers,
                &shared_cache,
                &shared_dir,
                &shared,
            )
            .try_whole_bytes_no_footer(path, 64)
            .await
            .unwrap()
            .unwrap();
            assert!(bytes.iter().all(|b| *b == expected));
        }
        assert_eq!(second.reads.load(std::sync::atomic::Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn two_identities_never_join_one_single_flight_fill() {
        // Alice's fill is held open; Bob's fill of the same path under another
        // scope must complete on its own rather than wait for (and be handed)
        // Alice's bytes.
        let dir = fresh_cache_dir("cross_identity_fill");
        let cache = DiskArtifactCache::for_dir(&dir);
        let footers = Arc::new(ParquetFooterCache::new(8));
        let path = "gs://lake/data/held-6f7ca784-ea3b-46e0-9dfa-5f2a72a28851.parquet";
        let gate = Arc::new(tokio::sync::Semaphore::new(0));
        let mut alice_store = GatedSource::new(b'A', 64);
        alice_store.gate = Some(Arc::clone(&gate));
        let alice = StorageScope::of(&[("kind", "google"), ("principal", "alice@p.iam")]);
        let alice_fill = {
            let (cache, dir, footers) = (Arc::clone(&cache), dir.clone(), Arc::clone(&footers));
            tokio::spawn(async move {
                SendParquetReader::with_caches(&alice_store, &footers, &cache, &dir, &alice)
                    .try_whole_bytes_no_footer(path, 64)
                    .await
                    .unwrap()
                    .unwrap()
            })
        };
        // Let Alice's fill become the in-flight leader.
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;

        let bob_store = GatedSource::new(b'B', 64);
        let bob = StorageScope::of(&[("kind", "google"), ("principal", "bob@p.iam")]);
        let bob_bytes = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            SendParquetReader::with_caches(&bob_store, &footers, &cache, &dir, &bob)
                .try_whole_bytes_no_footer(path, 64),
        )
        .await
        .expect("Bob's fill waited on Alice's: the single-flight key is not scoped")
        .unwrap()
        .unwrap();
        assert!(bob_bytes.iter().all(|b| *b == b'B'));

        gate.add_permits(1);
        assert!(alice_fill.await.unwrap().iter().all(|b| *b == b'A'));
    }

    /// A table deleted and written again at its location can reuse a data
    /// file's name, and its size, for other bytes. A name without a UUID is
    /// cached only within the table that lists it, so the new table is never
    /// handed the old one's bytes; read without its table, it is not cached.
    #[tokio::test]
    async fn a_reused_file_name_is_cached_only_within_its_table() {
        use std::sync::atomic::Ordering::SeqCst;
        let dir = fresh_cache_dir("reused_name");
        let cache = DiskArtifactCache::for_dir(&dir);
        let footers = ParquetFooterCache::new(8);
        let scope = StorageScope::shared();
        let path = "file:///w/db/people/data/part-00000.parquet";
        let read = |store: &GatedSource, table: Option<&'static str>| {
            let store = store.clone();
            let (footers, cache, dir, scope) = (&footers, &cache, &dir, &scope);
            async move {
                SendParquetReader::with_caches(&store, footers, cache, dir, scope)
                    .in_table(table)
                    .try_whole_bytes_no_footer(path, 64)
                    .await
                    .unwrap()
                    .unwrap()
            }
        };

        let first = GatedSource::new(b'A', 64);
        assert!(read(&first, Some("table-1"))
            .await
            .iter()
            .all(|b| *b == b'A'));
        assert!(read(&first, Some("table-1"))
            .await
            .iter()
            .all(|b| *b == b'A'));
        assert_eq!(first.reads.load(SeqCst), 1, "kept within its own table");

        // The table written again: same path, same size, other bytes.
        let second = GatedSource::new(b'B', 64);
        assert!(
            read(&second, Some("table-2"))
                .await
                .iter()
                .all(|b| *b == b'B'),
            "the new table was handed the bytes of the table it replaced"
        );
        assert_eq!(second.reads.load(SeqCst), 1);

        // Without its table the file is read from the store every time.
        let unplaced = GatedSource::new(b'C', 64);
        for _ in 0..2 {
            assert!(read(&unplaced, None).await.iter().all(|b| *b == b'C'));
        }
        assert_eq!(unplaced.reads.load(SeqCst), 2, "never cached");
    }

    /// The footer cache keys a file whose name is not unique within its
    /// table, and does not keep it when the table is not known.
    #[tokio::test]
    async fn a_reused_file_names_footer_is_cached_only_within_its_table() {
        let source = InMemorySource {
            bytes: multitype_parquet(),
        };
        let size = source.bytes.len() as u64;
        let footers = ParquetFooterCache::new(8);
        let path = "file:///w/db/people/data/part-00000.parquet";

        SendParquetReader::with_cache(&source, &footers)
            .read_metadata(path)
            .await
            .unwrap();
        assert!(
            footers.get(path, size).await.is_none(),
            "kept without a table"
        );

        SendParquetReader::with_cache(&source, &footers)
            .in_table(Some("table-1"))
            .read_metadata(path)
            .await
            .unwrap();
        let within = TableFileKey::of(path, Some("table-1")).unwrap();
        assert!(footers.get(within.as_str(), size).await.is_some());
        assert!(footers.get(path, size).await.is_none());
        let other = TableFileKey::of(path, Some("table-2")).unwrap();
        assert!(footers.get(other.as_str(), size).await.is_none());
    }

    /// A store that refuses the object with `refusal` (a 403's denial, a
    /// refused identity, a deferred build's failure): its reads (optionally
    /// held until released) and its HEADs fail with it, counted.
    #[derive(Debug, Clone)]
    struct Refusing {
        refusal: IcebergError,
        gate: Option<Arc<tokio::sync::Semaphore>>,
        reads: Arc<std::sync::atomic::AtomicUsize>,
        heads: Arc<std::sync::atomic::AtomicUsize>,
    }

    fn denial() -> IcebergError {
        IcebergError::StorageAccessDenied {
            scheme: "gs",
            bucket: "lake".to_string(),
            key: "data/small.parquet".to_string(),
            region: None,
            message: "403".to_string(),
        }
    }

    #[async_trait]
    impl SendIcebergStorage for Refusing {
        async fn read(&self, _path: &str) -> Result<Bytes> {
            self.reads.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            if let Some(gate) = &self.gate {
                let _permit = gate.acquire().await.expect("gate open");
            }
            Err(self.refusal.clone())
        }
        async fn read_range(&self, _path: &str, _range: Range<u64>) -> Result<Bytes> {
            Err(self.refusal.clone())
        }
        async fn file_size(&self, _path: &str) -> Result<u64> {
            self.heads.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Err(self.refusal.clone())
        }
    }

    #[tokio::test]
    async fn a_denied_small_file_fill_is_a_typed_denial_for_its_leader_and_its_waiters() {
        let refusals = [
            ("denied_fill", denial()),
            (
                "refused_identity_fill",
                IcebergError::HostIdentityRefused {
                    kind: crate::host_identity::HostIdentityKind::Aws,
                },
            ),
            (
                "unvended_fill",
                IcebergError::CatalogCredentialsNotVended {
                    catalog_uri: "https://cat.example/v1".to_string(),
                },
            ),
        ];
        for (name, refusal) in refusals {
            refused_fill_reports_the_stores_own_error(name, refusal).await;
        }
    }

    async fn refused_fill_reports_the_stores_own_error(name: &str, refusal: IcebergError) {
        let expected = format!("{refusal:?}");
        let dir = fresh_cache_dir(name);
        let cache = DiskArtifactCache::for_dir(&dir);
        let footers = Arc::new(ParquetFooterCache::new(8));
        let scope = StorageScope::shared();
        let path = "gs://lake/data/small-c2852ed8-7594-407b-9b93-20238dcdfef2.parquet";

        // One reader: the fill's leader gets the store's own error back.
        let store = Refusing {
            refusal: refusal.clone(),
            gate: None,
            reads: Arc::default(),
            heads: Arc::default(),
        };
        let err = SendParquetReader::with_caches(&store, &footers, &cache, &dir, &scope)
            .try_whole_bytes_no_footer(path, 64)
            .await
            .unwrap_err();
        assert_eq!(format!("{err:?}"), expected);
        assert_eq!(
            store.heads.load(std::sync::atomic::Ordering::SeqCst),
            0,
            "the leader reports the read's own error, not a HEAD's"
        );

        // Two readers of one file: the second joins the first's fill and is
        // handed only its text, yet still reports the store's error typed.
        let gate = Arc::new(tokio::sync::Semaphore::new(0));
        let held = Refusing {
            refusal,
            gate: Some(Arc::clone(&gate)),
            reads: Arc::default(),
            heads: Arc::default(),
        };
        let leader = {
            let (held, cache, dir, footers, scope) = (
                held.clone(),
                Arc::clone(&cache),
                dir.clone(),
                Arc::clone(&footers),
                scope.clone(),
            );
            tokio::spawn(async move {
                SendParquetReader::with_caches(&held, &footers, &cache, &dir, &scope)
                    .try_whole_bytes_no_footer(path, 64)
                    .await
            })
        };
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        let waiter = {
            let (held, cache, dir, footers, scope) = (
                held.clone(),
                Arc::clone(&cache),
                dir.clone(),
                Arc::clone(&footers),
                scope.clone(),
            );
            tokio::spawn(async move {
                SendParquetReader::with_caches(&held, &footers, &cache, &dir, &scope)
                    .try_whole_bytes_no_footer(path, 64)
                    .await
            })
        };
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        gate.add_permits(2);
        for outcome in [leader.await.unwrap(), waiter.await.unwrap()] {
            let err = outcome.unwrap_err();
            assert_eq!(format!("{err:?}"), expected);
        }
        assert_eq!(
            held.reads.load(std::sync::atomic::Ordering::SeqCst),
            1,
            "the waiter joined the leader's fill rather than reading itself"
        );
        assert_eq!(
            held.heads.load(std::sync::atomic::Ordering::SeqCst),
            1,
            "only the waiter asks the store, once"
        );
    }

    #[tokio::test]
    async fn a_cached_footer_is_served_only_after_the_store_answers_the_head() {
        /// A store that refuses every request, as one whose identity cannot
        /// see the file does.
        #[derive(Debug, Clone)]
        struct Denied {
            heads: Arc<std::sync::atomic::AtomicUsize>,
        }
        #[async_trait]
        impl SendIcebergStorage for Denied {
            async fn read(&self, _path: &str) -> Result<Bytes> {
                Err(IcebergError::storage("denied"))
            }
            async fn read_range(&self, _path: &str, _range: Range<u64>) -> Result<Bytes> {
                Err(IcebergError::storage("denied"))
            }
            async fn file_size(&self, _path: &str) -> Result<u64> {
                self.heads.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                Err(IcebergError::StorageAccessDenied {
                    scheme: "gs",
                    bucket: "lake".to_string(),
                    key: "data/f.parquet".to_string(),
                    region: None,
                    message: "403".to_string(),
                })
            }
        }

        let path = "gs://lake/data/f-04a19799-3782-4e94-86ab-2fad4579b3ba.parquet";
        let footers = ParquetFooterCache::new(8);
        // Another identity read (and cached) the footer.
        let allowed = InMemorySource {
            bytes: multitype_parquet(),
        };
        SendParquetReader::with_cache(&allowed, &footers)
            .read_metadata(path)
            .await
            .expect("the allowed identity reads the footer");
        assert!(footers
            .get(path, allowed.bytes.len() as u64)
            .await
            .is_some());

        // An identity that cannot see the file is refused at the HEAD, never
        // handed the cached footer.
        let denied = Denied {
            heads: Arc::default(),
        };
        let err = SendParquetReader::with_cache(&denied, &footers)
            .read_metadata(path)
            .await
            .expect_err("a cached footer must not answer a reader the store refuses");
        assert!(
            matches!(err, IcebergError::StorageAccessDenied { .. }),
            "{err:?}"
        );
        assert_eq!(denied.heads.load(std::sync::atomic::Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn read_whole_local_rejects_a_wrong_size_file() {
        let dir = fresh_cache_dir("read");
        let path = dir.join("blob.parquet");
        std::fs::write(&path, b"abcd").unwrap();
        assert!(read_whole_local(&path, 4).await.is_some());
        assert!(read_whole_local(&path, 5).await.is_none());
        assert!(read_whole_local(&dir.join("missing"), 4).await.is_none());
    }

    #[tokio::test]
    async fn local_file_storage_serves_positioned_ranges() {
        let dir = fresh_cache_dir("localfs");
        let path = dir.join("blob");
        std::fs::write(&path, b"0123456789").unwrap();
        let source = Arc::new(InMemorySource {
            bytes: Bytes::from_static(b"SOURCE----"),
        });
        let storage = LocalFileStorage {
            path,
            size: 10,
            source,
        };
        // While the cache file exists, reads target it (never the source).
        assert_eq!(storage.file_size("ignored").await.unwrap(), 10);
        assert_eq!(
            &storage.read_range("ignored", 2..5).await.unwrap()[..],
            b"234"
        );
        assert_eq!(
            &storage.read_range("ignored", 7..10).await.unwrap()[..],
            b"789"
        );
        assert_eq!(&storage.read("ignored").await.unwrap()[..], b"0123456789");
    }

    #[tokio::test]
    async fn local_file_storage_falls_back_to_source_when_evicted() {
        // Simulate a concurrent cache eviction: the local file is removed after
        // validation but before the deferred range reads run. Reads must fall
        // back to the source store rather than failing the query.
        let dir = fresh_cache_dir("localfs_evict");
        let path = dir.join("blob");
        std::fs::write(&path, b"0123456789").unwrap();
        let source = Arc::new(InMemorySource {
            bytes: Bytes::from_static(b"SOURCEDATA"),
        });
        let storage = LocalFileStorage {
            path: path.clone(),
            size: 10,
            source,
        };
        // Evict the cache file mid-read.
        std::fs::remove_file(&path).unwrap();
        // Range and whole-file reads now resolve from source, not an error.
        assert_eq!(
            &storage.read_range("ignored", 2..5).await.unwrap()[..],
            b"URC"
        );
        assert_eq!(&storage.read("ignored").await.unwrap()[..], b"SOURCEDATA");
    }

    /// A multi-type, multi-row-group Parquet file with nulls. Non-Iceberg (no
    /// field-id metadata), so `build_batch_schema` assigns field_id = column
    /// index: id=0, name=1, age=2, active=3, bday=4.
    fn multitype_parquet() -> Bytes {
        use parquet::data_type::{BoolType, ByteArray, ByteArrayType, Int32Type, Int64Type};
        use parquet::file::properties::WriterProperties;
        use parquet::file::writer::SerializedFileWriter;
        use parquet::schema::parser::parse_message_type;

        let message = "
            message schema {
              OPTIONAL INT64 id;
              OPTIONAL BYTE_ARRAY name (UTF8);
              OPTIONAL INT32 age;
              OPTIONAL BOOLEAN active;
              OPTIONAL INT32 bday (DATE);
            }";
        let schema = Arc::new(parse_message_type(message).unwrap());
        let props = Arc::new(WriterProperties::builder().build());
        let mut buf: Vec<u8> = Vec::new();
        {
            let mut writer = SerializedFileWriter::new(&mut buf, schema, props).unwrap();

            // Row group 1: two rows; name is null in row 2.
            {
                let mut rg = writer.next_row_group().unwrap();
                let mut c = rg.next_column().unwrap().unwrap();
                c.typed::<Int64Type>()
                    .write_batch(&[1, 2], Some(&[1, 1]), None)
                    .unwrap();
                c.close().unwrap();
                let mut c = rg.next_column().unwrap().unwrap();
                c.typed::<ByteArrayType>()
                    .write_batch(&[ByteArray::from("alice")], Some(&[1, 0]), None)
                    .unwrap();
                c.close().unwrap();
                let mut c = rg.next_column().unwrap().unwrap();
                c.typed::<Int32Type>()
                    .write_batch(&[10, 20], Some(&[1, 1]), None)
                    .unwrap();
                c.close().unwrap();
                let mut c = rg.next_column().unwrap().unwrap();
                c.typed::<BoolType>()
                    .write_batch(&[true, false], Some(&[1, 1]), None)
                    .unwrap();
                c.close().unwrap();
                let mut c = rg.next_column().unwrap().unwrap();
                c.typed::<Int32Type>()
                    .write_batch(&[100, 200], Some(&[1, 1]), None)
                    .unwrap();
                c.close().unwrap();
                rg.close().unwrap();
            }

            // Row group 2: one row; age is null.
            {
                let mut rg = writer.next_row_group().unwrap();
                let mut c = rg.next_column().unwrap().unwrap();
                c.typed::<Int64Type>()
                    .write_batch(&[3], Some(&[1]), None)
                    .unwrap();
                c.close().unwrap();
                let mut c = rg.next_column().unwrap().unwrap();
                c.typed::<ByteArrayType>()
                    .write_batch(&[ByteArray::from("carol")], Some(&[1]), None)
                    .unwrap();
                c.close().unwrap();
                let mut c = rg.next_column().unwrap().unwrap();
                c.typed::<Int32Type>()
                    .write_batch(&[], Some(&[0]), None)
                    .unwrap();
                c.close().unwrap();
                let mut c = rg.next_column().unwrap().unwrap();
                c.typed::<BoolType>()
                    .write_batch(&[true], Some(&[1]), None)
                    .unwrap();
                c.close().unwrap();
                let mut c = rg.next_column().unwrap().unwrap();
                c.typed::<Int32Type>()
                    .write_batch(&[300], Some(&[1]), None)
                    .unwrap();
                c.close().unwrap();
                rg.close().unwrap();
            }

            writer.close().unwrap();
        }
        Bytes::from(buf)
    }

    /// Flatten a decoded column across all emitted batches into a single
    /// row-ordered vector (batch boundaries are not asserted).
    fn flatten<'a, T: Clone + 'a>(
        batches: &'a [ColumnBatch],
        field_id: i32,
        extract: impl Fn(&'a crate::io::batch::Column) -> &'a [Option<T>],
    ) -> Vec<Option<T>> {
        let mut out = Vec::new();
        for b in batches {
            let col = b
                .column_by_id(field_id)
                .unwrap_or_else(|| panic!("missing field {field_id}"));
            out.extend(extract(col).iter().cloned());
        }
        out
    }

    /// T2.3 parity: the parallel decode partitions a file's row groups across
    /// tasks by index, so decoding subset `[0]` then subset `[1]` and concatenating
    /// yields EXACTLY the full sequential decode's rows (row groups are
    /// independently decodable). An empty subset decodes nothing (a task whose
    /// slice contains no surviving groups).
    #[test]
    fn rowgroup_subset_decode_partitions_the_file() {
        use crate::io::arrow_reader::decode_batches_arrow;
        use crate::io::batch::Column;
        let id_of = |batches: &[ColumnBatch]| {
            flatten(batches, 0, |c| match c {
                Column::Int64(v) => v.as_slice(),
                _ => panic!("id not Int64"),
            })
        };
        let bytes = multitype_parquet(); // row group 0 = ids [1, 2], row group 1 = id [3]

        let full = decode_batches_arrow(bytes.clone(), &[], None, None, None, None, None).unwrap();
        assert_eq!(id_of(&full), vec![Some(1), Some(2), Some(3)]);

        let rg0 =
            decode_batches_arrow(bytes.clone(), &[], None, None, None, None, Some(&[0])).unwrap();
        let rg1 =
            decode_batches_arrow(bytes.clone(), &[], None, None, None, None, Some(&[1])).unwrap();
        let mut combined = id_of(&rg0);
        combined.extend(id_of(&rg1));
        assert_eq!(
            combined,
            id_of(&full),
            "subset [0] ++ subset [1] must equal the full sequential decode"
        );

        let empty =
            decode_batches_arrow(bytes.clone(), &[], None, None, None, None, Some(&[])).unwrap();
        assert_eq!(empty.iter().map(|b| b.num_rows).sum::<usize>(), 0);
    }

    #[test]
    fn split_row_groups_partitions_indices_evenly() {
        assert_eq!(split_row_groups(5, 2), vec![vec![0, 1, 2], vec![3, 4]]);
        assert_eq!(
            split_row_groups(6, 3),
            vec![vec![0, 1], vec![2, 3], vec![4, 5]]
        );
        // Parts are capped to the group count; a single group never fans.
        assert_eq!(split_row_groups(2, 4), vec![vec![0], vec![1]]);
        assert_eq!(split_row_groups(1, 3), vec![vec![0]]);
        // Union == 0..n with no overlap.
        let mut all: Vec<usize> = split_row_groups(7, 3).into_iter().flatten().collect();
        all.sort_unstable();
        assert_eq!(all, (0..7).collect::<Vec<_>>());
    }

    /// End-to-end decode round-trip: asserts the exact decoded values across all
    /// supported types, nulls, and multiple row groups.
    #[tokio::test]
    async fn read_task_decodes_all_types_with_nulls_across_row_groups() {
        use crate::io::batch::Column;
        use crate::scan::planner::FileScanTask;

        let bytes = multitype_parquet();
        let source = InMemorySource {
            bytes: bytes.clone(),
        };
        let mut data_file = crate::manifest::DataFile {
            file_path: "mem://multitype.parquet".to_string(),
            file_format: crate::manifest::FileFormat::Parquet,
            record_count: 3,
            file_size_in_bytes: bytes.len() as i64,
            partition: crate::manifest::PartitionData::default(),
            column_sizes: None,
            value_counts: None,
            null_value_counts: None,
            nan_value_counts: None,
            lower_bounds: None,
            upper_bounds: None,
            split_offsets: None,
            sort_order_id: None,
        };
        data_file.file_size_in_bytes = bytes.len() as i64;

        // Empty projection => all columns.
        let task = FileScanTask::for_whole_file(data_file, vec![], None);

        let reader = SendParquetReader::new(&source);
        let batches = reader.read_task(&task).await.expect("decode");

        let total: usize = batches.iter().map(|b| b.num_rows).sum();
        assert_eq!(total, 3, "expected 3 rows across all batches");

        let ids = flatten(&batches, 0, |c| match c {
            Column::Int64(v) => v.as_slice(),
            _ => panic!("id not Int64"),
        });
        assert_eq!(ids, vec![Some(1), Some(2), Some(3)]);

        let names = flatten(&batches, 1, |c| match c {
            Column::String(v) => v.as_slice(),
            _ => panic!("name not String"),
        });
        assert_eq!(
            names,
            vec![Some("alice".to_string()), None, Some("carol".to_string())]
        );

        let ages = flatten(&batches, 2, |c| match c {
            Column::Int32(v) => v.as_slice(),
            _ => panic!("age not Int32"),
        });
        assert_eq!(ages, vec![Some(10), Some(20), None]);

        let active = flatten(&batches, 3, |c| match c {
            Column::Boolean(v) => v.as_slice(),
            _ => panic!("active not Boolean"),
        });
        assert_eq!(active, vec![Some(true), Some(false), Some(true)]);

        // INT32 + (DATE) logical annotation decodes as Date (days since epoch).
        let bday = flatten(&batches, 4, |c| match c {
            Column::Date(v) => v.as_slice(),
            _ => panic!("bday not Date"),
        });
        assert_eq!(bday, vec![Some(100), Some(200), Some(300)]);
    }

    /// A whole-file scan task for an in-memory Parquet blob (empty projection =>
    /// all columns), with an optional residual pushdown predicate and optional
    /// Iceberg schema (needed for field_id → column resolution when the fixture
    /// carries no embedded Parquet field IDs).
    fn whole_file_task(
        bytes: &Bytes,
        residual: Option<Expression>,
        schema: Option<Arc<Schema>>,
    ) -> FileScanTask {
        let data_file = crate::manifest::DataFile {
            file_path: "mem://fixture.parquet".to_string(),
            file_format: crate::manifest::FileFormat::Parquet,
            record_count: 0,
            file_size_in_bytes: bytes.len() as i64,
            partition: crate::manifest::PartitionData::default(),
            column_sizes: None,
            value_counts: None,
            null_value_counts: None,
            nan_value_counts: None,
            lower_bounds: None,
            upper_bounds: None,
            split_offsets: None,
            sort_order_id: None,
        };
        let residual = residual.map(Arc::new);
        match schema {
            Some(s) => FileScanTask::for_whole_file_with_schema(data_file, vec![], residual, s),
            None => FileScanTask::for_whole_file(data_file, vec![], residual),
        }
    }

    /// Build a minimal Iceberg schema from `(name, type)` fields, ids assigned by
    /// position (matching the fixtures' column order).
    fn schema_of(fields: &[(&str, &str)]) -> Arc<Schema> {
        use crate::metadata::SchemaField;
        Arc::new(Schema {
            schema_id: 0,
            identifier_field_ids: vec![],
            fields: fields
                .iter()
                .enumerate()
                .map(|(i, (name, ty))| SchemaField {
                    id: i as i32,
                    name: name.to_string(),
                    required: false,
                    field_type: serde_json::json!(ty),
                    doc: None,
                })
                .collect(),
        })
    }

    /// A single-row-group Parquet with an `xsd:integer`-style column physically
    /// stored as `DECIMAL(9,0)` (INT32-backed) — how Iceberg materializes small
    /// integers. Columns: id=0, year=1. Rows: (1,2020) (2,2024) (3,null).
    fn decimal_backed_int_parquet() -> Bytes {
        use parquet::data_type::{Int32Type, Int64Type};
        use parquet::file::properties::WriterProperties;
        use parquet::file::writer::SerializedFileWriter;
        use parquet::schema::parser::parse_message_type;

        let message = "
            message schema {
              OPTIONAL INT64 id;
              OPTIONAL INT32 year (DECIMAL(9,0));
            }";
        let schema = Arc::new(parse_message_type(message).unwrap());
        let props = Arc::new(WriterProperties::builder().build());
        let mut buf: Vec<u8> = Vec::new();
        {
            let mut writer = SerializedFileWriter::new(&mut buf, schema, props).unwrap();
            let mut rg = writer.next_row_group().unwrap();
            let mut c = rg.next_column().unwrap().unwrap();
            c.typed::<Int64Type>()
                .write_batch(&[1, 2, 3], Some(&[1, 1, 1]), None)
                .unwrap();
            c.close().unwrap();
            let mut c = rg.next_column().unwrap().unwrap();
            c.typed::<Int32Type>()
                .write_batch(&[2020, 2024], Some(&[1, 1, 0]), None)
                .unwrap();
            c.close().unwrap();
            rg.close().unwrap();
            writer.close().unwrap();
        }
        Bytes::from(buf)
    }

    /// Arrow row filter drops rows that fail the predicate and rows whose filter
    /// column is null (an R2RML null column produces no triple). Arrow-only: the
    /// (Row-group pruning alone would not drop individual rows within a group.)
    #[tokio::test]
    async fn read_task_row_filter_drops_nonmatching_and_null_rows() {
        use crate::io::batch::Column;

        let bytes = multitype_parquet();
        let source = InMemorySource {
            bytes: bytes.clone(),
        };
        // age (field_id 2) >= 20
        let residual = Expression::Comparison {
            field_id: 2,
            column: "age".to_string(),
            op: crate::scan::predicate::ComparisonOp::GtEq,
            value: crate::scan::predicate::LiteralValue::Int64(20),
        };
        let schema = schema_of(&[
            ("id", "long"),
            ("name", "string"),
            ("age", "int"),
            ("active", "boolean"),
            ("bday", "date"),
        ]);
        let task = whole_file_task(&bytes, Some(residual), Some(schema));
        let batches = SendParquetReader::new(&source)
            .read_task(&task)
            .await
            .expect("decode");

        let ids = flatten(&batches, 0, |c| match c {
            Column::Int64(v) => v.as_slice(),
            _ => panic!("id not Int64"),
        });
        // age 10 dropped, age 20 kept, age null dropped.
        assert_eq!(ids, vec![Some(2)]);
    }

    /// String-equality row filter: `name = "alice"` keeps only the matching row
    /// (and drops the null-name row). Exercises the Arrow string comparison path.
    #[tokio::test]
    async fn read_task_row_filter_string_equality() {
        use crate::io::batch::Column;

        let bytes = multitype_parquet();
        let source = InMemorySource {
            bytes: bytes.clone(),
        };
        // name (field_id 1) = "alice"
        let residual = Expression::Comparison {
            field_id: 1,
            column: "name".to_string(),
            op: crate::scan::predicate::ComparisonOp::Eq,
            value: crate::scan::predicate::LiteralValue::String("alice".to_string()),
        };
        let schema = schema_of(&[
            ("id", "long"),
            ("name", "string"),
            ("age", "int"),
            ("active", "boolean"),
            ("bday", "date"),
        ]);
        let task = whole_file_task(&bytes, Some(residual), Some(schema));
        let batches = SendParquetReader::new(&source)
            .read_task(&task)
            .await
            .expect("decode");

        let ids = flatten(&batches, 0, |c| match c {
            Column::Int64(v) => v.as_slice(),
            _ => panic!("id not Int64"),
        });
        let names = flatten(&batches, 1, |c| match c {
            Column::String(v) => v.as_slice(),
            _ => panic!("name not String"),
        });
        assert_eq!(ids, vec![Some(1)], "only alice's row survives");
        assert_eq!(names, vec![Some("alice".to_string())]);
    }

    /// The Decimal landmine: an `xsd:integer` column is physically `DECIMAL`, so
    /// an `Int64` literal must be cast to the column's decimal type before
    /// comparison. A naive raw compare dropped every row; this asserts the one
    /// matching row survives. Arrow-only.
    #[tokio::test]
    async fn read_task_row_filter_handles_decimal_backed_integer() {
        use crate::io::batch::Column;

        let bytes = decimal_backed_int_parquet();
        let source = InMemorySource {
            bytes: bytes.clone(),
        };
        // year (field_id 1) >= 2024, literal is a plain integer.
        let residual = Expression::Comparison {
            field_id: 1,
            column: "year".to_string(),
            op: crate::scan::predicate::ComparisonOp::GtEq,
            value: crate::scan::predicate::LiteralValue::Int64(2024),
        };
        let schema = schema_of(&[("id", "long"), ("year", "decimal(9, 0)")]);
        let task = whole_file_task(&bytes, Some(residual), Some(schema));
        let batches = SendParquetReader::new(&source)
            .read_task(&task)
            .await
            .expect("decode");

        let ids = flatten(&batches, 0, |c| match c {
            Column::Int64(v) => v.as_slice(),
            _ => panic!("id not Int64"),
        });
        // year 2020 dropped, year 2024 kept, year null dropped.
        assert_eq!(ids, vec![Some(2)], "decimal-backed integer filter mismatch");
    }

    fn multitype_schema() -> Arc<Schema> {
        schema_of(&[
            ("id", "long"),
            ("name", "string"),
            ("age", "int"),
            ("active", "boolean"),
            ("bday", "date"),
        ])
    }

    fn exact(predicates: Vec<crate::scan::ExactPredicate>) -> Option<crate::scan::ExactRowFilter> {
        crate::scan::ExactRowFilter::new(predicates)
    }

    fn cmp_pred(
        field_id: i32,
        column: &str,
        op: crate::scan::predicate::ComparisonOp,
        value: crate::scan::predicate::LiteralValue,
    ) -> crate::scan::ExactPredicate {
        crate::scan::ExactPredicate::Compare {
            field_id,
            column: column.to_string(),
            op,
            value,
        }
    }

    async fn exact_ids(
        bytes: &Bytes,
        schema: Arc<Schema>,
        filter: Option<crate::scan::ExactRowFilter>,
    ) -> Result<Vec<Option<i64>>> {
        use crate::io::batch::Column;
        let source = InMemorySource {
            bytes: bytes.clone(),
        };
        let task = whole_file_task(bytes, None, Some(schema)).with_exact_filter(filter);
        let batches = SendParquetReader::new(&source).read_task(&task).await?;
        Ok(flatten(&batches, 0, |c| match c {
            Column::Int64(v) => v.as_slice(),
            _ => panic!("id not Int64"),
        }))
    }

    /// An exact filter keeps exactly the rows satisfying every conjunct, with
    /// SQL null semantics: a comparison with a null cell drops the row, `IS
    /// NULL` keeps it. Rows: (1, alice, 10, true), (2, null, 20, false),
    /// (3, carol, null, true).
    #[tokio::test]
    async fn exact_filter_keeps_exactly_the_satisfying_rows() {
        use crate::scan::predicate::{ComparisonOp as Op, LiteralValue as Lit};
        use crate::scan::ExactPredicate;
        let bytes = multitype_parquet();
        let schema = multitype_schema();
        let cases: Vec<(Vec<ExactPredicate>, Vec<Option<i64>>)> = vec![
            (
                vec![
                    cmp_pred(3, "active", Op::Eq, Lit::Boolean(true)),
                    ExactPredicate::IsNotNull {
                        field_id: 1,
                        column: "name".into(),
                    },
                ],
                vec![Some(1), Some(3)],
            ),
            (
                vec![ExactPredicate::IsNull {
                    field_id: 2,
                    column: "age".into(),
                }],
                vec![Some(3)],
            ),
            // The null age is unknown under `<>`, so row 3 is dropped too.
            (
                vec![cmp_pred(2, "age", Op::NotEq, Lit::Int32(10))],
                vec![Some(2)],
            ),
            (
                vec![cmp_pred(1, "name", Op::Gt, Lit::String("alice".into()))],
                vec![Some(3)],
            ),
            (
                vec![
                    cmp_pred(0, "id", Op::GtEq, Lit::Int64(2)),
                    cmp_pred(3, "active", Op::Eq, Lit::Boolean(false)),
                ],
                vec![Some(2)],
            ),
        ];
        for (predicates, expected) in cases {
            let shown: Vec<String> = predicates.iter().map(ToString::to_string).collect();
            let ids = exact_ids(&bytes, Arc::clone(&schema), exact(predicates))
                .await
                .expect("decode");
            assert_eq!(ids, expected, "{shown:?}");
        }
    }

    /// A filter column absent from the data file (added to the schema after the
    /// file was written) reads as null in every row.
    #[tokio::test]
    async fn exact_filter_reads_an_absent_column_as_null() {
        use crate::scan::predicate::{ComparisonOp as Op, LiteralValue as Lit};
        use crate::scan::ExactPredicate;
        let bytes = multitype_parquet();
        let schema = schema_of(&[
            ("id", "long"),
            ("name", "string"),
            ("age", "int"),
            ("active", "boolean"),
            ("bday", "date"),
            ("valid_to", "int"),
        ]);
        let all = exact_ids(
            &bytes,
            Arc::clone(&schema),
            exact(vec![ExactPredicate::IsNull {
                field_id: 5,
                column: "valid_to".into(),
            }]),
        )
        .await
        .expect("decode");
        assert_eq!(all, vec![Some(1), Some(2), Some(3)]);
        for predicate in [
            ExactPredicate::IsNotNull {
                field_id: 5,
                column: "valid_to".into(),
            },
            cmp_pred(5, "valid_to", Op::NotEq, Lit::Int32(0)),
        ] {
            let none = exact_ids(&bytes, Arc::clone(&schema), exact(vec![predicate]))
                .await
                .expect("decode");
            assert!(none.is_empty(), "{none:?}");
        }
    }

    /// A literal that does not compare exactly with the column fails the read
    /// rather than keeping rows the filter may exclude (the advisory filter
    /// keeps them all and lets the engine decide; nothing decides after this).
    #[tokio::test]
    async fn exact_filter_refuses_a_comparison_it_cannot_decide() {
        use crate::scan::predicate::{ComparisonOp as Op, LiteralValue as Lit};
        let bytes = multitype_parquet();
        let err = exact_ids(
            &bytes,
            multitype_schema(),
            exact(vec![cmp_pred(1, "name", Op::Eq, Lit::Boolean(true))]),
        )
        .await
        .expect_err("a boolean literal cannot compare with a string column");
        assert!(
            err.to_string().contains("cannot be evaluated exactly"),
            "{err}"
        );
    }

    /// The caller must project every column the filter reads.
    #[tokio::test]
    async fn exact_filter_refuses_an_unprojected_column() {
        use crate::scan::predicate::{ComparisonOp as Op, LiteralValue as Lit};
        let bytes = multitype_parquet();
        let source = InMemorySource {
            bytes: bytes.clone(),
        };
        let mut task =
            whole_file_task(&bytes, None, Some(multitype_schema())).with_exact_filter(exact(vec![
                cmp_pred(3, "active", Op::Eq, Lit::Boolean(true)),
            ]));
        task.projected_field_ids = vec![0];
        let err = SendParquetReader::new(&source)
            .read_task(&task)
            .await
            .expect_err("the filter column is not projected");
        assert!(err.to_string().contains("did not project"), "{err}");
    }

    /// `<>` with a decimal literal off the column's grid holds for every
    /// non-null cell, and is unknown (dropped) for a null one. Rows of the
    /// decimal(9,0) column: 2020, 2024, null.
    #[tokio::test]
    async fn exact_filter_off_grid_inequality_drops_nulls() {
        use crate::scan::predicate::{ComparisonOp as Op, LiteralValue as Lit};
        let bytes = decimal_backed_int_parquet();
        let schema = schema_of(&[("id", "long"), ("year", "decimal(9, 0)")]);
        let ids = exact_ids(
            &bytes,
            schema,
            exact(vec![cmp_pred(
                1,
                "year",
                Op::NotEq,
                Lit::Decimal {
                    unscaled: 20205,
                    scale: 1,
                },
            )]),
        )
        .await
        .expect("decode");
        assert_eq!(ids, vec![Some(1), Some(2)]);
    }

    /// Rows (id, score double, ratio float): (1, -0.0, 0.5), (2, 0.0, NaN),
    /// (3, NaN, 2.0), (4, 5.0, null), (5, null, -0.0), (6, 7.5, 3.0).
    fn float_parquet() -> Bytes {
        use parquet::data_type::{DoubleType, FloatType, Int64Type};
        use parquet::file::properties::WriterProperties;
        use parquet::file::writer::SerializedFileWriter;
        use parquet::schema::parser::parse_message_type;

        let message = "
            message schema {
              OPTIONAL INT64 id;
              OPTIONAL DOUBLE score;
              OPTIONAL FLOAT ratio;
            }";
        let schema = Arc::new(parse_message_type(message).unwrap());
        let props = Arc::new(WriterProperties::builder().build());
        let mut buf: Vec<u8> = Vec::new();
        {
            let mut writer = SerializedFileWriter::new(&mut buf, schema, props).unwrap();
            let mut rg = writer.next_row_group().unwrap();
            let mut c = rg.next_column().unwrap().unwrap();
            c.typed::<Int64Type>()
                .write_batch(&[1, 2, 3, 4, 5, 6], Some(&[1, 1, 1, 1, 1, 1]), None)
                .unwrap();
            c.close().unwrap();
            let mut c = rg.next_column().unwrap().unwrap();
            c.typed::<DoubleType>()
                .write_batch(
                    &[-0.0, 0.0, f64::NAN, 5.0, 7.5],
                    Some(&[1, 1, 1, 1, 0, 1]),
                    None,
                )
                .unwrap();
            c.close().unwrap();
            let mut c = rg.next_column().unwrap().unwrap();
            c.typed::<FloatType>()
                .write_batch(
                    &[0.5, f32::NAN, 2.0, -0.0, 3.0],
                    Some(&[1, 1, 1, 0, 1, 1]),
                    None,
                )
                .unwrap();
            c.close().unwrap();
            rg.close().unwrap();
            writer.close().unwrap();
        }
        Bytes::from(buf)
    }

    /// Floating-point columns compare as IEEE numbers, as the engine compares
    /// `xsd:double`: a NaN cell satisfies only `<>`, -0.0 equals 0.0, and a
    /// `float` cell compares with an integer literal exactly (widened to
    /// `f64`). arrow-ord's totalOrder kernels would keep NaN under `>` and
    /// split the zeros.
    #[tokio::test]
    async fn exact_filter_compares_floats_as_ieee_numbers() {
        use crate::scan::predicate::{ComparisonOp as Op, LiteralValue as Lit};
        let bytes = float_parquet();
        let schema = schema_of(&[("id", "long"), ("score", "double"), ("ratio", "float")]);
        let cases: Vec<(crate::scan::ExactPredicate, Vec<Option<i64>>)> = vec![
            (
                cmp_pred(1, "score", Op::Eq, Lit::Float64(0.0)),
                vec![Some(1), Some(2)],
            ),
            (
                cmp_pred(1, "score", Op::NotEq, Lit::Float64(5.0)),
                vec![Some(1), Some(2), Some(3), Some(6)],
            ),
            (
                cmp_pred(1, "score", Op::Gt, Lit::Float64(0.0)),
                vec![Some(4), Some(6)],
            ),
            (
                cmp_pred(1, "score", Op::GtEq, Lit::Float64(0.0)),
                vec![Some(1), Some(2), Some(4), Some(6)],
            ),
            (
                cmp_pred(1, "score", Op::Lt, Lit::Int64(6)),
                vec![Some(1), Some(2), Some(4)],
            ),
            (
                cmp_pred(2, "ratio", Op::Gt, Lit::Float64(1.0)),
                vec![Some(3), Some(6)],
            ),
            (cmp_pred(2, "ratio", Op::Eq, Lit::Int32(0)), vec![Some(5)]),
        ];
        for (predicate, expected) in cases {
            let shown = predicate.to_string();
            let ids = exact_ids(&bytes, Arc::clone(&schema), exact(vec![predicate]))
                .await
                .expect("decode");
            assert_eq!(ids, expected, "{shown}");
        }
    }

    /// A `long` column widened from `int` still decodes older files as
    /// `Int32`; a literal beyond `i32` is decided by the range, not refused.
    /// Ages: 10, 20, null.
    #[tokio::test]
    async fn exact_filter_decides_a_literal_beyond_a_promoted_columns_range() {
        use crate::scan::predicate::{ComparisonOp as Op, LiteralValue as Lit};
        let bytes = multitype_parquet();
        let schema = schema_of(&[
            ("id", "long"),
            ("name", "string"),
            ("age", "long"),
            ("active", "boolean"),
            ("bday", "date"),
        ]);
        let big = 3_000_000_000_i64;
        let cases = [
            (Op::Lt, big, vec![Some(1), Some(2)]),
            (Op::NotEq, big, vec![Some(1), Some(2)]),
            (Op::Gt, big, vec![]),
            (Op::Eq, big, vec![]),
            (Op::Gt, -big, vec![Some(1), Some(2)]),
            (Op::LtEq, -big, vec![]),
        ];
        for (op, n, expected) in cases {
            let ids = exact_ids(
                &bytes,
                Arc::clone(&schema),
                exact(vec![cmp_pred(2, "age", op, Lit::Int64(n))]),
            )
            .await
            .expect("decode");
            assert_eq!(ids, expected, "age {op} {n}");
        }
    }

    /// Bounded first-row-group "peek": `read_task_sample` returns at most `n`
    /// rows, reads only the FIRST row group, and honors projection — exercising
    /// the range-backed reader path end to end over the 2-row-group fixture
    /// (row group 0 = 2 rows, row group 1 = 1 row).
    #[tokio::test(flavor = "multi_thread")]
    async fn read_task_sample_bounds_rows_to_first_row_group() {
        use crate::io::batch::Column;

        let bytes = multitype_parquet();
        let source = InMemorySource {
            bytes: bytes.clone(),
        };
        let reader = SendParquetReader::new(&source);

        // Whole-file task (empty projection => all columns).
        let task = whole_file_task(&bytes, None, None);

        // n = 0 => no rows, no read.
        let none = reader.read_task_sample(&task, 0).await.expect("sample 0");
        assert_eq!(none.iter().map(|b| b.num_rows).sum::<usize>(), 0);

        // n = 1 => exactly the first row of row group 0.
        let one = reader.read_task_sample(&task, 1).await.expect("sample 1");
        let ids = flatten(&one, 0, |c| match c {
            Column::Int64(v) => v.as_slice(),
            _ => panic!("id not Int64"),
        });
        assert_eq!(ids, vec![Some(1)]);

        // n = 2 => all of row group 0.
        let two = reader.read_task_sample(&task, 2).await.expect("sample 2");
        assert_eq!(two.iter().map(|b| b.num_rows).sum::<usize>(), 2);

        // n = 10 => still only row group 0's 2 rows (row group 1 is never read),
        // proving the peek does not scan the whole file.
        let ten = reader.read_task_sample(&task, 10).await.expect("sample 10");
        let ids = flatten(&ten, 0, |c| match c {
            Column::Int64(v) => v.as_slice(),
            _ => panic!("id not Int64"),
        });
        assert_eq!(
            ids,
            vec![Some(1), Some(2)],
            "only the first row group is read"
        );

        // Projection: sampling a single column yields only that column.
        let projected = FileScanTask::for_whole_file(task.data_file.clone(), vec![0], None);
        let sampled = reader
            .read_task_sample(&projected, 1)
            .await
            .expect("sample projected");
        assert!(
            sampled[0].column_by_id(0).is_some(),
            "projected id column present"
        );
        assert!(
            sampled[0].column_by_id(1).is_none(),
            "name column not projected"
        );
    }

    /// A store that counts the ranges it is asked for and holds each one until
    /// the test lets it through.
    #[derive(Debug)]
    struct MeteredSource {
        bytes: Bytes,
        gate: Arc<tokio::sync::Semaphore>,
        range_reads: Arc<std::sync::atomic::AtomicUsize>,
    }

    #[async_trait]
    impl SendIcebergStorage for MeteredSource {
        async fn read(&self, _path: &str) -> Result<Bytes> {
            panic!("a large file is read by range");
        }

        async fn read_range(&self, _path: &str, range: Range<u64>) -> Result<Bytes> {
            self.range_reads
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            self.gate.acquire().await.expect("gate open").forget();
            Ok(self.bytes.slice(range.start as usize..range.end as usize))
        }

        async fn file_size(&self, _path: &str) -> Result<u64> {
            Ok(self.bytes.len() as u64)
        }
    }

    /// Four int64 columns of 64 KiB pages, about 38 MB, in `row_groups` row
    /// groups: a decode of it through the range-backed reader takes many
    /// fetches.
    fn many_page_parquet(row_groups: usize) -> Bytes {
        use arrow::array::{ArrayRef, Int64Array, RecordBatch};
        use arrow::datatypes::{DataType, Field, Schema as ArrowSchema};
        use parquet::arrow::ArrowWriter;
        use parquet::file::properties::WriterProperties;

        const ROWS: i64 = 1_200_000;
        let fields: Vec<Field> = (1..=4)
            .map(|id| {
                Field::new(format!("c{id}"), DataType::Int64, false).with_metadata(HashMap::from([
                    ("PARQUET:field_id".to_owned(), id.to_string()),
                ]))
            })
            .collect();
        let schema = Arc::new(ArrowSchema::new(fields));
        let columns: Vec<ArrayRef> = (1..=4i64)
            .map(|k| {
                Arc::new(Int64Array::from_iter_values(
                    (0..ROWS).map(move |i| i.wrapping_mul(2_654_435_761 + k)),
                )) as ArrayRef
            })
            .collect();
        let batch = RecordBatch::try_new(Arc::clone(&schema), columns).unwrap();
        let props = WriterProperties::builder()
            .set_dictionary_enabled(false)
            .set_data_page_size_limit(64 * 1024)
            .set_max_row_group_row_count(Some(ROWS as usize / row_groups))
            .build();
        let mut buf = Vec::new();
        let mut writer = ArrowWriter::try_new(&mut buf, schema, Some(props)).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        Bytes::from(buf)
    }

    /// A large file decodes on a blocking thread, which aborting the read does
    /// not stop; its next fetch after the abort is refused.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_dropped_large_file_read_stops_fetching() {
        use std::sync::atomic::Ordering::SeqCst;

        let bytes = many_page_parquet(1);
        let file_size = bytes.len() as u64;
        assert!(file_size > 4 * 8 * MIB, "file is {file_size} bytes");
        let gate = Arc::new(tokio::sync::Semaphore::new(2));
        let range_reads = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let source = Arc::new(MeteredSource {
            bytes,
            gate: Arc::clone(&gate),
            range_reads: Arc::clone(&range_reads),
        });

        let read = tokio::spawn(
            SendParquetReader::<'static, MeteredSource>::decode_large_file(
                source,
                "mem://big.parquet".to_string(),
                file_size,
                vec![1, 2, 3, 4],
                None,
                None,
                None,
                Handle::current(),
                None,
                1,
            ),
        );
        // Two fetches go through; the third waits at the gate.
        tokio::time::timeout(std::time::Duration::from_secs(30), async {
            while range_reads.load(SeqCst) < 3 {
                tokio::time::sleep(std::time::Duration::from_millis(1)).await;
            }
        })
        .await
        .expect("the decode reaches its third fetch");

        read.abort();
        assert!(read.await.unwrap_err().is_cancelled());
        gate.add_permits(1 << 20);
        tokio::time::sleep(std::time::Duration::from_millis(500)).await;
        assert_eq!(
            range_reads.load(SeqCst),
            3,
            "the decode fetched more after its read was dropped"
        );
    }

    /// A small file's bytes, counting the decode's reads and holding the
    /// `hold_at`-th until the test lets it through.
    struct HeldChunks {
        bytes: Bytes,
        reads: Arc<std::sync::atomic::AtomicUsize>,
        hold_at: usize,
        release: Arc<(std::sync::Mutex<bool>, std::sync::Condvar)>,
    }

    impl HeldChunks {
        fn count_and_maybe_hold(&self) {
            let n = self.reads.fetch_add(1, std::sync::atomic::Ordering::SeqCst) + 1;
            if n == self.hold_at {
                let (released, cv) = &*self.release;
                let mut released = released.lock().unwrap();
                while !*released {
                    released = cv.wait(released).unwrap();
                }
            }
        }
    }

    impl Length for HeldChunks {
        fn len(&self) -> u64 {
            self.bytes.len() as u64
        }
    }

    impl ChunkReader for HeldChunks {
        type T = <Bytes as ChunkReader>::T;

        fn get_read(&self, start: u64) -> parquet::errors::Result<Self::T> {
            self.count_and_maybe_hold();
            self.bytes.get_read(start)
        }

        fn get_bytes(&self, start: u64, length: usize) -> parquet::errors::Result<Bytes> {
            self.count_and_maybe_hold();
            self.bytes.get_bytes(start, length)
        }
    }

    /// A small file decodes on a blocking thread, so a decode in progress
    /// holds no runtime worker and aborting its read lands at once; the
    /// decode then stops at its next page instead of finishing the file.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_dropped_small_file_read_stops_decoding() {
        use std::sync::atomic::Ordering::SeqCst;

        const HOLD_AT: usize = 8;
        let bytes = many_page_parquet(1);
        assert!(
            bytes.len() as u64 <= MAX_SPARSE_BUFFER_SIZE,
            "file is {} bytes",
            bytes.len()
        );
        let reads = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let release = Arc::new((std::sync::Mutex::new(false), std::sync::Condvar::new()));
        // Lets the held read through: below, or when the test fails first, so
        // a failure ends the test instead of leaving the decode held.
        struct Release(Arc<(std::sync::Mutex<bool>, std::sync::Condvar)>);
        impl Drop for Release {
            fn drop(&mut self) {
                let (released, cv) = &*self.0;
                *released
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner) = true;
                cv.notify_all();
            }
        }
        let release_on_drop = Release(Arc::clone(&release));
        let chunks = HeldChunks {
            bytes,
            reads: Arc::clone(&reads),
            hold_at: HOLD_AT,
            release: Arc::clone(&release),
        };

        let read = tokio::spawn(async move {
            decode_small_file(
                chunks,
                "mem://small.parquet",
                vec![1, 2, 3, 4],
                None,
                None,
                None,
            )
            .await
        });
        tokio::time::timeout(std::time::Duration::from_secs(30), async {
            while reads.load(SeqCst) < HOLD_AT {
                tokio::time::sleep(std::time::Duration::from_millis(1)).await;
            }
        })
        .await
        .expect("the decode reaches the held read");

        read.abort();
        let aborted = tokio::time::timeout(std::time::Duration::from_secs(5), read)
            .await
            .expect("the abort lands while the decode is held: it holds no runtime worker");
        assert!(aborted.unwrap_err().is_cancelled());
        drop(release_on_drop);
        tokio::time::sleep(std::time::Duration::from_millis(500)).await;
        assert_eq!(
            reads.load(SeqCst),
            HOLD_AT,
            "the decode read more pages after its read was dropped"
        );
    }

    /// A store for a two-row-group file: it fails every read in the first row
    /// group, holds every read in the second until the test lets it through
    /// (counting them), and answers footer reads (those that reach the end of
    /// the file) straight away.
    #[derive(Debug)]
    struct FailFirstRowGroup {
        bytes: Bytes,
        second_row_group_start: u64,
        gate: Arc<tokio::sync::Semaphore>,
        second_row_group_reads: Arc<std::sync::atomic::AtomicUsize>,
    }

    #[async_trait]
    impl SendIcebergStorage for FailFirstRowGroup {
        async fn read(&self, _path: &str) -> Result<Bytes> {
            panic!("a large file is read by range");
        }

        async fn read_range(&self, _path: &str, range: Range<u64>) -> Result<Bytes> {
            let footer = range.end == self.bytes.len() as u64;
            // A fetch is aligned down to 64 KiB, so one for the second row
            // group's first page can start a little before it.
            if !footer && range.start + 64 * 1024 <= self.second_row_group_start {
                return Err(IcebergError::storage("injected failure in row group 0"));
            }
            if !footer {
                self.second_row_group_reads
                    .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                self.gate.acquire().await.expect("gate open").forget();
            }
            Ok(self.bytes.slice(range.start as usize..range.end as usize))
        }

        async fn file_size(&self, _path: &str) -> Result<u64> {
            Ok(self.bytes.len() as u64)
        }
    }

    /// A row-group-parallel decode returns at the first slice that fails, and
    /// the slices after it, on blocking threads of their own, stop at their
    /// next fetch.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_failing_slice_stops_the_slices_after_it() {
        use parquet::file::reader::{FileReader, SerializedFileReader};
        use std::sync::atomic::Ordering::SeqCst;

        let bytes = many_page_parquet(2);
        let file_size = bytes.len() as u64;
        let second_row_group_start = {
            let reader = SerializedFileReader::new(bytes.clone()).unwrap();
            assert_eq!(reader.metadata().num_row_groups(), 2);
            reader.metadata().row_group(1).column(0).byte_range().0
        };
        let gate = Arc::new(tokio::sync::Semaphore::new(0));
        let second_row_group_reads = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let source = Arc::new(FailFirstRowGroup {
            bytes,
            second_row_group_start,
            gate: Arc::clone(&gate),
            second_row_group_reads: Arc::clone(&second_row_group_reads),
        });

        let err = SendParquetReader::<'static, FailFirstRowGroup>::decode_large_file(
            source,
            "mem://two-row-groups.parquet".to_string(),
            file_size,
            vec![1, 2, 3, 4],
            None,
            None,
            None,
            Handle::current(),
            None,
            2,
        )
        .await
        .expect_err("the first slice fails");
        assert!(err.to_string().contains("injected failure"), "{err}");

        // The second slice is held at a fetch, or hasn't reached one yet. Its
        // abandoned check and this count's increment happen in one poll, so a
        // fetch that passed the check just before the decode returned can
        // still count after `held` is read: one more is allowed. A slice that
        // went on reading its row group would fetch dozens more.
        let held = second_row_group_reads.load(SeqCst);
        gate.add_permits(1 << 20);
        tokio::time::sleep(std::time::Duration::from_millis(500)).await;
        let after = second_row_group_reads.load(SeqCst);
        assert!(
            after <= held + 1,
            "the second slice fetched {} more after the decode returned",
            after - held
        );
    }
}
