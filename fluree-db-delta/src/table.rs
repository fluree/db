//! Open a Delta table, select a version, and stream its logical rows.
//!
//! Kernel's API is synchronous over a background executor, so every call into
//! it runs on the blocking pool.
//!
//! A table handle remembers the last version it resolved. The next unpinned
//! read lists the log for commits past it instead of replaying the log, so it
//! still sees every new commit; a version's file listing is kept with it (see
//! `crate::listing`).

use std::collections::VecDeque;
use std::num::NonZero;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering::Relaxed};
use std::sync::{Arc, Mutex};

use delta_kernel::arrow::array::{Array as _, AsArray as _};
use delta_kernel::arrow::datatypes::Schema as ArrowSchema;
use delta_kernel::engine::arrow_conversion::TryFromKernel;
use delta_kernel::engine::arrow_data::ArrowEngineData;
use delta_kernel::engine::arrow_data::EngineDataArrowExt;
use delta_kernel::expressions::Scalar;
use delta_kernel::history_manager::error::{LogHistoryError, NearestTimestamp};
use delta_kernel::history_manager::{latest_version_as_of, HistoryCommitType};
use delta_kernel::object_store::ObjectStore;
use delta_kernel::scan::state::{transform_to_logical, DvInfo, ScanFile};
use delta_kernel::scan::{Scan, ScanMetadata};
use delta_kernel::schema::{PrimitiveType, StructField, StructType};
use delta_kernel::snapshot::SnapshotRef;
use delta_kernel::{
    Engine as _, EngineData, ExpressionRef, FileMeta, Predicate, PredicateRef, Snapshot,
};
use delta_kernel_default_engine::executor::tokio::TokioMultiThreadExecutor;
use delta_kernel_default_engine::executor::TaskExecutor as _;
use delta_kernel_default_engine::{DefaultEngine, DefaultEngineBuilder};
use fluree_db_core::disk_cache::DiskArtifactCache;
use fluree_db_iceberg::TypedValue;
use fluree_db_tabular::{BatchSchema, ColumnBatch, FieldType};
use futures::{Stream, StreamExt as _, TryStreamExt as _};
use url::Url;

use crate::bridge::BatchBridge;
use crate::chunk_cache::{ChunkCache, DataBytesRead, ScanChunks};
use crate::config::{DeltaIoConfig, UnityConfig};
use crate::datafile::{DataFile, RowGroup};
use crate::error::{DeltaError, Result};
use crate::filter::{ColumnFilter, FilterOp, FilterValue, RowFilter};
use crate::listing::Listing;
use crate::store::Credentials;
use crate::top::{Contenders, Next, TopK, Unread};
use crate::unity::UnityClient;

type Engine = DefaultEngine<TokioMultiThreadExecutor>;

/// Rows per decoded batch; Kernel's default of 1000 spends most of a scan on
/// per-batch overhead.
const BATCH_ROWS: NonZero<usize> = NonZero::new(8192).unwrap();

/// One runtime for every table's I/O and Parquet decode. Owned rather than
/// borrowed from the caller, whose runtime may be single-threaded, and never
/// dropped: a runtime cannot be dropped from async context.
fn executor() -> Result<Arc<TokioMultiThreadExecutor>> {
    // A lock, not a `OnceLock`: the loser of an init race would drop its runtime.
    static EXECUTOR: Mutex<Option<Arc<TokioMultiThreadExecutor>>> = Mutex::new(None);
    let mut slot = EXECUTOR
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    if let Some(executor) = slot.as_ref() {
        return Ok(executor.clone());
    }
    let built = TokioMultiThreadExecutor::new_owned_runtime(Some(scan_workers()), None)
        .map_err(|e| DeltaError::Internal(format!("Delta reader runtime: {e}")))?;
    Ok(slot.insert(Arc::new(built)).clone())
}

/// Threads for the work of every table's scans that waits, for as long as the
/// scan runs, on storage and on its consumer: planning it, and reading its
/// row groups. The Delta runtime's own blocking threads are left to what
/// those wait for (a local file's bytes, a name lookup, a cache entry), which
/// would have none to run on were as many scans waiting there as it has
/// threads. A runtime for its blocking pool alone, and never driven.
fn scan_threads() -> Result<tokio::runtime::Handle> {
    static THREADS: Mutex<Option<tokio::runtime::Runtime>> = Mutex::new(None);
    let mut slot = lock(&THREADS);
    if let Some(threads) = slot.as_ref() {
        return Ok(threads.handle().clone());
    }
    let built = tokio::runtime::Builder::new_current_thread()
        .thread_name("fluree-delta-scan")
        .build()
        .map_err(|e| DeltaError::Internal(format!("Delta scan threads: {e}")))?;
    Ok(slot.insert(built).handle().clone())
}

/// The most data files and row groups one scan reads at a time:
/// `FLUREE_DELTA_SCAN_CONCURRENCY`, else the core count, capped at 32.
fn scan_workers() -> usize {
    std::env::var("FLUREE_DELTA_SCAN_CONCURRENCY")
        .ok()
        .and_then(|v| v.parse::<usize>().ok())
        .filter(|&n| n > 0)
        .unwrap_or_else(|| {
            std::thread::available_parallelism()
                .map(NonZero::get)
                .unwrap_or(4)
                .min(32)
        })
}

/// Logical rows of one scan, a batch at a time.
pub type DeltaBatchStream = Pin<Box<dyn Stream<Item = Result<ColumnBatch>> + Send + Sync>>;

/// Which state of the table to read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum VersionSelector {
    Latest,
    /// Exactly this Delta version.
    Version(u64),
    /// The latest version committed at or before this instant. An instant after
    /// the latest commit selects the latest version.
    AsOfTimestampMs(i64),
}

/// Pinned versions remembered per table.
const PINNED_KEPT: usize = 4;

/// A Delta table and the engine that reads it. Cheap to clone; clones share
/// the remembered versions.
#[derive(Clone)]
pub struct DeltaTable {
    name: Arc<str>,
    url: Url,
    engine: Arc<Engine>,
    store: Arc<dyn ObjectStore>,
    /// Where data-file column chunks are kept on local disk, if anywhere.
    chunks: Option<Arc<ChunkCache>>,
    scan_workers: usize,
    /// The footer bytes one scan reading best first keeps open at a time.
    footer_room: usize,
    #[cfg(test)]
    files_opened: Arc<AtomicUsize>,
    executor: Arc<TokioMultiThreadExecutor>,
    /// See [`scan_threads`].
    scan_threads: tokio::runtime::Handle,
    known: Arc<Mutex<Known>>,
    /// Held across a first resolution, so concurrent first queries replay the
    /// log once between them.
    cold: Arc<Mutex<()>>,
}

#[derive(Default)]
struct Known {
    latest: Option<Resolved>,
    /// Most recently used first.
    pinned: VecDeque<Resolved>,
}

/// Versions of a table's change feed that could not be read: one of
/// `first..=last` failed. Kernel names the version only when the feed is off
/// at it; otherwise the span runs from the newest version read before the
/// failure to the end of the range.
struct FeedRefusal {
    table_root: String,
    first: u64,
    last: u64,
    reason: String,
}

/// Feed refusals kept for the process, most recent first.
const FEED_REFUSALS_KEPT: usize = 256;

/// Kernel opens a change range after checking only its two ends, so a version
/// inside it can fail after rows have been read. Remembering the failure is
/// what lets the next pass refuse the range before reading any, and the
/// memory outlives the table handle: a cache entry that expired between two
/// passes would otherwise fail every pass the same way.
fn feed_refusals() -> &'static Mutex<VecDeque<FeedRefusal>> {
    static REFUSALS: std::sync::OnceLock<Mutex<VecDeque<FeedRefusal>>> = std::sync::OnceLock::new();
    REFUSALS.get_or_init(Mutex::default)
}

/// The column Kernel names a change feed row's change in: `insert`, `delete`,
/// `update_preimage` or `update_postimage`.
pub const CHANGE_TYPE_COLUMN: &str = "_change_type";

/// The column Kernel names the version that made a change feed row in.
pub const COMMIT_VERSION_COLUMN: &str = "_commit_version";

/// A change feed being read: its rows, and where it stopped.
pub struct DeltaChanges {
    pub stream: DeltaBatchStream,
    /// Once the stream has ended at a commit boundary because its row budget
    /// ran out, the last version whose changes it carries. Unset while rows are
    /// still arriving, and when the stream reaches the version it was asked for.
    pub stopped_at: Arc<std::sync::OnceLock<u64>>,
}

/// A resolved version and its file listing, shared by every reader of it.
#[derive(Clone)]
struct Resolved {
    snapshot: SnapshotRef,
    files: Arc<Mutex<Files>>,
}

enum Files {
    /// Not listed yet; an earlier version's listing to build on, if any.
    Unlisted(Option<(u64, Arc<Listing>)>),
    Listed(Arc<Listing>),
    /// Too large to keep: every scan plans from the log.
    Unbounded,
}

impl Resolved {
    fn new(snapshot: SnapshotRef, files: Files) -> Self {
        Self {
            snapshot,
            files: Arc::new(Mutex::new(files)),
        }
    }

    fn version(&self) -> u64 {
        self.snapshot.version()
    }

    /// What a later version of this table starts its listing from.
    fn successor_files(&self) -> Files {
        match &*lock(&self.files) {
            Files::Listed(listing) => Files::Unlisted(Some((self.version(), listing.clone()))),
            Files::Unlisted(prior) => Files::Unlisted(prior.clone()),
            // The budget is shared across tables: a later version tries again,
            // since room may have freed up.
            Files::Unbounded => Files::Unlisted(None),
        }
    }
}

fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

impl std::fmt::Debug for DeltaTable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DeltaTable")
            .field("name", &self.name)
            .field("url", &self.url.as_str())
            .finish_non_exhaustive()
    }
}

impl DeltaTable {
    /// `name` labels errors; `location` is the table directory. `io` must be
    /// hydrated. The table is read with the host's credentials or the service
    /// principal `io` names, under `identity`'s host-identity policy: ambient
    /// AWS and Azure are host identities the operator governs (see
    /// `fluree_db_iceberg::HostIdentityPolicy`). An embedder opens a table
    /// under its instance's context with `Fluree::open_delta_table`.
    pub fn open(
        name: &str,
        location: &str,
        io: &DeltaIoConfig,
        identity: &fluree_db_iceberg::auth::IdentityContext,
    ) -> Result<Self> {
        Self::over(
            name,
            crate::store::open(location, io, Credentials::Ambient, identity)?,
        )
    }

    /// Open the Unity Catalog table `full_name` (`catalog.schema.table`): Unity
    /// says where it lives and issues, and reissues, the credentials that read
    /// it. `unity` must be hydrated.
    pub async fn open_in_unity(
        name: &str,
        unity: &UnityConfig,
        full_name: &str,
        io: &DeltaIoConfig,
        identity: &fluree_db_iceberg::auth::IdentityContext,
    ) -> Result<Self> {
        let client = Arc::new(UnityClient::new(unity, identity)?);
        let table = client.table(full_name).await?;
        let location = table.location.clone();
        Self::over(
            name,
            crate::store::open(&location, io, Credentials::Unity(client, table), identity)?,
        )
    }

    pub(crate) fn over(name: &str, (url, store): (Url, Arc<dyn ObjectStore>)) -> Result<Self> {
        let executor = executor()?;
        Ok(Self {
            name: name.into(),
            url,
            engine: Arc::new(
                DefaultEngineBuilder::new(store.clone())
                    .with_task_executor(executor.clone())
                    .with_batch_size(BATCH_ROWS)
                    .build(),
            ),
            store,
            chunks: None,
            scan_workers: scan_workers(),
            footer_room: crate::datafile::footer_budget(),
            #[cfg(test)]
            files_opened: Arc::default(),
            executor,
            scan_threads: scan_threads()?,
            known: Arc::default(),
            cold: Arc::default(),
        })
    }

    /// Keep the column chunks this table's scans read in `cache`, the
    /// instance's shared on-disk cache, and read them from there afterwards.
    /// A table on the local filesystem is left as it is: its files are
    /// already local.
    ///
    /// `identity` describes the identity the table is read with, and anything
    /// else that decides which object a path names (an endpoint override):
    /// the stored `io` and catalog config and the instance's identity
    /// context. Entries are named for it, so two handles share them only when
    /// their descriptions are equal. It is hashed, never stored.
    #[must_use]
    pub fn with_disk_cache(mut self, cache: Arc<DiskArtifactCache>, identity: &str) -> Self {
        if self.url.scheme() != "file" && cache.budget_bytes() > 0 {
            self.chunks = Some(Arc::new(ChunkCache::new(
                cache,
                identity,
                &self.url,
                &crate::store::ambient_endpoint(&self.url),
            )));
        }
        self
    }

    #[cfg(test)]
    pub(crate) fn with_chunks(mut self, chunks: Arc<ChunkCache>) -> Self {
        self.chunks = Some(chunks);
        self
    }

    /// Run this table's scans on `executor` and `scan_threads` in place of
    /// those all tables share.
    #[cfg(test)]
    fn with_threads(
        mut self,
        executor: Arc<TokioMultiThreadExecutor>,
        scan_threads: tokio::runtime::Handle,
    ) -> Self {
        self.executor = executor;
        self.scan_threads = scan_threads;
        self
    }

    /// Run `work` on a scan thread, inside the Delta runtime.
    fn on_scan_thread<T: Send + 'static>(
        &self,
        work: impl FnOnce() -> T + Send + 'static,
    ) -> tokio::task::JoinHandle<T> {
        let executor = self.executor.clone();
        self.scan_threads.spawn_blocking(move || {
            let _delta_runtime = executor.enter();
            work()
        })
    }

    #[cfg(test)]
    fn with_scan_workers(mut self, workers: usize) -> Self {
        self.scan_workers = workers;
        self
    }

    #[cfg(test)]
    fn with_footer_room(mut self, bytes: usize) -> Self {
        self.footer_room = bytes;
        self
    }

    /// The data-file bytes this handle has read, when it reads through a disk
    /// cache ([`Self::with_disk_cache`]).
    pub fn data_bytes_read(&self) -> Option<DataBytesRead> {
        self.chunks.as_deref().map(ChunkCache::bytes_read)
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    /// The table directory, as opened.
    pub fn location(&self) -> &str {
        self.url.as_str().trim_end_matches('/')
    }

    /// Replay the log to the selected version. A selector nothing satisfies is
    /// an error, never a different version.
    pub async fn snapshot(&self, selector: VersionSelector) -> Result<DeltaSnapshot> {
        let table = self.clone();
        blocking(move || table.snapshot_blocking(selector)).await
    }

    fn snapshot_blocking(&self, selector: VersionSelector) -> Result<DeltaSnapshot> {
        let latest = self.latest()?;
        let resolved = match selector {
            VersionSelector::Latest => latest,
            VersionSelector::Version(version) => match version.cmp(&latest.version()) {
                std::cmp::Ordering::Equal => latest,
                std::cmp::Ordering::Greater => return Err(self.version_not_found(version)),
                // Older than latest: the log no longer reaching it (cleanup)
                // is the expected failure, so report it as the missing pin;
                // a storage or feature failure is reported as itself.
                std::cmp::Ordering::Less => self.pinned(version).map_err(|e| {
                    if !e.is_unreachable_version() {
                        return e;
                    }
                    tracing::debug!(table = %self.name, version, error = %e, "Delta version not reconstructable");
                    self.version_not_found(version)
                })?,
            },
            VersionSelector::AsOfTimestampMs(ms) => {
                let commit = latest_version_as_of(
                    &latest.snapshot,
                    self.engine.as_ref(),
                    ms,
                    HistoryCommitType::Recreatable,
                )
                .map_err(|e| self.time_error(ms, e))?;
                if commit.version == latest.version() {
                    latest
                } else {
                    self.pinned(commit.version)?
                }
            }
        };
        Ok(DeltaSnapshot {
            table: self.clone(),
            snapshot: resolved.snapshot,
            files: resolved.files,
        })
    }

    fn replay(&self, version: Option<u64>) -> Result<Resolved> {
        let builder = Snapshot::builder_for(self.url.clone());
        let snapshot = match version {
            Some(v) => builder.at_version(v),
            None => builder,
        }
        .build(self.engine.as_ref())
        .map_err(|e| self.kernel(e))?;
        Ok(Resolved::new(snapshot, Files::Unlisted(None)))
    }

    /// The table's current version, always checked against storage.
    fn latest(&self) -> Result<Resolved> {
        if crate::listing::budget() == 0 {
            return self.replay(None);
        }
        let mut known = lock(&self.known).latest.clone();
        let _cold;
        if known.is_none() {
            _cold = lock(&self.cold);
            known = lock(&self.known).latest.clone();
        }
        let resolved = match known {
            Some(known) => match self.advance(&known) {
                Some(advanced) => advanced,
                None => {
                    // Not the log that was remembered: forget all of it.
                    *lock(&self.known) = Known::default();
                    self.replay(None)?
                }
            },
            None => self.replay(None)?,
        };
        let mut slot = lock(&self.known);
        if slot
            .latest
            .as_ref()
            .is_none_or(|held| held.version() <= resolved.version())
        {
            slot.latest = Some(resolved.clone());
        }
        Ok(resolved)
    }

    /// `known` brought up to the log's current end by reading only the commits
    /// past it. `None` when the log is no longer the one `known` was read from
    /// (a table dropped and rewritten in place) or cannot be extended.
    fn advance(&self, known: &Resolved) -> Option<Resolved> {
        let engine = self.engine.as_ref();
        // Kernel extends a snapshot without re-reading what it already holds,
        // so check that for it: the commit it ends on must be unchanged.
        let tip = &known
            .snapshot
            .log_segment()
            .listed
            .latest_commit_file
            .as_ref()?
            .location;
        let (now, advanced) = std::thread::scope(|scope| {
            let head = scope.spawn(|| engine.storage_handler().head(&tip.location));
            let advanced = Snapshot::builder_from(known.snapshot.clone()).build(engine);
            (head.join(), advanced)
        });
        let unchanged = matches!(
            &now,
            Ok(Ok(now)) if now.size == tip.size && now.last_modified == tip.last_modified
        );
        let snapshot = match advanced {
            Ok(snapshot) if unchanged => snapshot,
            Ok(_) => {
                tracing::debug!(table = %self.name, "Delta log replaced since last read; replaying");
                return None;
            }
            Err(e) => {
                tracing::debug!(table = %self.name, error = %e, "Delta log not extendable; replaying");
                return None;
            }
        };
        Some(if snapshot.version() == known.version() {
            // Possibly a newer checkpoint under the same version: same files.
            Resolved {
                snapshot,
                files: known.files.clone(),
            }
        } else {
            Resolved::new(snapshot, known.successor_files())
        })
    }

    /// A version older than latest. A version never changes, so a remembered
    /// one is served as it was.
    fn pinned(&self, version: u64) -> Result<Resolved> {
        let keep = crate::listing::budget() > 0;
        if keep {
            let mut known = lock(&self.known);
            if let Some(at) = known.pinned.iter().position(|r| r.version() == version) {
                let hit = known.pinned.remove(at).expect("position is in range");
                known.pinned.push_front(hit.clone());
                return Ok(hit);
            }
        }
        let resolved = self.replay(Some(version))?;
        if keep {
            let mut known = lock(&self.known);
            known.pinned.push_front(resolved.clone());
            known.pinned.truncate(PINNED_KEPT);
        }
        Ok(resolved)
    }

    fn kernel(&self, error: delta_kernel::Error) -> DeltaError {
        DeltaError::kernel(&self.name, error)
    }

    fn version_not_found(&self, version: u64) -> DeltaError {
        DeltaError::VersionNotFound {
            table: self.name.to_string(),
            version,
        }
    }

    fn time_error(&self, requested_ms: i64, error: delta_kernel::Error) -> DeltaError {
        let history = match &error {
            delta_kernel::Error::LogHistory(e) => Some(e.as_ref()),
            delta_kernel::Error::Backtraced { source, .. } => match source.as_ref() {
                delta_kernel::Error::LogHistory(e) => Some(e.as_ref()),
                _ => None,
            },
            _ => None,
        };
        match history {
            Some(LogHistoryError::TimestampOutOfRange {
                nearest_timestamp, ..
            }) => DeltaError::NoVersionAtTime {
                table: self.name.to_string(),
                requested_ms,
                oldest_ms: match nearest_timestamp {
                    NearestTimestamp::Earliest(ts) => Some(*ts),
                    _ => None,
                },
            },
            _ => self.kernel(error),
        }
    }
}

/// The rows one version's log records ([`DeltaSnapshot::logged_rows`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LoggedRows {
    /// Every live file's recorded row count, summed: the rows the files
    /// hold, deleted or not.
    pub rows: u64,
    /// How many of them deletion vectors remove, by the count the log
    /// records for each vector.
    pub deleted: u64,
}

impl LoggedRows {
    /// The rows a scan returns.
    pub fn live(&self) -> u64 {
        self.rows.saturating_sub(self.deleted)
    }
}

/// One version of a table.
#[derive(Clone)]
pub struct DeltaSnapshot {
    table: DeltaTable,
    snapshot: SnapshotRef,
    files: Arc<Mutex<Files>>,
}

impl DeltaSnapshot {
    pub fn version(&self) -> u64 {
        self.snapshot.version()
    }

    /// Commit time of this version in epoch milliseconds: the in-commit
    /// timestamp when the table records one, else the log file's modification
    /// time (which a copied table does not preserve).
    pub async fn timestamp_ms(&self) -> Result<i64> {
        let this = self.clone();
        blocking(move || {
            this.snapshot
                .get_timestamp(this.table.engine.as_ref())
                .map_err(|e| this.table.kernel(e))
        })
        .await
    }

    /// Column names of this version, in schema order.
    pub fn column_names(&self) -> Vec<String> {
        self.snapshot
            .schema()
            .fields()
            .map(|f| f.name().clone())
            .collect()
    }

    /// Every column of this version, in schema order: its name, the type a
    /// scan yields (`None` for one the batch model cannot carry), and whether
    /// it may be null.
    pub fn columns(&self) -> Vec<(String, Option<fluree_db_tabular::FieldType>, bool)> {
        self.snapshot
            .schema()
            .fields()
            .map(|f| {
                (
                    f.name().clone(),
                    crate::bridge::field_type_of(f),
                    f.is_nullable(),
                )
            })
            .collect()
    }

    /// The batch schema a scan of `projection` yields (every column when
    /// empty), without reading data. Fails on a column this version lacks, a
    /// type the batch model cannot carry, or a reader feature Kernel does not
    /// implement, which it refuses only once a scan is built.
    pub fn batch_schema(&self, projection: &[String]) -> Result<Arc<BatchSchema>> {
        let (schema, bridge) = self.plan(projection)?;
        self.build_scan(Some(schema), None)?;
        Ok(bridge.schema().clone())
    }

    /// Stream this version's live rows: deletion vectors applied, partition
    /// values injected, physical columns mapped to their logical names.
    ///
    /// Rows arrive in no particular order. A filter the reader can state exactly
    /// (see [`crate::filter`]) removes the rows it rejects; any other is ignored,
    /// so the caller must still apply every filter itself.
    pub fn scan(
        &self,
        projection: &[String],
        filters: &[ColumnFilter],
    ) -> Result<DeltaBatchStream> {
        self.read(projection, filters, Emit::AsRead)
    }

    /// [`Self::scan`] with the rows in the same order every time this version
    /// is scanned so, for a consumer that takes the first of them or pages
    /// through them: data files smallest first, each file's row groups and
    /// rows as it holds them.
    ///
    /// Several row groups are read at once, but one read ahead of its turn
    /// waits for the consumer to reach it. One row group is read at first and
    /// twice as many at a time for each the consumer gets through, so a
    /// consumer that stops early has cost no more than twice what it used.
    pub fn scan_in_order(
        &self,
        projection: &[String],
        filters: &[ColumnFilter],
    ) -> Result<DeltaBatchStream> {
        self.read(projection, filters, Emit::InOrder)
    }

    /// [`Self::scan`] for a consumer that keeps only the best `top.k` rows by
    /// one column: every row that could be among them, ties with the last
    /// included, and as few others as the table's statistics allow. Files
    /// and row groups are read best first, and reading stops when what is
    /// left cannot hold a better row.
    ///
    /// The rows come in the same order every time this version is scanned
    /// so, as a consumer that sorts them and cuts needs where they tie.
    ///
    /// A [`Self::scan_in_order`] when the statistics cannot order the column:
    /// a type they do not bound as the batch holds it, or an ascending order
    /// over a column that may hold a null the consumer does not drop.
    pub fn scan_top_k(&self, projection: &[String], top: &TopK) -> Result<DeltaBatchStream> {
        self.read(projection, &[], Emit::Best(top.clone()))
    }

    fn read(
        &self,
        projection: &[String],
        filters: &[ColumnFilter],
        emit: Emit,
    ) -> Result<DeltaBatchStream> {
        let (schema, bridge) = self.plan(projection)?;
        let predicate = crate::filter::to_predicate(&self.snapshot.schema(), filters);
        let rows = RowFilter::new(&self.snapshot.schema(), bridge.arrow_schema(), filters);
        let table = self.snapshot.table_configuration();
        let terms = crate::filter::file_terms(
            &self.snapshot.schema(),
            table.column_mapping_mode(),
            table.logical_partition_columns(),
            filters,
        );
        let this = self.clone();
        let (tx, rx) = tokio::sync::mpsc::channel::<Result<ColumnBatch>>(4);
        let failed = tx.clone();
        // The planner and the workers it starts wait on storage and on the
        // consumer for the whole scan, so they run on scan threads: on the
        // caller's blocking pool, they hold threads that its own file I/O
        // needs, and a consumer waiting on that I/O never pulls.
        let planned = self.table.on_scan_thread(move || {
            let scan = this.build_scan(Some(schema), predicate)?;
            let order = match &emit {
                Emit::Best(top) => this.order_by(top, bridge.schema())?,
                Emit::AsRead | Emit::InOrder => None,
            };
            let mut files = this.files_bounded(&scan, order.as_ref())?;
            // The log replays a version's files in an order that changes
            // when the version is checkpointed; these do not.
            match (&order, &emit) {
                (Some(_), _) => files.sort_by(|(a, _), (b, _)| a.path.cmp(&b.path)),
                (None, Emit::AsRead) => {}
                (None, _) => {
                    files.sort_by(|(a, _), (b, _)| (a.size, &a.path).cmp(&(b.size, &b.path)));
                }
            }
            let (most_workers, footer_room) = (this.table.scan_workers, this.table.footer_room);
            let as_read = matches!(emit, Emit::AsRead);
            let workers = if as_read {
                most_workers.min(files.len().max(1))
            } else {
                0
            };
            let read = Read {
                files: files.len(),
                bytes_before: this.table.data_bytes_read(),
                ..Read::default()
            };
            let job = Arc::new(ScanJob {
                chunks: this.table.chunks.as_ref().map(ChunkCache::scan),
                snapshot: this,
                scan,
                bridge,
                rows,
                terms,
                contenders: order.as_ref().map(|order| order.contenders.clone()),
                backlog: Mutex::new(Backlog {
                    waiting: if as_read {
                        files
                            .iter()
                            .cloned()
                            .map(|(file, _)| Work::File(file))
                            .collect()
                    } else {
                        VecDeque::new()
                    },
                    workers,
                    stopped: false,
                }),
                most_workers,
                tx,
                read,
            });
            if as_read {
                job.hire(workers);
                return Ok(None);
            }
            let source = match order {
                Some(order) => Source::BestFirst {
                    unread: Unread::new(order.ascending, files, footer_room, most_workers),
                    order,
                    again: None,
                },
                None => Source::Files {
                    files: files.into_iter().map(|(file, _)| file).collect(),
                    open: VecDeque::new(),
                },
            };
            Ok(Some((job, source)))
        });
        // A read in order waits for the row groups it has started, and those
        // need scan threads: waiting on one itself, enough such scans at once
        // would hold every thread and start no row group. So it waits as a
        // task.
        let _delta_runtime = self.table.executor.enter();
        tokio::spawn(async move {
            let read = match planned.await {
                Ok(Ok(None)) => return,
                Ok(Ok(Some((job, mut source)))) => {
                    let read = job.read_in_order(&mut source).await;
                    if let Source::BestFirst { unread, .. } = &source {
                        tracing::debug!(
                            table = %job.snapshot.table.name,
                            row_groups_read = unread.row_groups_read,
                            files_and_row_groups_left_unread = unread.left_unread,
                            "Delta scan read best first"
                        );
                    }
                    read
                }
                Ok(Err(e)) => Err(e),
                Err(e) => Err(DeltaError::Internal(format!(
                    "Delta reader task failed: {e}"
                ))),
            };
            if let Err(e) = read {
                let _ = failed.send(Err(e)).await;
            }
        });
        Ok(Box::pin(futures::stream::unfold(rx, |mut rx| async move {
            rx.recv().await.map(|item| (item, rx))
        })))
    }

    /// The changes of every version after `after` through this one, from the
    /// table's change data feed, in commit order. Each row carries the
    /// projected columns, resolved against this version's schema (every column
    /// when `projection` is empty), then [`CHANGE_TYPE_COLUMN`] and
    /// [`COMMIT_VERSION_COLUMN`].
    ///
    /// With a `row_budget`, the stream ends at the first commit boundary at or
    /// past that many rows and records the last version it read in
    /// [`DeltaChanges::stopped_at`]. A commit is never split, so every read
    /// gets through at least one.
    ///
    /// [`DeltaError::ChangeFeedUnavailable`] when the feed cannot serve the
    /// range, whether Kernel says so on opening it or at a version inside it.
    /// A failure inside it is remembered for the process, so a later request
    /// whose range covers the versions that failed is refused before any rows
    /// are read.
    pub async fn changes_since(
        &self,
        after: u64,
        projection: &[String],
        row_budget: Option<u64>,
    ) -> Result<DeltaChanges> {
        let through = self.version();
        if after >= through {
            return Err(DeltaError::Internal(format!(
                "no changes after version {after} through version {through}"
            )));
        }
        if let Some(reason) = self.feed_refusal(after) {
            return Err(self.feed_unavailable(after, reason));
        }
        let (schema, bridge) = self.plan_changes(projection)?;
        let this = self.clone();
        let scan = blocking(move || {
            let opened = delta_kernel::table_changes::TableChanges::try_new(
                this.snapshot.table_root().clone(),
                this.table.engine.as_ref(),
                after + 1,
                Some(through),
            )
            .and_then(|changes| changes.into_scan_builder().with_schema(schema).build());
            opened.map_err(|e| match crate::error::change_range_refusal(&e) {
                Some(reason) => this.feed_unavailable(after, reason),
                None => this.table.kernel(e),
            })
        })
        .await?;

        let stopped_at = Arc::new(std::sync::OnceLock::new());
        let stopped = stopped_at.clone();
        let budget = row_budget.unwrap_or(0);
        let this = self.clone();
        let (tx, rx) = tokio::sync::mpsc::channel::<Result<ColumnBatch>>(4);
        self.table.on_scan_thread(move || {
            let engine: Arc<dyn delta_kernel::Engine> = this.table.engine.clone();
            let changes = match scan.execute(engine) {
                Ok(changes) => changes,
                Err(e) => {
                    let _ = tx.blocking_send(Err(this.feed_failure(after, None, e)));
                    return;
                }
            };
            let mut rows = 0u64;
            // The newest version sent so far: every row of it, since rows
            // arrive in commit order.
            let mut sent_through: Option<u64> = None;
            for data in changes {
                let batch = match data.and_then(EngineDataArrowExt::try_into_record_batch) {
                    Ok(batch) => batch,
                    Err(e) => {
                        let _ = tx.blocking_send(Err(this.feed_failure(after, sent_through, e)));
                        return;
                    }
                };
                if batch.num_rows() == 0 {
                    continue;
                }
                let (first, last) = match commit_version_range(&batch) {
                    Ok(range) => range,
                    Err(e) => {
                        let _ = tx.blocking_send(Err(e));
                        return;
                    }
                };
                if let Some(done) = sent_through {
                    // A row older than one already sent would land after a
                    // stop that claimed its version complete.
                    if first < done {
                        let _ = tx.blocking_send(Err(DeltaError::Internal(format!(
                            "change feed of '{}' returned version {first} after {done}",
                            this.table.name
                        ))));
                        return;
                    }
                    if first > done && budget > 0 && rows >= budget {
                        let _ = stopped.set(done);
                        return;
                    }
                }
                sent_through = Some(last);
                rows += batch.num_rows() as u64;
                if tx.blocking_send(bridge.convert(&batch)).is_err() {
                    return;
                }
            }
        });
        Ok(DeltaChanges {
            stream: Box::pin(futures::stream::unfold(rx, |mut rx| async move {
                rx.recv().await.map(|item| (item, rx))
            })),
            stopped_at,
        })
    }

    /// A remembered failure inside `(after, this version]`, if any.
    fn feed_refusal(&self, after: u64) -> Option<String> {
        let root = self.snapshot.table_root().as_str();
        let through = self.version();
        lock(feed_refusals())
            .iter()
            .find(|r| r.table_root == root && after < r.first && r.last <= through)
            .map(|r| r.reason.clone())
    }

    /// The error for `error`, met reading the changes after `after`, `read`
    /// being the newest version any rows were sent from. A refusal is
    /// remembered.
    fn feed_failure(
        &self,
        after: u64,
        read: Option<u64>,
        error: delta_kernel::Error,
    ) -> DeltaError {
        let Some(reason) = crate::error::change_feed_refusal(&error) else {
            return self.table.kernel(error);
        };
        // A failure while reading a version's rows leaves it incomplete, so
        // the span starts at the newest version read, not after it.
        let (first, last) = match crate::error::feed_off_at(&error) {
            Some(version) => (version, version),
            None => (read.unwrap_or(after + 1), self.version()),
        };
        let mut refusals = lock(feed_refusals());
        refusals.push_front(FeedRefusal {
            table_root: self.snapshot.table_root().to_string(),
            first,
            last,
            reason: reason.clone(),
        });
        refusals.truncate(FEED_REFUSALS_KEPT);
        self.feed_unavailable(after, reason)
    }

    fn feed_unavailable(&self, after: u64, reason: String) -> DeltaError {
        DeltaError::ChangeFeedUnavailable {
            table: self.table.name.to_string(),
            after,
            reason,
        }
    }

    /// [`Self::plan`] for a change feed: the projection, then the two columns
    /// Kernel adds to every change row.
    fn plan_changes(&self, projection: &[String]) -> Result<(Arc<StructType>, BatchBridge)> {
        use delta_kernel::schema::DataType;
        let (schema, bridge) = self.plan(projection)?;
        let mut ids: Vec<i32> = bridge.schema().field_ids().collect();
        let next = ids.iter().copied().max().unwrap_or(0);
        ids.extend([next.saturating_add(1), next.saturating_add(2)]);
        let fields = schema.fields().cloned().chain([
            StructField::not_null(CHANGE_TYPE_COLUMN, DataType::STRING),
            StructField::not_null(COMMIT_VERSION_COLUMN, DataType::LONG),
        ]);
        let schema = Arc::new(StructType::try_new(fields).map_err(|e| self.table.kernel(e))?);
        let arrow = ArrowSchema::try_from_kernel(schema.as_ref())
            .map_err(|e| DeltaError::UnsupportedType(e.to_string()))?;
        let bridge = BatchBridge::new(Arc::new(arrow), &ids)?;
        Ok((schema, bridge))
    }

    /// Stat the first data file this version reads, as its URL and size: the
    /// proof the store lets a scan's reads through, which reading the log alone
    /// is not (a table's files can sit outside the prefix its credentials
    /// cover). `None` for a version with no files.
    pub async fn probe_data_file(&self) -> Result<Option<(String, u64)>> {
        use delta_kernel::object_store::ObjectStoreExt as _;
        let this = self.clone();
        let first = blocking(move || {
            let scan = this.build_scan(None, None)?;
            let root = this.snapshot.table_root().clone();
            this.files(&scan)?
                .into_iter()
                .next()
                .map(|file| {
                    root.join(&file.path).map_err(|e| {
                        DeltaError::Internal(format!("data file path '{}': {e}", file.path))
                    })
                })
                .transpose()
        })
        .await?;
        let Some(url) = first else {
            return Ok(None);
        };
        let path = delta_kernel::object_store::path::Path::from_url_path(url.path())
            .map_err(|e| DeltaError::Internal(format!("data file path '{url}': {e}")))?;
        // On the Delta runtime, where the scan's own reads run.
        let (store, table) = (self.table.store.clone(), self.table.name.clone());
        let (tx, rx) = tokio::sync::oneshot::channel();
        self.table.executor.spawn(async move {
            let _ = tx.send(store.head(&path).await);
        });
        let meta = rx
            .await
            .map_err(|_| DeltaError::Internal("Delta data file probe did not finish".to_string()))?
            .map_err(|e| DeltaError::kernel(&table, delta_kernel::Error::ObjectStore(e)))?;
        Ok(Some((url.to_string(), meta.size)))
    }

    /// How many data files a scan with `filters` reads.
    pub async fn file_count(&self, filters: &[ColumnFilter]) -> Result<usize> {
        let this = self.clone();
        let predicate = crate::filter::to_predicate(&self.snapshot.schema(), filters);
        blocking(move || {
            let scan = this.build_scan(None, predicate)?;
            Ok(this.files(&scan)?.len())
        })
        .await
    }

    /// The number of live rows that meet every one of `equal`, from the log
    /// alone — `None` unless it provably equals what a scan would count:
    /// every file counted records its row count and every deletion vector
    /// how many rows it removes, statistics show no null in any of
    /// `non_null_columns`, and each of `equal` holds a partition column of
    /// strings, integers or dates equal to a value of its own type, so that a
    /// file's rows all meet it or none does.
    pub async fn exact_row_count(
        &self,
        non_null_columns: &[String],
        equal: &[ColumnFilter],
    ) -> Result<Option<u64>> {
        let this = self.clone();
        let schema = self.snapshot.schema();
        let Some(counted) = equal
            .iter()
            .map(|filter| self.partition_equal(&schema, filter))
            .collect::<Option<Vec<_>>>()
        else {
            return Ok(None);
        };
        let mut nullable = Vec::new();
        for column in non_null_columns {
            let Some(field) = resolve_field(&schema, column) else {
                return Ok(None);
            };
            // A row counted for its partition's value holds that value.
            let counted_by = counted.iter().any(|equal| &equal.field == field.name());
            if field.is_nullable() && !counted_by {
                nullable.push(Predicate::is_null(delta_kernel::Expression::column([
                    field.name().as_str(),
                ])));
            }
        }
        // Narrows the files listed; each is still checked for itself.
        let within = crate::filter::to_predicate(&schema, equal);
        blocking(move || {
            if !nullable.is_empty() {
                // Skipping keeps a file unless its statistics rule a null out,
                // so an empty plan proves there is none.
                let null = Predicate::or_from(nullable);
                let null_within = match &within {
                    Some(within) => Predicate::and(within.as_ref().clone(), null),
                    None => null,
                };
                let may_hold_null = this.build_scan(None, Some(Arc::new(null_within)))?;
                if !this.files(&may_hold_null)?.is_empty() {
                    return Ok(None);
                }
            }
            Ok(this.logged(within, &counted)?.map(|logged| logged.live()))
        })
        .await
    }

    /// `filter` as the value a file's partition holds for all its rows or for
    /// none: `None` for anything but an equality on a partition column of
    /// strings, integers or dates with a value of the column's own type.
    fn partition_equal(
        &self,
        schema: &StructType,
        filter: &ColumnFilter,
    ) -> Option<PartitionEqual> {
        let (field, op, mut values) = crate::filter::resolve(schema, filter)?;
        let value = values
            .pop()
            .filter(|_| op == FilterOp::Eq && values.is_empty())?;
        let as_logged = field.data_type().as_primitive_opt()?.clone();
        let table = self.snapshot.table_configuration();
        let counted = table.logical_partition_columns().contains(field.name())
            && matches!(
                filter.value,
                FilterValue::Str(_) | FilterValue::Int(_) | FilterValue::Date(_)
            )
            && matches!(
                value,
                Scalar::String(_)
                    | Scalar::Long(_)
                    | Scalar::Integer(_)
                    | Scalar::Short(_)
                    | Scalar::Byte(_)
                    | Scalar::Date(_)
            );
        counted.then(|| PartitionEqual {
            field: field.name().clone(),
            column: field.physical_name(table.column_mapping_mode()).to_string(),
            as_logged,
            value,
        })
    }

    /// The rows this version's log records, without reading a data file or a
    /// deletion vector: `None` when a live file records no row count, or a
    /// vector no count of the rows it removes.
    pub async fn logged_rows(&self) -> Result<Option<LoggedRows>> {
        let this = self.clone();
        blocking(move || this.logged(None, &[])).await
    }

    /// The rows the log records for the files whose partitions hold every one
    /// of `counted`. `within` may leave out files that hold none of them.
    fn logged(
        &self,
        within: Option<PredicateRef>,
        counted: &[PartitionEqual],
    ) -> Result<Option<LoggedRows>> {
        fn push(files: &mut Vec<ScanFile>, file: ScanFile) {
            files.push(file);
        }
        let kernel = |e| self.table.kernel(e);
        let scan = self.build_scan(None, within)?;
        let mut logged = LoggedRows {
            rows: 0,
            deleted: 0,
        };
        for metadata in self.planned(&scan)? {
            let metadata = metadata.map_err(kernel)?;
            let removed = logged_vectors(&metadata.scan_files);
            let files = metadata
                .visit_scan_files(Vec::new(), push)
                .map_err(kernel)?;
            for file in files {
                let mut held = true;
                for equal in counted {
                    let Some(holds) = equal.holds_in(&file) else {
                        return Ok(None);
                    };
                    held &= holds;
                }
                if !held {
                    continue;
                }
                let deleted = match (&removed, file.dv_info.has_vector()) {
                    (_, false) => Some(0),
                    (Some(removed), true) => removed.get(&file.path).copied(),
                    (None, true) => None,
                };
                let rows = file.stats.map(|stats| stats.num_records);
                let (Some(rows), Some(deleted)) = (
                    rows.and_then(|rows| logged.rows.checked_add(rows)),
                    deleted.and_then(|deleted| logged.deleted.checked_add(deleted)),
                ) else {
                    return Ok(None);
                };
                logged = LoggedRows { rows, deleted };
            }
        }
        Ok(Some(logged))
    }

    /// The log's listing of the files `scan` reads, a batch at a time.
    fn planned<'a>(
        &'a self,
        scan: &'a Scan,
    ) -> Result<Box<dyn Iterator<Item = delta_kernel::DeltaResult<ScanMetadata>> + 'a>> {
        let kernel = |e| self.table.kernel(e);
        let engine = self.table.engine.as_ref();
        Ok(match self.listing()? {
            Some(listing) => scan
                .scan_metadata_from(engine, self.version(), listing.data(), None)
                .map_err(kernel)?,
            None => Box::new(scan.scan_metadata(engine).map_err(kernel)?),
        })
    }

    fn build_scan(
        &self,
        schema: Option<Arc<StructType>>,
        predicate: Option<PredicateRef>,
    ) -> Result<Scan> {
        self.snapshot
            .clone()
            .scan_builder()
            .with_schema_opt(schema)
            .with_predicate(predicate)
            .build()
            .map_err(|e| self.table.kernel(e))
    }

    /// This version's file listing, made on first use. `None` when it is too
    /// large to keep.
    fn listing(&self) -> Result<Option<Arc<Listing>>> {
        if crate::listing::budget() == 0 {
            return Ok(None);
        }
        let kernel = |e| self.table.kernel(e);
        let engine = self.table.engine.as_ref();
        // Held while listing: concurrent scans of one version share one replay.
        let mut files = lock(&self.files);
        let prior = match &*files {
            Files::Listed(listing) => return Ok(Some(listing.clone())),
            Files::Unbounded => return Ok(None),
            Files::Unlisted(prior) => prior.clone(),
        };
        let everything = self.build_scan(None, None)?;
        let listed = match prior {
            Some((version, listing)) => Listing::collect(
                everything
                    .scan_metadata_from(engine, version, listing.data(), None)
                    .map_err(kernel)?,
            ),
            None => Listing::collect(everything.scan_metadata(engine).map_err(kernel)?),
        }
        .map_err(kernel)?;
        *files = listed.clone().map_or(Files::Unbounded, Files::Listed);
        Ok(listed)
    }

    fn files(&self, scan: &Scan) -> Result<Vec<ScanFile>> {
        let files = self.files_bounded(scan, None)?;
        Ok(files.into_iter().map(|(file, _)| file).collect())
    }

    /// The files `scan` reads, each with the best value `order`'s column can
    /// hold in it according to its log entry: the statistics it records, or
    /// for a partition column the file's one value.
    fn files_bounded(
        &self,
        scan: &Scan,
        order: Option<&OrderBy>,
    ) -> Result<Vec<(ScanFile, Option<TypedValue>)>> {
        fn push(files: &mut Vec<ScanFile>, file: ScanFile) {
            files.push(file);
        }
        let kernel = |e| self.table.kernel(e);
        let mut files = Vec::new();
        for metadata in self.planned(scan)? {
            let metadata = metadata.map_err(kernel)?;
            let mut bounds = order
                .filter(|order| order.partition.is_none())
                .map(|order| order.logged_bounds(metadata.scan_files.data()))
                .unwrap_or_default();
            let listed = metadata
                .visit_scan_files(Vec::new(), push)
                .map_err(kernel)?;
            files.extend(listed.into_iter().map(|file| {
                let bound = match order.and_then(|order| order.partition.as_ref()) {
                    Some(partition) => partition.value_in(&file),
                    None => bounds.remove(&file.path),
                };
                (file, bound)
            }));
        }
        Ok(files)
    }

    /// How to read best first for `top`, when this version's statistics can
    /// order its column; `batch` is the schema the scan's batches have.
    fn order_by(&self, top: &TopK, batch: &BatchSchema) -> Result<Option<OrderBy>> {
        let schema = self.snapshot.schema();
        let Some(field) = resolve_field(&schema, &top.column) else {
            return Ok(None);
        };
        let Some(as_type) = crate::bridge::field_type_of(field).filter(|as_type| {
            matches!(
                as_type,
                FieldType::Int32
                    | FieldType::Int64
                    | FieldType::Date
                    | FieldType::Timestamp
                    | FieldType::TimestampTz
                    | FieldType::Decimal { .. }
                    | FieldType::String
            )
        }) else {
            return Ok(None);
        };
        let in_batch = |name: &String| {
            resolve_field(&schema, name).and_then(|f| batch.index_by_name(f.name()))
        };
        let (Some(in_batch_column), Some(required)) = (
            in_batch(&top.column),
            top.required
                .iter()
                .map(in_batch)
                .collect::<Option<Vec<_>>>(),
        ) else {
            return Ok(None);
        };
        // Least first puts a row with no value ahead of every other. One the
        // consumer drops is no matter; any other must be shown not to exist.
        if top.ascending
            && field.is_nullable()
            && !required.contains(&in_batch_column)
            && self.may_hold_null(field)?
        {
            return Ok(None);
        }
        let table = self.snapshot.table_configuration();
        let column = field.physical_name(table.column_mapping_mode()).to_string();
        let partition = (table.logical_partition_columns().contains(field.name()))
            .then(|| field.data_type().as_primitive_opt().cloned())
            .flatten()
            .map(|as_logged| Partition {
                column: column.clone(),
                as_logged,
                as_type,
            });
        Ok(Some(OrderBy {
            column,
            partition,
            as_type,
            ascending: top.ascending,
            contenders: Arc::new(Contenders::new(top, in_batch_column, required)),
        }))
    }

    /// Whether any file's statistics leave room for a null in `field`.
    fn may_hold_null(&self, field: &StructField) -> Result<bool> {
        let is_null = Predicate::is_null(delta_kernel::Expression::column([field.name().as_str()]));
        let scan = self.build_scan(None, Some(Arc::new(is_null)))?;
        Ok(!self.files(&scan)?.is_empty())
    }

    /// Read `file`'s footer and plan the row groups to read of it.
    fn open_file(
        &self,
        scan: &Scan,
        chunks: Option<&ScanChunks>,
        file: ScanFile,
        terms: &[crate::prune::Term],
    ) -> Result<Opened> {
        let opening = self.opening(scan, chunks, file, terms)?;
        self.table.executor.block_on(opening)
    }

    /// [`Self::open_file`] for several files at once, in their order, as a
    /// future to await on the Delta runtime.
    fn open_files(
        &self,
        scan: &Scan,
        chunks: Option<&ScanChunks>,
        files: Vec<ScanFile>,
        terms: &[crate::prune::Term],
    ) -> Result<impl std::future::Future<Output = Result<Vec<Opened>>> + Send> {
        let at_once = self.table.scan_workers.max(1);
        let opening = files
            .into_iter()
            .map(|file| self.opening(scan, chunks, file, terms))
            .collect::<Result<Vec<_>>>()?;
        Ok(futures::stream::iter(opening)
            .buffered(at_once)
            .try_collect())
    }

    fn opening(
        &self,
        scan: &Scan,
        chunks: Option<&ScanChunks>,
        file: ScanFile,
        terms: &[crate::prune::Term],
    ) -> Result<impl std::future::Future<Output = Result<Opened>> + Send + 'static> {
        let root = self.snapshot.table_root();
        let meta = FileMeta {
            location: root.join(&file.path).map_err(|e| {
                DeltaError::Internal(format!("data file path '{}': {e}", file.path))
            })?,
            last_modified: 0,
            size: u64::try_from(file.size)
                .map_err(|_| DeltaError::Internal(format!("data file size {}", file.size)))?,
        };
        let terms = terms.to_vec();
        let (store, schema) = (self.table.store.clone(), scan.physical_schema().clone());
        let (chunks, table) = (chunks.cloned(), self.table.clone());
        #[cfg(test)]
        table.files_opened.fetch_add(1, Relaxed);
        Ok(async move {
            let (data, groups) =
                crate::datafile::open(store, chunks, meta, schema, &terms, BATCH_ROWS)
                    .await
                    .map_err(|e| table.kernel(e))?;
            let file = OpenFile {
                data: Arc::new(data),
                transform: file.transform,
                deletions: file.dv_info,
                live: Mutex::default(),
            };
            Ok((file, groups))
        })
    }
}

/// By path, the rows each deletion vector of a batch of scan files removes,
/// by the count the log records for it. `None` when the batch is in no form
/// read here, or a vector records no count.
fn logged_vectors(
    scan_files: &delta_kernel::FilteredEngineData,
) -> Option<std::collections::HashMap<String, u64>> {
    let rows = scan_files
        .data()
        .any_ref()
        .downcast_ref::<ArrowEngineData>()
        .map(ArrowEngineData::record_batch)?;
    let paths = rows.column_by_name("path")?.as_string_opt::<i32>()?;
    let vectors = rows.column_by_name("deletionVector")?.as_struct_opt()?;
    let counts = vectors
        .column_by_name("cardinality")?
        .as_primitive_opt::<delta_kernel::arrow::datatypes::Int64Type>()?;
    let selected = scan_files.selection_vector();
    let mut removed = std::collections::HashMap::new();
    for row in 0..rows.num_rows() {
        // A row past the end of the selection is selected.
        if !selected.get(row).copied().unwrap_or(true) || !vectors.is_valid(row) {
            continue;
        }
        if !counts.is_valid(row) || !paths.is_valid(row) {
            return None;
        }
        removed.insert(
            paths.value(row).to_string(),
            u64::try_from(counts.value(row)).ok()?,
        );
    }
    Some(removed)
}

/// A value a partition column is counted for.
struct PartitionEqual {
    /// The column's name in the table's schema.
    field: String,
    /// Its name in a file's partition values.
    column: String,
    as_logged: PrimitiveType,
    value: Scalar,
}

impl PartitionEqual {
    /// Whether every row of `file` holds the value; none does where the
    /// partition's value is another or null. `None` for a value the log
    /// records in no form of the column's type.
    fn holds_in(&self, file: &ScanFile) -> Option<bool> {
        match file.partition_values.get(&self.column) {
            Some(logged) => Some(self.as_logged.parse_scalar(logged).ok()? == self.value),
            None => Some(false),
        }
    }
}

/// The column a scan reads best first by, and the best rows it has found.
struct OrderBy {
    /// The column's name inside data files.
    column: String,
    /// Set for a partition column, whose value in a file is the one the log
    /// gives the file: no statistics bound it, and a column of its name
    /// inside a data file is not what a scan returns.
    partition: Option<Partition>,
    as_type: FieldType,
    ascending: bool,
    contenders: Arc<Contenders>,
}

impl OrderBy {
    /// By path, the best value the column can hold in each of a batch of
    /// scan-file rows that records one.
    fn logged_bounds(
        &self,
        scan_files: &dyn EngineData,
    ) -> std::collections::HashMap<String, TypedValue> {
        let Some(rows) = scan_files
            .any_ref()
            .downcast_ref::<ArrowEngineData>()
            .map(ArrowEngineData::record_batch)
        else {
            return Default::default();
        };
        let strings = |name| {
            rows.column_by_name(name)
                .and_then(|c| c.as_string_opt::<i32>())
        };
        let (Some(paths), Some(stats)) = (strings("path"), strings("stats")) else {
            return Default::default();
        };
        (0..rows.num_rows())
            .filter(|&row| paths.is_valid(row) && stats.is_valid(row))
            .filter_map(|row| {
                let bound = crate::top::logged_extreme(
                    stats.value(row),
                    &self.column,
                    self.as_type,
                    self.ascending,
                )?;
                Some((paths.value(row).to_string(), bound))
            })
            .collect()
    }
}

/// A partition column a scan reads best first by.
struct Partition {
    /// The column's name in a file's partition values.
    column: String,
    as_logged: PrimitiveType,
    as_type: FieldType,
}

impl Partition {
    /// The value every row of `file` holds, as a batch holds it. `None` for
    /// no value, or one the batch model holds in another form.
    fn value_in(&self, file: &ScanFile) -> Option<TypedValue> {
        let logged = file.partition_values.get(&self.column)?;
        Some(
            match (self.as_type, self.as_logged.parse_scalar(logged).ok()?) {
                (FieldType::Int32, Scalar::Integer(v)) => TypedValue::Int32(v),
                (FieldType::Int32, Scalar::Short(v)) => TypedValue::Int32(v.into()),
                (FieldType::Int32, Scalar::Byte(v)) => TypedValue::Int32(v.into()),
                (FieldType::Int64, Scalar::Long(v)) => TypedValue::Int64(v),
                (FieldType::Date, Scalar::Date(v)) => TypedValue::Date(v),
                (FieldType::TimestampTz, Scalar::Timestamp(v)) => TypedValue::TimestampTz(v),
                (FieldType::Timestamp, Scalar::TimestampNtz(v)) => TypedValue::Timestamp(v),
                (FieldType::String, Scalar::String(v)) => TypedValue::String(v),
                (FieldType::Decimal { scale, .. }, Scalar::Decimal(v))
                    if i8::try_from(v.scale()) == Ok(scale) =>
                {
                    TypedValue::Decimal {
                        unscaled: v.bits(),
                        scale,
                    }
                }
                _ => return None,
            },
        )
    }
}

/// Which rows of a data file are live, by position in the file; those past
/// its end are, and all are when there is none.
type LiveRows = Option<Vec<bool>>;

/// A data file past its footer, and the row groups to read of it.
type Opened = (OpenFile, Vec<RowGroup>);

/// A data file past its footer: what each of its row groups is read with.
struct OpenFile {
    data: Arc<DataFile>,
    transform: Option<ExpressionRef>,
    deletions: DvInfo,
    /// Read from `deletions` when the first row group is read.
    live: Mutex<Option<Arc<LiveRows>>>,
}

impl OpenFile {
    fn live(&self, table: &DeltaTable, root: &Url) -> Result<Arc<LiveRows>> {
        let mut live = lock(&self.live);
        if let Some(live) = live.as_ref() {
            return Ok(live.clone());
        }
        let read = self
            .deletions
            .get_selection_vector(table.engine.as_ref(), root)
            .map_err(|e| table.kernel(e))?;
        Ok(live.insert(Arc::new(read)).clone())
    }
}

/// The order a scan's rows reach its consumer in.
enum Emit {
    /// As their reads finish.
    AsRead,
    /// The same every time; see [`DeltaSnapshot::scan_in_order`].
    InOrder,
    /// The same every time, the rows that can be among the best only; see
    /// [`DeltaSnapshot::scan_top_k`].
    Best(TopK),
}

/// One row group to read, with the file it is in.
type Unit = (Arc<OpenFile>, RowGroup);

/// Where a read in order takes its row groups from.
enum Source {
    /// Files in the order given, each file's row groups in the file's.
    Files {
        files: VecDeque<ScanFile>,
        open: VecDeque<Unit>,
    },
    /// Whatever may hold the best rows by `order`, until nothing unread can
    /// hold a better one than the k-th found. A table laid out in the order
    /// asked for costs one read, and any other soon uses every worker.
    BestFirst {
        unread: Unread<ScanFile, Found>,
        order: OrderBy,
        again: Option<OpenAgain>,
    },
}

/// The file a scan reading best first last opened again, with its row groups
/// not yet read: the next is most often another of the same file, and each
/// opening plans the whole file.
struct OpenAgain {
    listed: Arc<ScanFile>,
    file: Arc<OpenFile>,
    groups: Vec<Option<RowGroup>>,
}

/// A row group a scan reading best first has found: in a file it has kept
/// open, or the `nth` of one it opens again to read it.
enum Found {
    Open(Unit),
    Shut(Arc<ScanFile>, usize),
}

/// Decoded rows one scan may hold for the consumer to reach, across the row
/// groups it reads ahead of their turn. Within it they decode side by side;
/// past it the ones behind wait.
const READ_AHEAD_BYTES: usize = 256 * 1024 * 1024;

/// A row group being read ahead of its turn to be emitted.
struct ReadAhead {
    rows: tokio::sync::mpsc::UnboundedReceiver<Result<(ColumnBatch, usize)>>,
    /// Batches sent and not yet taken; changed only under [`Ahead::held`].
    waiting: Arc<AtomicUsize>,
    /// Set when the read has sent all it will. A read that ends without
    /// setting it was lost with its worker, and its rows are incomplete.
    whole: Arc<AtomicBool>,
}

/// What the row groups one scan reads ahead of their turn hold between them.
struct Ahead {
    held: Mutex<Held>,
    changed: std::sync::Condvar,
}

#[derive(Default)]
struct Held {
    /// How many row groups have been emitted whole: the next one's turn.
    turn: usize,
    bytes: usize,
    stopped: bool,
}

impl Ahead {
    /// Wait until the `nth` row group may hold `bytes` more; `false` once the
    /// scan has stopped. The row group whose turn it is may always hold one
    /// batch, so the consumer is never left waiting on rows nobody may send.
    fn admit(&self, nth: usize, waiting: &AtomicUsize, bytes: usize) -> bool {
        let mut held = lock(&self.held);
        loop {
            if held.stopped {
                return false;
            }
            let its_turn = held.turn == nth && waiting.load(Relaxed) == 0;
            if its_turn || held.bytes.saturating_add(bytes) <= READ_AHEAD_BYTES {
                held.bytes += bytes;
                waiting.fetch_add(1, Relaxed);
                return true;
            }
            held = self
                .changed
                .wait(held)
                .unwrap_or_else(std::sync::PoisonError::into_inner);
        }
    }

    fn change(&self, change: impl FnOnce(&mut Held)) {
        change(&mut lock(&self.held));
        self.changed.notify_all();
    }
}

/// Releases the row groups waiting on [`Ahead::admit`] however a scan ends.
struct StopOnDrop(Arc<Ahead>);

impl Drop for StopOnDrop {
    fn drop(&mut self) {
        self.0.change(|held| held.stopped = true);
    }
}

/// Roughly the memory `batch` takes.
fn weight(batch: &ColumnBatch) -> usize {
    use fluree_db_tabular::Column;
    fn flat<T>(values: &[T]) -> usize {
        std::mem::size_of_val(values)
    }
    batch
        .columns
        .iter()
        .map(|column| match column {
            Column::Boolean(v) => flat(v),
            Column::Int32(v) | Column::Date(v) => flat(v),
            Column::Int64(v) | Column::Timestamp(v) | Column::TimestampTz(v) => flat(v),
            Column::Float32(v) => flat(v),
            Column::Float64(v) => flat(v),
            Column::Decimal { values, .. } => flat(values),
            Column::String(v) => flat(v) + v.iter().flatten().map(String::len).sum::<usize>(),
            Column::Bytes(v) => flat(v) + v.iter().flatten().map(Vec::len).sum::<usize>(),
        })
        .sum()
}

enum Work {
    File(ScanFile),
    RowGroup(Arc<OpenFile>, RowGroup),
}

/// What is left of a scan to read, and how many workers are reading it.
struct Backlog {
    waiting: VecDeque<Work>,
    workers: usize,
    /// The consumer has gone or a read has failed: nothing more is read.
    stopped: bool,
}

/// One scan's read. Workers take data files off the backlog; a worker that
/// opens a file of several row groups puts all but one back, and takes on
/// workers to read them, so the row groups of one file decode side by side
/// whenever fewer files than cores are being read.
struct ScanJob {
    snapshot: DeltaSnapshot,
    scan: Scan,
    /// The disk cache as this scan uses it.
    chunks: Option<ScanChunks>,
    bridge: BatchBridge,
    rows: RowFilter,
    terms: Vec<crate::prune::Term>,
    /// The best rows found so far, when the consumer wants only those.
    contenders: Option<Arc<Contenders>>,
    backlog: Mutex<Backlog>,
    most_workers: usize,
    tx: tokio::sync::mpsc::Sender<Result<ColumnBatch>>,
    read: Read,
}

/// What one scan read, logged when it ends: the measure of what a filter or
/// an order saved it.
#[derive(Default)]
struct Read {
    /// Data files the log's statistics did not rule out.
    files: usize,
    row_groups: AtomicU64,
    /// Rows decoded, before the rows a filter rejects are dropped.
    rows_decoded: Arc<AtomicU64>,
    rows_passed_on: AtomicU64,
    /// The table handle's count of bytes read when the scan began. Other
    /// scans of the table move it too, so the difference is this scan's own
    /// only when it ran alone.
    bytes_before: Option<DataBytesRead>,
}

impl Drop for ScanJob {
    fn drop(&mut self) {
        let table = &self.snapshot.table;
        let bytes = table.data_bytes_read().zip(self.read.bytes_before);
        tracing::info!(
            table = %table.name,
            files = self.read.files,
            row_groups = self.read.row_groups.load(Relaxed),
            rows_decoded = self.read.rows_decoded.load(Relaxed),
            rows_passed_on = self.read.rows_passed_on.load(Relaxed),
            bytes_from_source = bytes.map(|(now, before)| now.from_source - before.from_source),
            bytes_from_disk = bytes.map(|(now, before)| now.from_disk - before.from_disk),
            "Delta table scan finished"
        );
    }
}

impl ScanJob {
    /// Start `workers` workers the backlog already counts.
    fn hire(self: &Arc<Self>, workers: usize) {
        for _ in 0..workers {
            let job = self.clone();
            self.snapshot.table.on_scan_thread(move || job.work());
        }
    }

    fn work(self: Arc<Self>) {
        while let Some(work) = self.next() {
            let consumed = match work {
                Work::File(file) => self.read_file(file),
                Work::RowGroup(file, group) => self.read_row_group(&file, group, &self.as_read()),
            };
            match consumed {
                Ok(true) => {}
                Ok(false) => self.stop(),
                Err(e) => {
                    self.stop();
                    let _ = self.tx.blocking_send(Err(e));
                }
            }
        }
    }

    /// The next piece of the scan to read; `None` retires the worker.
    fn next(&self) -> Option<Work> {
        let mut backlog = lock(&self.backlog);
        let next = backlog.waiting.pop_front();
        if next.is_none() {
            backlog.workers -= 1;
        }
        next
    }

    fn stop(&self) {
        let mut backlog = lock(&self.backlog);
        backlog.stopped = true;
        backlog.waiting.clear();
    }

    /// Read one data file into `tx`: its first row group here, the others by
    /// whichever workers are free. `false` once the consumer has gone.
    fn read_file(self: &Arc<Self>, file: ScanFile) -> Result<bool> {
        let (file, groups) =
            self.snapshot
                .open_file(&self.scan, self.chunks.as_ref(), file, &self.terms)?;
        let file = Arc::new(file);
        let mut groups = groups.into_iter();
        let Some(mine) = groups.next() else {
            return Ok(true);
        };
        let hired = {
            let mut backlog = lock(&self.backlog);
            if backlog.stopped {
                return Ok(false);
            }
            // Ahead of the files still waiting: a file that is open is finished
            // before another is opened.
            let others = groups.len();
            for group in groups.rev() {
                backlog
                    .waiting
                    .push_front(Work::RowGroup(file.clone(), group));
            }
            let hired = others.min(self.most_workers.saturating_sub(backlog.workers));
            backlog.workers += hired;
            hired
        };
        self.hire(hired);
        self.read_row_group(&file, mine, &self.as_read())
    }

    /// Hands a batch straight to the consumer.
    fn as_read(&self) -> impl Fn(ColumnBatch) -> bool + '_ {
        |batch| self.tx.blocking_send(Ok(batch)).is_ok()
    }

    /// Read one row group, handing each batch to `out`; `false` once `out`
    /// says the scan has stopped or the consumer has gone.
    fn read_row_group(
        &self,
        file: &OpenFile,
        group: RowGroup,
        out: &dyn Fn(ColumnBatch) -> bool,
    ) -> Result<bool> {
        let table = &self.snapshot.table;
        let kernel = |e| table.kernel(e);
        let vector = file.live(table, self.snapshot.snapshot.table_root())?;
        let group = match (*vector).as_deref() {
            Some(live) => match group.keeping(live) {
                Some(group) => group,
                None => return Ok(true),
            },
            None => group,
        };
        self.read.row_groups.fetch_add(1, Relaxed);
        let (decoded, mut batches) = tokio::sync::mpsc::channel(2);
        let (data, rows_decoded) = (file.data.clone(), self.read.rows_decoded.clone());
        table.executor.spawn(async move {
            let mut stream = match data.read(group, rows_decoded) {
                Ok(stream) => stream,
                Err(e) => {
                    let _ = decoded.send(Err(e)).await;
                    return;
                }
            };
            while let Some(batch) = stream.next().await {
                if decoded.send(batch).await.is_err() {
                    return;
                }
            }
        });
        while let Some(physical) = batches.blocking_recv() {
            // A batch with no row for the consumer never finds out it has gone.
            if self.tx.is_closed() {
                return Ok(false);
            }
            let physical: Box<dyn EngineData> = physical.map_err(kernel)?;
            let logical = transform_to_logical(
                table.engine.as_ref(),
                physical,
                self.scan.physical_schema(),
                self.scan.logical_schema(),
                file.transform.clone(),
            )
            .map_err(kernel)?;
            let batch = self
                .rows
                .apply(logical.try_into_record_batch().map_err(kernel)?)?;
            if batch.num_rows() == 0 {
                continue;
            }
            let batch = self.bridge.convert(&batch)?;
            let batch = match &self.contenders {
                Some(contenders) => contenders.keep(batch),
                None => batch,
            };
            if batch.num_rows == 0 {
                continue;
            }
            self.read
                .rows_passed_on
                .fetch_add(batch.num_rows as u64, Relaxed);
            if !out(batch) {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// Read the row groups of `source` into `tx`, each one's rows after those
    /// of the one before it. One is read at first, and twice as many at a
    /// time for each the consumer gets through, up to a worker's worth; what
    /// they decode ahead of their turn waits within [`READ_AHEAD_BYTES`].
    async fn read_in_order(self: &Arc<Self>, source: &mut Source) -> Result<()> {
        let ahead = Arc::new(Ahead {
            held: Mutex::default(),
            changed: std::sync::Condvar::new(),
        });
        let _stop = StopOnDrop(ahead.clone());
        let mut reading: VecDeque<ReadAhead> = VecDeque::new();
        let (mut started, mut at_once) = (0, 1);
        loop {
            while reading.len() < at_once {
                let room = at_once - reading.len();
                let Some((file, group)) = self.next_unit(source, room).await? else {
                    break;
                };
                let (out, rows) = tokio::sync::mpsc::unbounded_channel();
                let waiting = Arc::new(AtomicUsize::new(0));
                let whole = Arc::new(AtomicBool::new(false));
                reading.push_back(ReadAhead {
                    rows,
                    waiting: waiting.clone(),
                    whole: whole.clone(),
                });
                let (job, ahead, nth) = (self.clone(), ahead.clone(), started);
                started += 1;
                self.snapshot.table.on_scan_thread(move || {
                    let read = job.read_row_group(&file, group, &|batch| {
                        let bytes = weight(&batch);
                        ahead.admit(nth, &waiting, bytes) && out.send(Ok((batch, bytes))).is_ok()
                    });
                    if let Err(e) = read {
                        let _ = out.send(Err(e));
                    }
                    whole.store(true, Relaxed);
                });
            }
            let Some(mut turn) = reading.pop_front() else {
                return Ok(());
            };
            loop {
                let batch = tokio::select! {
                    batch = turn.rows.recv() => batch,
                    () = self.tx.closed() => return Ok(()),
                };
                let Some(batch) = batch else {
                    break;
                };
                let batch = batch.map(|(batch, bytes)| {
                    ahead.change(|held| {
                        held.bytes -= bytes;
                        turn.waiting.fetch_sub(1, Relaxed);
                    });
                    batch
                });
                let failed = batch.is_err();
                if self.tx.send(batch).await.is_err() || failed {
                    return Ok(());
                }
            }
            if !turn.whole.load(Relaxed) {
                return Err(DeltaError::Internal(
                    "a row group's read ended before its last row".to_string(),
                ));
            }
            if self.tx.is_closed() {
                return Ok(());
            }
            ahead.change(|held| held.turn += 1);
            at_once = (at_once * 2).min(self.most_workers.max(1));
        }
    }

    /// The next row group of `source` to read, opening the files it takes to
    /// find it; `room` is how many more row groups may be started.
    async fn next_unit(&self, source: &mut Source, room: usize) -> Result<Option<Unit>> {
        match source {
            Source::Files { files, open } => loop {
                if let Some(next) = open.pop_front() {
                    return Ok(Some(next));
                }
                if files.is_empty() {
                    return Ok(None);
                }
                let together = files.drain(..room.clamp(1, files.len())).collect();
                let opened = self
                    .snapshot
                    .open_files(&self.scan, self.chunks.as_ref(), together, &self.terms)?
                    .await?;
                for (file, groups) in opened {
                    let file = Arc::new(file);
                    open.extend(groups.into_iter().map(|group| (file.clone(), group)));
                }
            },
            Source::BestFirst {
                unread,
                order,
                again,
            } => loop {
                let files = match unread.next(room, |bound| order.contenders.rules_out(bound)) {
                    Next::Done => return Ok(None),
                    Next::Read(Found::Open(unit)) => return Ok(Some(unit)),
                    Next::Read(Found::Shut(file, nth)) => {
                        if !again
                            .as_ref()
                            .is_some_and(|open| Arc::ptr_eq(&open.listed, &file))
                        {
                            let listed = vec![ScanFile::clone(&file)];
                            let opened = self
                                .snapshot
                                .open_files(&self.scan, self.chunks.as_ref(), listed, &self.terms)?
                                .await?;
                            *again = opened.into_iter().next().map(|(open, groups)| OpenAgain {
                                listed: file.clone(),
                                file: Arc::new(open),
                                groups: groups.into_iter().map(Some).collect(),
                            });
                        }
                        let unit = again.as_mut().and_then(|open| {
                            Some((open.file.clone(), open.groups.get_mut(nth)?.take()?))
                        });
                        return unit.map(Some).ok_or_else(|| {
                            DeltaError::Internal(format!(
                                "data file '{}' no longer holds a row group it held",
                                file.path
                            ))
                        });
                    }
                    Next::Open(files) => files,
                };
                let (mut placed, mut listed) = (Vec::new(), Vec::new());
                for (place, file, bound) in files {
                    placed.push((place, bound, Arc::new(file.clone())));
                    listed.push(file);
                }
                let opened = self
                    .snapshot
                    .open_files(&self.scan, self.chunks.as_ref(), listed, &self.terms)?
                    .await?;
                for ((file, groups), (place, bound, listed)) in opened.into_iter().zip(placed) {
                    let footer = file.data.footer_bytes();
                    let kept = unread.keeps(footer);
                    let file = Arc::new(file);
                    // A row group is placed by its own statistics where the
                    // footer has them, else by its file's. A partition
                    // column's are the file's alone.
                    let groups: Vec<_> = groups
                        .into_iter()
                        .enumerate()
                        .map(|(nth, group)| {
                            let own = match order.partition {
                                Some(_) => None,
                                None => file.data.extreme(
                                    &group,
                                    &order.column,
                                    order.as_type,
                                    order.ascending,
                                ),
                            };
                            let bound = own.or_else(|| bound.clone());
                            let found = if kept {
                                Found::Open((file.clone(), group))
                            } else {
                                Found::Shut(listed.clone(), nth)
                            };
                            (bound, (place, nth + 1), found)
                        })
                        .collect();
                    unread.opened(if kept { footer } else { 0 }, groups);
                }
            },
        }
    }
}

impl DeltaSnapshot {
    /// Resolve `projection` against this version's schema and build the bridge
    /// that types its batches.
    fn plan(&self, projection: &[String]) -> Result<(Arc<StructType>, BatchBridge)> {
        let full = self.snapshot.schema();
        let names: Vec<&str> = if projection.is_empty() {
            full.fields().map(|f| f.name().as_str()).collect()
        } else {
            projection
                .iter()
                .map(|wanted| {
                    resolve_field(&full, wanted)
                        .map(|f| f.name().as_str())
                        .ok_or_else(|| DeltaError::ColumnNotFound {
                            table: self.table.name.to_string(),
                            column: wanted.clone(),
                            version: self.version(),
                        })
                })
                .collect::<Result<_>>()?
        };
        let schema = Arc::new(
            full.project_as_struct(&names)
                .map_err(|e| self.table.kernel(e))?,
        );
        // Column-mapping ids are stable across renames. An unmapped table has
        // none, so its columns are numbered by position in the full schema —
        // never by position in the projection.
        let ids = schema
            .fields()
            .map(|field| {
                let id = match field.column_mapping_id() {
                    Some(id) => id,
                    None => {
                        full.fields()
                            .position(|f| f.name() == field.name())
                            .ok_or_else(|| {
                                DeltaError::Internal(format!(
                                    "projected column '{}' absent from its snapshot",
                                    field.name()
                                ))
                            })? as i64
                            + 1
                    }
                };
                i32::try_from(id)
                    .map_err(|_| DeltaError::Internal(format!("column id {id} out of range")))
            })
            .collect::<Result<Vec<_>>>()?;
        let arrow = ArrowSchema::try_from_kernel(schema.as_ref())
            .map_err(|e| DeltaError::UnsupportedType(e.to_string()))?;
        let bridge = BatchBridge::new(Arc::new(arrow), &ids)?;
        Ok((schema, bridge))
    }
}

/// The oldest and newest [`COMMIT_VERSION_COLUMN`] values in a change batch.
fn commit_version_range(
    batch: &delta_kernel::arrow::record_batch::RecordBatch,
) -> Result<(u64, u64)> {
    use delta_kernel::arrow::array::{Array as _, Int64Array};
    let versions = batch
        .column_by_name(COMMIT_VERSION_COLUMN)
        .and_then(|c| c.as_any().downcast_ref::<Int64Array>())
        .ok_or_else(|| {
            DeltaError::SchemaMismatch(format!("change batch without {COMMIT_VERSION_COLUMN}"))
        })?;
    let as_version = |v: i64| {
        u64::try_from(v)
            .map_err(|_| DeltaError::SchemaMismatch(format!("negative commit version {v}")))
    };
    let mut values = versions.iter().flatten();
    let first = values.next().ok_or_else(|| {
        DeltaError::SchemaMismatch(format!("change batch with a null {COMMIT_VERSION_COLUMN}"))
    })?;
    let (low, high) = values.fold((first, first), |(lo, hi), v| (lo.min(v), hi.max(v)));
    if versions.null_count() > 0 {
        return Err(DeltaError::SchemaMismatch(format!(
            "change batch with a null {COMMIT_VERSION_COLUMN}"
        )));
    }
    Ok((as_version(low)?, as_version(high)?))
}

/// `wanted` by exact name, else ignoring ASCII case.
pub(crate) fn resolve_field<'a>(schema: &'a StructType, wanted: &str) -> Option<&'a StructField> {
    schema.fields().find(|f| f.name() == wanted).or_else(|| {
        schema
            .fields()
            .find(|f| f.name().eq_ignore_ascii_case(wanted))
    })
}

async fn blocking<T, F>(f: F) -> Result<T>
where
    T: Send + 'static,
    F: FnOnce() -> Result<T> + Send + 'static,
{
    tokio::task::spawn_blocking(f)
        .await
        .map_err(|e| DeltaError::Internal(format!("Delta reader task failed: {e}")))?
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use delta_kernel::object_store::local::LocalFileSystem;

    use super::*;
    use crate::filter::{FilterOp, FilterValue};
    use crate::test_store::Source;

    #[tokio::test]
    async fn the_row_groups_of_one_file_are_read_side_by_side() {
        // Two data files of five row groups each, one per `region`.
        let fixture = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("tests/fixtures/deletion_vectors");
        let url = Url::from_directory_path(fixture.canonicalize().unwrap()).unwrap();
        let source = Source::awaiting_company(LocalFileSystem::new(), Duration::from_secs(30));
        let store: Arc<dyn ObjectStore> = source.clone();
        let table = DeltaTable::over("deletion_vectors", (url, store))
            .unwrap()
            .with_scan_workers(4);
        let snapshot = table.snapshot(VersionSelector::Version(0)).await.unwrap();

        // One file is all there is to read, so one worker starts.
        let one_region = [ColumnFilter {
            column: "region".to_string(),
            op: crate::filter::FilterOp::Eq,
            value: crate::filter::FilterValue::Str("0".to_string()),
        }];
        assert_eq!(snapshot.file_count(&one_region).await.unwrap(), 1);
        let columns = ["id".to_string(), "amount".to_string()];
        let batches: Vec<ColumnBatch> = snapshot
            .scan(&columns, &one_region)
            .unwrap()
            .map(|batch| batch.unwrap())
            .collect()
            .await;
        let mut ids: Vec<i64> = batches
            .iter()
            .flat_map(|batch| {
                let column = batch.column_by_name("id").expect("id");
                (0..batch.num_rows).map(move |row| column.get_i64(row).expect("id"))
            })
            .collect();
        ids.sort_unstable();

        assert_eq!(ids, (0..4096).step_by(2).collect::<Vec<_>>());
        assert!(
            source.most_reads_of_one_file_at_once() >= 2,
            "the file's row groups were read one after another"
        );
    }

    #[test]
    fn rows_read_ahead_wait_for_room_unless_they_are_next_to_be_taken() {
        let ahead = Arc::new(Ahead {
            held: Mutex::default(),
            changed: std::sync::Condvar::new(),
        });
        let admit = |nth, waiting: &Arc<AtomicUsize>, bytes| {
            let (ahead, waiting) = (ahead.clone(), waiting.clone());
            std::thread::spawn(move || ahead.admit(nth, &waiting, bytes))
        };
        let still_waiting = |read: &std::thread::JoinHandle<bool>| {
            std::thread::sleep(Duration::from_millis(100));
            !read.is_finished()
        };
        let (first, second) = (Arc::default(), Arc::default());

        // The row group whose turn it is holds one batch whatever its size,
        // and no second until the first is taken.
        assert!(ahead.admit(0, &first, READ_AHEAD_BYTES + 1));
        let its_second = admit(0, &first, 1);
        let behind = admit(1, &second, 1);
        assert!(still_waiting(&its_second) && still_waiting(&behind));
        ahead.change(|held| {
            held.bytes -= READ_AHEAD_BYTES + 1;
            first.fetch_sub(1, Relaxed);
        });
        assert!(its_second.join().unwrap() && behind.join().unwrap());

        // One behind waits for room, and is let go when the scan ends.
        let behind = admit(1, &second, READ_AHEAD_BYTES);
        assert!(still_waiting(&behind));
        drop(StopOnDrop(ahead.clone()));
        assert!(!behind.join().unwrap());
    }

    /// More scans than there are threads, of either kind. A scan's workers
    /// wait on reads that need the runtime's blocking threads (a local
    /// file's here), so must hold none of them; and a scan in order waits on
    /// its row groups, which need scan threads, so must hold none of those.
    #[test]
    fn more_scans_than_threads_all_finish() {
        let two_threads =
            Arc::new(TokioMultiThreadExecutor::new_owned_runtime(Some(2), Some(2)).unwrap());
        let two_scan_threads = tokio::runtime::Builder::new_current_thread()
            .max_blocking_threads(2)
            .build()
            .unwrap();
        let fixture = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("tests/fixtures/deletion_vectors");
        let url = Url::from_directory_path(fixture.canonicalize().unwrap()).unwrap();
        let store: Arc<dyn ObjectStore> = Arc::new(LocalFileSystem::new());
        let table = DeltaTable::over("deletion_vectors", (url, store))
            .unwrap()
            .with_scan_workers(4)
            .with_threads(two_threads.clone(), two_scan_threads.handle().clone());
        let consumer = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        consumer.block_on(async {
            let snapshot = table.snapshot(VersionSelector::Version(0)).await.unwrap();
            let columns = ["id".to_string()];
            let top = TopK {
                column: "id".to_string(),
                k: 5000,
                ascending: false,
                required: vec!["id".to_string()],
            };
            let scans = (0..4).flat_map(|_| {
                [
                    snapshot.scan_in_order(&columns, &[]).unwrap(),
                    snapshot.scan_top_k(&columns, &top).unwrap(),
                    snapshot.scan(&columns, &[]).unwrap(),
                ]
            });
            let rows = futures::future::join_all(scans.map(|scan| {
                scan.map(|batch| batch.unwrap().num_rows)
                    .fold(0, |rows, batch| async move { rows + batch })
            }));
            let rows = tokio::time::timeout(Duration::from_secs(60), rows)
                .await
                .expect("a scan waited for a thread another scan held");
            assert_eq!(rows, [4096; 12]);
            drop(snapshot);
            drop(table);
        });
    }

    #[tokio::test]
    async fn a_scan_in_order_returns_its_rows_in_the_same_order_every_time() {
        // Two data files of five row groups each: even ids in one, odd in
        // the other, both in id order.
        let fixture = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("tests/fixtures/deletion_vectors");
        let url = Url::from_directory_path(fixture.canonicalize().unwrap()).unwrap();
        let store: Arc<dyn ObjectStore> = Arc::new(LocalFileSystem::new());
        let table = DeltaTable::over("deletion_vectors", (url, store))
            .unwrap()
            .with_scan_workers(4);
        let snapshot = table.snapshot(VersionSelector::Version(0)).await.unwrap();
        let ids = || async {
            let batches: Vec<ColumnBatch> = snapshot
                .scan_in_order(&["id".to_string()], &[])
                .unwrap()
                .map(|batch| batch.unwrap())
                .collect()
                .await;
            batches
                .iter()
                .flat_map(|batch| {
                    let column = batch.column_by_name("id").expect("id");
                    (0..batch.num_rows).map(move |row| column.get_i64(row).expect("id"))
                })
                .collect::<Vec<i64>>()
        };

        // One file whole, then the other, each as it holds its rows.
        let first = ids().await;
        let (one, other) = first.split_at(2048);
        for (file, rest) in [(one, other), (other, one)] {
            assert!(
                file.windows(2).all(|pair| pair[1] == pair[0] + 2),
                "{file:?}"
            );
            assert_ne!(file[0] % 2, rest[0] % 2);
        }
        for _ in 0..20 {
            assert_eq!(ids().await, first);
        }
    }

    /// The (`id`, `score`) rows of one data file, and the `score` it is
    /// logged with when the table is partitioned by it.
    type FileRows = (Option<i64>, Vec<(i64, i64)>);

    /// A new table of `id` and `score`: a data file for each of `files`, in
    /// row groups of two rows. A file given a partition is logged with that
    /// `score` and no statistics for the column, whatever its rows hold.
    fn table_of(files: &[FileRows]) -> tempfile::TempDir {
        use delta_kernel::arrow::array::{ArrayRef, Int64Array, RecordBatch};
        use delta_kernel::parquet::arrow::ArrowWriter;
        use delta_kernel::parquet::file::properties::WriterProperties;

        let dir = tempfile::tempdir().unwrap();
        let partitioned = files.iter().any(|(partition, _)| partition.is_some());
        let field = |name: &str| serde_json::json!({"name": name, "type": "long", "nullable": false, "metadata": {}});
        let schema = serde_json::json!({"type": "struct", "fields": [field("id"), field("score")]});
        let mut log = vec![
            serde_json::json!({"protocol": {"minReaderVersion": 1, "minWriterVersion": 2}}),
            serde_json::json!({"metaData": {
                "id": "5b6d591a-68a7-4052-b93d-f83e289f7fe9",
                "format": {"provider": "parquet", "options": {}},
                "schemaString": schema.to_string(),
                "partitionColumns": if partitioned { vec!["score"] } else { vec![] },
                "configuration": {},
            }}),
        ];
        for (nth, (partition, rows)) in files.iter().enumerate() {
            let column = |values: Vec<i64>| Arc::new(Int64Array::from(values)) as ArrayRef;
            let (ids, scores): (Vec<i64>, Vec<i64>) = rows.iter().copied().unzip();
            let range =
                |values: &[i64]| (*values.iter().min().unwrap(), *values.iter().max().unwrap());
            let mut least = serde_json::json!({"id": range(&ids).0});
            let mut greatest = serde_json::json!({"id": range(&ids).1});
            if partition.is_none() {
                least["score"] = range(&scores).0.into();
                greatest["score"] = range(&scores).1.into();
            }
            let batch =
                RecordBatch::try_from_iter([("id", column(ids)), ("score", column(scores))])
                    .unwrap();
            let properties = WriterProperties::builder()
                .set_max_row_group_row_count(Some(2))
                .build();
            let mut bytes = Vec::new();
            let mut writer =
                ArrowWriter::try_new(&mut bytes, batch.schema(), Some(properties)).unwrap();
            writer.write(&batch).unwrap();
            writer.close().unwrap();
            let path = format!("f-{nth:02}.parquet");
            std::fs::write(dir.path().join(&path), &bytes).unwrap();
            let stats = serde_json::json!({
                "numRecords": rows.len(),
                "minValues": least,
                "maxValues": greatest,
                "nullCount": {"id": 0},
            });
            let partition: serde_json::Map<String, serde_json::Value> = partition
                .iter()
                .map(|score| ("score".to_string(), score.to_string().into()))
                .collect();
            log.push(serde_json::json!({"add": {
                "path": path,
                "size": bytes.len(),
                "partitionValues": partition,
                "dataChange": true,
                "modificationTime": 1_700_000_000_000_i64,
                "stats": stats.to_string(),
            }}));
        }
        let log: Vec<String> = log.iter().map(ToString::to_string).collect();
        std::fs::create_dir(dir.path().join("_delta_log")).unwrap();
        std::fs::write(
            dir.path().join("_delta_log/00000000000000000000.json"),
            log.join("\n"),
        )
        .unwrap();
        dir
    }

    fn local(dir: &tempfile::TempDir) -> DeltaTable {
        let url = Url::from_directory_path(dir.path().canonicalize().unwrap()).unwrap();
        let store: Arc<dyn ObjectStore> = Arc::new(LocalFileSystem::new());
        DeltaTable::over("scores", (url, store)).unwrap()
    }

    /// The (`id`, `score`) rows of a scan, as it returns them.
    async fn rows(scan: DeltaBatchStream) -> Vec<(i64, i64)> {
        let batches: Vec<ColumnBatch> = scan.map(|batch| batch.unwrap()).collect().await;
        batches
            .iter()
            .flat_map(|batch| {
                let value = move |name: &str, row| {
                    let column = batch.column_by_name(name).expect("column");
                    column.get_i64(row).expect("value")
                };
                (0..batch.num_rows).map(move |row| (value("id", row), value("score", row)))
            })
            .collect()
    }

    fn best(k: usize, ascending: bool) -> TopK {
        TopK {
            column: "score".to_string(),
            k,
            ascending,
            required: vec!["id".to_string(), "score".to_string()],
        }
    }

    /// A consumer breaks a tie in the order asked for by the order the rows
    /// reach it in. A page is the rows past another's, so the rows that tie
    /// must come in one order however many are asked for, and whatever the
    /// scan's workers and its room for footers make it read side by side.
    #[tokio::test(flavor = "multi_thread")]
    async fn rows_that_tie_come_in_one_order_however_many_are_asked_for() {
        // Twelve files of 2 to 13 rows, scores 0 to 10 in no order.
        let mut next = 7_u64;
        let mut id = 0;
        let files: Vec<FileRows> = (0..12)
            .map(|file| {
                let rows = (0..2 + file)
                    .map(|_| {
                        next = next.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
                        id += 1;
                        (id, i64::try_from((next >> 33) % 11).unwrap())
                    })
                    .collect();
                (None, rows)
            })
            .collect();
        let dir = table_of(&files);
        let columns = ["id".to_string(), "score".to_string()];
        let mut scores: Vec<i64> = files
            .iter()
            .flat_map(|(_, rows)| rows.iter().map(|row| row.1))
            .collect();
        scores.sort_unstable();

        for ascending in [false, true] {
            if ascending {
                scores.reverse();
            }
            let mut whole = None;
            for (workers, footers) in [(1, usize::MAX), (4, usize::MAX), (1, 0), (4, 0), (4, 600)] {
                let table = local(&dir)
                    .with_scan_workers(workers)
                    .with_footer_room(footers);
                let snapshot = table.snapshot(VersionSelector::Latest).await.unwrap();
                let read = |k| {
                    let scan = snapshot.scan_top_k(&columns, &best(k, ascending)).unwrap();
                    rows(scan)
                };
                let whole = match &whole {
                    Some(whole) => whole,
                    None => whole.insert(read(scores.len()).await),
                };
                assert_eq!(whole.len(), scores.len());
                for k in 1..=scores.len() {
                    let last = scores[scores.len() - k];
                    let may_be_kept = |rows: &[(i64, i64)]| -> Vec<(i64, i64)> {
                        let ahead = |score| {
                            if ascending {
                                score <= last
                            } else {
                                score >= last
                            }
                        };
                        rows.iter().copied().filter(|row| ahead(row.1)).collect()
                    };
                    assert_eq!(
                        may_be_kept(&read(k).await),
                        may_be_kept(whole),
                        "the best {k}, ascending {ascending}, {workers} workers, {footers} footer bytes"
                    );
                }
            }
        }
    }

    /// A table in a new directory: `files` by name, and one commit for each
    /// of `commits`, the actions of each. An `add` is given its file's size.
    fn table_with(
        files: &[(
            &str,
            delta_kernel::arrow::array::RecordBatch,
            delta_kernel::parquet::file::properties::WriterProperties,
        )],
        commits: &[Vec<serde_json::Value>],
    ) -> tempfile::TempDir {
        let dir = tempfile::tempdir().unwrap();
        for (name, batch, properties) in files {
            let mut bytes = Vec::new();
            let mut writer = delta_kernel::parquet::arrow::ArrowWriter::try_new(
                &mut bytes,
                batch.schema(),
                Some(properties.clone()),
            )
            .unwrap();
            writer.write(batch).unwrap();
            writer.close().unwrap();
            std::fs::write(dir.path().join(name), &bytes).unwrap();
        }
        std::fs::create_dir(dir.path().join("_delta_log")).unwrap();
        for (version, actions) in commits.iter().enumerate() {
            let actions: Vec<String> = actions
                .iter()
                .cloned()
                .map(|mut action| {
                    if let Some(path) = action["add"]["path"].as_str() {
                        let size = std::fs::metadata(dir.path().join(path)).unwrap().len();
                        action["add"]["size"] = size.into();
                    }
                    action.to_string()
                })
                .collect();
            std::fs::write(
                dir.path().join(format!("_delta_log/{version:020}.json")),
                actions.join("\n"),
            )
            .unwrap();
        }
        dir
    }

    fn metadata(fields: serde_json::Value) -> serde_json::Value {
        let schema = serde_json::json!({"type": "struct", "fields": fields});
        serde_json::json!({"metaData": {
            "id": "5b6d591a-68a7-4052-b93d-f83e289f7fe9",
            "format": {"provider": "parquet", "options": {}},
            "schemaString": schema.to_string(),
            "partitionColumns": [],
            "configuration": {"delta.enableTypeWidening": "true"},
        }})
    }

    fn added(path: &str, stats: Option<serde_json::Value>) -> serde_json::Value {
        let mut add = serde_json::json!({
            "path": path,
            "size": 1,
            "partitionValues": {},
            "dataChange": true,
            "modificationTime": 1_700_000_000_000_i64,
        });
        if let Some(stats) = stats {
            add["stats"] = stats.to_string().into();
        }
        serde_json::json!({ "add": add })
    }

    /// The `id`s of a scan's rows, in order.
    async fn ids(scan: DeltaBatchStream) -> Vec<i64> {
        let batches: Vec<ColumnBatch> = scan.map(|batch| batch.unwrap()).collect().await;
        let mut ids: Vec<i64> = batches
            .iter()
            .flat_map(|batch| {
                let column = batch.column_by_name("id").expect("id");
                (0..batch.num_rows).map(move |row| column.get_i64(row).expect("value"))
            })
            .collect();
        ids.sort_unstable();
        ids
    }

    /// A file written before its column was widened logged its bounds at the
    /// type the column had. A float's `0.1` is below the double its row
    /// widens to, so the file is not skipped by a bound it logged as a float;
    /// an integer's bounds are the same numbers at any width.
    #[tokio::test]
    async fn a_file_is_not_skipped_by_bounds_it_logged_before_its_column_widened() {
        use delta_kernel::arrow::array::{
            ArrayRef, Float32Array, Int32Array, Int64Array, RecordBatch,
        };
        use delta_kernel::parquet::file::properties::WriterProperties;

        let batch = RecordBatch::try_from_iter([
            ("id", Arc::new(Int64Array::from(vec![1])) as ArrayRef),
            ("n", Arc::new(Int32Array::from(vec![3])) as ArrayRef),
            (
                "weight",
                Arc::new(Float32Array::from(vec![0.1])) as ArrayRef,
            ),
        ])
        .unwrap();
        let field = |name: &str, kind: &str, was: Option<&str>| {
            let changes = was.map(
                |was| serde_json::json!({"delta.typeChanges": [{"fromType": was, "toType": kind}]}),
            );
            serde_json::json!({"name": name, "type": kind, "nullable": true, "metadata": changes.unwrap_or_else(|| serde_json::json!({}))})
        };
        let stats = serde_json::json!({
            "numRecords": 1,
            "minValues": {"id": 1, "n": 3, "weight": 0.1},
            "maxValues": {"id": 1, "n": 3, "weight": 0.1},
            "nullCount": {"id": 0, "n": 0, "weight": 0},
        });
        let dir = table_with(
            &[("a.parquet", batch, WriterProperties::default())],
            &[
                vec![
                    serde_json::json!({"protocol": {
                        "minReaderVersion": 3, "minWriterVersion": 7,
                        "readerFeatures": ["typeWidening"], "writerFeatures": ["typeWidening"],
                    }}),
                    metadata(serde_json::json!([
                        field("id", "long", None),
                        field("n", "integer", None),
                        field("weight", "float", None),
                    ])),
                    added("a.parquet", Some(stats)),
                ],
                vec![metadata(serde_json::json!([
                    field("id", "long", None),
                    field("n", "long", Some("integer")),
                    field("weight", "double", Some("float")),
                ]))],
            ],
        );
        let snapshot = local(&dir).snapshot(VersionSelector::Latest).await.unwrap();
        let columns = ["id".to_string(), "n".to_string(), "weight".to_string()];
        let filter = |column: &str, op, value| {
            vec![ColumnFilter {
                column: column.to_string(),
                op,
                value,
            }]
        };

        // The row's weight is the float nearest 0.1, widened: above 0.1.
        let above = filter("weight", FilterOp::Gt, FilterValue::Double(0.1));
        assert_eq!(snapshot.file_count(&above).await.unwrap(), 1);
        assert_eq!(ids(snapshot.scan(&columns, &above).unwrap()).await, [1]);
        let over = filter("weight", FilterOp::Gt, FilterValue::Double(0.2));
        assert_eq!(
            ids(snapshot.scan(&columns, &over).unwrap()).await,
            [0_i64; 0]
        );

        let more = filter("n", FilterOp::Gt, FilterValue::Int(5));
        assert_eq!(snapshot.file_count(&more).await.unwrap(), 0);
        let same = filter("n", FilterOp::Eq, FilterValue::Int(3));
        assert_eq!(ids(snapshot.scan(&columns, &same).unwrap()).await, [1]);
    }

    /// A float is compared by value wherever a filter acts: by a footer's
    /// bounds, which say nothing of a zero's sign or of a NaN, and row by
    /// row. The rows a filter keeps are the same with those bounds or without.
    #[tokio::test]
    async fn a_float_filter_keeps_the_same_rows_with_footer_statistics_or_without() {
        use delta_kernel::arrow::array::{ArrayRef, Float32Array, Int64Array, RecordBatch};
        use delta_kernel::parquet::file::properties::{EnabledStatistics, WriterProperties};

        let values = [-0.0_f32, -0.0, 0.0, f32::NAN, 1.5, -1.5];
        let batch = RecordBatch::try_from_iter([
            (
                "id",
                Arc::new(Int64Array::from_iter_values(1..=6)) as ArrayRef,
            ),
            (
                "value",
                Arc::new(Float32Array::from(values.to_vec())) as ArrayRef,
            ),
        ])
        .unwrap();
        let kept = [
            (FilterOp::Lt, vec![6]),
            (FilterOp::LtEq, vec![1, 2, 3, 6]),
            (FilterOp::Gt, vec![5]),
            (FilterOp::GtEq, vec![1, 2, 3, 5]),
            (FilterOp::Eq, vec![1, 2, 3]),
            (FilterOp::NotEq, vec![4, 5, 6]),
        ];
        for statistics in [EnabledStatistics::None, EnabledStatistics::Page] {
            let properties = WriterProperties::builder()
                .set_max_row_group_row_count(Some(2))
                .set_statistics_enabled(statistics)
                .build();
            let fields = serde_json::json!([
                {"name": "id", "type": "long", "nullable": true, "metadata": {}},
                {"name": "value", "type": "float", "nullable": true, "metadata": {}},
            ]);
            let dir = table_with(
                &[("zeros.parquet", batch.clone(), properties)],
                &[vec![
                    serde_json::json!({"protocol": {"minReaderVersion": 1, "minWriterVersion": 2}}),
                    metadata(fields),
                    added("zeros.parquet", None),
                ]],
            );
            let snapshot = local(&dir).snapshot(VersionSelector::Latest).await.unwrap();
            let columns = ["id".to_string(), "value".to_string()];
            for zero in [0.0_f32, -0.0] {
                for (op, kept) in &kept {
                    let filter = [ColumnFilter {
                        column: "value".to_string(),
                        op: *op,
                        value: FilterValue::Float(zero),
                    }];
                    assert_eq!(
                        &ids(snapshot.scan(&columns, &filter).unwrap()).await,
                        kept,
                        "{op:?} {zero:?} with statistics {statistics:?}"
                    );
                }
            }
        }
    }

    /// A double compared with zero keeps a file whose log records `-0.0` as
    /// its greatest value, as Spark logs it.
    #[tokio::test]
    async fn a_zero_keeps_a_file_whose_logged_max_is_negative_zero() {
        use delta_kernel::arrow::array::{ArrayRef, Float64Array, Int64Array, RecordBatch};
        use delta_kernel::parquet::file::properties::WriterProperties;

        let batch = RecordBatch::try_from_iter([
            (
                "id",
                Arc::new(Int64Array::from_iter_values(1..=3)) as ArrayRef,
            ),
            (
                "value",
                Arc::new(Float64Array::from(vec![-1.5, -0.0, -0.0])) as ArrayRef,
            ),
        ])
        .unwrap();
        let fields = serde_json::json!([
            {"name": "id", "type": "long", "nullable": true, "metadata": {}},
            {"name": "value", "type": "double", "nullable": true, "metadata": {}},
        ]);
        let stats = serde_json::json!({
            "numRecords": 3,
            "minValues": {"id": 1, "value": -1.5},
            "maxValues": {"id": 3, "value": -0.0},
            "nullCount": {"id": 0, "value": 0},
        });
        let dir = table_with(
            &[("zeros.parquet", batch, WriterProperties::builder().build())],
            &[vec![
                serde_json::json!({"protocol": {"minReaderVersion": 1, "minWriterVersion": 2}}),
                metadata(fields),
                added("zeros.parquet", Some(stats)),
            ]],
        );
        let snapshot = local(&dir).snapshot(VersionSelector::Latest).await.unwrap();
        let columns = ["id".to_string(), "value".to_string()];
        for zero in [0.0_f64, -0.0] {
            let one = FilterValue::Double(zero);
            let set = FilterValue::Set(vec![FilterValue::Double(zero), FilterValue::Double(2.0)]);
            for (op, value, kept) in [
                (FilterOp::GtEq, &one, vec![2, 3]),
                (FilterOp::Eq, &one, vec![2, 3]),
                (FilterOp::In, &set, vec![2, 3]),
                (FilterOp::LtEq, &one, vec![1, 2, 3]),
            ] {
                let filter = [ColumnFilter {
                    column: "value".to_string(),
                    op,
                    value: value.clone(),
                }];
                assert_eq!(
                    ids(snapshot.scan(&columns, &filter).unwrap()).await,
                    kept,
                    "{op:?} {zero:?}"
                );
            }
        }
    }

    /// A file whose footer the scan had no room to keep is opened again to
    /// read a row group, and stays open for the row groups read next of it.
    #[tokio::test]
    async fn a_file_opened_again_serves_its_row_groups_in_a_row() {
        // One file, eight row groups, every score the same.
        let rows: Vec<(i64, i64)> = (1..=16).map(|id| (id, 7)).collect();
        let dir = table_of(&[(None, rows.clone())]);
        let table = local(&dir).with_scan_workers(1).with_footer_room(0);
        let snapshot = table.snapshot(VersionSelector::Latest).await.unwrap();
        let columns = ["id".to_string(), "score".to_string()];
        let scan = snapshot
            .scan_top_k(&columns, &best(rows.len(), false))
            .unwrap();
        let mut read = self::rows(scan).await;
        read.sort_unstable();
        assert_eq!(read, rows);
        // Once to place its row groups, once to read them.
        assert_eq!(table.files_opened.load(Relaxed), 2);
    }

    /// A partition column's value is the one the log gives the file. A file
    /// may hold a column of that name too, and what it holds there, or its
    /// footer says of it, is not what a scan returns.
    #[tokio::test]
    async fn a_partition_column_is_ordered_and_filtered_by_the_logs_value() {
        // Files logged with scores 100, 80 and 90; inside them, anything.
        let dir = table_of(&[
            (Some(100), vec![(1, 2), (2, 3), (3, 2)]),
            (Some(80), vec![(4, 500), (5, 600)]),
            (Some(90), vec![(6, 95)]),
        ]);
        // One worker: a second may open a file before the first has read
        // the rows that rule it out, and pass its rows on.
        let table = local(&dir).with_scan_workers(1);
        let snapshot = table.snapshot(VersionSelector::Latest).await.unwrap();
        let columns = ["id".to_string(), "score".to_string()];
        let read = |k, ascending| {
            let scan = snapshot.scan_top_k(&columns, &best(k, ascending)).unwrap();
            rows(scan)
        };

        // The greatest are the file logged with 100, and reading it rules
        // the others out; the least, the one logged with 80. Greatest first
        // takes a file's row groups last to first.
        assert_eq!(read(1, false).await, [(3, 100), (1, 100), (2, 100)]);
        assert_eq!(read(2, true).await, [(4, 80), (5, 80)]);
        assert_eq!(
            read(4, false).await,
            [(3, 100), (1, 100), (2, 100), (6, 90)]
        );

        let over_85 = [ColumnFilter {
            column: "score".to_string(),
            op: crate::filter::FilterOp::Gt,
            value: crate::filter::FilterValue::Int(85),
        }];
        let mut passed = rows(snapshot.scan(&columns, &over_85).unwrap()).await;
        passed.sort_unstable();
        assert_eq!(passed, [(1, 100), (2, 100), (3, 100), (6, 90)]);
    }

    #[test]
    fn a_partition_holds_a_value_for_all_its_rows_or_for_none() {
        let file = |logged: Option<&str>| ScanFile {
            path: "part-0.parquet".to_string(),
            size: 1000,
            modification_time: 0,
            stats: None,
            dv_info: DvInfo::default(),
            transform: None,
            partition_values: logged
                .map(|logged| ("col-7".to_string(), logged.to_string()))
                .into_iter()
                .collect(),
        };
        let equal = |as_logged: PrimitiveType, value: Scalar| PartitionEqual {
            field: "year".to_string(),
            column: "col-7".to_string(),
            as_logged,
            value,
        };

        let year = equal(PrimitiveType::Integer, Scalar::Integer(2024));
        assert_eq!(year.holds_in(&file(Some("2024"))), Some(true));
        assert_eq!(year.holds_in(&file(Some("2025"))), Some(false));
        // A null, as an absent value and as an empty one.
        assert_eq!(year.holds_in(&file(None)), Some(false));
        assert_eq!(year.holds_in(&file(Some(""))), Some(false));
        // Not a value of the column's type: what its rows hold is unknown.
        assert_eq!(year.holds_in(&file(Some("MMXXIV"))), None);

        let region = equal(PrimitiveType::String, Scalar::String(String::new()));
        assert_eq!(region.holds_in(&file(Some(""))), Some(false));
        let day = equal(PrimitiveType::Date, Scalar::Date(20_148));
        assert_eq!(day.holds_in(&file(Some("2025-03-01"))), Some(true));
        assert_eq!(day.holds_in(&file(Some("2025-03-02"))), Some(false));
    }
}
