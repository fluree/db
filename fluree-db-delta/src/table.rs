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
use std::sync::{Arc, Mutex};

use delta_kernel::arrow::datatypes::Schema as ArrowSchema;
use delta_kernel::engine::arrow_conversion::TryFromKernel;
use delta_kernel::engine::arrow_data::EngineDataArrowExt;
use delta_kernel::history_manager::error::{LogHistoryError, NearestTimestamp};
use delta_kernel::history_manager::{latest_version_as_of, HistoryCommitType};
use delta_kernel::object_store::ObjectStore;
use delta_kernel::scan::state::{transform_to_logical, ScanFile};
use delta_kernel::scan::Scan;
use delta_kernel::schema::{StructField, StructType};
use delta_kernel::snapshot::SnapshotRef;
use delta_kernel::{
    Engine as _, EngineData, ExpressionRef, FileMeta, Predicate, PredicateRef, Snapshot,
};
use delta_kernel_default_engine::executor::tokio::TokioMultiThreadExecutor;
use delta_kernel_default_engine::executor::TaskExecutor as _;
use delta_kernel_default_engine::{DefaultEngine, DefaultEngineBuilder};
use fluree_db_core::disk_cache::DiskArtifactCache;
use fluree_db_tabular::{BatchSchema, ColumnBatch};
use futures::{Stream, StreamExt as _};
use url::Url;

use crate::bridge::BatchBridge;
use crate::chunk_cache::{ChunkCache, DataBytesRead};
use crate::config::{DeltaIoConfig, UnityConfig};
use crate::datafile::{DataFile, RowGroup};
use crate::error::{DeltaError, Result};
use crate::filter::{ColumnFilter, RowFilter};
use crate::listing::Listing;
use crate::store::Credentials;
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
    executor: Arc<TokioMultiThreadExecutor>,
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
            executor,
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

    #[cfg(test)]
    fn with_scan_workers(mut self, workers: usize) -> Self {
        self.scan_workers = workers;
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
    /// Every live file's recorded row count, summed.
    pub rows: u64,
    /// Some file carries a deletion vector, so `rows` also counts the rows it
    /// removes and is only an upper bound. Kernel does not expose how many
    /// rows a vector removes.
    pub deletion_vectors: bool,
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
        let (schema, bridge) = self.plan(projection)?;
        let predicate = crate::filter::to_predicate(&self.snapshot.schema(), filters);
        let rows = RowFilter::new(&self.snapshot.schema(), bridge.arrow_schema(), filters);
        let terms = crate::filter::file_terms(
            &self.snapshot.schema(),
            self.snapshot.table_configuration().column_mapping_mode(),
            filters,
        );
        let this = self.clone();
        let (tx, rx) = tokio::sync::mpsc::channel::<Result<ColumnBatch>>(4);
        // The planner and the workers it spawns wait on storage and on the
        // consumer for the whole scan, so they run on the Delta runtime's
        // blocking pool: on the caller's, they hold threads that its own
        // file I/O needs, and a consumer waiting on that I/O never pulls.
        let _delta_runtime = self.table.executor.enter();
        tokio::task::spawn_blocking(move || {
            let planned = this
                .build_scan(Some(schema), predicate)
                .and_then(|scan| Ok((this.files(&scan)?, scan)));
            let (files, scan) = match planned {
                Ok(planned) => planned,
                Err(e) => {
                    let _ = tx.blocking_send(Err(e));
                    return;
                }
            };
            let most_workers = this.table.scan_workers;
            let workers = most_workers.min(files.len().max(1));
            let job = Arc::new(ScanJob {
                snapshot: this,
                scan,
                bridge,
                rows,
                terms,
                backlog: Mutex::new(Backlog {
                    waiting: files.into_iter().map(Work::File).collect(),
                    workers,
                    stopped: false,
                }),
                most_workers,
                tx,
            });
            job.hire(workers);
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
        let _delta_runtime = self.table.executor.enter();
        tokio::task::spawn_blocking(move || {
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

    /// The number of live rows, from the log alone — `None` unless it provably
    /// equals what a scan would count: every file records its row count, none
    /// carries a deletion vector, and statistics show no null in any of
    /// `non_null_columns`.
    pub async fn exact_row_count(&self, non_null_columns: &[String]) -> Result<Option<u64>> {
        let this = self.clone();
        let schema = self.snapshot.schema();
        let mut nullable = Vec::new();
        for column in non_null_columns {
            let Some(field) = resolve_field(&schema, column) else {
                return Ok(None);
            };
            if field.is_nullable() {
                nullable.push(Predicate::is_null(delta_kernel::Expression::column([
                    field.name().as_str(),
                ])));
            }
        }
        blocking(move || {
            if !nullable.is_empty() {
                // Skipping keeps a file unless its statistics rule a null out,
                // so an empty plan proves there is none.
                let may_hold_null =
                    this.build_scan(None, Some(Arc::new(Predicate::or_from(nullable))))?;
                if !this.files(&may_hold_null)?.is_empty() {
                    return Ok(None);
                }
            }
            Ok(this
                .logged()?
                .filter(|logged| !logged.deletion_vectors)
                .map(|logged| logged.rows))
        })
        .await
    }

    /// The rows this version's log records, without reading a data file:
    /// `None` when a live file records no row count. Unlike
    /// [`Self::exact_row_count`] it answers for a table with deletion vectors,
    /// as an over-count that says so.
    pub async fn logged_rows(&self) -> Result<Option<LoggedRows>> {
        let this = self.clone();
        blocking(move || this.logged()).await
    }

    fn logged(&self) -> Result<Option<LoggedRows>> {
        let mut logged = LoggedRows {
            rows: 0,
            deletion_vectors: false,
        };
        for file in self.files(&self.build_scan(None, None)?)? {
            let Some(stats) = file.stats else {
                return Ok(None);
            };
            let Some(rows) = logged.rows.checked_add(stats.num_records) else {
                return Ok(None);
            };
            logged.rows = rows;
            logged.deletion_vectors |= file.dv_info.has_vector();
        }
        Ok(Some(logged))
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
        fn push(files: &mut Vec<ScanFile>, file: ScanFile) {
            files.push(file);
        }
        let kernel = |e| self.table.kernel(e);
        let engine = self.table.engine.as_ref();
        let planned: Box<dyn Iterator<Item = _>> = match self.listing()? {
            Some(listing) => scan
                .scan_metadata_from(engine, self.version(), listing.data(), None)
                .map_err(kernel)?,
            None => Box::new(scan.scan_metadata(engine).map_err(kernel)?),
        };
        let mut files = Vec::new();
        for metadata in planned {
            files = metadata
                .and_then(|m| m.visit_scan_files(files, push))
                .map_err(|e| self.table.kernel(e))?;
        }
        Ok(files)
    }

    /// Read `file`'s footer and deletion vector, and plan the row groups to
    /// read of it.
    fn open_file(
        &self,
        scan: &Scan,
        file: ScanFile,
        terms: &[crate::prune::Term],
    ) -> Result<(OpenFile, Vec<RowGroup>)> {
        let kernel = |e| self.table.kernel(e);
        let root = self.snapshot.table_root();
        let live = file
            .dv_info
            .get_selection_vector(self.table.engine.as_ref(), root)
            .map_err(kernel)?;
        let meta = FileMeta {
            location: root.join(&file.path).map_err(|e| {
                DeltaError::Internal(format!("data file path '{}': {e}", file.path))
            })?,
            last_modified: 0,
            size: u64::try_from(file.size)
                .map_err(|_| DeltaError::Internal(format!("data file size {}", file.size)))?,
        };
        // A deletion vector addresses rows by position in the whole file, so
        // every row of such a file is decoded.
        let terms = if live.is_some() {
            Vec::new()
        } else {
            terms.to_vec()
        };
        let (store, schema) = (self.table.store.clone(), scan.physical_schema().clone());
        let chunks = self.table.chunks.clone();
        let (data, groups) = self
            .table
            .executor
            .block_on(async move {
                crate::datafile::open(store, chunks, meta, schema, &terms, BATCH_ROWS).await
            })
            .map_err(kernel)?;
        let file = OpenFile {
            data: Arc::new(data),
            live,
            transform: file.transform,
        };
        Ok((file, groups))
    }
}

/// A data file past its footer: what each of its row groups is read with.
struct OpenFile {
    data: Arc<DataFile>,
    /// Which rows are live, by position in the file; those past its end are.
    live: Option<Vec<bool>>,
    transform: Option<ExpressionRef>,
}

impl OpenFile {
    /// Which of the `count` rows from position `first` are live; `None` when
    /// all of them are.
    fn live_rows(&self, first: usize, count: usize) -> Option<Vec<bool>> {
        let rest = self.live.as_ref()?.get(first..)?;
        let rows = &rest[..count.min(rest.len())];
        rows.contains(&false).then(|| rows.to_vec())
    }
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
    bridge: BatchBridge,
    rows: RowFilter,
    terms: Vec<crate::prune::Term>,
    backlog: Mutex<Backlog>,
    most_workers: usize,
    tx: tokio::sync::mpsc::Sender<Result<ColumnBatch>>,
}

impl ScanJob {
    /// Start `workers` workers the backlog already counts. Must be called on
    /// the Delta runtime.
    fn hire(self: &Arc<Self>, workers: usize) {
        for _ in 0..workers {
            let job = self.clone();
            tokio::task::spawn_blocking(move || job.work());
        }
    }

    fn work(self: Arc<Self>) {
        while let Some(work) = self.next() {
            let consumed = match work {
                Work::File(file) => self.read_file(file),
                Work::RowGroup(file, group) => self.read_row_group(&file, group),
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
        let (file, groups) = self.snapshot.open_file(&self.scan, file, &self.terms)?;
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
        self.read_row_group(&file, mine)
    }

    /// Read one row group into `tx`; `false` once the consumer has gone.
    fn read_row_group(&self, file: &OpenFile, group: RowGroup) -> Result<bool> {
        let table = &self.snapshot.table;
        let kernel = |e| table.kernel(e);
        let mut position = group.first_row;
        let (decoded, mut batches) = tokio::sync::mpsc::channel(2);
        let data = file.data.clone();
        table.executor.spawn(async move {
            let mut stream = match data.read(group) {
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
            let rows = logical.len();
            let live = match file.live_rows(position, rows) {
                Some(selection) => logical.apply_selection_vector(selection).map_err(kernel)?,
                None => logical,
            };
            position += rows;
            let batch = self
                .rows
                .apply(live.try_into_record_batch().map_err(kernel)?)?;
            if batch.num_rows() == 0 {
                continue;
            }
            if self.tx.blocking_send(self.bridge.convert(&batch)).is_err() {
                return Ok(false);
            }
        }
        Ok(true)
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
}
