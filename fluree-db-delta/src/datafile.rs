//! Read one Parquet data file.
//!
//! Kernel's own file read takes no row selection and fetches every footer
//! again on every query. This read keeps footers (with their page indexes)
//! across queries — a data file never changes — and decodes only the row
//! groups and pages [`crate::prune`] cannot rule out, each row group on its
//! own so that a scan can decode several of one file at a time. Matching the
//! file's columns to the table's is still Kernel's.

use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use delta_kernel::arrow::array::RecordBatch;
use delta_kernel::engine::arrow_data::ArrowEngineData;
use delta_kernel::engine::arrow_utils::{fixup_parquet_read, parquet_read_plan, ReorderIndex};
use delta_kernel::engine::reader_options;
use delta_kernel::object_store::path::Path;
use delta_kernel::object_store::{DynObjectStore, ObjectStoreExt as _};
use delta_kernel::parquet::arrow::arrow_reader::{ArrowReaderMetadata, RowSelection};
use delta_kernel::parquet::arrow::async_reader::{
    ParquetObjectReader, ParquetRecordBatchStreamBuilder,
};
use delta_kernel::parquet::arrow::ProjectionMask;
use delta_kernel::parquet::file::metadata::{PageIndexPolicy, ParquetMetaData};
use delta_kernel::schema::SchemaRef;
use delta_kernel::{DeltaResult, FileMeta};
use fluree_db_iceberg::TypedValue;
use fluree_db_tabular::FieldType;
use futures::stream::BoxStream;
use futures::StreamExt;
use lru::LruCache;

use crate::chunk_cache::{ChunkCache, DataFileReader, FileChunks};
use crate::prune::{Plan, Term};

/// Fetched with the footer in one request; usually covers the page index too.
const FOOTER_HINT_BYTES: usize = 128 * 1024;
const DEFAULT_FOOTER_BUDGET_MB: usize = 128;

static ROWS_DECODED: AtomicU64 = AtomicU64::new(0);

/// Rows decoded from data files by this process, before row filtering. A
/// diagnostic: it moves only by what scans actually read.
pub fn rows_decoded() -> u64 {
    ROWS_DECODED.load(Ordering::Relaxed)
}

struct Footers {
    entries: LruCache<String, (u64, ArrowReaderMetadata, usize)>,
    bytes: usize,
}

fn footers() -> &'static Mutex<Footers> {
    static FOOTERS: std::sync::OnceLock<Mutex<Footers>> = std::sync::OnceLock::new();
    FOOTERS.get_or_init(|| {
        Mutex::new(Footers {
            entries: LruCache::unbounded(),
            bytes: 0,
        })
    })
}

/// `FLUREE_DELTA_FOOTER_CACHE_MB`; `0` keeps no footer.
pub(crate) fn footer_budget() -> usize {
    std::env::var("FLUREE_DELTA_FOOTER_CACHE_MB")
        .ok()
        .and_then(|v| v.trim().parse::<usize>().ok())
        .unwrap_or(DEFAULT_FOOTER_BUDGET_MB)
        .saturating_mul(1024 * 1024)
}

fn lock(footers: &Mutex<Footers>) -> std::sync::MutexGuard<'_, Footers> {
    footers
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

async fn footer(
    reader: &mut ParquetObjectReader,
    location: &str,
    size: u64,
) -> DeltaResult<ArrowReaderMetadata> {
    if let Some((held_size, metadata, _)) = lock(footers()).entries.get(location) {
        if *held_size == size {
            return Ok(metadata.clone());
        }
    }
    // Optional: not every writer records a page index.
    let options = reader_options().with_page_index_policy(PageIndexPolicy::Optional);
    let metadata = ArrowReaderMetadata::load_async(reader, options).await?;
    let budget = footer_budget();
    let bytes = metadata.metadata().memory_size();
    if bytes <= budget {
        let mut held = lock(footers());
        if let Some((_, _, old)) = held
            .entries
            .put(location.to_string(), (size, metadata.clone(), bytes))
        {
            held.bytes -= old;
        }
        held.bytes += bytes;
        while held.bytes > budget {
            match held.entries.pop_lru() {
                Some((_, (_, _, evicted))) => held.bytes -= evicted,
                None => break,
            }
        }
    }
    Ok(metadata)
}

/// A data file whose footer has been read, decoded a row group at a time so
/// that its row groups can be decoded side by side.
pub(crate) struct DataFile {
    store: Arc<DynObjectStore>,
    path: Path,
    size: u64,
    location: String,
    metadata: ArrowReaderMetadata,
    chunks: Option<Arc<FileChunks>>,
    ordering: Vec<ReorderIndex>,
    mask: Option<ProjectionMask>,
    physical_schema: SchemaRef,
    batch_rows: usize,
}

/// One row group of a [`DataFile`], and the rows to read of it.
pub(crate) struct RowGroup {
    ordinal: usize,
    /// Position in the file of the group's first row.
    pub(crate) first_row: usize,
    rows: Option<RowSelection>,
}

/// Read `file`'s footer and plan its read: the row groups to decode for rows
/// in `physical_schema`'s shape. `terms` may leave out rows no filter can
/// pass; pass none for a file whose rows are addressed by position (a deletion
/// vector). With a `cache`, column chunks are read from and kept on local disk.
pub(crate) async fn open(
    store: Arc<DynObjectStore>,
    cache: Option<Arc<ChunkCache>>,
    file: FileMeta,
    physical_schema: SchemaRef,
    terms: &[Term],
    batch_rows: NonZeroUsize,
) -> DeltaResult<(DataFile, Vec<RowGroup>)> {
    let location = file.location.to_string();
    let path = Path::from_url_path(file.location.path())?;
    // The log should record every file's size; without it, ask, because not
    // every store can serve a read from the end of an object.
    let size = match file.size {
        0 => store.head(&path).await?.size,
        size => size,
    };
    let mut reader = ParquetObjectReader::new(store.clone(), path.clone())
        .with_file_size(size)
        .with_footer_size_hint(FOOTER_HINT_BYTES);
    let metadata = footer(&mut reader, &location, size).await?;
    let chunks = cache.map(|cache| Arc::new(cache.file(path.as_ref(), size, metadata.metadata())));
    let (ordering, mask) = parquet_read_plan(&physical_schema, &metadata)?;
    let groups = row_groups(
        metadata.metadata(),
        crate::prune::plan(metadata.metadata(), terms),
    );
    let file = DataFile {
        store,
        path,
        size,
        location,
        metadata,
        chunks,
        ordering,
        mask,
        physical_schema,
        batch_rows: batch_rows.get(),
    };
    Ok((file, groups))
}

/// The row groups `plan` reads of `file`, each with its share of the plan's
/// row selection; every row group when there is no plan.
fn row_groups(file: &ParquetMetaData, plan: Option<Plan>) -> Vec<RowGroup> {
    let rows_in = |ordinal: usize| usize::try_from(file.row_group(ordinal).num_rows()).unwrap_or(0);
    let first_rows: Vec<usize> = (0..file.num_row_groups())
        .scan(0, |next, ordinal| {
            let first = *next;
            *next += rows_in(ordinal);
            Some(first)
        })
        .collect();
    let Some(plan) = plan else {
        return first_rows
            .into_iter()
            .enumerate()
            .map(|(ordinal, first_row)| RowGroup {
                ordinal,
                first_row,
                rows: None,
            })
            .collect();
    };
    // The selection runs over the planned row groups end to end.
    let mut rest = plan.rows;
    plan.row_groups
        .into_iter()
        .map(|ordinal| RowGroup {
            ordinal,
            first_row: first_rows[ordinal],
            rows: rest.as_mut().map(|rest| rest.split_off(rows_in(ordinal))),
        })
        .filter(|group| group.rows.as_ref().is_none_or(RowSelection::selects_any))
        .collect()
}

impl DataFile {
    /// The memory this file's footer takes.
    pub(crate) fn footer_bytes(&self) -> usize {
        self.metadata.metadata().memory_size()
    }

    /// The least (`least`) or greatest value `column` holds in `group`, by
    /// the footer's statistics; see [`crate::prune::extreme`].
    pub(crate) fn extreme(
        &self,
        group: &RowGroup,
        column: &str,
        as_type: FieldType,
        least: bool,
    ) -> Option<TypedValue> {
        crate::prune::extreme(
            self.metadata.metadata(),
            group.ordinal,
            column,
            as_type,
            least,
        )
    }

    /// Stream the rows of one of this file's row groups.
    pub(crate) fn read(
        self: Arc<Self>,
        group: RowGroup,
    ) -> DeltaResult<BoxStream<'static, DeltaResult<Box<ArrowEngineData>>>> {
        let source = ParquetObjectReader::new(self.store.clone(), self.path.clone())
            .with_file_size(self.size);
        let reader = DataFileReader::new(source, self.chunks.clone());
        let mut builder =
            ParquetRecordBatchStreamBuilder::new_with_metadata(reader, self.metadata.clone())
                .with_batch_size(self.batch_rows)
                .with_row_groups(vec![group.ordinal]);
        if let Some(mask) = &self.mask {
            builder = builder.with_projection(mask.clone());
        }
        if let Some(rows) = group.rows {
            builder = builder.with_row_selection(rows);
        }
        let stream = builder.build()?;
        Ok(stream
            .map(move |batch| {
                let batch: RecordBatch = batch?;
                ROWS_DECODED.fetch_add(batch.num_rows() as u64, Ordering::Relaxed);
                fixup_parquet_read(
                    batch,
                    &self.ordering,
                    None,
                    Some(&self.location),
                    Some(&self.physical_schema),
                )
                .map(Box::new)
            })
            .boxed())
    }
}
