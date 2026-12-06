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
use delta_kernel::expressions::Scalar;
use delta_kernel::object_store::path::Path;
use delta_kernel::object_store::{DynObjectStore, ObjectStoreExt as _};
use delta_kernel::parquet::arrow::arrow_reader::{
    ArrowPredicate, ArrowPredicateFn, ArrowReaderMetadata, RowFilter, RowSelection, RowSelector,
};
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
use crate::filter::FilterOp;
use crate::prune::{Plan, Term};

/// Fetched with the footer in one request; usually covers the page index too.
const FOOTER_HINT_BYTES: usize = 128 * 1024;
const DEFAULT_FOOTER_BUDGET_MB: usize = 128;

static ROWS_DECODED: AtomicU64 = AtomicU64::new(0);

/// Rows decoded from data files by this process, before row filtering: of a
/// row a filter then rejects, the filter's own column at least. A diagnostic:
/// it moves only by what scans actually read.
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
    /// The filters on columns this file holds, each by its column's leaf.
    filters: Vec<(usize, FilterOp, Vec<Scalar>)>,
}

/// One row group of a [`DataFile`], and the rows to read of it.
pub(crate) struct RowGroup {
    ordinal: usize,
    /// Position in the file of the group's first row.
    first_row: usize,
    /// How many rows the group holds.
    held: usize,
    rows: Option<RowSelection>,
}

impl RowGroup {
    /// This group without the rows `live` marks deleted, by position in the
    /// file; a position past the end of `live` is live. `None` when that
    /// leaves no row to read.
    pub(crate) fn keeping(mut self, live: &[bool]) -> Option<Self> {
        let known = |from: usize, to: usize| &live[from.min(live.len())..to.min(live.len())];
        if !known(self.first_row, self.first_row + self.held).contains(&false) {
            return Some(self);
        }
        let planned: Vec<RowSelector> = match self.rows.take() {
            Some(rows) => rows.into(),
            None => vec![RowSelector::select(self.held)],
        };
        let mut next = self.first_row;
        let mut kept = Vec::new();
        for run in planned {
            let from = next;
            next += run.row_count;
            if run.skip {
                kept.push(run);
                continue;
            }
            let known = known(from, next);
            kept.extend(known.chunk_by(|a, b| a == b).map(|rows| RowSelector {
                row_count: rows.len(),
                skip: !rows[0],
            }));
            kept.push(RowSelector::select(run.row_count - known.len()));
        }
        let rows = RowSelection::from(kept);
        rows.selects_any().then_some(Self {
            rows: Some(rows),
            ..self
        })
    }
}

/// Read `file`'s footer and plan its read: the row groups to decode for rows
/// in `physical_schema`'s shape. `terms` may leave out rows no filter can
/// pass, and are tested on each row that is read before the rest of the row
/// is decoded. With a `cache`, column
/// chunks are read from and kept on local disk.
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
    let filters = terms
        .iter()
        .filter_map(|term| {
            let leaf = crate::prune::leaf(metadata.metadata(), &term.column)?;
            Some((leaf, term.op, term.values.clone()))
        })
        .collect();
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
        filters,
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
                held: rows_in(ordinal),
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
            held: rows_in(ordinal),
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

    /// Stream the rows of one of this file's row groups that pass its
    /// filters, adding to `decoded` the rows it decoded to tell.
    pub(crate) fn read(
        self: Arc<Self>,
        group: RowGroup,
        decoded: Arc<AtomicU64>,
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
        let count = move |rows: usize| {
            ROWS_DECODED.fetch_add(rows as u64, Ordering::Relaxed);
            decoded.fetch_add(rows as u64, Ordering::Relaxed);
        };
        // The first filter is given every row read, and the rest of a row is
        // decoded once every filter has passed it. Where the filters' own
        // columns are all that is read, there is no rest to save.
        let leaves = self
            .metadata
            .metadata()
            .file_metadata()
            .schema_descr()
            .num_columns();
        let tested = |leaf: &usize| self.filters.iter().any(|(tested, ..)| tested == leaf);
        let filtered = !self.filters.is_empty()
            && (0..leaves).any(|leaf| {
                self.mask
                    .as_ref()
                    .is_none_or(|mask| mask.leaf_included(leaf))
                    && !tested(&leaf)
            });
        if filtered {
            builder = builder.with_row_filter(RowFilter::new(self.predicates(count.clone())));
        }
        let stream = builder.build()?;
        Ok(stream
            .map(move |batch| {
                let batch: RecordBatch = batch?;
                if !filtered {
                    count(batch.num_rows());
                }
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

    /// This file's filters as tests the decoder makes, each on its own column
    /// as the file holds it. The first calls `count` with the rows it is
    /// given.
    fn predicates(&self, count: impl Fn(usize) + Send + 'static) -> Vec<Box<dyn ArrowPredicate>> {
        let schema = self.metadata.metadata().file_metadata().schema_descr();
        let mut count = Some(count);
        self.filters
            .iter()
            .map(|(leaf, op, values)| {
                let (op, values, count) = (*op, values.clone(), count.take());
                let test = move |batch: RecordBatch| {
                    if let Some(count) = &count {
                        count(batch.num_rows());
                    }
                    let column = batch.column(0);
                    crate::filter::cell_mask(column, op, &values)
                        .unwrap_or_else(|| Ok(vec![true; column.len()].into()))
                };
                let column = ProjectionMask::leaves(schema, [*leaf]);
                Box::new(ArrowPredicateFn::new(column, test)) as Box<dyn ArrowPredicate>
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A row group of ten rows from position 100, and the positions read of
    /// it once `live` has been taken into account.
    fn kept(rows: Option<Vec<RowSelector>>, live: &[bool]) -> Vec<usize> {
        let group = RowGroup {
            ordinal: 1,
            first_row: 100,
            held: 10,
            rows: rows.map(RowSelection::from),
        };
        let Some(group) = group.keeping(live) else {
            return Vec::new();
        };
        let Some(rows) = group.rows else {
            return (100..110).collect();
        };
        let mut next = 100;
        rows.iter()
            .flat_map(|run| {
                let from = next;
                next += run.row_count;
                if run.skip {
                    from..from
                } else {
                    from..next
                }
            })
            .collect()
    }

    fn live(rows: usize, deleted: &[usize]) -> Vec<bool> {
        (0..rows).map(|row| !deleted.contains(&row)).collect()
    }

    #[test]
    fn deleted_rows_are_left_out_of_a_row_group_by_position() {
        let pages = || {
            Some(vec![
                RowSelector::select(4),
                RowSelector::skip(3),
                RowSelector::select(3),
            ])
        };
        assert_eq!(
            kept(None, &live(200, &[3, 99, 110])),
            (100..110).collect::<Vec<_>>()
        );
        assert_eq!(
            kept(None, &live(200, &[100, 104, 109])),
            [101, 102, 103, 105, 106, 107, 108]
        );
        assert_eq!(
            kept(pages(), &live(200, &[101, 105, 107])),
            [100, 102, 103, 108, 109]
        );
        // A vector ends at the last row it deletes: the rows after are live.
        assert_eq!(kept(None, &live(50, &[49])), (100..110).collect::<Vec<_>>());
        assert_eq!(
            kept(None, &live(104, &[101, 103])),
            [100, 102, 104, 105, 106, 107, 108, 109]
        );
        assert_eq!(
            kept(pages(), &live(102, &[100, 101])),
            [102, 103, 107, 108, 109]
        );
        // Nothing left to read.
        assert!(kept(None, &live(110, &(100..110).collect::<Vec<_>>())).is_empty());
        assert!(kept(pages(), &live(110, &[100, 101, 102, 103, 107, 108, 109])).is_empty());
    }
}
