//! Column chunks of data files, kept on local disk.
//!
//! A data file never changes, so bytes read from it once need not be fetched
//! again. What is kept is the column chunk: a compacted Delta table holds few
//! files of hundreds of megabytes, and a query reads a handful of their
//! columns, so a whole file is rarely worth its place on disk while the chunks
//! queries actually read are. A chunk is kept when a read asks for at least
//! half of it; a read of a few of its pages (a filter the page index narrowed)
//! fetches only those and keeps nothing.
//!
//! Entries live in the instance's shared [`DiskArtifactCache`], under its one
//! byte budget, and are named for the identity that read them as well as the
//! object: a cache hit reads no storage, so nothing else would stop bytes one
//! identity fetched from being handed to another that names the same path.

use std::ops::Range;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use bytes::Bytes;
use delta_kernel::parquet::arrow::arrow_reader::ArrowReaderOptions;
use delta_kernel::parquet::arrow::async_reader::{AsyncFileReader, ParquetObjectReader};
use delta_kernel::parquet::errors::{ParquetError, Result};
use delta_kernel::parquet::file::metadata::{ParquetMetaData, RowGroupMetaData};
use fluree_db_core::disk_cache::DiskArtifactCache;
use futures::future::BoxFuture;
use futures::FutureExt;
use sha2::{Digest, Sha256};
use url::Url;

/// A read keeps a chunk when it asks for at least this share of it.
const KEPT_SHARE_PERCENT: u64 = 50;

/// Data-file bytes a table handle has read since it was opened, by where they
/// came from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DataBytesRead {
    /// From entries on local disk.
    pub from_disk: u64,
    /// From the table's store.
    pub from_source: u64,
}

/// One table handle's use of the disk cache.
pub(crate) struct ChunkCache {
    disk: Arc<DiskArtifactCache>,
    /// The identity the table is read with and the store it is read from,
    /// hashed; each file's path completes it.
    named: Sha256,
    from_disk: AtomicU64,
    from_source: AtomicU64,
}

impl ChunkCache {
    /// `identity` describes who reads the table (see
    /// [`crate::DeltaTable::with_disk_cache`]); `table` is the table's
    /// directory, whose scheme and authority name the store every data file is
    /// read from.
    pub(crate) fn new(disk: Arc<DiskArtifactCache>, identity: &str, table: &Url) -> Self {
        let mut named = Sha256::new();
        for part in [identity, &table[..url::Position::BeforePath]] {
            named.update((part.len() as u64).to_le_bytes());
            named.update(part.as_bytes());
        }
        Self {
            disk,
            named,
            from_disk: AtomicU64::new(0),
            from_source: AtomicU64::new(0),
        }
    }

    pub(crate) fn bytes_read(&self) -> DataBytesRead {
        DataBytesRead {
            from_disk: self.from_disk.load(Ordering::Relaxed),
            from_source: self.from_source.load(Ordering::Relaxed),
        }
    }

    /// The column chunks of the `size`-byte data file at `path` (its path
    /// within the table's store), as `metadata` lays them out.
    fn file(self: &Arc<Self>, path: &str, size: u64, metadata: &ParquetMetaData) -> FileChunks {
        let chunks = metadata
            .row_groups()
            .iter()
            .flat_map(RowGroupMetaData::columns)
            .map(|column| {
                let (start, len) = column.byte_range();
                start..start + len
            })
            .collect();
        self.file_of(path, size, chunks)
    }

    fn file_of(self: &Arc<Self>, path: &str, size: u64, mut chunks: Vec<Range<u64>>) -> FileChunks {
        chunks.retain(|chunk| !chunk.is_empty());
        chunks.sort_unstable_by_key(|chunk| chunk.start);
        // The identity and store are length-prefixed and the size is a
        // fixed-width tail, so no two (identity, store, path, size) hash alike.
        let mut named = self.named.clone();
        named.update(path.as_bytes());
        named.update(size.to_le_bytes());
        let digest: String = named.finalize()[..16]
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect();
        FileChunks {
            cache: self.clone(),
            prefix: format!("delta-{digest}"),
            chunks,
        }
    }
}

/// One data file's column chunks and where their entries live.
struct FileChunks {
    cache: Arc<ChunkCache>,
    prefix: String,
    /// Sorted by start.
    chunks: Vec<Range<u64>>,
}

impl FileChunks {
    /// The chunk `range` lies wholly inside, by its index.
    fn enclosing(&self, range: &Range<u64>) -> Option<usize> {
        let after = self
            .chunks
            .partition_point(|chunk| chunk.start <= range.start);
        let index = after.checked_sub(1)?;
        (range.end <= self.chunks[index].end).then_some(index)
    }

    fn entry(&self, chunk: usize) -> PathBuf {
        let chunk = &self.chunks[chunk];
        self.cache.disk.root().join(format!(
            "{}-{}-{}.chunk",
            self.prefix,
            chunk.start,
            chunk.end - chunk.start
        ))
    }

    /// Each of `ranges` read from its chunk's entry, where that entry is on
    /// disk whole. Anything else (no entry, one of another length, a failed
    /// read) is `None`, for the caller to fetch.
    fn read_entries(&self, ranges: &[Range<u64>], homes: &[Option<usize>]) -> Vec<Option<Bytes>> {
        use std::io::{Read, Seek, SeekFrom};
        let mut open: Option<(usize, Option<std::fs::File>)> = None;
        ranges
            .iter()
            .zip(homes)
            .map(|(range, home)| {
                let home = (*home)?;
                let chunk = &self.chunks[home];
                if open.as_ref().map(|(held, _)| *held) != Some(home) {
                    let file = std::fs::File::open(self.entry(home)).ok().filter(|file| {
                        file.metadata()
                            .is_ok_and(|meta| meta.len() == chunk.end - chunk.start)
                    });
                    open = Some((home, file));
                }
                let file = open.as_mut()?.1.as_mut()?;
                let mut bytes = vec![0u8; usize::try_from(range.end - range.start).ok()?];
                file.seek(SeekFrom::Start(range.start - chunk.start)).ok()?;
                file.read_exact(&mut bytes).ok()?;
                Some(Bytes::from(bytes))
            })
            .collect()
    }
}

/// What one request for byte ranges asks of the table's store: the chunks to
/// fetch whole and keep, then the ranges to fetch as asked.
#[derive(Debug, Default, PartialEq)]
struct Fetch {
    /// Chunk indexes, ascending.
    kept: Vec<usize>,
    /// Indexes into the request.
    direct: Vec<usize>,
}

/// Decide the fetch for the ranges of a request no entry served (`missing`,
/// indexes into `ranges`). `homes` is each range's enclosing chunk.
fn plan_fetch(
    chunks: &[Range<u64>],
    ranges: &[Range<u64>],
    homes: &[Option<usize>],
    missing: &[usize],
) -> Fetch {
    let mut asked = std::collections::BTreeMap::<usize, u64>::new();
    for &index in missing {
        if let Some(home) = homes[index] {
            *asked.entry(home).or_default() += ranges[index].end - ranges[index].start;
        }
    }
    let kept: Vec<usize> = asked
        .into_iter()
        .filter(|(chunk, asked)| {
            let len = chunks[*chunk].end - chunks[*chunk].start;
            asked.saturating_mul(100) >= len.saturating_mul(KEPT_SHARE_PERCENT)
        })
        .map(|(chunk, _)| chunk)
        .collect();
    let direct = missing
        .iter()
        .copied()
        .filter(|&index| homes[index].is_none_or(|home| kept.binary_search(&home).is_err()))
        .collect();
    Fetch { kept, direct }
}

/// A data file's bytes: from its chunks' entries where they are on disk, else
/// from the table's store, keeping what [`plan_fetch`] says to.
pub(crate) struct DataFileReader {
    source: ParquetObjectReader,
    chunks: Option<Arc<FileChunks>>,
    /// The entries the last request fetched, being written. Awaited before the
    /// next request so a slow disk holds at most one request's chunks.
    writing: Option<tokio::task::JoinHandle<()>>,
}

impl DataFileReader {
    /// Read through `cache` when there is one; `path` is the file's path
    /// within the table's store.
    pub(crate) fn new(
        source: ParquetObjectReader,
        cache: Option<&Arc<ChunkCache>>,
        path: &str,
        size: u64,
        metadata: &ParquetMetaData,
    ) -> Self {
        Self {
            source,
            chunks: cache.map(|cache| Arc::new(cache.file(path, size, metadata))),
            writing: None,
        }
    }

    /// Wait for the entries the last request fetched to be written.
    async fn settle(&mut self) {
        if let Some(writing) = self.writing.take() {
            // A write that failed kept nothing; the read is unaffected.
            let _ = writing.await;
        }
    }

    async fn read(&mut self, file: Arc<FileChunks>, ranges: Vec<Range<u64>>) -> Result<Vec<Bytes>> {
        self.settle().await;
        let homes: Vec<Option<usize>> = ranges.iter().map(|range| file.enclosing(range)).collect();
        let (ranges, homes, mut read) = {
            let file = file.clone();
            tokio::task::spawn_blocking(move || {
                let read = file.read_entries(&ranges, &homes);
                (ranges, homes, read)
            })
            .await
            .map_err(|e| ParquetError::External(Box::new(e)))?
        };
        let from_disk: usize = read.iter().flatten().map(Bytes::len).sum();
        file.cache
            .from_disk
            .fetch_add(from_disk as u64, Ordering::Relaxed);

        let missing: Vec<usize> = (0..ranges.len()).filter(|&i| read[i].is_none()).collect();
        if missing.is_empty() {
            return Ok(read.into_iter().flatten().collect());
        }
        let plan = plan_fetch(&file.chunks, &ranges, &homes, &missing);
        let wanted: Vec<Range<u64>> = plan
            .kept
            .iter()
            .map(|&chunk| file.chunks[chunk].clone())
            .chain(plan.direct.iter().map(|&index| ranges[index].clone()))
            .collect();
        let fetched = self.source.get_byte_ranges(wanted.clone()).await?;
        for (range, bytes) in wanted.iter().zip(&fetched) {
            if bytes.len() as u64 != range.end - range.start {
                return Err(ParquetError::EOF(format!(
                    "asked for bytes {}..{} of a data file and received {}",
                    range.start,
                    range.end,
                    bytes.len()
                )));
            }
        }
        let from_source: usize = fetched.iter().map(Bytes::len).sum();
        file.cache
            .from_source
            .fetch_add(from_source as u64, Ordering::Relaxed);

        let (kept, direct) = fetched.split_at(plan.kept.len());
        for (&index, bytes) in plan.direct.iter().zip(direct) {
            read[index] = Some(bytes.clone());
        }
        for &index in &missing {
            let Some(at) = homes[index].and_then(|home| plan.kept.binary_search(&home).ok()) else {
                continue;
            };
            let start = file.chunks[plan.kept[at]].start;
            let within =
                (ranges[index].start - start) as usize..(ranges[index].end - start) as usize;
            read[index] = Some(kept[at].slice(within));
        }

        if !kept.is_empty() {
            let entries: Vec<(PathBuf, Bytes)> = plan
                .kept
                .iter()
                .map(|&chunk| file.entry(chunk))
                .zip(kept.iter().cloned())
                .collect();
            let disk = file.cache.disk.clone();
            self.writing = Some(tokio::task::spawn_blocking(move || {
                for (entry, bytes) in entries {
                    disk.best_effort_write(&entry, &bytes);
                }
            }));
        }
        read.into_iter()
            .collect::<Option<Vec<Bytes>>>()
            .ok_or_else(|| ParquetError::General("a requested byte range was not read".to_string()))
    }
}

impl AsyncFileReader for DataFileReader {
    fn get_bytes(&mut self, range: Range<u64>) -> BoxFuture<'_, Result<Bytes>> {
        async move {
            let mut read = self.get_byte_ranges(vec![range]).await?;
            read.pop()
                .ok_or_else(|| ParquetError::General("no bytes for a byte range".to_string()))
        }
        .boxed()
    }

    fn get_byte_ranges(&mut self, ranges: Vec<Range<u64>>) -> BoxFuture<'_, Result<Vec<Bytes>>> {
        match self.chunks.clone() {
            Some(file) => self.read(file, ranges).boxed(),
            None => self.source.get_byte_ranges(ranges),
        }
    }

    fn get_metadata<'a>(
        &'a mut self,
        options: Option<&'a ArrowReaderOptions>,
    ) -> BoxFuture<'a, Result<Arc<ParquetMetaData>>> {
        self.source.get_metadata(options)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicBool;

    use async_trait::async_trait;
    use delta_kernel::object_store::local::LocalFileSystem;
    use delta_kernel::object_store::memory::InMemory;
    use delta_kernel::object_store::path::Path;
    use delta_kernel::object_store::{
        self as object_store, CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload,
        ObjectMeta, ObjectStore, ObjectStoreExt as _, PutMultipartOptions, PutOptions, PutPayload,
        PutResult,
    };
    use futures::stream::BoxStream;
    use futures::StreamExt as _;

    use crate::{DeltaTable, VersionSelector};

    #[test]
    fn a_chunk_is_kept_when_a_read_asks_for_half_of_it() {
        let chunks = [0..100, 100..300, 300..1000];
        // All of the first chunk; 40% of the second; one page of the third and
        // a range no chunk holds.
        let ranges = [0..100, 100..180, 300..310, 2000..2010];
        let homes = [Some(0), Some(1), Some(2), None];
        assert_eq!(
            plan_fetch(&chunks, &ranges, &homes, &[0, 1, 2, 3]),
            Fetch {
                kept: vec![0],
                direct: vec![1, 2, 3],
            }
        );
        // Several pages of one chunk count together.
        let ranges = [100..150, 200..260];
        assert_eq!(
            plan_fetch(&chunks, &ranges, &[Some(1), Some(1)], &[0, 1]),
            Fetch {
                kept: vec![1],
                direct: vec![],
            }
        );
    }

    /// A store that counts the data-file bytes read from it, and refuses to
    /// serve any once shut.
    #[derive(Debug)]
    struct Source {
        inner: Arc<dyn ObjectStore>,
        shut: AtomicBool,
    }

    impl Source {
        fn over(inner: impl ObjectStore) -> Arc<Self> {
            Arc::new(Self {
                inner: Arc::new(inner),
                shut: AtomicBool::new(false),
            })
        }

        fn shut(&self) {
            self.shut.store(true, Ordering::Relaxed);
        }

        fn check(&self, location: &Path) -> object_store::Result<()> {
            let data_file = !location.as_ref().contains("_delta_log");
            if data_file && self.shut.load(Ordering::Relaxed) {
                return Err(object_store::Error::NotFound {
                    path: location.to_string(),
                    source: "the source is shut".into(),
                });
            }
            Ok(())
        }
    }

    impl std::fmt::Display for Source {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "Source({})", self.inner)
        }
    }

    #[async_trait]
    impl ObjectStore for Source {
        async fn put_opts(
            &self,
            location: &Path,
            payload: PutPayload,
            opts: PutOptions,
        ) -> object_store::Result<PutResult> {
            self.inner.put_opts(location, payload, opts).await
        }

        async fn put_multipart_opts(
            &self,
            location: &Path,
            opts: PutMultipartOptions,
        ) -> object_store::Result<Box<dyn MultipartUpload>> {
            self.inner.put_multipart_opts(location, opts).await
        }

        async fn get_opts(
            &self,
            location: &Path,
            options: GetOptions,
        ) -> object_store::Result<GetResult> {
            self.check(location)?;
            self.inner.get_opts(location, options).await
        }

        async fn get_ranges(
            &self,
            location: &Path,
            ranges: &[Range<u64>],
        ) -> object_store::Result<Vec<Bytes>> {
            self.check(location)?;
            self.inner.get_ranges(location, ranges).await
        }

        fn delete_stream(
            &self,
            locations: BoxStream<'static, object_store::Result<Path>>,
        ) -> BoxStream<'static, object_store::Result<Path>> {
            self.inner.delete_stream(locations)
        }

        fn list(
            &self,
            prefix: Option<&Path>,
        ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
            self.inner.list(prefix)
        }

        async fn list_with_delimiter(
            &self,
            prefix: Option<&Path>,
        ) -> object_store::Result<ListResult> {
            self.inner.list_with_delimiter(prefix).await
        }

        async fn copy_opts(
            &self,
            from: &Path,
            to: &Path,
            options: CopyOptions,
        ) -> object_store::Result<()> {
            self.inner.copy_opts(from, to, options).await
        }
    }

    fn disk(dir: &tempfile::TempDir) -> Arc<DiskArtifactCache> {
        DiskArtifactCache::for_dir(dir.path())
    }

    fn entries(dir: &tempfile::TempDir) -> Vec<String> {
        let mut names: Vec<String> = std::fs::read_dir(dir.path())
            .unwrap()
            .map(|entry| entry.unwrap().file_name().into_string().unwrap())
            .filter(|name| name.ends_with(".chunk"))
            .collect();
        names.sort();
        names
    }

    const FILE: &str = "t/part-0.parquet";
    const CHUNKS: [Range<u64>; 3] = [0..100, 100..300, 300..1000];

    fn file_bytes() -> Vec<u8> {
        (0..1000u32).map(|i| (i % 251) as u8).collect()
    }

    async fn source_with_file() -> Arc<Source> {
        let source = Source::over(InMemory::new());
        source
            .put(&Path::from(FILE), file_bytes().into())
            .await
            .unwrap();
        source
    }

    fn table_url(bucket: &str) -> Url {
        Url::parse(&format!("s3://{bucket}/t/")).unwrap()
    }

    fn reader(source: &Arc<Source>, cache: &Arc<ChunkCache>) -> DataFileReader {
        let store: Arc<dyn ObjectStore> = source.clone();
        DataFileReader {
            source: ParquetObjectReader::new(store, Path::from(FILE)).with_file_size(1000),
            chunks: Some(Arc::new(cache.file_of(FILE, 1000, CHUNKS.to_vec()))),
            writing: None,
        }
    }

    fn one(range: Range<u64>) -> Vec<Range<u64>> {
        std::iter::once(range).collect()
    }

    /// The ranges read, checked against the file's bytes.
    async fn read(reader: &mut DataFileReader, ranges: &[Range<u64>]) {
        let read = reader.get_byte_ranges(ranges.to_vec()).await.unwrap();
        reader.settle().await;
        let file = file_bytes();
        assert_eq!(read.len(), ranges.len());
        for (range, bytes) in ranges.iter().zip(read) {
            assert_eq!(bytes, file[range.start as usize..range.end as usize]);
        }
    }

    #[tokio::test]
    async fn a_chunk_read_broadly_is_kept_and_a_page_of_one_is_not() {
        let dir = tempfile::tempdir().unwrap();
        let source = source_with_file().await;
        let cache = Arc::new(ChunkCache::new(disk(&dir), "reader-a", &table_url("lake")));
        let mut reader = reader(&source, &cache);

        // All of the first chunk, two pages making 60% of the second, one
        // page of the third.
        let asked = [0..100, 100..160, 200..260, 300..310];
        read(&mut reader, &asked).await;
        // The first two chunks whole, and the page.
        assert_eq!(
            cache.bytes_read(),
            DataBytesRead {
                from_disk: 0,
                from_source: 310,
            }
        );
        assert_eq!(entries(&dir).len(), 2);

        // Any part of a kept chunk is now local; the third chunk is not.
        read(&mut reader, &[10..20, 150..290, 300..310]).await;
        assert_eq!(
            cache.bytes_read(),
            DataBytesRead {
                from_disk: 150,
                from_source: 320,
            }
        );
        source.shut();
        read(&mut reader, &[0..100, 100..300]).await;
        assert!(reader.get_byte_ranges(one(300..310)).await.is_err());
    }

    #[tokio::test]
    async fn an_entry_serves_only_the_identity_and_store_that_read_it() {
        let dir = tempfile::tempdir().unwrap();
        let source = source_with_file().await;
        let cache = Arc::new(ChunkCache::new(disk(&dir), "reader-a", &table_url("lake")));
        read(&mut reader(&source, &cache), &one(0..100)).await;
        assert_eq!(entries(&dir).len(), 1);

        source.shut();
        let same = Arc::new(ChunkCache::new(disk(&dir), "reader-a", &table_url("lake")));
        read(&mut reader(&source, &same), &one(0..100)).await;
        for (identity, bucket) in [("reader-b", "lake"), ("reader-a", "other-lake")] {
            let other = Arc::new(ChunkCache::new(disk(&dir), identity, &table_url(bucket)));
            let refused = reader(&source, &other).get_byte_ranges(one(0..100)).await;
            assert!(
                refused.is_err(),
                "{identity} read {bucket} from another's entry"
            );
        }
    }

    #[tokio::test]
    async fn an_entry_of_the_wrong_length_is_not_served() {
        let dir = tempfile::tempdir().unwrap();
        let source = source_with_file().await;
        let cache = Arc::new(ChunkCache::new(disk(&dir), "reader-a", &table_url("lake")));
        let mut reader = reader(&source, &cache);
        read(&mut reader, &one(0..100)).await;

        let entry = dir.path().join(&entries(&dir)[0]);
        std::fs::write(&entry, &file_bytes()[..60]).unwrap();
        read(&mut reader, &one(0..100)).await;
        assert_eq!(cache.bytes_read().from_source, 200);
    }

    fn ids(batches: &[fluree_db_tabular::ColumnBatch]) -> Vec<i64> {
        let mut ids: Vec<i64> = batches
            .iter()
            .flat_map(|batch| {
                let column = batch.column_by_name("id").expect("id");
                (0..batch.num_rows).map(move |row| column.get_i64(row).expect("id"))
            })
            .collect();
        ids.sort_unstable();
        ids
    }

    #[tokio::test]
    async fn a_repeated_scan_reads_no_data_from_the_source() {
        let fixture = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("tests/fixtures/deletion_vectors");
        let url = Url::from_directory_path(fixture.canonicalize().unwrap()).unwrap();
        let dir = tempfile::tempdir().unwrap();
        let source = Source::over(LocalFileSystem::new());
        let cache = Arc::new(ChunkCache::new(disk(&dir), "reader-a", &url));
        let store: Arc<dyn ObjectStore> = source.clone();
        let table = DeltaTable::over("deletion_vectors", (url, store))
            .unwrap()
            .with_chunks(cache.clone());
        let snapshot = table.snapshot(VersionSelector::Version(0)).await.unwrap();
        let scan = || async {
            let batches: Vec<_> = snapshot
                .scan(&[], &[])
                .unwrap()
                .map(|batch| batch.unwrap())
                .collect()
                .await;
            ids(&batches)
        };

        let cold = scan().await;
        assert_eq!(cold, (0..4096).collect::<Vec<_>>());
        let read = cache.bytes_read();
        assert!(read.from_source > 0);
        assert_eq!(read.from_disk, 0);
        // The last entries are still being written when the stream ends.
        let kept = || entries(&dir).len();
        for _ in 0..200 {
            if kept() == 20 {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        // Two files of five row groups, two columns each.
        assert_eq!(kept(), 20);

        source.shut();
        assert_eq!(scan().await, cold);
        assert_eq!(
            cache.bytes_read(),
            DataBytesRead {
                from_disk: read.from_source,
                from_source: read.from_source,
            }
        );
    }
}
