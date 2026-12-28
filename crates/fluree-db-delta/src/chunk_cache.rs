//! Column chunks of data files, kept on local disk.
//!
//! A data file never changes, so bytes read from it once need not be fetched
//! again. What is kept is the column chunk: a compacted Delta table holds few
//! files of hundreds of megabytes, and a query reads a handful of their
//! columns, so a whole file is rarely worth its place on disk while the chunks
//! queries actually read are. A chunk is kept whole when a read asks for at
//! least half of it; a read of a few of its pages (a filter the page index
//! narrowed) fetches only those, and keeps each as asked for.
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
use tokio::sync::Semaphore;
use url::Url;

/// A read keeps a chunk when it asks for at least this share of it.
const KEPT_SHARE_PERCENT: u64 = 50;

/// One scan keeps at most this fraction (1/n) of the disk budget, so a scan
/// of more than the cache holds does not push out everything else in it,
/// its own first chunks included. Each scan keeps the next share, so a
/// table larger than that warms over several scans.
const KEPT_PER_SCAN_DIVISOR: u64 = 4;

/// Requests whose chunks may be waiting to be written at once. A disk that
/// falls further behind holds the next request back, so it never holds more
/// than this many requests' chunks in memory.
const WRITES_WAITING: u32 = 8;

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
    writes: Arc<Semaphore>,
    from_disk: AtomicU64,
    from_source: AtomicU64,
    /// The bytes one scan may keep.
    scan_room: u64,
}

impl ChunkCache {
    /// `identity` describes who reads the table (see
    /// [`crate::DeltaTable::with_disk_cache`]); `table` is the table's
    /// directory, whose scheme and authority name the store every data file is
    /// read from, at `endpoint` when the host's environment says where that
    /// store is.
    pub(crate) fn new(
        disk: Arc<DiskArtifactCache>,
        identity: &str,
        table: &Url,
        endpoint: &str,
    ) -> Self {
        let mut named = Sha256::new();
        for part in [identity, &table[..url::Position::BeforePath], endpoint] {
            named.update((part.len() as u64).to_le_bytes());
            named.update(part.as_bytes());
        }
        let scan_room = disk.budget_bytes() / KEPT_PER_SCAN_DIVISOR;
        Self {
            disk,
            named,
            writes: Arc::new(Semaphore::new(WRITES_WAITING as usize)),
            from_disk: AtomicU64::new(0),
            from_source: AtomicU64::new(0),
            scan_room,
        }
    }

    #[cfg(test)]
    fn with_scan_room(mut self, bytes: u64) -> Self {
        self.scan_room = bytes;
        self
    }

    /// The cache as one scan uses it: what it keeps counts against its room.
    pub(crate) fn scan(self: &Arc<Self>) -> ScanChunks {
        ScanChunks {
            cache: self.clone(),
            room: Arc::new(AtomicU64::new(self.scan_room)),
        }
    }

    /// Wait for every entry fetched so far to be written.
    #[cfg(test)]
    async fn settle(&self) {
        let _all = self.writes.acquire_many(WRITES_WAITING).await;
    }

    pub(crate) fn bytes_read(&self) -> DataBytesRead {
        DataBytesRead {
            from_disk: self.from_disk.load(Ordering::Relaxed),
            from_source: self.from_source.load(Ordering::Relaxed),
        }
    }
}

/// One scan's use of the cache: the bytes it may still keep.
#[derive(Clone)]
pub(crate) struct ScanChunks {
    cache: Arc<ChunkCache>,
    room: Arc<AtomicU64>,
}

impl ScanChunks {
    /// The column chunks of the `size`-byte data file at `path` (its path
    /// within the table's store), as `metadata` lays them out.
    pub(crate) fn file(&self, path: &str, size: u64, metadata: &ParquetMetaData) -> FileChunks {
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

    fn file_of(&self, path: &str, size: u64, mut chunks: Vec<Range<u64>>) -> FileChunks {
        chunks.retain(|chunk| !chunk.is_empty());
        chunks.sort_unstable_by_key(|chunk| chunk.start);
        // The identity and store are length-prefixed and the size is a
        // fixed-width tail, so no two (identity, store, path, size) hash alike.
        let mut named = self.cache.named.clone();
        named.update(path.as_bytes());
        named.update(size.to_le_bytes());
        let digest: String = named.finalize()[..16]
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect();
        FileChunks {
            cache: self.cache.clone(),
            room: self.room.clone(),
            prefix: format!("delta-{digest}"),
            chunks,
        }
    }
}

/// One data file's column chunks and where their entries live.
pub(crate) struct FileChunks {
    cache: Arc<ChunkCache>,
    /// The scan's room to keep entries, shared by its files.
    room: Arc<AtomicU64>,
    prefix: String,
    /// Sorted by start.
    chunks: Vec<Range<u64>>,
}

impl FileChunks {
    /// Take `len` bytes of the scan's room to keep an entry, if it has them.
    fn take_room(&self, len: u64) -> bool {
        self.room
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |room| {
                room.checked_sub(len)
            })
            .is_ok()
    }

    /// The chunk `range` lies wholly inside, by its index.
    fn enclosing(&self, range: &Range<u64>) -> Option<usize> {
        let after = self
            .chunks
            .partition_point(|chunk| chunk.start <= range.start);
        let index = after.checked_sub(1)?;
        (range.end <= self.chunks[index].end).then_some(index)
    }

    fn entry(&self, chunk: usize) -> PathBuf {
        self.named(&self.chunks[chunk], "chunk")
    }

    /// Where the bytes of `range`, part of a chunk, are kept on their own.
    fn part(&self, range: &Range<u64>) -> PathBuf {
        self.named(range, "part")
    }

    fn named(&self, range: &Range<u64>, kind: &str) -> PathBuf {
        self.cache.disk.root().join(format!(
            "{}-{}-{}.{kind}",
            self.prefix,
            range.start,
            range.end - range.start
        ))
    }

    /// Each of `ranges` read from its chunk's entry, where that entry is on
    /// disk whole, else from an entry of the range itself. Anything else (no
    /// entry, one of another length, a failed read) is `None`, for the caller
    /// to fetch.
    fn read_entries(&self, ranges: &[Range<u64>], homes: &[Option<usize>]) -> Vec<Option<Bytes>> {
        use std::io::{Read, Seek, SeekFrom};
        let whole = |entry: PathBuf, len: u64| {
            std::fs::File::open(entry)
                .ok()
                .filter(|file| file.metadata().is_ok_and(|meta| meta.len() == len))
        };
        let mut open: Option<(usize, Option<std::fs::File>)> = None;
        ranges
            .iter()
            .zip(homes)
            .map(|(range, home)| {
                let home = (*home)?;
                let chunk = &self.chunks[home];
                if open.as_ref().map(|(held, _)| *held) != Some(home) {
                    let file = whole(self.entry(home), chunk.end - chunk.start);
                    open = Some((home, file));
                }
                let len = range.end - range.start;
                let mut bytes = vec![0u8; usize::try_from(len).ok()?];
                match open.as_mut()?.1.as_mut() {
                    Some(file) => {
                        file.seek(SeekFrom::Start(range.start - chunk.start)).ok()?;
                        file.read_exact(&mut bytes).ok()?;
                    }
                    None => whole(self.part(range), len)?.read_exact(&mut bytes).ok()?,
                }
                Some(Bytes::from(bytes))
            })
            .collect()
    }
}

/// What one request for byte ranges asks of the table's store: the chunks to
/// fetch whole and keep, then the ranges to fetch as asked, of which those
/// inside a chunk are kept too.
#[derive(Debug, Default, PartialEq)]
struct Fetch {
    /// Chunk indexes, ascending.
    kept: Vec<usize>,
    /// Indexes into the request.
    direct: Vec<usize>,
}

/// Decide the fetch for the ranges of a request no entry served (`missing`,
/// indexes into `ranges`). `homes` is each range's enclosing chunk, and
/// `admit` says, for the length of a chunk the read asks enough of, whether
/// it may be kept.
fn plan_fetch(
    chunks: &[Range<u64>],
    ranges: &[Range<u64>],
    homes: &[Option<usize>],
    missing: &[usize],
    mut admit: impl FnMut(u64) -> bool,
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
            asked.saturating_mul(100) >= len.saturating_mul(KEPT_SHARE_PERCENT) && admit(len)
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
}

impl DataFileReader {
    /// Read through `chunks` when the file has a place in the cache.
    pub(crate) fn new(source: ParquetObjectReader, chunks: Option<Arc<FileChunks>>) -> Self {
        Self { source, chunks }
    }

    async fn read(&mut self, file: Arc<FileChunks>, ranges: Vec<Range<u64>>) -> Result<Vec<Bytes>> {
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
        let largest = file.cache.disk.budget_bytes();
        let plan = plan_fetch(&file.chunks, &ranges, &homes, &missing, |len| {
            len <= largest && file.take_room(len)
        });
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

        let parts = plan
            .direct
            .iter()
            .zip(direct)
            .filter(|(&index, bytes)| homes[index].is_some() && file.take_room(bytes.len() as u64))
            .map(|(&index, bytes)| (file.part(&ranges[index]), bytes.clone()));
        let entries: Vec<(PathBuf, Bytes)> = plan
            .kept
            .iter()
            .map(|&chunk| file.entry(chunk))
            .zip(kept.iter().cloned())
            .chain(parts)
            .collect();
        if !entries.is_empty() {
            let disk = file.cache.disk.clone();
            let turn = file.cache.writes.clone().acquire_owned().await;
            tokio::task::spawn_blocking(move || {
                // A write that fails keeps nothing; the read is unaffected.
                for (entry, bytes) in entries {
                    disk.best_effort_write(&entry, &bytes);
                }
                drop(turn);
            });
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

    use delta_kernel::object_store::local::LocalFileSystem;
    use delta_kernel::object_store::memory::InMemory;
    use delta_kernel::object_store::path::Path;
    use delta_kernel::object_store::{ObjectStore, ObjectStoreExt as _};
    use futures::StreamExt as _;

    use crate::test_store::Source;
    use crate::{DeltaTable, VersionSelector};

    #[test]
    fn a_chunk_is_kept_when_a_read_asks_for_half_of_it() {
        let chunks = [0..100, 100..300, 300..1000];
        // All of the first chunk; 40% of the second; one page of the third and
        // a range no chunk holds.
        let ranges = [0..100, 100..180, 300..310, 2000..2010];
        let homes = [Some(0), Some(1), Some(2), None];
        assert_eq!(
            plan_fetch(&chunks, &ranges, &homes, &[0, 1, 2, 3], |_| true),
            Fetch {
                kept: vec![0],
                direct: vec![1, 2, 3],
            }
        );
        // A chunk larger than an entry may be is fetched as asked.
        assert_eq!(
            plan_fetch(&chunks, &ranges, &homes, &[0, 1, 2, 3], |len| len <= 99),
            Fetch {
                kept: vec![],
                direct: vec![0, 1, 2, 3],
            }
        );
        // Several pages of one chunk count together.
        let ranges = [100..150, 200..260];
        assert_eq!(
            plan_fetch(&chunks, &ranges, &[Some(1), Some(1)], &[0, 1], |len| len
                <= 200),
            Fetch {
                kept: vec![1],
                direct: vec![],
            }
        );
    }

    fn disk(dir: &tempfile::TempDir) -> Arc<DiskArtifactCache> {
        DiskArtifactCache::for_dir(dir.path())
    }

    fn entries(dir: &tempfile::TempDir) -> Vec<String> {
        let mut names: Vec<String> = std::fs::read_dir(dir.path())
            .unwrap()
            .map(|entry| entry.unwrap().file_name().into_string().unwrap())
            .filter(|name| name.ends_with(".chunk") || name.ends_with(".part"))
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
            chunks: Some(Arc::new(cache.scan().file_of(FILE, 1000, CHUNKS.to_vec()))),
        }
    }

    fn one(range: Range<u64>) -> Vec<Range<u64>> {
        std::iter::once(range).collect()
    }

    /// The ranges read, checked against the file's bytes.
    async fn read(reader: &mut DataFileReader, ranges: &[Range<u64>]) {
        let read = reader.get_byte_ranges(ranges.to_vec()).await.unwrap();
        if let Some(file) = &reader.chunks {
            file.cache.settle().await;
        }
        let file = file_bytes();
        assert_eq!(read.len(), ranges.len());
        for (range, bytes) in ranges.iter().zip(read) {
            assert_eq!(bytes, file[range.start as usize..range.end as usize]);
        }
    }

    #[tokio::test]
    async fn a_chunk_read_broadly_is_kept_whole_and_a_page_of_one_as_asked_for() {
        let dir = tempfile::tempdir().unwrap();
        let source = source_with_file().await;
        let cache = Arc::new(ChunkCache::new(
            disk(&dir),
            "reader-a",
            &table_url("lake"),
            "",
        ));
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
        assert_eq!(entries(&dir).len(), 3);

        // Any part of a kept chunk is now local; of the third chunk, the page
        // that was read and no other.
        read(&mut reader, &[10..20, 150..290, 300..310, 310..320]).await;
        assert_eq!(
            cache.bytes_read(),
            DataBytesRead {
                from_disk: 160,
                from_source: 320,
            }
        );
        assert_eq!(entries(&dir).len(), 4);
        source.shut();
        read(&mut reader, &[0..100, 100..300, 300..310, 310..320]).await;
        assert!(reader.get_byte_ranges(one(300..320)).await.is_err());
        assert!(reader.get_byte_ranges(one(320..330)).await.is_err());
    }

    /// One scan keeps no more than its room, pages included; the next scan
    /// keeps the next share.
    #[tokio::test]
    async fn a_scan_keeps_no_more_than_its_share_of_the_budget() {
        let dir = tempfile::tempdir().unwrap();
        let source = source_with_file().await;
        let cache = Arc::new(
            ChunkCache::new(disk(&dir), "reader-a", &table_url("lake"), "").with_scan_room(250),
        );

        let mut first = reader(&source, &cache);
        read(&mut first, &[0..100, 100..300]).await;
        // The first chunk fits; the second would take the scan past its room.
        assert_eq!(entries(&dir).len(), 1);
        // A page larger than the room left is read and not kept.
        read(&mut first, &one(300..460)).await;
        assert_eq!(entries(&dir).len(), 1);

        let mut second = reader(&source, &cache);
        read(&mut second, &[0..100, 100..300]).await;
        assert_eq!(entries(&dir).len(), 2);
        assert_eq!(
            cache.bytes_read(),
            DataBytesRead {
                from_disk: 100,
                from_source: 300 + 160 + 200,
            }
        );
    }

    #[tokio::test]
    async fn an_entry_serves_only_the_identity_and_store_that_read_it() {
        let dir = tempfile::tempdir().unwrap();
        let source = source_with_file().await;
        let cache = Arc::new(ChunkCache::new(
            disk(&dir),
            "reader-a",
            &table_url("lake"),
            "",
        ));
        read(&mut reader(&source, &cache), &one(0..100)).await;
        assert_eq!(entries(&dir).len(), 1);

        source.shut();
        let same = Arc::new(ChunkCache::new(
            disk(&dir),
            "reader-a",
            &table_url("lake"),
            "",
        ));
        read(&mut reader(&source, &same), &one(0..100)).await;
        for (identity, bucket, endpoint) in [
            ("reader-b", "lake", ""),
            ("reader-a", "other-lake", ""),
            ("reader-a", "lake", "AWS_ENDPOINT_URL=http://elsewhere:9000"),
        ] {
            let other = Arc::new(ChunkCache::new(
                disk(&dir),
                identity,
                &table_url(bucket),
                endpoint,
            ));
            let refused = reader(&source, &other).get_byte_ranges(one(0..100)).await;
            assert!(
                refused.is_err(),
                "{identity} read {bucket} at '{endpoint}' from another's entry"
            );
        }
    }

    #[tokio::test]
    async fn an_entry_of_the_wrong_length_is_not_served() {
        let dir = tempfile::tempdir().unwrap();
        let source = source_with_file().await;
        let cache = Arc::new(ChunkCache::new(
            disk(&dir),
            "reader-a",
            &table_url("lake"),
            "",
        ));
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
        let cache = Arc::new(ChunkCache::new(disk(&dir), "reader-a", &url, ""));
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
        cache.settle().await;
        // Two files of five row groups, two columns each.
        assert_eq!(entries(&dir).len(), 20);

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
