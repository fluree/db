//! Spool format for the Tier 2 parallel import pipeline.
//!
//! A spool file is a flat sequence of [`RunRecord`] spool-wire-format records
//! (36 bytes each, includes `g_id`) written during Turtle parse. Unlike run
//! files, spool files are unsorted and may contain chunk-local IDs (subjects,
//! strings) that require remapping before they can be fed into the index builder.
//!
//! ## Phase A (format + plumbing validation)
//!
//! During Phase A, spool records contain **chunk-local IDs** (not global).
//! True global IDs are only available inside the resolver's `GlobalDicts`, which
//! the spool pipeline intentionally bypasses. Phase A validates:
//! - Wire format correctness (36-byte spool RunRecord round-trip)
//! - Record count consistency (each parsed triple produces a spool record)
//! - Plumbing: spool files are created, written, and collected correctly
//!
//! Semantic equivalence (same IDs as the resolver) is proven in Phase B after
//! the merge + remap pipeline is complete.
//!
//! ## Phase B (local IDs + remap)
//!
//! In the full pipeline, `s_id` and `o_key` (for `REF_ID`/`LEX_ID` kinds) hold
//! chunk-local dictionary IDs. A merge + remap pass converts them to global IDs
//! and writes the result to sorted run files via [`MultiOrderRunWriter`].
//!
//! ## Wire format
//!
//! Each record is exactly [`SPOOL_RECORD_WIRE_SIZE`] (42) bytes, little-endian,
//! serialized via [`RunRecord::write_spool_le`] / [`RunRecord::read_spool_le`].
//! Unlike the 38-byte run wire format, spool records include `g_id: fluree_db_core::GraphId`
//! because spool files are pre-graph-partition.

use crate::run_index::build::graph_scope::GraphScope;
use fluree_db_binary_index::format::run_record::{RunRecord, SPOOL_RECORD_WIRE_SIZE};
use fluree_db_binary_index::format::run_record_v2::RunRecordV2;
use fluree_db_core::o_type_registry::OTypeRegistry;
use std::io::{self, BufWriter, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;

// ============================================================================
// Remap table abstractions (memory-friendly)
// ============================================================================

/// Subject remap table: chunk-local subject ID → global sid64.
///
/// Implementations may be backed by slices or memory-mapped files.
pub trait SubjectRemap {
    fn len(&self) -> usize;
    fn is_empty(&self) -> bool {
        self.len() == 0
    }
    fn get(&self, idx: usize) -> io::Result<u64>;
}

/// String remap table: chunk-local string ID → global string ID.
pub trait StringRemap {
    fn len(&self) -> usize;
    fn is_empty(&self) -> bool {
        self.len() == 0
    }
    fn get(&self, idx: usize) -> io::Result<u32>;
}

impl SubjectRemap for [u64] {
    fn len(&self) -> usize {
        <[u64]>::len(self)
    }

    fn get(&self, idx: usize) -> io::Result<u64> {
        self.get(idx).copied().ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "subject remap out of bounds: idx={}, len={}",
                    idx,
                    self.len()
                ),
            )
        })
    }
}

impl SubjectRemap for Vec<u64> {
    fn len(&self) -> usize {
        self.as_slice().len()
    }

    fn get(&self, idx: usize) -> io::Result<u64> {
        self.as_slice().get(idx).copied().ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "subject remap out of bounds: idx={}, len={}",
                    idx,
                    self.len()
                ),
            )
        })
    }
}

impl StringRemap for [u32] {
    fn len(&self) -> usize {
        <[u32]>::len(self)
    }

    fn get(&self, idx: usize) -> io::Result<u32> {
        self.get(idx).copied().ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "string remap out of bounds: idx={}, len={}",
                    idx,
                    self.len()
                ),
            )
        })
    }
}

impl StringRemap for Vec<u32> {
    fn len(&self) -> usize {
        self.as_slice().len()
    }

    fn get(&self, idx: usize) -> io::Result<u32> {
        self.as_slice().get(idx).copied().ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "string remap out of bounds: idx={}, len={}",
                    idx,
                    self.len()
                ),
            )
        })
    }
}

/// Identity subject remap — returns the input index as a u64.
/// Used when records are already remapped to global IDs.
pub struct IdentitySubjectRemap;

impl SubjectRemap for IdentitySubjectRemap {
    fn len(&self) -> usize {
        usize::MAX
    }
    fn get(&self, idx: usize) -> io::Result<u64> {
        Ok(idx as u64)
    }
}

/// Identity string remap — returns the input index as a u32.
/// Used when records are already remapped to global IDs.
pub struct IdentityStringRemap;

impl StringRemap for IdentityStringRemap {
    fn len(&self) -> usize {
        usize::MAX
    }
    fn get(&self, idx: usize) -> io::Result<u32> {
        Ok(idx as u32)
    }
}

/// Memory-mapped subject remap table (u64 little-endian entries).
#[derive(Debug)]
pub struct MmapSubjectRemap {
    mmap: memmap2::Mmap,
}

impl MmapSubjectRemap {
    pub fn open(path: impl AsRef<Path>) -> io::Result<Self> {
        let file = std::fs::File::open(path.as_ref())?;
        // SAFETY: The file is opened read-only and is not concurrently modified.
        // These are ephemeral index-build artifacts owned exclusively by this process.
        let mmap = unsafe { memmap2::Mmap::map(&file)? };
        if mmap.len() % 8 != 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "subject remap file length not multiple of 8: {}",
                    mmap.len()
                ),
            ));
        }
        Ok(Self { mmap })
    }
}

impl SubjectRemap for MmapSubjectRemap {
    fn len(&self) -> usize {
        self.mmap.len() / 8
    }

    fn get(&self, idx: usize) -> io::Result<u64> {
        let start = idx.checked_mul(8).ok_or_else(|| {
            io::Error::new(io::ErrorKind::InvalidData, "subject remap idx overflow")
        })?;
        let end = start + 8;
        if end > self.mmap.len() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "subject remap out of bounds: idx={}, len={}",
                    idx,
                    self.len()
                ),
            ));
        }
        let bytes: [u8; 8] = self.mmap[start..end].try_into().unwrap();
        Ok(u64::from_le_bytes(bytes))
    }
}

/// Memory-mapped string remap table (u32 little-endian entries).
#[derive(Debug)]
pub struct MmapStringRemap {
    mmap: memmap2::Mmap,
}

impl MmapStringRemap {
    pub fn open(path: impl AsRef<Path>) -> io::Result<Self> {
        let file = std::fs::File::open(path.as_ref())?;
        // SAFETY: The file is opened read-only and is not concurrently modified.
        // These are ephemeral index-build artifacts owned exclusively by this process.
        let mmap = unsafe { memmap2::Mmap::map(&file)? };
        if mmap.len() % 4 != 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("string remap file length not multiple of 4: {}", mmap.len()),
            ));
        }
        Ok(Self { mmap })
    }
}

impl StringRemap for MmapStringRemap {
    fn len(&self) -> usize {
        self.mmap.len() / 4
    }

    fn get(&self, idx: usize) -> io::Result<u32> {
        let start = idx.checked_mul(4).ok_or_else(|| {
            io::Error::new(io::ErrorKind::InvalidData, "string remap idx overflow")
        })?;
        let end = start + 4;
        if end > self.mmap.len() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "string remap out of bounds: idx={}, len={}",
                    idx,
                    self.len()
                ),
            ));
        }
        let bytes: [u8; 4] = self.mmap[start..end].try_into().unwrap();
        Ok(u32::from_le_bytes(bytes))
    }
}

/// Magic bytes for a versioned spool file header.
pub const SPOOL_MAGIC: [u8; 4] = *b"FSP2";

/// Current version of the versioned spool format.
pub const SPOOL_VERSION: u8 = 3;

/// Fixed header length in bytes for versioned spool files.
pub const SPOOL_HEADER_LEN: usize = 32;

/// Spool file flags.
const SPOOL_FLAG_ZSTD: u8 = 1 << 0;

#[derive(Debug, Clone, Copy)]
struct SpoolHeaderV2 {
    version: u8,
    flags: u8,
    chunk_idx: u32,
    record_count: u64,
}

impl SpoolHeaderV2 {
    fn write_to(&self, buf: &mut [u8]) {
        debug_assert!(buf.len() >= SPOOL_HEADER_LEN);
        buf[0..4].copy_from_slice(&SPOOL_MAGIC);
        buf[4] = self.version;
        buf[5] = self.flags;
        buf[6..8].fill(0); // reserved
        buf[8..12].copy_from_slice(&self.chunk_idx.to_le_bytes());
        buf[12..20].copy_from_slice(&self.record_count.to_le_bytes());
        buf[20..32].fill(0); // reserved
    }

    fn read_from(buf: &[u8]) -> io::Result<Self> {
        if buf.len() < SPOOL_HEADER_LEN {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "spool header too small: {} < {}",
                    buf.len(),
                    SPOOL_HEADER_LEN
                ),
            ));
        }
        if buf[0..4] != SPOOL_MAGIC {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "spool: invalid magic bytes",
            ));
        }
        let version = buf[4];
        if version != SPOOL_VERSION {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("spool: unsupported version {version}"),
            ));
        }
        Ok(Self {
            version,
            flags: buf[5],
            chunk_idx: u32::from_le_bytes(buf[8..12].try_into().unwrap()),
            record_count: u64::from_le_bytes(buf[12..20].try_into().unwrap()),
        })
    }
}

#[derive(Debug, Clone, Copy)]
struct SpoolWriteOptions {
    compress_zstd: bool,
    zstd_level: i32,
}

impl Default for SpoolWriteOptions {
    fn default() -> Self {
        // Enabled by default: spool writes are large and sequential; compression
        // typically reduces disk I/O significantly on real TTL imports.
        //
        // Override with:
        // - FLUREE_SPOOL_ZSTD=0 / false (disable)
        // - FLUREE_SPOOL_ZSTD_LEVEL=<int> (default: 1)
        let compress_zstd = std::env::var("FLUREE_SPOOL_ZSTD")
            .ok()
            .map(|v| !(v == "0" || v.eq_ignore_ascii_case("false")))
            .unwrap_or(true);
        let zstd_level = std::env::var("FLUREE_SPOOL_ZSTD_LEVEL")
            .ok()
            .and_then(|v| v.parse::<i32>().ok())
            .unwrap_or(1);
        Self {
            compress_zstd,
            zstd_level,
        }
    }
}

// ============================================================================
// SpoolWriter
// ============================================================================

/// Buffered binary writer that appends [`RunRecord`]s to a spool file.
///
/// Records are written in arrival order (unsorted). The file begins with a
/// fixed-size header (versioned), followed by either raw `RECORD_WIRE_SIZE`-byte
/// records or a zstd-compressed stream of those record bytes.
pub struct SpoolWriter {
    inner: SpoolWriterInner,
    path: PathBuf,
    record_count: u64,
    chunk_idx: usize,
    flags: u8,
}

enum SpoolWriterInner {
    Raw(BufWriter<std::fs::File>),
    Zstd(zstd::stream::write::Encoder<'static, std::fs::File>),
}

impl SpoolWriter {
    /// Create a new spool writer targeting `path` for `chunk_idx`.
    ///
    /// The file is created (or truncated) immediately.
    pub fn new(path: impl Into<PathBuf>, chunk_idx: usize) -> io::Result<Self> {
        Self::new_with_options(path, chunk_idx, SpoolWriteOptions::default())
    }

    fn new_with_options(
        path: impl Into<PathBuf>,
        chunk_idx: usize,
        options: SpoolWriteOptions,
    ) -> io::Result<Self> {
        let path = path.into();
        let mut file = std::fs::File::create(&path)?;

        let flags = if options.compress_zstd {
            SPOOL_FLAG_ZSTD
        } else {
            0
        };

        // Write placeholder header; we overwrite record_count on finish.
        let header = SpoolHeaderV2 {
            version: SPOOL_VERSION,
            flags,
            chunk_idx: chunk_idx as u32,
            record_count: 0,
        };
        let mut header_buf = [0u8; SPOOL_HEADER_LEN];
        header.write_to(&mut header_buf);
        file.write_all(&header_buf)?;

        let inner = if options.compress_zstd {
            let mut enc = zstd::stream::write::Encoder::new(file, options.zstd_level)?;
            // Enable checksums for corruption detection; small overhead, helpful for large files.
            enc.include_checksum(true)?;
            SpoolWriterInner::Zstd(enc)
        } else {
            SpoolWriterInner::Raw(BufWriter::with_capacity(256 * 1024, file)) // 256 KB buffer
        };

        Ok(Self {
            inner,
            path,
            record_count: 0,
            chunk_idx,
            flags,
        })
    }

    /// Append a single record to the spool file.
    #[inline]
    pub fn push(&mut self, record: &RunRecord) -> io::Result<()> {
        let mut buf = [0u8; SPOOL_RECORD_WIRE_SIZE];
        record.write_spool_le(&mut buf);
        match &mut self.inner {
            SpoolWriterInner::Raw(w) => w.write_all(&buf)?,
            SpoolWriterInner::Zstd(w) => w.write_all(&buf)?,
        }
        self.record_count += 1;
        Ok(())
    }

    /// Number of records written so far.
    #[inline]
    pub fn record_count(&self) -> u64 {
        self.record_count
    }

    /// Path to the spool file.
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Flush and close the spool writer, returning the path, record count, and chunk index.
    pub fn finish(self) -> io::Result<SpoolFileInfo> {
        // Finish inner writer and recover the file handle.
        let mut file = match self.inner {
            SpoolWriterInner::Raw(mut w) => {
                w.flush()?;
                w.into_inner()
                    .map_err(std::io::IntoInnerError::into_error)?
            }
            SpoolWriterInner::Zstd(w) => {
                // finish() flushes and returns the underlying writer.
                w.finish()?
            }
        };

        // Rewrite header with final record count.
        file.seek(SeekFrom::Start(0))?;
        let header = SpoolHeaderV2 {
            version: SPOOL_VERSION,
            flags: self.flags,
            chunk_idx: self.chunk_idx as u32,
            record_count: self.record_count,
        };
        let mut header_buf = [0u8; SPOOL_HEADER_LEN];
        header.write_to(&mut header_buf);
        file.write_all(&header_buf)?;
        file.flush()?;

        let byte_len = file.metadata()?.len();

        Ok(SpoolFileInfo {
            path: self.path,
            record_count: self.record_count,
            byte_len,
            chunk_idx: self.chunk_idx,
        })
    }
}

/// Metadata about a completed spool file.
#[derive(Debug, Clone)]
pub struct SpoolFileInfo {
    /// Path to the spool file on disk.
    pub path: PathBuf,
    /// Number of records written.
    pub record_count: u64,
    /// File size on disk (bytes). Useful for import I/O accounting.
    pub byte_len: u64,
    /// Chunk index (0-based) that produced this spool file.
    /// Used to enforce deterministic ordering in the merge phase.
    pub chunk_idx: usize,
}

// ============================================================================
// SpoolReader
// ============================================================================

/// Sequential reader for spool files.
///
/// Reads records one at a time from a spool file.
///
/// Supports both:
/// - Legacy headerless spool files (raw record stream).
/// - Versioned spool files (header + optional zstd-compressed record stream).
pub struct SpoolReader {
    inner: SpoolReaderInner,
    remaining: u64,
}

enum SpoolReaderInner {
    Raw(io::BufReader<std::fs::File>),
    Zstd(io::BufReader<zstd::stream::read::Decoder<'static, io::BufReader<std::fs::File>>>),
}

impl std::fmt::Debug for SpoolReader {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SpoolReader")
            .field("remaining", &self.remaining)
            .finish()
    }
}

impl SpoolReader {
    /// Open a spool file for reading.
    ///
    /// `record_count` must match the number of records written (from
    /// [`SpoolFileInfo`]). This is used to bound the read and detect truncation.
    pub fn open(path: impl AsRef<Path>, record_count: u64) -> io::Result<Self> {
        let mut file = std::fs::File::open(path.as_ref())?;

        // Peek at first 4 bytes to detect versioned spool header.
        let mut magic = [0u8; 4];
        file.read_exact(&mut magic)?;
        file.seek(SeekFrom::Start(0))?;

        if magic == SPOOL_MAGIC {
            let mut header_buf = [0u8; SPOOL_HEADER_LEN];
            file.read_exact(&mut header_buf)?;
            let header = SpoolHeaderV2::read_from(&header_buf)?;

            if header.record_count != record_count {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!(
                        "spool header record_count mismatch: header={}, expected={}",
                        header.record_count, record_count
                    ),
                ));
            }

            if (header.flags & SPOOL_FLAG_ZSTD) != 0 {
                // Decoder::new wraps its input in a BufReader internally, so passing the
                // raw file (positioned after the header) is sufficient.
                let dec = zstd::stream::read::Decoder::new(file)?;
                Ok(Self {
                    inner: SpoolReaderInner::Zstd(io::BufReader::with_capacity(256 * 1024, dec)),
                    remaining: record_count,
                })
            } else {
                // Validate truncation for uncompressed versioned files.
                let expected_size =
                    (SPOOL_HEADER_LEN as u64) + record_count * SPOOL_RECORD_WIRE_SIZE as u64;
                let actual_size = std::fs::metadata(path.as_ref())?.len();
                if actual_size < expected_size {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!(
                            "spool file truncated: expected {expected_size} bytes (header {SPOOL_HEADER_LEN} + {record_count} records × {SPOOL_RECORD_WIRE_SIZE}), got {actual_size}"
                        ),
                    ));
                }
                Ok(Self {
                    inner: SpoolReaderInner::Raw(io::BufReader::with_capacity(256 * 1024, file)),
                    remaining: record_count,
                })
            }
        } else {
            // Legacy headerless spool: raw record stream.
            let expected_size = record_count * SPOOL_RECORD_WIRE_SIZE as u64;
            let actual_size = file.metadata()?.len();
            if actual_size < expected_size {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!(
                        "spool file truncated: expected {expected_size} bytes ({record_count} records × {SPOOL_RECORD_WIRE_SIZE}), got {actual_size}"
                    ),
                ));
            }
            Ok(Self {
                inner: SpoolReaderInner::Raw(io::BufReader::with_capacity(256 * 1024, file)),
                remaining: record_count,
            })
        }
    }

    /// Read the next record, or `None` if all records have been consumed.
    pub fn next_record(&mut self) -> io::Result<Option<RunRecord>> {
        if self.remaining == 0 {
            return Ok(None);
        }
        let mut buf = [0u8; SPOOL_RECORD_WIRE_SIZE];
        match &mut self.inner {
            SpoolReaderInner::Raw(r) => r.read_exact(&mut buf)?,
            SpoolReaderInner::Zstd(r) => r.read_exact(&mut buf)?,
        }
        self.remaining -= 1;
        Ok(Some(RunRecord::read_spool_le(&buf)))
    }

    /// Number of records remaining to be read.
    #[inline]
    pub fn remaining(&self) -> u64 {
        self.remaining
    }
}

impl Iterator for SpoolReader {
    type Item = io::Result<RunRecord>;

    fn next(&mut self) -> Option<Self::Item> {
        match self.next_record() {
            Ok(Some(rec)) => Some(Ok(rec)),
            Ok(None) => None,
            Err(e) => Some(Err(e)),
        }
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        let r = self.remaining as usize;
        (r, Some(r))
    }
}

// ============================================================================
// V1 spool → V2 merge adapter (for rebuild stats pass)
// ============================================================================

/// Adapts a V1 `SpoolReader` (reading `.fsc` files) into a `MergeSource`
/// that emits `RunRecordV2` values for use with `KWayMerge`.
///
/// Each `.fsc` file is sorted by `cmp_g_spot` (V1). After conversion to V2
/// via `RunRecordV2::from_v1()`, the sort order corresponds to `cmp_v2_g_spot`.
///
/// The V1 `op` byte (assert=1, retract=0) is preserved separately since
/// `RunRecordV2` has no `op` field.
pub struct V1SpoolMergeAdapter {
    reader: SpoolReader,
    registry: std::sync::Arc<fluree_db_core::o_type_registry::OTypeRegistry>,
    current: Option<RunRecordV2>,
    current_op: u8,
}

impl V1SpoolMergeAdapter {
    /// Open an `.fsc` file and prime the first record.
    pub fn open(
        path: &std::path::Path,
        record_count: u64,
        registry: std::sync::Arc<fluree_db_core::o_type_registry::OTypeRegistry>,
    ) -> io::Result<Self> {
        let mut reader = SpoolReader::open(path, record_count)?;
        let (current, current_op) = match reader.next_record()? {
            Some(v1) => {
                let op = v1.op;
                let v2 = RunRecordV2::from_v1(&v1, &registry);
                (Some(v2), op)
            }
            None => (None, 1),
        };
        Ok(Self {
            reader,
            registry,
            current,
            current_op,
        })
    }
}

impl super::streaming_reader::MergeSource for V1SpoolMergeAdapter {
    fn peek(&self) -> Option<&RunRecordV2> {
        self.current.as_ref()
    }

    fn advance(&mut self) -> io::Result<()> {
        match self.reader.next_record()? {
            Some(v1) => {
                self.current_op = v1.op;
                self.current = Some(RunRecordV2::from_v1(&v1, &self.registry));
            }
            None => {
                self.current = None;
            }
        }
        Ok(())
    }

    fn is_exhausted(&self) -> bool {
        self.current.is_none()
    }

    fn peek_op(&self) -> u8 {
        self.current_op
    }
}

// ============================================================================
// Import sorted-commit V2 files
// ============================================================================

/// Magic bytes for a V2-native sorted-commit artifact.
pub const SORTED_COMMIT_V2_MAGIC: [u8; 4] = *b"FSV2";

/// Sorted-commit file version: records hold a 64-bit list place.
const SORTED_COMMIT_V2_VERSION: u8 = 3;

/// Fixed header length in bytes for versioned V2 sorted-commit files.
pub const SORTED_COMMIT_V2_HEADER_LEN: usize = 32;

#[derive(Debug, Clone, Copy)]
struct SortedCommitV2Header {
    version: u8,
    flags: u8,
    chunk_idx: u32,
    record_count: u64,
}

impl SortedCommitV2Header {
    fn write_to(&self, buf: &mut [u8]) {
        debug_assert!(buf.len() >= SORTED_COMMIT_V2_HEADER_LEN);
        buf[0..4].copy_from_slice(&SORTED_COMMIT_V2_MAGIC);
        buf[4] = self.version;
        buf[5] = self.flags;
        buf[6..8].fill(0);
        buf[8..12].copy_from_slice(&self.chunk_idx.to_le_bytes());
        buf[12..20].copy_from_slice(&self.record_count.to_le_bytes());
        buf[20..32].fill(0);
    }

    fn read_from(buf: &[u8]) -> io::Result<Self> {
        if buf.len() < SORTED_COMMIT_V2_HEADER_LEN {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "sorted commit v2 header too small: {} < {}",
                    buf.len(),
                    SORTED_COMMIT_V2_HEADER_LEN
                ),
            ));
        }
        if buf[0..4] != SORTED_COMMIT_V2_MAGIC {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "sorted commit v2: invalid magic bytes",
            ));
        }
        let version = buf[4];
        if version != SORTED_COMMIT_V2_VERSION {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("sorted commit v2: unsupported version {version}"),
            ));
        }
        Ok(Self {
            version,
            flags: buf[5],
            chunk_idx: u32::from_le_bytes(buf[8..12].try_into().unwrap()),
            record_count: u64::from_le_bytes(buf[12..20].try_into().unwrap()),
        })
    }
}

/// Buffered writer for V2-native import sorted commits.
pub struct SortedCommitWriterV2 {
    inner: SpoolWriterInner,
    path: PathBuf,
    record_count: u64,
    chunk_idx: usize,
    flags: u8,
}

impl SortedCommitWriterV2 {
    pub fn new(path: impl Into<PathBuf>, chunk_idx: usize) -> io::Result<Self> {
        Self::new_with_options(path, chunk_idx, SpoolWriteOptions::default())
    }

    fn new_with_options(
        path: impl Into<PathBuf>,
        chunk_idx: usize,
        options: SpoolWriteOptions,
    ) -> io::Result<Self> {
        let path = path.into();
        let mut file = std::fs::File::create(&path)?;

        let flags = if options.compress_zstd {
            SPOOL_FLAG_ZSTD
        } else {
            0
        };

        let header = SortedCommitV2Header {
            version: SORTED_COMMIT_V2_VERSION,
            flags,
            chunk_idx: chunk_idx as u32,
            record_count: 0,
        };
        let mut header_buf = [0u8; SORTED_COMMIT_V2_HEADER_LEN];
        header.write_to(&mut header_buf);
        file.write_all(&header_buf)?;

        let inner = if options.compress_zstd {
            let mut enc = zstd::stream::write::Encoder::new(file, options.zstd_level)?;
            enc.include_checksum(true)?;
            SpoolWriterInner::Zstd(enc)
        } else {
            SpoolWriterInner::Raw(BufWriter::with_capacity(256 * 1024, file))
        };

        Ok(Self {
            inner,
            path,
            record_count: 0,
            chunk_idx,
            flags,
        })
    }

    #[inline]
    pub fn push(&mut self, record: &RunRecordV2) -> io::Result<()> {
        let mut buf = [0u8; fluree_db_binary_index::format::run_record_v2::SPOOL_V2_WIRE_SIZE];
        record.write_spool_le(&mut buf);
        match &mut self.inner {
            SpoolWriterInner::Raw(w) => w.write_all(&buf)?,
            SpoolWriterInner::Zstd(w) => w.write_all(&buf)?,
        }
        self.record_count += 1;
        Ok(())
    }

    pub fn finish(self) -> io::Result<SpoolFileInfo> {
        let mut file = match self.inner {
            SpoolWriterInner::Raw(mut w) => {
                w.flush()?;
                w.into_inner()
                    .map_err(std::io::IntoInnerError::into_error)?
            }
            SpoolWriterInner::Zstd(w) => w.finish()?,
        };

        file.seek(SeekFrom::Start(0))?;
        let header = SortedCommitV2Header {
            version: SORTED_COMMIT_V2_VERSION,
            flags: self.flags,
            chunk_idx: self.chunk_idx as u32,
            record_count: self.record_count,
        };
        let mut header_buf = [0u8; SORTED_COMMIT_V2_HEADER_LEN];
        header.write_to(&mut header_buf);
        file.write_all(&header_buf)?;
        file.flush()?;

        let byte_len = file.metadata()?.len();
        Ok(SpoolFileInfo {
            path: self.path,
            record_count: self.record_count,
            byte_len,
            chunk_idx: self.chunk_idx,
        })
    }
}

/// Sequential reader for V2-native import sorted commits.
pub struct SortedCommitReaderV2 {
    inner: SpoolReaderInner,
    remaining: u64,
}

impl SortedCommitReaderV2 {
    pub fn open(path: impl AsRef<Path>, record_count: u64) -> io::Result<Self> {
        let mut file = std::fs::File::open(path.as_ref())?;
        let mut magic = [0u8; 4];
        file.read_exact(&mut magic)?;
        file.seek(SeekFrom::Start(0))?;

        if magic != SORTED_COMMIT_V2_MAGIC {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "sorted commit v2: expected magic {SORTED_COMMIT_V2_MAGIC:?}, got {magic:?}"
                ),
            ));
        }

        let mut header_buf = [0u8; SORTED_COMMIT_V2_HEADER_LEN];
        file.read_exact(&mut header_buf)?;
        let header = SortedCommitV2Header::read_from(&header_buf)?;

        if header.record_count != record_count {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "sorted commit v2 header record_count mismatch: header={}, expected={}",
                    header.record_count, record_count
                ),
            ));
        }

        if (header.flags & SPOOL_FLAG_ZSTD) != 0 {
            let dec = zstd::stream::read::Decoder::new(file)?;
            Ok(Self {
                inner: SpoolReaderInner::Zstd(io::BufReader::with_capacity(256 * 1024, dec)),
                remaining: record_count,
            })
        } else {
            let expected_size = (SORTED_COMMIT_V2_HEADER_LEN as u64)
                + record_count
                    * fluree_db_binary_index::format::run_record_v2::SPOOL_V2_WIRE_SIZE as u64;
            let actual_size = std::fs::metadata(path.as_ref())?.len();
            if actual_size < expected_size {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!(
                        "sorted commit v2 file truncated: expected {} bytes (header {} + {} records × {}), got {}",
                        expected_size,
                        SORTED_COMMIT_V2_HEADER_LEN,
                        record_count,
                        fluree_db_binary_index::format::run_record_v2::SPOOL_V2_WIRE_SIZE,
                        actual_size
                    ),
                ));
            }
            Ok(Self {
                inner: SpoolReaderInner::Raw(io::BufReader::with_capacity(256 * 1024, file)),
                remaining: record_count,
            })
        }
    }

    pub fn next_record(&mut self) -> io::Result<Option<RunRecordV2>> {
        if self.remaining == 0 {
            return Ok(None);
        }
        let mut buf = [0u8; fluree_db_binary_index::format::run_record_v2::SPOOL_V2_WIRE_SIZE];
        match &mut self.inner {
            SpoolReaderInner::Raw(r) => r.read_exact(&mut buf)?,
            SpoolReaderInner::Zstd(r) => r.read_exact(&mut buf)?,
        }
        self.remaining -= 1;
        Ok(Some(RunRecordV2::read_spool_le(&buf)))
    }
}

impl Iterator for SortedCommitReaderV2 {
    type Item = io::Result<RunRecordV2>;

    fn next(&mut self) -> Option<Self::Item> {
        match self.next_record() {
            Ok(Some(rec)) => Some(Ok(rec)),
            Ok(None) => None,
            Err(e) => Some(Err(e)),
        }
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        let r = self.remaining as usize;
        (r, Some(r))
    }
}

/// Merge source that streams V2 sorted-commit records, applies global remaps,
/// and exposes the result through the standard V2 merge interface.
///
/// Subject and string remaps are monotone, so remapped records stay in the
/// commit's order. A triple term's handle is not monotone in its ordinal (a
/// term interned by an earlier chunk, or held by the ledger, has the lower
/// handle), so in a chunk with a term table the records that differ only in
/// their term are re-sorted as a group before they are handed out.
pub struct SortedCommitMergeReaderV2<S: SubjectRemap, R: StringRemap> {
    reader: SortedCommitReaderV2,
    subject_remap: S,
    string_remap: R,
    lang_remap: Vec<u16>,
    scope: GraphScope,
    term_ctx: Option<Arc<TermRemapCtx>>,
    current: Option<RunRecordV2>,
    /// Only for a chunk with a term table: a chunk without one holds no
    /// triple-term records, and its records take the plain path.
    regroup: Option<Box<TermRegroup>>,
}

#[derive(Default)]
struct TermRegroup {
    /// The rest of a re-sorted group, in order.
    pending: std::collections::VecDeque<RunRecordV2>,
    /// The remapped record that ended a group.
    lookahead: Option<RunRecordV2>,
    group: Vec<RunRecordV2>,
}

impl<S: SubjectRemap, R: StringRemap> SortedCommitMergeReaderV2<S, R> {
    pub fn open(
        path: impl AsRef<Path>,
        record_count: u64,
        subject_remap: S,
        string_remap: R,
        lang_remap: Vec<u16>,
        scope: GraphScope,
        term_ctx: Option<Arc<TermRemapCtx>>,
    ) -> io::Result<Self> {
        let regroup = term_ctx.as_ref().map(|_| Box::default());
        let mut reader = Self {
            reader: SortedCommitReaderV2::open(path, record_count)?,
            subject_remap,
            string_remap,
            lang_remap,
            scope,
            term_ctx,
            current: None,
            regroup,
        };
        reader.advance_to_next()?;
        Ok(reader)
    }

    #[inline]
    fn advance_to_next(&mut self) -> io::Result<()> {
        if self.regroup.is_some() {
            return self.advance_regrouped();
        }
        self.current = self.next_remapped()?;
        Ok(())
    }

    #[inline(never)]
    fn advance_regrouped(&mut self) -> io::Result<()> {
        let mut regroup = self.regroup.take().expect("a chunk with a term table");
        let result = self.next_regrouped(&mut regroup);
        self.regroup = Some(regroup);
        result
    }

    fn next_regrouped(&mut self, rg: &mut TermRegroup) -> io::Result<()> {
        use fluree_db_binary_index::format::run_record_v2::cmp_v2_g_spot;
        use fluree_db_core::o_type::{DecodeKind, OType};

        if let Some(record) = rg.pending.pop_front() {
            self.current = Some(record);
            return Ok(());
        }
        self.current = match rg.lookahead.take() {
            Some(record) => Some(record),
            None => self.next_remapped()?,
        };
        let Some(first) = self.current else {
            return Ok(());
        };
        if OType::from_u16(first.o_type).decode_kind() != DecodeKind::TripleTermDict {
            return Ok(());
        }
        let same_group = |r: &RunRecordV2| {
            (r.g_id, r.s_id, r.p_id, r.o_type) == (first.g_id, first.s_id, first.p_id, first.o_type)
        };
        rg.group.clear();
        rg.group.push(first);
        loop {
            match self.next_remapped()? {
                Some(record) if same_group(&record) => rg.group.push(record),
                other => {
                    rg.lookahead = other;
                    break;
                }
            }
        }
        if rg.group.len() > 1 {
            // Stable, so a term's ops keep the commit's order. Within the
            // group every merge order compares as this one does.
            rg.group.sort_by(cmp_v2_g_spot);
            rg.pending.extend(rg.group.drain(..));
            self.current = rg.pending.pop_front();
        }
        Ok(())
    }

    /// The next record the scope accepts, remapped.
    #[inline]
    fn next_remapped(&mut self) -> io::Result<Option<RunRecordV2>> {
        while let Some(mut record) = self.reader.next_record()? {
            if !self.scope.accepts(record.g_id) {
                continue;
            }
            let lang_remap = if self.lang_remap.is_empty() {
                None
            } else {
                Some(self.lang_remap.as_slice())
            };
            remap_v2_record(
                &mut record,
                &self.subject_remap,
                &self.string_remap,
                lang_remap,
                self.term_ctx.as_deref(),
            )?;
            return Ok(Some(record));
        }
        Ok(None)
    }
}

impl<S: SubjectRemap, R: StringRemap> crate::run_index::runs::streaming_reader::MergeSource
    for SortedCommitMergeReaderV2<S, R>
{
    fn peek(&self) -> Option<&RunRecordV2> {
        self.current.as_ref()
    }

    #[inline]
    fn advance(&mut self) -> io::Result<()> {
        self.advance_to_next()
    }

    fn is_exhausted(&self) -> bool {
        self.current.is_none()
    }
}

// ============================================================================
// Helpers for multi-chunk run file collection
// ============================================================================

/// Collect all run files for a given sort order across multiple chunk subdirs.
///
/// Expects a directory layout produced by parallel remap threads:
/// ```text
/// base_run_dir/
/// ├── chunk_0/{order}/run_00000.frn, ...
/// ├── chunk_1/{order}/run_00000.frn, ...
/// └── chunk_N/{order}/run_00000.frn, ...
/// ```
///
/// Returns a sorted list of all matching run file paths.
pub fn collect_chunk_run_files(
    base_run_dir: &Path,
    order: fluree_db_binary_index::format::run_record::RunSortOrder,
) -> io::Result<Vec<PathBuf>> {
    let mut all_runs = Vec::new();
    let mut chunk_dirs: Vec<_> = std::fs::read_dir(base_run_dir)?
        .filter_map(std::result::Result::ok)
        .filter(|e| {
            e.file_type().map(|ft| ft.is_dir()).unwrap_or(false)
                && e.file_name().to_string_lossy().starts_with("chunk_")
        })
        .map(|e| e.path())
        .collect();
    chunk_dirs.sort();

    for chunk_dir in chunk_dirs {
        let order_dir = chunk_dir.join(order.dir_name());
        if !order_dir.exists() {
            continue;
        }
        let mut runs = crate::run_index::build::index_build::discover_run_files_v2(&order_dir)?;
        runs.sort();
        all_runs.extend(runs);
    }
    Ok(all_runs)
}

/// Link (symlink/hardlink) all run files for `order` from `chunk_*` subdirs into `flat_dir`.
///
/// This is a **streaming** alternative to [`collect_chunk_run_files`] + linking:
/// it does *not* allocate a global `Vec<PathBuf>` of all run files (which can be
/// enormous on large imports).
///
/// Returns the number of linked run files.
pub fn link_chunk_run_files_to_flat(
    base_run_dir: &Path,
    order: fluree_db_binary_index::format::run_record::RunSortOrder,
    flat_dir: &Path,
) -> io::Result<usize> {
    std::fs::create_dir_all(flat_dir)?;

    let mut chunk_dirs: Vec<_> = std::fs::read_dir(base_run_dir)?
        .filter_map(std::result::Result::ok)
        .filter(|e| {
            e.file_type().map(|ft| ft.is_dir()).unwrap_or(false)
                && e.file_name().to_string_lossy().starts_with("chunk_")
        })
        .map(|e| e.path())
        .collect();
    chunk_dirs.sort();

    let mut next_idx: usize = 0;
    for chunk_dir in chunk_dirs {
        let order_dir = chunk_dir.join(order.dir_name());
        if !order_dir.exists() {
            continue;
        }
        let mut runs = crate::run_index::build::index_build::discover_run_files_v2(&order_dir)?;
        runs.sort();
        for src in runs {
            let dst = flat_dir.join(format!("run_{next_idx:05}.frn"));
            next_idx += 1;
            #[cfg(unix)]
            std::os::unix::fs::symlink(&src, &dst)?;
            #[cfg(not(unix))]
            std::fs::hard_link(&src, &dst)?;
        }
    }

    Ok(next_idx)
}

// ============================================================================
// Spool-to-Run Bypass (Phase A validation)
// ============================================================================

/// Read a spool file and write all records directly to a [`MultiOrderRunWriter`].
///
/// This function validates the mechanical path: spool → reader → run writer.
/// In Phase A, spool IDs are chunk-local so the resulting run files are NOT
/// semantically equivalent to the resolver's output. Phase B adds a remap step
/// (via `remap_and_write_runs`) that converts chunk-local IDs to global IDs
/// before writing, making the output equivalent to the resolver.
///
/// Returns the number of records written.
pub fn spool_to_runs(
    spool_info: &SpoolFileInfo,
    writer: &mut super::run_writer::MultiOrderRunWriter,
    registry: &OTypeRegistry,
) -> io::Result<u64> {
    let reader = SpoolReader::open(&spool_info.path, spool_info.record_count)?;
    let mut count = 0u64;
    for result in reader {
        let record = result?;
        let v2 = RunRecordV2::from_v1(&record, registry);
        writer.push(v2)?;
        count += 1;
    }
    Ok(count)
}

// ============================================================================
// Record remap helper
// ============================================================================

/// Remap chunk-local IDs in a single record to global IDs, in place.
///
/// Applies:
/// - **Subject remap**: `s_id` (chunk-local → global sid64)
/// - **REF_ID remap**: `o_key` for `REF_ID` objects (chunk-local → global sid64)
/// - **String remap**: `o_key` for `LEX_ID`/`JSON_ID` objects (chunk-local → global string ID)
///
/// All other object kinds (inline numerics, booleans, dates, etc.) and fields
/// (p_id, dt, g_id, lang_id) are passed through unchanged — they already have
/// global IDs from shared allocators.
#[inline]
pub fn remap_record<S: SubjectRemap + ?Sized, R: StringRemap + ?Sized>(
    record: &mut RunRecord,
    subject_remap: &S,
    string_remap: &R,
) -> io::Result<()> {
    use fluree_db_core::subject_id::SubjectId;
    use fluree_db_core::value_id::{ObjKey, ObjKind};

    // Remap subject: chunk-local u64 → global sid64
    let local_s = record.s_id.as_u64();
    let global_s = subject_remap.get(local_s as usize)?;
    record.s_id = SubjectId::from_u64(global_s);

    // Remap object if it holds a chunk-local ID
    let o_kind = ObjKind::from_u8(record.o_kind);
    if o_kind == ObjKind::REF_ID {
        // Object reference: chunk-local subject ID → global sid64
        let local_o = record.o_key;
        let global_o = subject_remap.get(local_o as usize)?;
        record.o_key = global_o;
    } else if o_kind == ObjKind::LEX_ID || o_kind == ObjKind::JSON_ID {
        // String literal / JSON: chunk-local string ID → global string ID
        let local_str = ObjKey::from_u64(record.o_key).decode_u32_id();
        let global_str = string_remap.get(local_str as usize)?;
        record.o_key = ObjKey::encode_u32_id(global_str).as_u64();
    }
    // All other o_kind values: inline values with no chunk-local IDs

    Ok(())
}

#[inline]
fn o_type_for_record(record: &RunRecord, registry: &OTypeRegistry) -> u16 {
    registry
        .resolve(
            fluree_db_core::value_id::ObjKind::from_u8(record.o_kind),
            fluree_db_core::DatatypeDictId::from_u16(record.dt),
            record.lang_id,
        )
        .as_u16()
}

#[inline]
fn cmp_run_record_as_v2_g_spot(
    a: &RunRecord,
    b: &RunRecord,
    registry: &OTypeRegistry,
) -> std::cmp::Ordering {
    a.g_id
        .cmp(&b.g_id)
        .then(a.s_id.cmp(&b.s_id))
        .then(a.p_id.cmp(&b.p_id))
        .then(o_type_for_record(a, registry).cmp(&o_type_for_record(b, registry)))
        .then(a.o_key.cmp(&b.o_key))
        .then(a.i.cmp(&b.i))
}

/// Per-chunk context that turns a link record's term ordinal into a global
/// triple-term handle.
///
/// The chunk's term table holds one V2 pseudo-record per reified base edge in
/// sorted-local ids. Resolving an ordinal remaps that entry with the same
/// tables the chunk's records use, then interns the resulting `TermKey` in
/// the build-wide dictionary. Interning is idempotent, so every phase that
/// reads the chunk resolves the same ordinal to the same handle.
pub struct TermRemapCtx {
    terms: Vec<RunRecordV2>,
    builder: Arc<std::sync::Mutex<fluree_db_binary_index::dict::TermDictBuilder>>,
}

impl TermRemapCtx {
    /// Load a chunk's term table.
    pub fn load(
        path: &Path,
        record_count: u64,
        builder: Arc<std::sync::Mutex<fluree_db_binary_index::dict::TermDictBuilder>>,
    ) -> io::Result<Self> {
        let mut terms = Vec::with_capacity(record_count as usize);
        for r in SortedCommitReaderV2::open(path, record_count)? {
            terms.push(r?);
        }
        Ok(Self { terms, builder })
    }

    /// The global handle for the term at `ordinal`.
    pub fn handle_for<S: SubjectRemap + ?Sized, R: StringRemap + ?Sized>(
        &self,
        ordinal: u64,
        subject_remap: &S,
        string_remap: &R,
        lang_remap: Option<&[u16]>,
    ) -> io::Result<u64> {
        let mut term = *self.terms.get(ordinal as usize).ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "term ordinal {ordinal} out of range (table holds {})",
                    self.terms.len()
                ),
            )
        })?;
        remap_term_entry(
            &mut term,
            subject_remap,
            string_remap,
            lang_remap,
            &mut |inner| self.handle_for(inner, subject_remap, string_remap, lang_remap),
        )?;
        let key = term_key_of(&term);
        self.builder
            .lock()
            .map_err(|_| io::Error::other("term dictionary builder lock poisoned"))?
            .get_or_insert(key)
    }
}

/// Translate a term-table entry through a chunk's remaps: its subject, its
/// object, and its language, as [`remap_v2_record`] does a record, except
/// that a lexical term object
/// ([`is_lexical_term_object`](fluree_db_core::triple_term::is_lexical_term_object))
/// is a string id, and an inner term's `o_key`, its ordinal in the same
/// table, goes through `inner`.
pub fn remap_term_entry<S: SubjectRemap + ?Sized, R: StringRemap + ?Sized>(
    term: &mut RunRecordV2,
    subject_remap: &S,
    string_remap: &R,
    lang_remap: Option<&[u16]>,
    inner: &mut dyn FnMut(u64) -> io::Result<u64>,
) -> io::Result<()> {
    use fluree_db_core::o_type::{DecodeKind, OType};
    use fluree_db_core::subject_id::SubjectId;

    term.s_id = SubjectId::from_u64(subject_remap.get(term.s_id.as_u64() as usize)?);
    let o_type = OType::from_u16(term.o_type);
    term.o_key = match o_type.decode_kind() {
        DecodeKind::IriRef => subject_remap.get(term.o_key as usize)?,
        DecodeKind::StringDict => u64::from(string_remap.get(term.o_key as usize)?),
        DecodeKind::TripleTermDict => inner(term.o_key)?,
        _ if fluree_db_core::triple_term::is_lexical_term_object(o_type) => {
            u64::from(string_remap.get(term.o_key as usize)?)
        }
        _ => term.o_key,
    };
    remap_v2_lang(term, lang_remap);
    Ok(())
}

/// The key a translated term-table entry is interned under.
pub fn term_key_of(term: &RunRecordV2) -> fluree_db_core::triple_term::TermKey {
    fluree_db_core::triple_term::TermKey {
        s_id: term.s_id.as_u64(),
        p_id: term.p_id,
        o_type: fluree_db_core::o_type::OType::from_u16(term.o_type),
        o_key: term.o_key,
    }
}

#[inline]
pub fn remap_v2_record<S: SubjectRemap + ?Sized, R: StringRemap + ?Sized>(
    record: &mut RunRecordV2,
    subject_remap: &S,
    string_remap: &R,
    lang_remap: Option<&[u16]>,
    term_ctx: Option<&TermRemapCtx>,
) -> io::Result<()> {
    use fluree_db_core::o_type::{DecodeKind, OType};
    use fluree_db_core::subject_id::SubjectId;

    let global_s = subject_remap.get(record.s_id.as_u64() as usize)?;
    record.s_id = SubjectId::from_u64(global_s);

    let o_type = OType::from_u16(record.o_type);
    match o_type.decode_kind() {
        DecodeKind::IriRef => {
            record.o_key = subject_remap.get(record.o_key as usize)?;
        }
        // Every o_type whose key is a string-dictionary id: strings, and also
        // `rdf:JSON` and `xsd:duration`, which keep their text there. A key
        // left chunk-local reads back as whatever string holds that id in
        // the global dictionary.
        _ if o_type.is_string_keyed() => {
            record.o_key = string_remap.get(record.o_key as usize)? as u64;
        }
        DecodeKind::TripleTermDict => {
            let ctx = term_ctx.ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    "triple-term record in a chunk without a term table",
                )
            })?;
            record.o_key = ctx.handle_for(record.o_key, subject_remap, string_remap, lang_remap)?;
        }
        _ => {}
    }

    remap_v2_lang(record, lang_remap);
    Ok(())
}

/// Translate a record's language tag through `lang_remap`.
#[inline]
fn remap_v2_lang(record: &mut RunRecordV2, lang_remap: Option<&[u16]>) {
    use fluree_db_core::o_type::OType;

    let Some(lang_remap) = lang_remap else {
        return;
    };
    let Some(local_lang_id) = OType::from_u16(record.o_type).lang_id() else {
        return;
    };
    if !lang_remap.is_empty() && local_lang_id != 0 {
        if let Some(&global_lang_id) = lang_remap.get(local_lang_id as usize) {
            record.o_type = OType::lang_string(global_lang_id).as_u16();
        }
    }
}

#[inline]
pub(crate) fn stats_record_for_remapped_run_record(
    record: &RunRecord,
    dt_tags: Option<&[fluree_db_core::value_id::ValueTypeTag]>,
) -> crate::stats::StatsRecord {
    use fluree_db_core::value_id::ValueTypeTag;

    let dt = dt_tags
        .and_then(|t| t.get(record.dt as usize).copied())
        .unwrap_or(ValueTypeTag::UNKNOWN);

    crate::stats::StatsRecord {
        g_id: record.g_id,
        p_id: record.p_id,
        s_id: record.s_id.as_u64(),
        dt,
        o_hash: crate::stats::value_hash(record.o_kind, record.o_key),
        o_kind: record.o_kind,
        o_key: record.o_key,
        t: record.t as i64,
        op: record.op != 0,
        lang_id: record.lang_id,
        integer: None,
        o_type: None,
    }
}

#[allow(clippy::too_many_arguments)]
fn remap_records_to_runs<I, S: SubjectRemap + ?Sized, R: StringRemap + ?Sized>(
    records: I,
    subject_remap: &S,
    string_remap: &R,
    lang_remap: Option<&[u16]>,
    target_g_id: Option<fluree_db_core::GraphId>,
    registry: &OTypeRegistry,
    writer: &mut super::run_writer::MultiOrderRunWriter,
    mut stats_hook: Option<&mut crate::stats::IdStatsHook>,
    dt_tags: Option<&[fluree_db_core::value_id::ValueTypeTag]>,
) -> io::Result<u64>
where
    I: IntoIterator<Item = io::Result<RunRecord>>,
{
    let mut count = 0u64;

    for result in records {
        let mut record = result?;

        // V2 run files do not carry g_id on the wire. The pipeline must be graph-scoped.
        if let Some(target) = target_g_id {
            if record.g_id != target {
                continue;
            }
        }

        remap_record(&mut record, subject_remap, string_remap)?;

        // Optional language tag remap (chunk-local → global)
        if let Some(lang_remap) = lang_remap {
            if !lang_remap.is_empty() && record.lang_id != 0 {
                if let Some(&global_id) = lang_remap.get(record.lang_id as usize) {
                    record.lang_id = global_id;
                }
            }
        }

        // Feed remapped record to stats hook (global IDs are now valid)
        if let Some(ref mut hook) = stats_hook {
            let sr = stats_record_for_remapped_run_record(&record, dt_tags);
            hook.on_record(&sr);
        }

        // Convert V1 → V2 and push
        let v2 = RunRecordV2::from_v1(&record, registry);
        writer.push(v2)?;
        count += 1;
    }

    Ok(count)
}

// ============================================================================
// Remap pass (Phase B)
// ============================================================================

/// Read a spool file, remap chunk-local IDs to global IDs, and write the
/// result to a [`MultiOrderRunWriter`].
///
/// This is the Phase B replacement for [`spool_to_runs`]. It applies:
/// - **Subject remap**: `s_id` (chunk-local → global sid64)
/// - **REF_ID remap**: `o_key` for `REF_ID` objects (chunk-local → global sid64)
/// - **String remap**: `o_key` for `LEX_ID`/`JSON_ID` objects (chunk-local → global string ID)
///
/// All other object kinds (inline numerics, booleans, dates, etc.) and fields
/// (p_id, dt, g_id, lang_id) are passed through unchanged — they already have
/// global IDs from shared allocators.
///
/// If `stats_hook` is provided, each remapped record is also fed to it for
/// HLL NDV estimation and class tracking. The hook should be per-chunk;
/// after all chunks complete, merge hooks via [`IdStatsHook::merge_from`].
///
/// The `dt_tags` table maps datatype dict IDs (the `dt` field) to
/// [`ValueTypeTag`] for stats. When `None`, `ValueTypeTag::UNKNOWN` is used.
///
/// Returns the number of records written.
#[allow(clippy::too_many_arguments)]
pub fn remap_spool_to_runs<S: SubjectRemap + ?Sized, R: StringRemap + ?Sized>(
    spool_info: &SpoolFileInfo,
    subject_remap: &S,
    string_remap: &R,
    registry: &OTypeRegistry,
    writer: &mut super::run_writer::MultiOrderRunWriter,
    stats_hook: Option<&mut crate::stats::IdStatsHook>,
    dt_tags: Option<&[fluree_db_core::value_id::ValueTypeTag]>,
) -> io::Result<u64> {
    let reader = SpoolReader::open(&spool_info.path, spool_info.record_count)?;
    remap_records_to_runs(
        reader,
        subject_remap,
        string_remap,
        None,
        None,
        registry,
        writer,
        stats_hook,
        dt_tags,
    )
}

// ============================================================================
// Remap V2 sorted commits → per-order run files
// ============================================================================

/// Read a V2-native sorted commit file, apply subject+string+language remap,
/// collect HLL stats, and feed remapped records to a [`MultiOrderRunWriter`]
/// for all final index orders.
///
/// This is the bulk-import run-generation step: it reads the same sorted-commit
/// artifacts written after chunk-local vocab alignment, applies the global
/// remaps from dictionary merge, and produces V2 run files for final index build.
///
/// Unlike [`remap_spool_to_runs`], which reads unsorted spool files:
/// - Source is a sorted commit file (SPOT-sorted, 32-byte V2 wire format)
/// - Records have sorted-position chunk-local IDs (not insertion-order)
/// - HLL stats are collected here (with global IDs for accuracy)
/// - Language tag IDs are remapped from chunk-local to global
///
/// `lang_remap` maps chunk-local lang_id → global lang_id. `remap[0] = 0`
/// (sentinel for "no tag"). Empty slice means no remap needed.
///
/// Returns the number of records written.
#[allow(clippy::too_many_arguments)]
pub fn remap_commit_to_runs<S: SubjectRemap + ?Sized, R: StringRemap + ?Sized>(
    commit_path: &std::path::Path,
    record_count: u64,
    subject_remap: &S,
    string_remap: &R,
    lang_remap: &[u16],
    target_g_id: fluree_db_core::GraphId,
    registry: &OTypeRegistry,
    writer: &mut super::run_writer::MultiOrderRunWriter,
    stats_hook: Option<&mut crate::stats::IdStatsHook>,
    dt_tags: Option<&[fluree_db_core::value_id::ValueTypeTag]>,
) -> io::Result<u64> {
    let reader = SpoolReader::open(commit_path, record_count)?;
    remap_records_to_runs(
        reader,
        subject_remap,
        string_remap,
        Some(lang_remap),
        Some(target_g_id),
        registry,
        writer,
        stats_hook,
        dt_tags,
    )
}

#[allow(clippy::too_many_arguments)]
pub fn remap_sorted_commit_v2_to_runs<S: SubjectRemap + ?Sized, R: StringRemap + ?Sized>(
    commit_path: &std::path::Path,
    record_count: u64,
    subject_remap: &S,
    string_remap: &R,
    lang_remap: &[u16],
    scope: &GraphScope,
    term_ctx: Option<&TermRemapCtx>,
    writer: &mut super::run_writer::MultiOrderRunWriter,
    mut stats_hook: Option<&mut crate::stats::IdStatsHook>,
    progress: Option<&std::sync::atomic::AtomicU64>,
) -> io::Result<u64> {
    const PROGRESS_BATCH_SIZE: u64 = 4096;

    let reader = SortedCommitReaderV2::open(commit_path, record_count)?;
    let lang_remap_opt = if lang_remap.is_empty() {
        None
    } else {
        Some(lang_remap)
    };

    let mut count = 0u64;
    let mut progress_batch = 0u64;
    for result in reader {
        let mut record = result?;
        if !scope.accepts(record.g_id) {
            continue;
        }
        remap_v2_record(
            &mut record,
            subject_remap,
            string_remap,
            lang_remap_opt,
            term_ctx,
        )?;
        if let Some(ref mut hook) = stats_hook {
            let stats_record = crate::stats::stats_record_from_v2(&record, 1);
            hook.on_record(&stats_record);
        }
        writer.push(record)?;
        count += 1;
        progress_batch += 1;
        if progress_batch >= PROGRESS_BATCH_SIZE {
            if let Some(counter) = progress {
                counter.fetch_add(progress_batch, std::sync::atomic::Ordering::Relaxed);
            }
            progress_batch = 0;
        }
    }
    if progress_batch > 0 {
        if let Some(counter) = progress {
            counter.fetch_add(progress_batch, std::sync::atomic::Ordering::Relaxed);
        }
    }
    Ok(count)
}

/// Remap a V1 `RunRecord` to `RunRecordV2` with global ID remapping.
///
/// Applies subject/string/language remap on the V1 record, then converts
/// to V2 via `OTypeRegistry`.
#[inline]
pub fn remap_v1_to_v2<S: SubjectRemap + ?Sized, R: StringRemap + ?Sized>(
    v1: &RunRecord,
    registry: &OTypeRegistry,
    subject_remap: &S,
    string_remap: &R,
    lang_remap: Option<&[u16]>,
) -> io::Result<RunRecordV2> {
    let mut remapped_v1 = *v1;
    remap_record(&mut remapped_v1, subject_remap, string_remap)?;

    if let Some(lr) = lang_remap {
        if !lr.is_empty() && remapped_v1.lang_id != 0 {
            if let Some(&global_id) = lr.get(remapped_v1.lang_id as usize) {
                remapped_v1.lang_id = global_id;
            }
        }
    }

    Ok(RunRecordV2::from_v1(&remapped_v1, registry))
}

/// Read a sorted commit file, convert each V1 record to V2 with op sideband,
/// and write to a `MultiOrderRunWriterWithOp`.
///
/// Same as [`remap_commit_to_runs`] but preserves the V1 record's `op`
/// field (1=assert, 0=retract) through to the run file. Used by the rebuild
/// path where retractions must survive into the merge phase.
#[allow(clippy::too_many_arguments)]
pub(crate) fn remap_commit_to_runs_with_op<S: SubjectRemap, R: StringRemap>(
    commit_path: &Path,
    record_count: u64,
    subject_remap: &S,
    string_remap: &R,
    lang_remap: &[u16],
    scope: &crate::run_index::build::graph_scope::GraphScope,
    registry: &OTypeRegistry,
    writer: &mut super::run_writer::MultiOrderRunWriterWithOp,
) -> io::Result<u64> {
    let reader = SpoolReader::open(commit_path, record_count)?;
    let lang_remap_opt = if lang_remap.is_empty() {
        None
    } else {
        Some(lang_remap)
    };

    let mut count = 0u64;
    for result in reader {
        let v1_record = result?;
        if !scope.accepts(v1_record.g_id) {
            continue;
        }
        let op = v1_record.op;
        let v2_record = remap_v1_to_v2(
            &v1_record,
            registry,
            subject_remap,
            string_remap,
            lang_remap_opt,
        )?;
        writer.push(v2_record, op)?;
        count += 1;
    }

    Ok(count)
}

// ============================================================================
// Sorted commit file (Phase A: sort + remap + write)
// ============================================================================

/// Result of sorting, remapping, and writing a sorted commit file.
#[derive(Debug, Clone)]
pub struct SortedCommitInfo {
    /// Path to the sorted commit file.
    pub path: PathBuf,
    /// Number of records in the file.
    pub record_count: u64,
    /// File size on disk (bytes).
    pub byte_len: u64,
    /// Chunk index that produced this sorted commit.
    pub chunk_idx: usize,
    /// Number of unique subjects in this chunk.
    pub subject_count: u64,
    /// Number of unique strings in this chunk.
    pub string_count: u64,
    /// Path to the types-map sidecar (`.types`), if rdf:type extraction was enabled.
    ///
    /// Contains `(g_id: u32, s_sorted_local: u64, class_sorted_local: u64, t: u32, op: u8)`
    /// records (`TYPES_RECORD_BYTES` each) for every `rdf:type` assertion and retraction. Used
    /// after Phase B vocab merge to build the global subject→class table.
    pub types_map_path: Option<PathBuf>,
    /// Duplicate statements collapsed by the within-chunk dedup (step 4b).
    /// `record_count` is the post-dedup count.
    pub duplicates_removed: u64,
    /// Triple-term table `(path, record_count)`: V2 pseudo-records for the
    /// chunk's reified base edges in ordinal order, sorted-local ids. `None`
    /// when the chunk reified nothing.
    pub term_table: Option<(PathBuf, u64)>,
    /// Post-dedup asserts and retracts per graph, ascending by `g_id` — what a
    /// build sizes each graph by to place it in the pool or its own tree.
    pub graph_events: Vec<(
        fluree_db_core::GraphId,
        crate::run_index::build::graph_scope::GraphEvents,
    )>,
}

/// Sort, remap, and write a sorted commit file from buffered parse output.
///
/// 1. Sort subjects by canonical order `(ns_code ASC, suffix ASC)` and write
///    a sorted vocab file with sorted-position IDs.
/// 2. Sort strings by UTF-8 byte-lex order and write a sorted vocab file.
/// 3. Remap all buffered records from insertion-order local IDs to sorted-order
///    IDs using [`remap_record()`].
/// 4. Sort records by the V2-native `(g_id, s, p, o_type, o_key, o_i)` key.
/// 5. Write the sorted records to a V2-native sorted-commit file.
///
/// The resulting file is an intermediate artifact for the import index build.
/// It is NOT the permanent commit — that is the commit-v2 blob
/// written during parse via `StreamingCommitWriter`.
///
/// The sorted vocab files use sorted-position IDs as `local_id`, so the
/// downstream k-way merge produces remap tables mapping
/// `sorted_local_id → global_id`.
///
/// [`cmp_g_spot`]: fluree_db_binary_index::format::run_record::cmp_g_spot
/// Configuration for optional types-map sidecar extraction.
pub struct TypesMapConfig<'a> {
    /// Predicate ID for `rdf:type`.
    pub rdf_type_p_id: u32,
    /// Directory to write the `.types` sidecar file.
    pub output_dir: &'a Path,
}

/// Wire size for a types-map entry: g_id(2) + s_sorted_local(8) + class_sorted_local(8).
pub const TYPES_MAP_ENTRY_SIZE: usize = 18;

#[allow(clippy::too_many_arguments)]
pub fn sort_remap_and_write_sorted_commit(
    mut records: Vec<RunRecord>,
    mut terms: Vec<RunRecord>,
    subjects: crate::run_index::resolve::chunk_dict::ChunkSubjectDict,
    strings: crate::run_index::resolve::chunk_dict::ChunkStringDict,
    subject_vocab_path: &Path,
    string_vocab_path: &Path,
    commit_path: &Path,
    chunk_idx: usize,
    languages: Option<(&rustc_hash::FxHashMap<String, u16>, &Path)>,
    types_map: Option<TypesMapConfig<'_>>,
    otype_registry: &OTypeRegistry,
) -> io::Result<SortedCommitInfo> {
    // A.2 steps 1+2: Sort subjects and strings in parallel, writing vocab
    // files and building insertion→sorted remap tables for each.
    let (subject_remap, subject_count, string_remap, string_count) =
        std::thread::scope(|scope| -> io::Result<(Vec<u64>, u64, Vec<u32>, u64)> {
            // Spawn subject sort on a background thread.
            let subj_handle =
                scope.spawn(|| subjects.sort_and_write_sorted_vocab(subject_vocab_path));

            // Sort strings on the current thread concurrently.
            let (string_remap, string_count) =
                strings.sort_and_write_sorted_vocab(string_vocab_path)?;

            // Wait for subject sort to complete.
            let (subject_remap, subject_count) = subj_handle
                .join()
                .map_err(|_| io::Error::other("subject sort thread panicked"))??;

            Ok((subject_remap, subject_count, string_remap, string_count))
        })?;

    // A.2 step 2b: Reassign chunk-local language IDs (parse order) to the
    // lexical order of the normalized tag, rewriting each record's lang_id,
    // and write the per-chunk vocab in that order. The unified dict built in
    // Phase B is lexical too (`build_lang_remap_from_vocabs`), which makes
    // every local→global lang remap monotone. That monotonicity is what keeps
    // remapped record streams SPOT-sorted through the k-way merges: lang_id
    // is the payload of the langString `o_type`, so a non-monotone remap
    // would reorder equal-tag records mid-stream and break both leaf ordering
    // and adjacent-identity deduplication.
    if let Some((lang_map, lang_vocab_path)) = languages {
        let mut lang_dict = crate::run_index::resolve::global_dict::LanguageTagDict::new();
        if !lang_map.is_empty() {
            let mut entries: Vec<(String, u16)> = lang_map
                .iter()
                .map(|(tag, &id)| (fluree_db_core::normalize_lang_tag(tag).into_owned(), id))
                .collect();
            entries.sort();
            let max_old_id = entries.iter().map(|&(_, id)| id).max().unwrap_or(0);
            let mut old_to_lex = vec![0u16; max_old_id as usize + 1];
            for (tag, old_id) in &entries {
                // Raw tags that normalize identically collapse to one dict id.
                old_to_lex[*old_id as usize] = lang_dict.get_or_insert(Some(tag));
            }
            for record in records.iter_mut().chain(terms.iter_mut()) {
                if record.lang_id != 0 {
                    record.lang_id = old_to_lex[record.lang_id as usize];
                }
            }
        }
        let lang_bytes = super::run_file::serialize_lang_dict(&lang_dict);
        std::fs::write(lang_vocab_path, &lang_bytes)?;
    }

    // A.2 step 3: Remap all records (insertion-order → sorted-order local IDs).
    // Reuses remap_record() — Vec<u64>/Vec<u32> implement SubjectRemap/StringRemap.
    //
    // This loop is hot for large chunks; do a simple 2-way split to utilize
    // an extra core without oversubscribing the whole machine.
    if records.len() >= 200_000 {
        let mid = records.len() / 2;
        let (left, right) = records.split_at_mut(mid);
        std::thread::scope(|scope| -> io::Result<()> {
            let handle = scope.spawn(|| -> io::Result<()> {
                for record in left {
                    remap_record(record, &subject_remap, &string_remap)?;
                }
                Ok(())
            });
            for record in right {
                remap_record(record, &subject_remap, &string_remap)?;
            }
            handle
                .join()
                .map_err(|_| io::Error::other("record remap thread panicked"))??;
            Ok(())
        })?;
    } else {
        for record in &mut records {
            remap_record(record, &subject_remap, &string_remap)?;
        }
    }
    // Term-table entries keep their ordinal order (link records address them
    // by position), so they are remapped but never sorted. A decimal,
    // big-integer or vector object there holds a string id, not an arena
    // handle.
    use fluree_db_core::value_id::{ObjKey, ObjKind};
    for term in &mut terms {
        remap_record(term, &subject_remap, &string_remap)?;
        let kind = ObjKind::from_u8(term.o_kind);
        if kind == ObjKind::NUM_BIG || kind == ObjKind::VECTOR_ID {
            let local = ObjKey::from_u64(term.o_key).decode_u32_id() as usize;
            term.o_key =
                ObjKey::encode_u32_id(StringRemap::get(&string_remap[..], local)?).as_u64();
        }
    }

    // A.2 step 4: Sort records by the V2-native graph-prefixed SPOT key without
    // materializing a second full-size record buffer.
    records.sort_unstable_by(|a, b| cmp_run_record_as_v2_g_spot(a, b, otype_registry));

    // A.2 step 4b: Collapse duplicate statements within the chunk. An RDF
    // graph is a set of triples, but input files can repeat identical lines;
    // the sorted commit feeds the index (the set view), while the commit-v2
    // blob written during parse keeps the raw ops. All records in a chunk
    // carry one commit `t` and imports write only asserts; the guard keeps
    // any record violating that expectation rather than collapsing it.
    let pre_dedup_len = records.len();
    records.dedup_by(|a, b| {
        a.t == b.t
            && a.op == 1
            && b.op == 1
            && cmp_run_record_as_v2_g_spot(a, b, otype_registry) == std::cmp::Ordering::Equal
    });
    let duplicates_removed = (pre_dedup_len - records.len()) as u64;
    if duplicates_removed > 0 {
        tracing::info!(
            chunk_idx,
            duplicates_removed,
            "collapsed duplicate statements in chunk"
        );
    }

    // A.3: Stream the V2-native sorted commit artifact to disk.
    let mut writer = SortedCommitWriterV2::new(commit_path, chunk_idx)?;
    for record in &records {
        writer.push(&RunRecordV2::from_v1(record, otype_registry))?;
    }
    let spool_info = writer.finish()?;

    let term_table = if terms.is_empty() {
        None
    } else {
        let path = commit_path.with_extension("terms");
        let mut tw = SortedCommitWriterV2::new(&path, chunk_idx)?;
        for term in &terms {
            tw.push(&RunRecordV2::from_v1(term, otype_registry))?;
        }
        let info = tw.finish()?;
        Some((info.path, info.record_count))
    };

    // A.3b: Optionally extract rdf:type edges into a tiny sidecar file.
    // Records are already remapped to sorted-local IDs (step A.2), so both
    // s_id and o_key (class) are sorted-position IDs that can be remapped to
    // global sid64 using the Phase B subject remap table.
    let types_map_path = if let Some(tm) = types_map {
        let ref_id = fluree_db_core::value_id::ObjKind::REF_ID.as_u8();
        let path = tm.output_dir.join(format!("chunk_{chunk_idx:05}.types"));
        let file = std::fs::File::create(&path)?;
        let mut bw = BufWriter::new(file);
        let mut count: u64 = 0;
        // Retractions too, each event with its `t`: a rebuild over history
        // nets them, so a type retracted later is not the subject's.
        for record in &records {
            if record.p_id == tm.rdf_type_p_id && record.o_kind == ref_id {
                crate::run_index::build::build_from_commits::write_type_event(&mut bw, record)?;
                count += 1;
            }
        }
        bw.flush()?;
        tracing::debug!(chunk_idx, count, "types-map sidecar written");
        Some(path)
    } else {
        None
    };

    // Records are sorted graph-first, so each graph is one run.
    let graph_events = crate::run_index::build::graph_scope::graph_event_counts(
        records.iter().map(|r| (r.g_id, r.op)),
    );

    Ok(SortedCommitInfo {
        path: spool_info.path,
        record_count: spool_info.record_count,
        byte_len: spool_info.byte_len,
        chunk_idx: spool_info.chunk_idx,
        subject_count,
        string_count,
        types_map_path,
        duplicates_removed,
        term_table,
        graph_events,
    })
}

/// Renumber a sorted commit's chunk-local ids in the order of the global ids
/// they remap to.
///
/// The import's k-way merges remap chunk streams on the fly and need them
/// to stay sorted, which holds only while every local→global remap is
/// monotone. A merge over an existing dictionary breaks that: existing terms
/// keep their ids and new ones are numbered above the watermark. Renumbering
/// each id by the rank of its global id restores it. Rewrites the commit
/// (re-sorted), its term table, its types-map sidecar, and both remap files
/// in place, and
/// returns the commit's info and language remap to use from then on.
pub fn relocalize_sorted_commit(
    info: &SortedCommitInfo,
    subject_remap_path: &Path,
    string_remap_path: &Path,
    lang_remap: &[u16],
) -> io::Result<(SortedCommitInfo, Vec<u16>)> {
    use fluree_db_binary_index::format::run_record_v2::cmp_v2_g_spot;
    use fluree_db_core::o_type::{DecodeKind, OType};

    /// `remap` reordered by value, and each old index's rank in that order.
    fn by_rank<T: Copy + Ord>(remap: &[T]) -> (Vec<T>, Vec<u64>) {
        let mut order: Vec<usize> = (0..remap.len()).collect();
        order.sort_unstable_by_key(|&i| remap[i]);
        let mut rank = vec![0u64; remap.len()];
        for (r, &old) in order.iter().enumerate() {
            rank[old] = r as u64;
        }
        (order.iter().map(|&i| remap[i]).collect(), rank)
    }

    fn read_le<const N: usize>(path: &Path) -> io::Result<Vec<[u8; N]>> {
        let bytes = std::fs::read(path)?;
        Ok(bytes
            .chunks_exact(N)
            .map(|c| c.try_into().expect("chunks_exact yields N bytes"))
            .collect())
    }

    let subject_remap: Vec<u64> = read_le::<8>(subject_remap_path)?
        .into_iter()
        .map(u64::from_le_bytes)
        .collect();
    let string_remap: Vec<u32> = read_le::<4>(string_remap_path)?
        .into_iter()
        .map(u32::from_le_bytes)
        .collect();
    let lang_monotone = lang_remap.get(1..).unwrap_or(&[]).is_sorted();
    if subject_remap.is_sorted() && string_remap.is_sorted() && lang_monotone {
        return Ok((info.clone(), lang_remap.to_vec()));
    }

    let (subjects_by_rank, subject_rank) = by_rank(&subject_remap);
    let (strings_by_rank, string_rank) = by_rank(&string_remap);
    let string_rank: Vec<u32> = string_rank.into_iter().map(|r| r as u32).collect();
    // Index 0 is the "no tag" sentinel on both sides.
    let (langs_by_rank, lang_rank) = by_rank(lang_remap.get(1..).unwrap_or(&[]));
    let lang_rank: Vec<u16> = std::iter::once(0)
        .chain(lang_rank.into_iter().map(|r| r as u16 + 1))
        .collect();
    let new_lang_remap: Vec<u16> = std::iter::once(0).chain(langs_by_rank).collect();

    let mut records: Vec<RunRecordV2> = Vec::with_capacity(info.record_count as usize);
    let keep_ordinal = &mut |ordinal| Ok(ordinal);
    for record in SortedCommitReaderV2::open(&info.path, info.record_count)? {
        let mut record = record?;
        if OType::from_u16(record.o_type).decode_kind() == DecodeKind::TripleTermDict {
            // A link names its term by ordinal, the term's position in the
            // table, which renumbering keeps.
            remap_term_entry(
                &mut record,
                &subject_rank,
                &string_rank,
                Some(lang_rank.as_slice()),
                keep_ordinal,
            )?;
        } else {
            remap_v2_record(
                &mut record,
                &subject_rank,
                &string_rank,
                Some(lang_rank.as_slice()),
                None,
            )?;
        }
        records.push(record);
    }
    records.sort_unstable_by(cmp_v2_g_spot);

    let tmp_path = info.path.with_extension("relocalized");
    let mut writer = SortedCommitWriterV2::new(&tmp_path, info.chunk_idx)?;
    for record in &records {
        writer.push(record)?;
    }
    let written = writer.finish()?;
    std::fs::rename(&tmp_path, &info.path)?;

    // The term table renumbers in place, entry by entry, so every ordinal
    // still names its term.
    if let Some((terms_path, count)) = &info.term_table {
        let tmp_path = terms_path.with_extension("terms-relocalized");
        let mut writer = SortedCommitWriterV2::new(&tmp_path, info.chunk_idx)?;
        for term in SortedCommitReaderV2::open(terms_path, *count)? {
            let mut term = term?;
            remap_term_entry(
                &mut term,
                &subject_rank,
                &string_rank,
                Some(lang_rank.as_slice()),
                keep_ordinal,
            )?;
            writer.push(&term)?;
        }
        writer.finish()?;
        std::fs::rename(&tmp_path, terms_path)?;
    }

    if let Some(types_path) = &info.types_map_path {
        use crate::run_index::build::build_from_commits::TYPES_RECORD_BYTES;
        let mut bytes = std::fs::read(types_path)?;
        // `[g_id: u32][subject: u64][class: u64]`: both ids are subjects.
        for entry in bytes.chunks_exact_mut(TYPES_RECORD_BYTES) {
            for field in [4..12, 12..20] {
                let local = u64::from_le_bytes(entry[field.clone()].try_into().unwrap());
                let rank = subject_rank.get(local as usize)?;
                entry[field].copy_from_slice(&rank.to_le_bytes());
            }
        }
        std::fs::write(types_path, bytes)?;
    }

    let subject_bytes: Vec<u8> = subjects_by_rank
        .iter()
        .flat_map(|v| v.to_le_bytes())
        .collect();
    std::fs::write(subject_remap_path, subject_bytes)?;
    let string_bytes: Vec<u8> = strings_by_rank
        .iter()
        .flat_map(|v| v.to_le_bytes())
        .collect();
    std::fs::write(string_remap_path, string_bytes)?;

    Ok((
        SortedCommitInfo {
            byte_len: written.byte_len,
            ..info.clone()
        },
        new_lang_remap,
    ))
}

// ============================================================================
// Tests
// ============================================================================

#[cfg(test)]
mod tests {
    use super::*;
    use fluree_db_binary_index::format::run_record::LIST_INDEX_NONE;
    use fluree_db_core::o_type_registry::OTypeRegistry;
    use fluree_db_core::subject_id::SubjectId;
    use fluree_db_core::value_id::{ObjKey, ObjKind};
    use fluree_db_core::DatatypeDictId;

    fn make_record(s_id: u64, p_id: u32, o_kind: ObjKind, o_key: u64, t: u32) -> RunRecord {
        RunRecord {
            g_id: 0,
            s_id: SubjectId::from_u64(s_id),
            p_id,
            dt: DatatypeDictId::STRING.as_u16(),
            o_kind: o_kind.as_u8(),
            op: 1,
            o_key,
            t,
            lang_id: 0,
            i: LIST_INDEX_NONE,
        }
    }

    /// Every o_type whose key is a string-dictionary id has it remapped from
    /// chunk-local to global, `rdf:JSON` and `xsd:duration` as well as
    /// strings; an inline value is left as it is.
    #[test]
    fn remap_v2_record_remaps_every_string_keyed_o_type() {
        use fluree_db_core::o_type::OType;
        let subjects: Vec<u64> = vec![40];
        let strings: Vec<u32> = vec![11, 12, 13];
        let remapped = |o_type: OType, o_key: u64| {
            let mut record = RunRecordV2::new(
                0,
                SubjectId::from_u64(0),
                1,
                o_type,
                o_key,
                LIST_INDEX_NONE,
                1,
            );
            remap_v2_record(&mut record, &subjects, &strings, None, None).unwrap();
            (record.s_id.as_u64(), record.o_key)
        };
        for (o_type, local) in [
            (OType::XSD_STRING, 0),
            (OType::RDF_JSON, 1),
            (OType::XSD_DURATION, 2),
        ] {
            assert!(o_type.is_string_keyed(), "{o_type:?}");
            assert_eq!(
                remapped(o_type, local),
                (40, u64::from(strings[local as usize])),
                "{o_type:?}"
            );
        }
        let inline = ObjKey::encode_i64(7).as_u64();
        assert_eq!(remapped(OType::XSD_INTEGER, inline), (40, inline));
    }

    #[test]
    fn test_write_read_round_trip() {
        let dir = std::env::temp_dir().join("fluree_test_spool_rt");
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("test.spool");

        let records = vec![
            make_record(1, 10, ObjKind::LEX_ID, 100, 1),
            make_record(2, 20, ObjKind::NUM_INT, 42, 1),
            make_record(3, 10, ObjKind::REF_ID, 5, 2),
        ];

        // Write
        let mut writer = SpoolWriter::new(&path, 0).unwrap();
        for rec in &records {
            writer.push(rec).unwrap();
        }
        assert_eq!(writer.record_count(), 3);
        let info = writer.finish().unwrap();
        assert_eq!(info.record_count, 3);
        assert_eq!(info.path, path);

        // Read sequentially
        let mut reader = SpoolReader::open(&path, 3).unwrap();
        for expected in &records {
            let actual = reader.next_record().unwrap().unwrap();
            assert_eq!(actual.s_id, expected.s_id);
            assert_eq!(actual.p_id, expected.p_id);
            assert_eq!(actual.o_kind, expected.o_kind);
            assert_eq!(actual.o_key, expected.o_key);
            assert_eq!(actual.t, expected.t);
            assert_eq!(actual.op, expected.op);
            assert_eq!(actual.dt, expected.dt);
            assert_eq!(actual.lang_id, expected.lang_id);
            assert_eq!(actual.i, expected.i);
            assert_eq!(actual.g_id, expected.g_id);
        }
        assert!(reader.next_record().unwrap().is_none());

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_empty_spool() {
        let dir = std::env::temp_dir().join("fluree_test_spool_empty");
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("empty.spool");

        let writer = SpoolWriter::new(&path, 0).unwrap();
        assert_eq!(writer.record_count(), 0);
        let info = writer.finish().unwrap();
        assert_eq!(info.record_count, 0);

        let mut reader = SpoolReader::open(&path, 0).unwrap();
        assert!(reader.next_record().unwrap().is_none());

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_iterator_interface() {
        let dir = std::env::temp_dir().join("fluree_test_spool_iter");
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("iter.spool");

        let records = vec![
            make_record(1, 10, ObjKind::NUM_INT, 100, 1),
            make_record(2, 20, ObjKind::NUM_INT, 200, 2),
        ];

        let mut writer = SpoolWriter::new(&path, 0).unwrap();
        for rec in &records {
            writer.push(rec).unwrap();
        }
        writer.finish().unwrap();

        let reader = SpoolReader::open(&path, 2).unwrap();
        let read_records: Vec<RunRecord> = reader.map(|r| r.unwrap()).collect();
        assert_eq!(read_records.len(), 2);
        assert_eq!(read_records[0].s_id, SubjectId::from_u64(1));
        assert_eq!(read_records[1].s_id, SubjectId::from_u64(2));

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_truncated_spool_detected() {
        let dir = std::env::temp_dir().join("fluree_test_spool_trunc");
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("trunc.spool");

        // Write 1 record (36 bytes)
        let mut writer = SpoolWriter::new(&path, 0).unwrap();
        writer
            .push(&make_record(1, 1, ObjKind::NUM_INT, 1, 1))
            .unwrap();
        writer.finish().unwrap();

        // Try to open claiming 2 records (72 bytes expected)
        let result = SpoolReader::open(&path, 2);
        assert!(result.is_err());
        let err = result.unwrap_err();
        // Versioned spool files include a header with the true record_count.
        // A mismatch is detected early and is considered equivalent to truncation.
        let msg = err.to_string();
        assert!(
            msg.contains("truncated") || msg.contains("record_count mismatch"),
            "unexpected error message: {msg}"
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_all_obj_kinds_round_trip() {
        let dir = std::env::temp_dir().join("fluree_test_spool_kinds");
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("kinds.spool");

        let records = vec![
            make_record(1, 1, ObjKind::REF_ID, 42, 1),
            make_record(1, 2, ObjKind::LEX_ID, 99, 1),
            make_record(1, 3, ObjKind::NUM_INT, ObjKey::encode_i64(-7).as_u64(), 1),
            make_record(
                1,
                4,
                ObjKind::NUM_F64,
                ObjKey::encode_f64(3.125).as_u64(),
                1,
            ),
            make_record(1, 5, ObjKind::BOOL, ObjKey::encode_bool(true).as_u64(), 1),
            make_record(1, 6, ObjKind::GEO_POINT, 0xDEAD_BEEF_CAFE_BABE, 1),
        ];

        let mut writer = SpoolWriter::new(&path, 0).unwrap();
        for rec in &records {
            writer.push(rec).unwrap();
        }
        writer.finish().unwrap();

        let reader = SpoolReader::open(&path, records.len() as u64).unwrap();
        let read: Vec<RunRecord> = reader.map(|r| r.unwrap()).collect();

        for (i, (orig, read)) in records.iter().zip(read.iter()).enumerate() {
            assert_eq!(orig.o_kind, read.o_kind, "o_kind mismatch at record {i}");
            assert_eq!(orig.o_key, read.o_key, "o_key mismatch at record {i}");
        }

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_lang_id_and_list_index_preserved() {
        let dir = std::env::temp_dir().join("fluree_test_spool_meta");
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("meta.spool");

        let rec = RunRecord {
            g_id: 2,
            s_id: SubjectId::from_u64(0x0003_0000_0000_0042),
            p_id: 7,
            dt: 5,
            o_kind: ObjKind::LEX_ID.as_u8(),
            op: 0, // retraction
            o_key: 123,
            t: 999,
            lang_id: 3,
            i: 42,
        };

        let mut writer = SpoolWriter::new(&path, 0).unwrap();
        writer.push(&rec).unwrap();
        writer.finish().unwrap();

        let mut reader = SpoolReader::open(&path, 1).unwrap();
        let read = reader.next_record().unwrap().unwrap();

        assert_eq!(read.g_id, 2);
        assert_eq!(read.s_id, SubjectId::from_u64(0x0003_0000_0000_0042));
        assert_eq!(read.p_id, 7);
        assert_eq!(read.dt, 5);
        assert_eq!(read.o_kind, ObjKind::LEX_ID.as_u8());
        assert_eq!(read.op, 0);
        assert_eq!(read.o_key, 123);
        assert_eq!(read.t, 999);
        assert_eq!(read.lang_id, 3);
        assert_eq!(read.i, 42);

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_collect_chunk_run_files() {
        use fluree_db_binary_index::format::run_record::RunSortOrder;

        let dir = std::env::temp_dir().join("fluree_test_spool_collect");
        let _ = std::fs::remove_dir_all(&dir);

        // Create chunk subdirs with fake run files
        for chunk_idx in 0..3 {
            let spot_dir = dir.join(format!("chunk_{chunk_idx}")).join("spot");
            std::fs::create_dir_all(&spot_dir).unwrap();
            std::fs::write(spot_dir.join("run_00000.frn"), b"fake").unwrap();
            if chunk_idx == 1 {
                std::fs::write(spot_dir.join("run_00001.frn"), b"fake").unwrap();
            }
        }

        let files = collect_chunk_run_files(&dir, RunSortOrder::Spot).unwrap();
        assert_eq!(files.len(), 4); // chunk_0: 1, chunk_1: 2, chunk_2: 1

        // Verify ordering: chunk_0 files first, then chunk_1, then chunk_2
        let names: Vec<String> = files
            .iter()
            .map(|p| {
                let chunk = p.parent().unwrap().parent().unwrap().file_name().unwrap();
                let file = p.file_name().unwrap();
                format!("{}/{}", chunk.to_string_lossy(), file.to_string_lossy())
            })
            .collect();
        assert_eq!(names[0], "chunk_0/run_00000.frn");
        assert_eq!(names[1], "chunk_1/run_00000.frn");
        assert_eq!(names[2], "chunk_1/run_00001.frn");
        assert_eq!(names[3], "chunk_2/run_00000.frn");

        // Non-existent order returns empty
        let psot_files = collect_chunk_run_files(&dir, RunSortOrder::Psot).unwrap();
        assert!(psot_files.is_empty());

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_spool_to_runs() {
        use super::super::run_writer::{MultiOrderConfig, MultiOrderRunWriter};
        use super::spool_to_runs;
        use fluree_db_binary_index::format::run_record::RunSortOrder;
        use fluree_db_core::o_type_registry::OTypeRegistry;

        let dir = std::env::temp_dir().join("fluree_test_spool_to_runs");
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();

        // Write spool file with 5 records
        let spool_path = dir.join("test.spool");
        let records = vec![
            make_record(1, 10, ObjKind::LEX_ID, 100, 1),
            make_record(2, 20, ObjKind::NUM_INT, ObjKey::encode_i64(42).as_u64(), 1),
            make_record(3, 10, ObjKind::REF_ID, 5, 2),
            make_record(4, 30, ObjKind::BOOL, ObjKey::encode_bool(true).as_u64(), 2),
            make_record(5, 10, ObjKind::LEX_ID, 200, 3),
        ];

        let mut spool_writer = SpoolWriter::new(&spool_path, 0).unwrap();
        for rec in &records {
            spool_writer.push(rec).unwrap();
        }
        let spool_info = spool_writer.finish().unwrap();
        assert_eq!(spool_info.record_count, 5);

        // Create a MultiOrderRunWriter targeting a subdirectory
        let run_dir = dir.join("runs");
        std::fs::create_dir_all(&run_dir).unwrap();
        let mo_config = MultiOrderConfig {
            total_budget_bytes: 4 * 1024 * 1024, // 4 MB
            orders: vec![RunSortOrder::Spot],
            base_run_dir: run_dir.clone(),
        };
        let mut writer = MultiOrderRunWriter::new(mo_config).unwrap();
        let registry = OTypeRegistry::builtin_only();

        // Feed spool records into the run writer
        let written = spool_to_runs(&spool_info, &mut writer, &registry).unwrap();
        assert_eq!(written, 5);

        // Finish the writer to flush run files
        let results = writer.finish().unwrap();
        assert_eq!(results.len(), 1); // only SPOT order

        let (order, result) = &results[0];
        assert_eq!(*order, RunSortOrder::Spot);
        assert_eq!(result.total_records, 5);
        assert!(!result.run_files.is_empty());

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_remap_spool_to_runs() {
        use super::super::run_writer::{MultiOrderConfig, MultiOrderRunWriter};
        use super::remap_spool_to_runs;
        use fluree_db_binary_index::format::run_record::RunSortOrder;
        use fluree_db_core::o_type_registry::OTypeRegistry;

        let dir = std::env::temp_dir().join("fluree_test_spool_remap_runs");
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();

        // Write spool file with chunk-local IDs:
        // - s_id 0, 1 (chunk-local subject IDs)
        // - LEX_ID o_key encoded from chunk-local string ID 0
        // - REF_ID o_key = 1 (chunk-local subject ID)
        let spool_path = dir.join("chunk_0.spool");
        let records = vec![
            // Subject 0, predicate 10, object = string 0
            make_record(0, 10, ObjKind::LEX_ID, ObjKey::encode_u32_id(0).as_u64(), 1),
            // Subject 1, predicate 20, object = integer 42 (no remap)
            make_record(1, 20, ObjKind::NUM_INT, ObjKey::encode_i64(42).as_u64(), 1),
            // Subject 0, predicate 30, object = ref to subject 1
            make_record(0, 30, ObjKind::REF_ID, 1, 2),
        ];

        let mut spool_writer = SpoolWriter::new(&spool_path, 0).unwrap();
        for rec in &records {
            spool_writer.push(rec).unwrap();
        }
        let spool_info = spool_writer.finish().unwrap();

        // Remap tables:
        // Subject: local 0 → global sid64 (ns=10, local=42), local 1 → (ns=10, local=99)
        let sid_0 = (10u64 << 48) | 42;
        let sid_1 = (10u64 << 48) | 99;
        let subject_remap = vec![sid_0, sid_1];

        // String: local 0 → global string ID 77
        let string_remap = vec![77u32];

        // Create run writer
        let run_dir = dir.join("runs");
        std::fs::create_dir_all(&run_dir).unwrap();
        let mo_config = MultiOrderConfig {
            total_budget_bytes: 4 * 1024 * 1024,
            orders: vec![RunSortOrder::Spot],
            base_run_dir: run_dir.clone(),
        };
        let mut writer = MultiOrderRunWriter::new(mo_config).unwrap();
        let registry = OTypeRegistry::builtin_only();

        let written = remap_spool_to_runs(
            &spool_info,
            &subject_remap,
            &string_remap,
            &registry,
            &mut writer,
            None, // no stats_hook
            None, // no dt_tags
        )
        .unwrap();
        assert_eq!(written, 3);

        // Flush to get run files
        let results = writer.finish().unwrap();
        assert_eq!(results.len(), 1);
        let (_, result) = &results[0];
        assert_eq!(result.total_records, 3);
        assert!(!result.run_files.is_empty());

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_remap_out_of_bounds() {
        let dir = std::env::temp_dir().join("fluree_test_spool_remap_oob");
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();

        // Write a spool record with s_id = 5 (but remap table only has 2 entries)
        let spool_path = dir.join("chunk_0.spool");
        let mut spool_writer = SpoolWriter::new(&spool_path, 0).unwrap();
        spool_writer
            .push(&make_record(5, 10, ObjKind::NUM_INT, 42, 1))
            .unwrap();
        let spool_info = spool_writer.finish().unwrap();

        let subject_remap = vec![100u64, 200]; // only indices 0, 1
        let string_remap: Vec<u32> = vec![];

        use super::super::run_writer::{MultiOrderConfig, MultiOrderRunWriter};
        use fluree_db_binary_index::format::run_record::RunSortOrder;
        use fluree_db_core::o_type_registry::OTypeRegistry;

        let run_dir = dir.join("runs");
        std::fs::create_dir_all(&run_dir).unwrap();
        let mo_config = MultiOrderConfig {
            total_budget_bytes: 4 * 1024 * 1024,
            orders: vec![RunSortOrder::Spot],
            base_run_dir: run_dir,
        };
        let mut writer = MultiOrderRunWriter::new(mo_config).unwrap();
        let registry = OTypeRegistry::builtin_only();

        let result = remap_spool_to_runs(
            &spool_info,
            &subject_remap,
            &string_remap,
            &registry,
            &mut writer,
            None, // no stats_hook
            None, // no dt_tags
        );
        assert!(result.is_err());
        let err = result.unwrap_err();
        assert!(err.to_string().contains("out of bounds"));

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_remap_with_stats_hook() {
        use super::super::run_writer::{MultiOrderConfig, MultiOrderRunWriter};
        use super::remap_spool_to_runs;
        use fluree_db_binary_index::format::run_record::RunSortOrder;
        use fluree_db_core::o_type_registry::OTypeRegistry;
        use fluree_db_core::value_id::ValueTypeTag;

        let dir = std::env::temp_dir().join("fluree_test_spool_remap_stats");
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();

        // Write spool file with chunk-local IDs
        let spool_path = dir.join("chunk_0.spool");
        let records = vec![
            // Subject 0, predicate 10, string object (local string 0)
            make_record(0, 10, ObjKind::LEX_ID, ObjKey::encode_u32_id(0).as_u64(), 1),
            // Subject 1, predicate 20, integer object (no remap)
            make_record(1, 20, ObjKind::NUM_INT, ObjKey::encode_i64(42).as_u64(), 1),
            // Subject 0, predicate 30, ref to subject 1
            make_record(0, 30, ObjKind::REF_ID, 1, 2),
        ];

        let mut spool_writer = SpoolWriter::new(&spool_path, 0).unwrap();
        for rec in &records {
            spool_writer.push(rec).unwrap();
        }
        let spool_info = spool_writer.finish().unwrap();

        // Remap tables
        let sid_0 = (10u64 << 48) | 42;
        let sid_1 = (10u64 << 48) | 99;
        let subject_remap = vec![sid_0, sid_1];
        let string_remap = vec![77u32];

        // dt_tags table: index 0 → STRING (matches DatatypeDictId::STRING used in make_record)
        let dt_tags = vec![ValueTypeTag::STRING];

        // Create stats hook
        let mut stats_hook = crate::stats::IdStatsHook::new();

        // Create run writer
        let run_dir = dir.join("runs");
        std::fs::create_dir_all(&run_dir).unwrap();
        let mo_config = MultiOrderConfig {
            total_budget_bytes: 4 * 1024 * 1024,
            orders: vec![RunSortOrder::Spot],
            base_run_dir: run_dir,
        };
        let mut writer = MultiOrderRunWriter::new(mo_config).unwrap();
        let registry = OTypeRegistry::builtin_only();

        let written = remap_spool_to_runs(
            &spool_info,
            &subject_remap,
            &string_remap,
            &registry,
            &mut writer,
            Some(&mut stats_hook),
            Some(&dt_tags),
        )
        .unwrap();
        assert_eq!(written, 3);

        // Verify stats hook received records: finalize and check counts
        let (result, _graph_props, _class_counts, _class_props, _ref_targets) =
            stats_hook.finalize_with_aggregate_properties();

        // All 3 records were assertions, so total_flakes == 3
        assert_eq!(result.total_flakes, 3);

        // All records are in graph 0, so we should have exactly 1 graph entry
        assert_eq!(result.graphs.len(), 1);
        assert_eq!(result.graphs[0].g_id, 0);

        // The graph entry should contain 3 properties (p_id 10, 20, 30)
        assert_eq!(result.graphs[0].properties.len(), 3);

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_sort_remap_and_write_sorted_commit() {
        use crate::run_index::resolve::chunk_dict::{ChunkStringDict, ChunkSubjectDict};

        let dir = std::env::temp_dir().join("fluree_test_sorted_commit");
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();

        // Build chunk dicts with known insertion order.
        // Subjects: 0="ns10:Bob", 1="ns5:Alice", 2="ns10:Alice"
        // Canonical sort: (ns5:Alice=1) < (ns10:Alice=2) < (ns10:Bob=0)
        // So insertion→sorted remap: [2, 0, 1]
        let mut subj_dict = ChunkSubjectDict::new();
        let s0 = subj_dict.get_or_insert(10, b"Bob"); // insertion 0 → sorted 2
        let s1 = subj_dict.get_or_insert(5, b"Alice"); // insertion 1 → sorted 0
        let s2 = subj_dict.get_or_insert(10, b"Alice"); // insertion 2 → sorted 1
        assert_eq!(s0, 0);
        assert_eq!(s1, 1);
        assert_eq!(s2, 2);

        // Strings: 0="zebra", 1="apple"
        // Sorted: "apple"(1) < "zebra"(0)
        // insertion→sorted remap: [1, 0]
        let mut str_dict = ChunkStringDict::new();
        let st0 = str_dict.get_or_insert(b"zebra"); // insertion 0 → sorted 1
        let st1 = str_dict.get_or_insert(b"apple"); // insertion 1 → sorted 0
        assert_eq!(st0, 0);
        assert_eq!(st1, 1);

        // Build records with insertion-order local IDs:
        //   rec0: s_id=0 (Bob@ns10), p_id=10, LEX_ID obj=string 0 ("zebra")
        //   rec1: s_id=1 (Alice@ns5), p_id=20, REF_ID obj=subject 2 (Alice@ns10)
        //   rec2: s_id=2 (Alice@ns10), p_id=10, NUM_INT obj=42
        let records = vec![
            make_record(0, 10, ObjKind::LEX_ID, ObjKey::encode_u32_id(0).as_u64(), 1),
            make_record(1, 20, ObjKind::REF_ID, 2, 1),
            make_record(2, 10, ObjKind::NUM_INT, ObjKey::encode_i64(42).as_u64(), 1),
        ];
        let registry = OTypeRegistry::builtin_only();

        let subj_vocab = dir.join("subjects.voc");
        let str_vocab = dir.join("strings.voc");
        let commit_path = dir.join("commit_0.fsv2");

        let info = sort_remap_and_write_sorted_commit(
            records,
            Vec::new(),
            subj_dict,
            str_dict,
            &subj_vocab,
            &str_vocab,
            &commit_path,
            0,
            None,
            None,
            &registry,
        )
        .unwrap();

        assert_eq!(info.record_count, 3);
        assert_eq!(info.subject_count, 3);
        assert_eq!(info.string_count, 2);
        assert_eq!(info.chunk_idx, 0);

        // Read back the sorted commit file.
        let reader = SortedCommitReaderV2::open(&commit_path, 3).unwrap();
        let read: Vec<RunRecordV2> = reader.map(|r| r.unwrap()).collect();
        assert_eq!(read.len(), 3);

        // After remap:
        //   rec0: s_id=2, LEX_ID obj=1  (Bob→sorted 2, "zebra"→sorted 1)
        //   rec1: s_id=0, REF_ID obj=1  (Alice@ns5→sorted 0, Alice@ns10→sorted 1)
        //   rec2: s_id=1, NUM_INT obj=42 (Alice@ns10→sorted 1, obj unchanged)
        //
        // SPOT sort by s_id: rec1(s=0) < rec2(s=1) < rec0(s=2)
        assert_eq!(read[0].s_id, SubjectId::from_u64(0)); // Alice@ns5
        assert_eq!(read[0].p_id, 20);
        assert_eq!(read[0].o_key, 1); // ref to Alice@ns10 (sorted pos 1)

        assert_eq!(read[1].s_id, SubjectId::from_u64(1)); // Alice@ns10
        assert_eq!(read[1].p_id, 10);
        assert_eq!(read[1].o_key, ObjKey::encode_i64(42).as_u64());

        assert_eq!(read[2].s_id, SubjectId::from_u64(2)); // Bob@ns10
        assert_eq!(read[2].p_id, 10);
        assert_eq!(read[2].o_key, 1); // "zebra" → sorted 1

        // Verify SPOT order: records must be sorted by s_id ascending
        assert!(read[0].s_id.as_u64() <= read[1].s_id.as_u64());
        assert!(read[1].s_id.as_u64() <= read[2].s_id.as_u64());

        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A chunk remapped through non-monotone remaps (a merge over an
    /// existing dictionary) streams out of order; relocalized, it streams in
    /// global SPOT order and still remaps to the same records.
    #[test]
    fn relocalized_commit_streams_in_global_order() {
        use crate::run_index::resolve::chunk_dict::{ChunkStringDict, ChunkSubjectDict};
        use fluree_db_binary_index::format::run_record_v2::cmp_v2_g_spot;

        let dir = std::env::temp_dir().join("fluree_test_relocalize_commit");
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();

        let mut subj_dict = ChunkSubjectDict::new();
        let alice = subj_dict.get_or_insert(5, b"Alice");
        let bob = subj_dict.get_or_insert(5, b"Bob");
        let carol = subj_dict.get_or_insert(5, b"Carol");
        let mut str_dict = ChunkStringDict::new();
        let a = u64::from(str_dict.get_or_insert(b"a"));
        let b = u64::from(str_dict.get_or_insert(b"b"));
        let mut lang_map = rustc_hash::FxHashMap::default();
        lang_map.insert("de".to_string(), 1u16);
        lang_map.insert("fr".to_string(), 2u16);

        const RDF_TYPE: u32 = 1;
        let lex = |s: u64, p: u32, str_id: u64, lang_id: u16| {
            let mut r = make_record(s, p, ObjKind::LEX_ID, str_id, 1);
            if lang_id != 0 {
                r.dt = DatatypeDictId::LANG_STRING.as_u16();
                r.lang_id = lang_id;
            }
            r
        };
        let records = vec![
            make_record(alice, 10, ObjKind::REF_ID, carol, 1),
            lex(bob, 10, a, 0),
            lex(carol, 10, b, 0),
            lex(alice, 20, a, 1),
            lex(alice, 20, a, 2),
            make_record(bob, RDF_TYPE, ObjKind::REF_ID, alice, 1),
        ];
        let registry = OTypeRegistry::builtin_only();
        let info = sort_remap_and_write_sorted_commit(
            records,
            Vec::new(),
            subj_dict,
            str_dict,
            &dir.join("subjects.voc"),
            &dir.join("strings.voc"),
            &dir.join("commit_0.fsv2"),
            0,
            Some((&lang_map, &dir.join("languages.voc"))),
            Some(TypesMapConfig {
                rdf_type_p_id: RDF_TYPE,
                output_dir: &dir,
            }),
            &registry,
        )
        .unwrap();

        // Sorted-local ids are Alice, Bob, Carol / "a", "b" / de, fr; the
        // global ids an existing dictionary gave them are in no such order.
        let subject_remap: Vec<u64> = vec![900, 100, 500];
        let string_remap: Vec<u32> = vec![7, 3];
        let lang_remap: Vec<u16> = vec![0, 5, 2];
        let subject_path = dir.join("subjects.rmp");
        let string_path = dir.join("strings.rmp");
        let write_remaps = |subjects: &[u64], strings: &[u32]| {
            let bytes: Vec<u8> = subjects.iter().flat_map(|v| v.to_le_bytes()).collect();
            std::fs::write(&subject_path, bytes).unwrap();
            let bytes: Vec<u8> = strings.iter().flat_map(|v| v.to_le_bytes()).collect();
            std::fs::write(&string_path, bytes).unwrap();
        };
        write_remaps(&subject_remap, &string_remap);

        let globalize = |info: &SortedCommitInfo, lang_remap: &[u16]| -> Vec<RunRecordV2> {
            let s_remap = MmapSubjectRemap::open(&subject_path).unwrap();
            let str_remap = MmapStringRemap::open(&string_path).unwrap();
            SortedCommitReaderV2::open(&info.path, info.record_count)
                .unwrap()
                .map(|r| {
                    let mut r = r.unwrap();
                    remap_v2_record(&mut r, &s_remap, &str_remap, Some(lang_remap), None).unwrap();
                    r
                })
                .collect()
        };
        let mut expected = globalize(&info, &lang_remap);
        assert!(
            !expected.is_sorted_by(|x, y| cmp_v2_g_spot(x, y).is_le()),
            "the fixture must stream out of global order before relocalizing"
        );
        expected.sort_unstable_by(cmp_v2_g_spot);

        let (info, lang_remap) =
            relocalize_sorted_commit(&info, &subject_path, &string_path, &lang_remap).unwrap();

        assert_eq!(lang_remap, vec![0, 2, 5]);
        let streamed = globalize(&info, &lang_remap);
        assert_eq!(streamed, expected);

        // The types-map sidecar names the same edge through the new remap.
        let s_remap = MmapSubjectRemap::open(&subject_path).unwrap();
        let types = std::fs::read(info.types_map_path.as_ref().unwrap()).unwrap();
        let edges: Vec<(u64, u64)> = types
            .chunks_exact(crate::run_index::build::build_from_commits::TYPES_RECORD_BYTES)
            .map(|e| {
                let s = u64::from_le_bytes(e[4..12].try_into().unwrap());
                let c = u64::from_le_bytes(e[12..20].try_into().unwrap());
                (
                    s_remap.get(s as usize).unwrap(),
                    s_remap.get(c as usize).unwrap(),
                )
            })
            .collect();
        assert_eq!(edges, vec![(100, 900)]);

        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A chunk's links still name the same global terms after relocalizing,
    /// nested ones included: the term table renumbers in place, so every
    /// ordinal keeps its entry.
    #[test]
    fn relocalized_term_table_names_the_same_terms() {
        use crate::run_index::resolve::chunk_dict::{ChunkStringDict, ChunkSubjectDict};
        use fluree_db_binary_index::dict::TermDictBuilder;
        use fluree_db_core::triple_term::TermKey;

        let dir = std::env::temp_dir().join("fluree_test_relocalize_terms");
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();

        let mut subj_dict = ChunkSubjectDict::new();
        let alice = subj_dict.get_or_insert(5, b"Alice");
        let bob = subj_dict.get_or_insert(5, b"Bob");
        let carol = subj_dict.get_or_insert(5, b"Carol");
        let r1 = subj_dict.get_or_insert(5, b"r1");
        let r2 = subj_dict.get_or_insert(5, b"r2");
        let mut str_dict = ChunkStringDict::new();
        let a = u64::from(str_dict.get_or_insert(b"a"));
        let b = u64::from(str_dict.get_or_insert(b"b"));

        const REIFIES: u32 = 30;
        // Term 0: `<< Carol p10 Alice >>`; term 1: `<< Bob p11 "b" >>`; term
        // 2: `<< Alice p12 term0 >>`, nested.
        let terms = vec![
            make_record(carol, 10, ObjKind::REF_ID, alice, 0),
            make_record(bob, 11, ObjKind::LEX_ID, b, 0),
            make_record(alice, 12, ObjKind::TRIPLE_TERM, 0, 0),
        ];
        let records = vec![
            make_record(r1, REIFIES, ObjKind::TRIPLE_TERM, 0, 1),
            make_record(r2, REIFIES, ObjKind::TRIPLE_TERM, 1, 1),
            make_record(r2, REIFIES, ObjKind::TRIPLE_TERM, 2, 1),
            make_record(r1, 20, ObjKind::LEX_ID, a, 1),
        ];
        let registry = OTypeRegistry::builtin_only();
        let info = sort_remap_and_write_sorted_commit(
            records,
            terms,
            subj_dict,
            str_dict,
            &dir.join("subjects.voc"),
            &dir.join("strings.voc"),
            &dir.join("commit_0.fsv2"),
            0,
            None,
            None,
            &registry,
        )
        .unwrap();
        assert!(info.term_table.is_some());

        // Sorted-local ids are Alice, Bob, Carol, r1, r2 / "a", "b"; an
        // existing dictionary gave them global ids in no such order.
        let subject_path = dir.join("subjects.rmp");
        let string_path = dir.join("strings.rmp");
        let subjects: Vec<u8> = [900u64, 100, 500, 300, 700]
            .iter()
            .flat_map(|v| v.to_le_bytes())
            .collect();
        std::fs::write(&subject_path, subjects).unwrap();
        let strings: Vec<u8> = [7u32, 3].iter().flat_map(|v| v.to_le_bytes()).collect();
        std::fs::write(&string_path, strings).unwrap();

        // Each link's subject and term, the term's inner terms spelled out.
        let links = |info: &SortedCommitInfo| -> Vec<(u64, Vec<TermKey>)> {
            let s_remap = MmapSubjectRemap::open(&subject_path).unwrap();
            let str_remap = MmapStringRemap::open(&string_path).unwrap();
            let builder = Arc::new(std::sync::Mutex::new(TermDictBuilder::new()));
            let (terms_path, count) = info.term_table.clone().unwrap();
            let ctx = TermRemapCtx::load(&terms_path, count, Arc::clone(&builder)).unwrap();
            let mut handles = Vec::new();
            for record in SortedCommitReaderV2::open(&info.path, info.record_count).unwrap() {
                let mut record = record.unwrap();
                if record.p_id != REIFIES {
                    continue;
                }
                remap_v2_record(&mut record, &s_remap, &str_remap, None, Some(&ctx)).unwrap();
                handles.push((record.s_id.as_u64(), record.o_key));
            }
            let by_handle: std::collections::HashMap<u64, TermKey> = builder
                .lock()
                .unwrap()
                .entries_sorted()
                .into_iter()
                .collect();
            let mut out: Vec<(u64, Vec<TermKey>)> = handles
                .into_iter()
                .map(|(s, mut handle)| {
                    let mut chain = Vec::new();
                    loop {
                        let mut key = by_handle[&handle];
                        let inner = (key.o_type == fluree_db_core::o_type::OType::TRIPLE_TERM)
                            .then_some(key.o_key);
                        if inner.is_some() {
                            key.o_key = 0;
                        }
                        chain.push(key);
                        match inner {
                            Some(next) => handle = next,
                            None => break,
                        }
                    }
                    (s, chain)
                })
                .collect();
            out.sort();
            out
        };
        let before = links(&info);
        assert_eq!(before.len(), 3);
        assert_eq!(before.iter().map(|(_, c)| c.len()).max(), Some(2));

        let (info, _) = relocalize_sorted_commit(&info, &subject_path, &string_path, &[]).unwrap();
        assert_eq!(links(&info), before);

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn sorted_commit_collapses_duplicate_records() {
        use crate::run_index::resolve::chunk_dict::{ChunkStringDict, ChunkSubjectDict};

        let dir = std::env::temp_dir().join("fluree_test_sorted_commit_dedup");
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();

        let mut subj_dict = ChunkSubjectDict::new();
        subj_dict.get_or_insert(5, b"Alice");
        let mut str_dict = ChunkStringDict::new();
        str_dict.get_or_insert(b"hello");

        // The same statement twice (a duplicated input line) plus one distinct.
        let records = vec![
            make_record(0, 10, ObjKind::LEX_ID, ObjKey::encode_u32_id(0).as_u64(), 1),
            make_record(0, 10, ObjKind::LEX_ID, ObjKey::encode_u32_id(0).as_u64(), 1),
            make_record(0, 20, ObjKind::NUM_INT, ObjKey::encode_i64(7).as_u64(), 1),
        ];
        let registry = OTypeRegistry::builtin_only();

        let info = sort_remap_and_write_sorted_commit(
            records,
            Vec::new(),
            subj_dict,
            str_dict,
            &dir.join("subjects.voc"),
            &dir.join("strings.voc"),
            &dir.join("commit_0.fsv2"),
            0,
            None,
            None,
            &registry,
        )
        .unwrap();

        assert_eq!(info.duplicates_removed, 1);
        assert_eq!(info.record_count, 2);
        let reader = SortedCommitReaderV2::open(dir.join("commit_0.fsv2"), 2).unwrap();
        let read: Vec<RunRecordV2> = reader.map(|r| r.unwrap()).collect();
        assert_eq!(read.len(), 2);

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn sorted_commit_lang_ids_reassigned_lexically() {
        use crate::run_index::resolve::chunk_dict::{ChunkStringDict, ChunkSubjectDict};

        let dir = std::env::temp_dir().join("fluree_test_sorted_commit_lang");
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();

        let mut subj_dict = ChunkSubjectDict::new();
        subj_dict.get_or_insert(5, b"Alice");
        subj_dict.get_or_insert(5, b"Bob");
        let mut str_dict = ChunkStringDict::new();
        str_dict.get_or_insert(b"hello");

        // Parse order assigns "fr" before "de"; lexical order is the reverse.
        let mut lang_map = rustc_hash::FxHashMap::default();
        lang_map.insert("fr".to_string(), 1u16);
        lang_map.insert("de".to_string(), 2u16);

        let lang_record = |s_id: u64, lang_id: u16| {
            let mut r = make_record(
                s_id,
                10,
                ObjKind::LEX_ID,
                ObjKey::encode_u32_id(0).as_u64(),
                1,
            );
            r.dt = DatatypeDictId::LANG_STRING.as_u16();
            r.lang_id = lang_id;
            r
        };
        // Same subject/pred/string in both languages: distinct facts that must
        // survive dedup, ordered by the lexical lang ids.
        let records = vec![lang_record(0, 1), lang_record(0, 2)];
        let registry = OTypeRegistry::builtin_only();

        let lang_vocab = dir.join("languages.voc");
        let info = sort_remap_and_write_sorted_commit(
            records,
            Vec::new(),
            subj_dict,
            str_dict,
            &dir.join("subjects.voc"),
            &dir.join("strings.voc"),
            &dir.join("commit_0.fsv2"),
            0,
            Some((&lang_map, &lang_vocab)),
            None,
            &registry,
        )
        .unwrap();

        assert_eq!(info.duplicates_removed, 0);
        assert_eq!(info.record_count, 2);

        // Vocab is written in lexical order: de=1, fr=2.
        let dict = crate::run_index::runs::run_file::deserialize_lang_dict(
            &std::fs::read(&lang_vocab).unwrap(),
        )
        .unwrap();
        assert_eq!(dict.resolve(1), Some("de"));
        assert_eq!(dict.resolve(2), Some("fr"));

        // Records were rewritten to the lexical ids: the de record (now id 1)
        // sorts before the fr record (now id 2) within the same (s, p).
        let reader = SortedCommitReaderV2::open(dir.join("commit_0.fsv2"), 2).unwrap();
        let read: Vec<RunRecordV2> = reader.map(|r| r.unwrap()).collect();
        use fluree_db_core::o_type::OType;
        assert_eq!(read[0].o_type, OType::lang_string(1).as_u16());
        assert_eq!(read[1].o_type, OType::lang_string(2).as_u16());

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_sorted_commit_multi_graph() {
        use crate::run_index::resolve::chunk_dict::{ChunkStringDict, ChunkSubjectDict};

        let dir = std::env::temp_dir().join("fluree_test_sorted_commit_mg");
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();

        let mut subj_dict = ChunkSubjectDict::new();
        subj_dict.get_or_insert(10, b"A"); // insertion 0
        subj_dict.get_or_insert(10, b"B"); // insertion 1

        let str_dict = ChunkStringDict::new(); // no strings

        // Records in two graphs (g_id=1 and g_id=0), unsorted.
        let mut rec0 = make_record(1, 10, ObjKind::NUM_INT, 1, 1);
        rec0.g_id = 1;
        let mut rec1 = make_record(0, 10, ObjKind::NUM_INT, 2, 1);
        rec1.g_id = 0;
        let mut rec2 = make_record(1, 20, ObjKind::NUM_INT, 3, 1);
        rec2.g_id = 0;
        let records = vec![rec0, rec1, rec2];
        let registry = OTypeRegistry::builtin_only();

        let subj_vocab = dir.join("subjects.voc");
        let str_vocab = dir.join("strings.voc");
        let commit_path = dir.join("commit_0.fsv2");

        let info = sort_remap_and_write_sorted_commit(
            records,
            Vec::new(),
            subj_dict,
            str_dict,
            &subj_vocab,
            &str_vocab,
            &commit_path,
            0,
            None,
            None,
            &registry,
        )
        .unwrap();
        assert_eq!(info.record_count, 3);

        // Read back.
        let reader = SortedCommitReaderV2::open(&commit_path, 3).unwrap();
        let read: Vec<RunRecordV2> = reader.map(|r| r.unwrap()).collect();

        // cmp_g_spot sorts by g_id first: g_id=0 records before g_id=1.
        // Subject remap: A(0)→0, B(1)→1 (already canonical order for ns10).
        assert_eq!(read[0].g_id, 0);
        assert_eq!(read[1].g_id, 0);
        assert_eq!(read[2].g_id, 1);

        // Within g_id=0: SPOT sorts by s_id: A(0) < B(1)
        assert!(read[0].s_id.as_u64() <= read[1].s_id.as_u64());

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_remap_commit_to_runs() {
        use super::super::run_writer::{MultiOrderConfig, MultiOrderRunWriter};
        use crate::run_index::resolve::chunk_dict::{ChunkStringDict, ChunkSubjectDict};
        use fluree_db_binary_index::format::run_record::RunSortOrder;
        use fluree_db_core::o_type_registry::OTypeRegistry;

        let dir = std::env::temp_dir().join("fluree_test_remap_commit_runs");
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();

        // Create a sorted commit file: 2 subjects, 1 string
        let mut subj_dict = ChunkSubjectDict::new();
        subj_dict.get_or_insert(10, b"A"); // sorted 0
        subj_dict.get_or_insert(10, b"B"); // sorted 1

        let mut str_dict = ChunkStringDict::new();
        str_dict.get_or_insert(b"hello"); // sorted 0

        let records = vec![
            make_record(0, 10, ObjKind::LEX_ID, ObjKey::encode_u32_id(0).as_u64(), 1),
            make_record(1, 20, ObjKind::REF_ID, 0, 1),
        ];
        let registry = OTypeRegistry::builtin_only();

        let info = sort_remap_and_write_sorted_commit(
            records,
            Vec::new(),
            subj_dict,
            str_dict,
            &dir.join("subj.voc"),
            &dir.join("str.voc"),
            &dir.join("commit_0.fsv2"),
            0,
            None,
            None,
            &registry,
        )
        .unwrap();

        // Global remap: sorted 0 (A) → 1000, sorted 1 (B) → 2000
        let subject_remap = vec![1000u64, 2000];
        // Global string remap: sorted 0 (hello) → 42
        let string_remap = vec![42u32];

        // Create 3-order run writer (PSOT, POST, OPST)
        let run_dir = dir.join("runs");
        std::fs::create_dir_all(&run_dir).unwrap();
        let mo_config = MultiOrderConfig {
            total_budget_bytes: 4 * 1024 * 1024,
            orders: RunSortOrder::secondary_orders().to_vec(),
            base_run_dir: run_dir.clone(),
        };
        let mut writer = MultiOrderRunWriter::new(mo_config).unwrap();
        let mut stats_hook = crate::stats::IdStatsHook::new();

        let written = remap_sorted_commit_v2_to_runs(
            &dir.join("commit_0.fsv2"),
            info.record_count,
            &subject_remap,
            &string_remap,
            &[], // no lang remap
            &GraphScope::One(0),
            None, // no term table
            &mut writer,
            Some(&mut stats_hook),
            None,
        )
        .unwrap();
        assert_eq!(written, 2);

        // Flush and verify run files exist for all 3 orders
        let results = writer.finish().unwrap();
        assert_eq!(results.len(), 3);
        for (order, result) in &results {
            assert_eq!(
                result.total_records, 2,
                "order {order:?} should have 2 records"
            );
        }

        // Verify stats hook received records
        let (result, _, _, _, _) = stats_hook.finalize_with_aggregate_properties();
        assert_eq!(result.total_flakes, 2);

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn v1_spool_merge_adapter_peek_advance_op() {
        use crate::run_index::runs::streaming_reader::MergeSource;
        use fluree_db_core::o_type_registry::OTypeRegistry;
        use fluree_db_core::subject_id::SubjectId;
        use fluree_db_core::value_id::{ObjKey, ObjKind};

        let dir = tempfile::tempdir().unwrap();
        let fsc_path = dir.path().join("test.fsc");

        // Write two V1 records: an assert and a retract.
        let r1 = RunRecord::new(
            0,
            SubjectId(100),
            5,
            ObjKind::NUM_INT,
            ObjKey::encode_i64(42),
            1,
            true,
            3,
            0,
            None,
        );
        let r2 = RunRecord::new(
            0,
            SubjectId(200),
            5,
            ObjKind::NUM_INT,
            ObjKey::encode_i64(99),
            2,
            false,
            3,
            0,
            None,
        );

        let mut writer = SpoolWriter::new(&fsc_path, 0).unwrap();
        writer.push(&r1).unwrap();
        writer.push(&r2).unwrap();
        let info = writer.finish().unwrap();
        assert_eq!(info.record_count, 2);

        let registry = std::sync::Arc::new(OTypeRegistry::builtin_only());
        let mut adapter = V1SpoolMergeAdapter::open(&fsc_path, 2, registry).unwrap();

        // First record: assert
        assert!(!adapter.is_exhausted());
        let peeked = adapter.peek().unwrap();
        assert_eq!(peeked.s_id, SubjectId(100));
        assert_eq!(peeked.p_id, 5);
        assert_eq!(adapter.peek_op(), 1); // assert

        // Advance to second record: retract
        adapter.advance().unwrap();
        assert!(!adapter.is_exhausted());
        let peeked = adapter.peek().unwrap();
        assert_eq!(peeked.s_id, SubjectId(200));
        assert_eq!(adapter.peek_op(), 0); // retract

        // Advance past end
        adapter.advance().unwrap();
        assert!(adapter.is_exhausted());
        assert!(adapter.peek().is_none());
    }

    #[test]
    fn v1_spool_merge_adapter_empty_file() {
        use crate::run_index::runs::streaming_reader::MergeSource;
        use fluree_db_core::o_type_registry::OTypeRegistry;

        let dir = tempfile::tempdir().unwrap();
        let fsc_path = dir.path().join("empty.fsc");

        let writer = SpoolWriter::new(&fsc_path, 0).unwrap();
        writer.finish().unwrap();

        let registry = std::sync::Arc::new(OTypeRegistry::builtin_only());
        let adapter = V1SpoolMergeAdapter::open(&fsc_path, 0, registry).unwrap();
        assert!(adapter.is_exhausted());
        assert!(adapter.peek().is_none());
    }

    #[test]
    fn v1_spool_merge_adapter_v1_to_v2_conversion() {
        use crate::run_index::runs::streaming_reader::MergeSource;
        use fluree_db_core::o_type::OType;
        use fluree_db_core::o_type_registry::OTypeRegistry;
        use fluree_db_core::subject_id::SubjectId;
        use fluree_db_core::value_id::{ObjKey, ObjKind};

        let dir = tempfile::tempdir().unwrap();
        let fsc_path = dir.path().join("conv.fsc");

        // Write a REF_ID record — should convert to OType::IRI_REF in V2.
        let rec = RunRecord::new(
            0,
            SubjectId(300),
            10,
            ObjKind::REF_ID,
            ObjKey::from_u64(500),
            1,
            true,
            0,
            0,
            None,
        );

        let mut writer = SpoolWriter::new(&fsc_path, 0).unwrap();
        writer.push(&rec).unwrap();
        writer.finish().unwrap();

        let registry = std::sync::Arc::new(OTypeRegistry::builtin_only());
        let adapter = V1SpoolMergeAdapter::open(&fsc_path, 1, registry).unwrap();

        let v2 = adapter.peek().unwrap();
        assert_eq!(v2.s_id, SubjectId(300));
        assert_eq!(v2.o_key, 500);
        assert_eq!(OType::from_u16(v2.o_type), OType::IRI_REF);
    }
}
