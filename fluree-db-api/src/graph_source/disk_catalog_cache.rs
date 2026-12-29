//! On-disk, content-addressed catalog cache (PR-8 slice 2).
//!
//! Persists the SECRET-FREE, IMMUTABLE catalog layers across process restarts:
//! parsed [`TableMetadata`], the manifest-derived scan file list
//! ([`CachedScanFiles`]), and the `COUNT(*)` manifest stats — all keyed by the
//! metadata's [`MetadataKey`], which identifies the metadata file's CONTENT: its
//! location when a catalog wrote it under a unique name
//! (`<version>-<uuid>.metadata.json`, so a table commit yields a NEW location =
//! a NEW key = a clean miss, no TTL or invalidation logic needed), else the
//! location and a digest of the bytes read there (a path-based table's
//! `v1.metadata.json` names a new table's content once the table is written
//! again at its location; see `content_key`). **No credentials or tokens are
//! persisted:** a cold process still issues one `loadTable` GET for fresh vended
//! credentials — this only removes the metadata + manifest S3 round-trips that
//! follow it.
//!
//! Stored in a **dedicated directory**, a sibling of the binary-index / Parquet
//! [`fluree_db_iceberg::DiskArtifactCache`] (never inside it), so the cold
//! benchmark protocol can clear the data artifact cache while KEEPING catalog
//! persistence — that "cold-data / warm-catalog" state is slice 2's DoD gate.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use fluree_db_iceberg::metadata::TableMetadata;
use fluree_db_iceberg::{DataFile, StorageScope};
use serde::{Deserialize, Serialize};

use super::cache::CachedScanFiles;
use super::content_key::{MetadataKey, SnapshotFilesKey};

/// Master switch (defaults on). `0`/`false`/`off`/`no` disables all disk-catalog
/// read/write, restoring the "every cold process re-reads metadata + manifests
/// from S3" behavior. Read once, cached for the process.
pub(crate) fn disk_catalog_cache_enabled() -> bool {
    use std::sync::OnceLock;
    static ENABLED: OnceLock<bool> = OnceLock::new();
    *ENABLED.get_or_init(
        || match std::env::var("FLUREE_ICEBERG_CATALOG_DISK_CACHE") {
            Ok(v) => !matches!(
                v.trim().to_ascii_lowercase().as_str(),
                "0" | "false" | "off" | "no"
            ),
            Err(_) => true,
        },
    )
}

/// Own switch for the loadTable `metadata_location` POINTER cache (default on),
/// gated ADDITIONALLY by the master [`disk_catalog_cache_enabled`] and a positive
/// TTL. Off restores "every cold process issues a loadTable GET for the pointer".
/// `FLUREE_ICEBERG_LOADTABLE_PTR_CACHE`. Read once, cached for the process.
pub(crate) fn loadtable_ptr_cache_enabled() -> bool {
    use std::sync::OnceLock;
    static ENABLED: OnceLock<bool> = OnceLock::new();
    *ENABLED.get_or_init(
        || match std::env::var("FLUREE_ICEBERG_LOADTABLE_PTR_CACHE") {
            Ok(v) => !matches!(
                v.trim().to_ascii_lowercase().as_str(),
                "0" | "false" | "off" | "no"
            ),
            Err(_) => true,
        },
    )
}

/// TTL (seconds) for the persisted `lt_key → metadata_location` pointer. Unlike
/// the content-addressed entries (whose key IS the immutable snapshot, so they can
/// never go stale), the pointer CAN go stale — a table commit moves it — so it
/// carries a freshness bound: **the max cross-process snapshot staleness for a
/// latest-snapshot REST read.** The same tradeoff class the 60s in-memory
/// cross-query cache already accepts, extended deliberately and consistent with
/// the disk-cache-is-steady-state ruling. Default 300s; **`0` disables pointer
/// persistence entirely.** `FLUREE_ICEBERG_LOADTABLE_PTR_TTL_SECS`. Read once.
pub(crate) fn loadtable_ptr_ttl_secs() -> u64 {
    use std::sync::OnceLock;
    static TTL: OnceLock<u64> = OnceLock::new();
    *TTL.get_or_init(|| {
        std::env::var("FLUREE_ICEBERG_LOADTABLE_PTR_TTL_SECS")
            .ok()
            .and_then(|v| v.trim().parse::<u64>().ok())
            .unwrap_or(300)
    })
}

/// Wall-clock milliseconds since the Unix epoch (saturating; a pre-epoch clock
/// reads 0, which only makes a pointer look older = a conservative miss).
fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

/// The dedicated catalog-cache directory sibling to the Parquet/binary artifact
/// dir `artifact_dir`: same parent, name suffixed `-catalog`. A sibling (not a
/// child) so clearing the artifact dir — the cold protocol's data clear — leaves
/// catalog persistence intact.
pub(crate) fn catalog_cache_dir(artifact_dir: &Path) -> PathBuf {
    let name = artifact_dir
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("fluree_cache");
    let mut dir = artifact_dir.to_path_buf();
    dir.set_file_name(format!("{name}-catalog"));
    dir
}

/// Delete the oldest entries (by mtime) until `dir` is under [`MAX_CACHE_BYTES`].
/// Best-effort: any stat/remove failure is ignored. Called once per process from
/// [`DiskCatalogCache::for_dir`].
fn prune_dir(dir: &Path) {
    let Ok(read_dir) = std::fs::read_dir(dir) else {
        return;
    };
    let mut entries: Vec<(PathBuf, u64, std::time::SystemTime)> = Vec::new();
    let mut total: u64 = 0;
    for entry in read_dir.flatten() {
        let Ok(meta) = entry.metadata() else {
            continue;
        };
        if !meta.is_file() {
            continue;
        }
        let mtime = meta.modified().unwrap_or(std::time::SystemTime::UNIX_EPOCH);
        total += meta.len();
        entries.push((entry.path(), meta.len(), mtime));
    }
    if total <= MAX_CACHE_BYTES {
        return;
    }
    entries.sort_by_key(|(_, _, mtime)| *mtime); // oldest first
    for (path, size, _) in entries {
        if total <= MAX_CACHE_BYTES {
            break;
        }
        if std::fs::remove_file(&path).is_ok() {
            total = total.saturating_sub(size);
        }
    }
}

/// On-disk form of [`CachedScanFiles`] — a plain `Vec` (serde's `rc` feature is
/// off, so `Arc` can't derive `Serialize`; the loader re-wraps in `Arc`).
///
/// `estimated_row_count`, `files_selected` and `files_pruned` describe the
/// unfiltered list (its row total, its length, 0). Scans recompute their own
/// counters from the list, so they are written for the format's sake and not
/// read back.
#[derive(Serialize, Deserialize)]
struct PersistedScanFiles {
    data_files: Vec<DataFile>,
    estimated_row_count: i64,
    files_selected: usize,
    files_pruned: usize,
    /// Whether the source snapshot carried merge-on-read delete files (only ever
    /// `true` when the fail-closed guard was overridden at plan time). Added in
    /// `CACHE_FORMAT_VERSION` 3; a v2 entry (pre-guard) lacks it and is a clean
    /// miss under the version check, so it is recomputed through the guard rather
    /// than served silently (audit F-AUD-1, cache-arm follow-up).
    has_delete_manifests: bool,
}

/// [`PersistedScanFiles`] as written: the same fields, serialized from a
/// borrowed list rather than a copy of it.
#[derive(Serialize)]
struct PersistedScanFilesRef<'a> {
    data_files: &'a [DataFile],
    estimated_row_count: i64,
    files_selected: usize,
    files_pruned: usize,
    has_delete_manifests: bool,
}

/// On-disk form of the `COUNT(*)` manifest read
/// (`send_read_snapshot_data_files`): the live data files (carrying
/// `record_count`) and whether the snapshot has merge-on-read delete manifests.
#[derive(Serialize, Deserialize)]
struct PersistedCountStats {
    data_files: Vec<DataFile>,
    has_delete_manifests: bool,
}

/// On-disk form of the loadTable `metadata_location` POINTER, keyed by `lt_key`
/// (graph source + namespace + table) rather than the content-addressed
/// `metadata_location` — because the pointer's whole job is to RESOLVE that
/// location without a REST GET. **CREDENTIAL-FREE by construction:** the only S3
/// path here is the immutable, non-secret `metadata_location`; no vended
/// credential, OAuth token, or catalog config is a field, so none can be
/// persisted (the AJ hard constraint, enforced structurally + asserted by
/// `pointer_persists_no_credential_bytes`).
#[derive(Serialize, Deserialize)]
struct PersistedMetadataPointer {
    /// The `metadata_location` (an `s3://…` path).
    metadata_location: String,
    /// What identified the content read at `metadata_location` when the
    /// pointer was written ([`MetadataKey::content`]): absent for a unique
    /// name, so such a pointer is written exactly as before. A pointer to a
    /// reused name without it identifies nothing and is a miss.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    content: Option<String>,
    /// The current snapshot's `timestamp_ms` at cache time — the `as_of_t` rider
    /// compares a time-travel request against this (see [`pointer_is_usable`]).
    snapshot_ms: i64,
    /// Wall-clock ms when cached — the TTL freshness bound is measured from here.
    cached_at_ms: u64,
}

/// Whether a persisted pointer may be served for a request, given the current
/// time, the TTL, and an optional minimum-snapshot bound. Pure (no I/O, no env,
/// no clock) so the TTL + `as_of_t`-rider logic is unit-testable without racing
/// the process-wide env/clock. A pointer is usable iff BOTH hold:
/// - **fresh**: `now_ms - cached_at_ms ≤ ttl_ms` (bounded staleness); and
/// - **rider**: `min_snapshot_ms` is `None` (a latest-snapshot read) OR the cached
///   snapshot is at-or-after it (`snapshot_ms ≥ min`). A time-travel query asking
///   for a snapshot NEWER than the cached one is NOT served — it must force a
///   fresh GET, so bounded staleness can never answer from an older snapshot than
///   requested (the lead's non-negotiable correctness rider).
fn pointer_is_usable(
    p: &PersistedMetadataPointer,
    now_ms: u64,
    ttl_ms: u64,
    min_snapshot_ms: Option<i64>,
) -> bool {
    let fresh = now_ms.saturating_sub(p.cached_at_ms) <= ttl_ms;
    let rider_ok = min_snapshot_ms.is_none_or(|min| p.snapshot_ms >= min);
    fresh && rider_ok
}

/// On-disk value-schema version. Content-addressing the KEY (by
/// `metadata_location`) guarantees a stale table never returns old data, but it
/// does NOT protect against the VALUE layout changing across releases: a future
/// field added to [`DataFile`] (or these persisted structs) could silently
/// misread an old entry (a defaulted field) instead of refetching. **BUMP THIS
/// whenever any persisted payload type changes** — an entry whose stored version
/// differs is dropped and refetched (see [`DiskCatalogCache::read`]).
///
/// **v2** = the payload change that added the verified [`Envelope::key`] field.
/// The filename RE-KEY that landed alongside it (a spec-defined [`stable_key_hash`]
/// replacing `std`'s `DefaultHasher`, plus a scope segment) is ORTHOGONAL
/// to this version and deliberately did NOT bump it: it changes file NAMES, not the
/// stored layout, so a re-keyed process simply never opens a pre-existing file. Old
/// entries are harmless ORPHANS, evicted oldest-first by the [`MAX_CACHE_BYTES`]
/// mtime prune, exactly as a superseded `metadata_location`'s entries already are (a
/// table commit orphans its old key the same way — no new leak class). Bump this
/// only for a PAYLOAD change; a re-key needs no bump.
///
/// **v3** = [`PersistedScanFiles`] gained `has_delete_manifests` for the
/// merge-on-read fail-closed guard (audit F-AUD-1). A v2 `scanfiles` entry was
/// written BEFORE the guard existed, so it could describe a delete-bearing
/// snapshot; the version bump makes every v2 entry a clean miss so it is
/// recomputed THROUGH the guard rather than served silently by a cache-hit arm.
const CACHE_FORMAT_VERSION: u32 = 3;

/// Versioned on-disk envelope. The version is checked before the payload is
/// trusted; a mismatch (or any deserialize failure) is a miss, never an error.
#[derive(Serialize, Deserialize)]
struct Envelope<T> {
    format_version: u32,
    /// The FULL cache key (an `s3://…` metadata_location, or an `lt_key`). The
    /// filename stem is only a 64-bit hash of the key (see [`stable_key_hash`]), so
    /// two distinct keys can collide onto one path; verifying the stored key on read
    /// turns a collision into a clean miss instead of silently serving another
    /// entry's payload — a wrong *table*'s metadata for the pointer entry
    /// (#1491/#1503 review). Hash quality is then irrelevant to CORRECTNESS — which
    /// is why [`stable_key_hash`] exists for a different reason (cross-toolchain
    /// filename STABILITY, which this check cannot provide: a hash whose algorithm
    /// changed re-names every file, so nothing is ever misread — it is silently all
    /// missed).
    key: String,
    payload: T,
}

/// Total-size cap for the catalog cache dir. Metadata entries are small, but a
/// ~7,670-file table's `scan_files` entry is non-trivial, so an unbounded dir in
/// `~/.fluree` would eventually be a support ticket. Pruned oldest-first at
/// process startup (see [`DiskCatalogCache::for_dir`]).
const MAX_CACHE_BYTES: u64 = 512 * 1024 * 1024;

/// Stable 64-bit hash of a cache key, used to build the on-disk filename stem.
///
/// **Cross-toolchain stability is load-bearing.** The returned value IS the
/// filename, so the same input must hash to the same value on every platform and
/// every Rust release, forever. `std`'s `DefaultHasher` does NOT guarantee this —
/// its algorithm may change between compiler releases — so keying on it means a
/// routine toolchain bump would silently re-name (and thus re-key) the ENTIRE
/// cache dir: a one-time full miss that [`CACHE_FORMAT_VERSION`] cannot detect
/// (nothing is misread; the new names simply never collide with the old files).
/// xxHash-64 is a published, spec-defined algorithm with fixed output, already a
/// dependency of this crate (`xxhash-rust`, `xxh64` feature enabled at the
/// workspace root). The `stable_key_hash_is_pinned` golden test pins a known
/// input→output pair so any accidental algorithm/seed drift fails loudly in CI.
fn stable_key_hash(key: &str) -> u64 {
    // Seed 0 is part of the on-disk contract; changing it re-keys every entry.
    xxhash_rust::xxh64::xxh64(key.as_bytes(), 0)
}

// Cache scope: every entry filename carries a scope segment, and every
// storage-read layer's key is qualified by the source's [`StorageScope`] (the
// identity the cached object was read under; see `graph_source::storage`).
// The shared scope (the host's ambient AWS chain, no endpoint override, the
// default identity context) keeps the literal segment `shared` and the bare
// key, so entries written before scopes existed are still found.
//
// It is never the vended credential itself: vended credentials rotate on every
// `loadTable`, so keying on them would give a 0% hit rate. A vended read is
// scoped by the catalog (URI, warehouse, the stored auth's fingerprint) instead.
//
// Per-layer verdict:
// - `scanfiles` / `countstats` — storage-gated (manifests are objects behind the
//   storage identity): scoped.
// - `metadata` — catalog-gated for a catalog that returns it inline, but read
//   from storage on every other path (Direct, Glue, S3 Tables, a REST catalog
//   that omits it): scoped.
// - `pointer` — catalog-gated and already per graph source: its key is the
//   source's `lt_key` and config fingerprint. It holds only a location the
//   catalog returned, every read of which goes through the scoped layers. Kept
//   under the shared scope.

/// Content-addressed on-disk catalog cache. A pure optimization: any I/O, parse,
/// or version failure degrades to a miss (the caller reads from S3), never an
/// error.
pub(crate) struct DiskCatalogCache {
    dir: PathBuf,
    enabled: bool,
}

impl DiskCatalogCache {
    /// Open (creating if needed) a catalog cache rooted at `dir`. If the switch is
    /// off or the dir can't be created, returns a disabled cache whose every op is
    /// a no-op miss. Prunes the dir to [`MAX_CACHE_BYTES`] ONCE per process (the
    /// first call), oldest-first — this is called per-query, but the prune runs
    /// only at startup.
    pub(crate) fn for_dir(dir: &Path) -> Self {
        let enabled = disk_catalog_cache_enabled() && std::fs::create_dir_all(dir).is_ok();
        if enabled {
            use std::sync::OnceLock;
            static PRUNED: OnceLock<()> = OnceLock::new();
            PRUNED.get_or_init(|| prune_dir(dir));
        }
        Self {
            dir: dir.to_path_buf(),
            enabled,
        }
    }

    /// File path for `key`'s `suffix` entry, under `scope`.
    ///
    /// `key` spans TWO DISJOINT key spaces, separated only by `suffix`: an `s3://…`
    /// `metadata_location` (the `metadata` / `scanfiles` / `countstats` layers) or an
    /// `lt_key` (the `pointer` layer). Hash it — STABLY, see [`stable_key_hash`] — to
    /// a filesystem-safe, fixed-length stem; [`Envelope::key`] stores the full key so
    /// a stem collision (within or across those spaces) is a clean miss rather than a
    /// wrong-payload read. `key` is qualified by `scope` (the bare key in the
    /// shared scope), and the middle segment names the scope, so one identity's
    /// entry is never another's. Shape: `{hash:016x}.{scope}.{suffix}.json`.
    fn path(&self, scope: &StorageScope, key: &str, suffix: &str) -> PathBuf {
        let hash = stable_key_hash(&scope.qualify(key));
        self.dir.join(format!(
            "{hash:016x}.{}.{suffix}.json",
            scope.file_segment()
        ))
    }

    /// Read + version-check an entry. A deserialize failure (corrupt, truncated by
    /// a crash mid-write, or an old value layout) OR a version mismatch is a miss;
    /// a stale-version file is deleted so it stops occupying the cap.
    fn read<T: for<'de> Deserialize<'de>>(
        &self,
        scope: &StorageScope,
        key: &str,
        suffix: &str,
    ) -> Option<T> {
        let path = self.path(scope, key, suffix);
        let bytes = std::fs::read(&path).ok()?;
        let env: Envelope<T> = match serde_json::from_slice(&bytes) {
            Ok(e) => e,
            Err(_) => {
                let _ = std::fs::remove_file(&path);
                return None;
            }
        };
        if env.format_version != CACHE_FORMAT_VERSION {
            let _ = std::fs::remove_file(&path);
            return None;
        }
        // Hash-collision guard: the filename is only a 64-bit hash of `key`, so a
        // colliding entry deserializes but carries a DIFFERENT key. Verify it and
        // treat a mismatch as a miss (do NOT delete — the entry is valid for its
        // own key, which a future read under that key will want).
        if env.key != scope.qualify(key) {
            return None;
        }
        Some(env.payload)
    }

    /// Write an entry via temp-file + atomic rename, so a crash mid-write can't
    /// leave a torn file a later read would trust (a torn temp is just orphaned,
    /// and counted and pruned like any other file by [`prune_dir`]).
    /// Best-effort: any failure just means a future miss.
    ///
    /// The temp name is unique to this write (process id plus a process-wide
    /// counter), in the entry's own directory so the rename stays atomic. Two
    /// writers of one key (two queries missing one snapshot at once, in one
    /// process or two) sharing a temp file could truncate or overwrite the
    /// file the other had just renamed into place, and a reader could then see
    /// it partly written, or one writer's bytes under the other's tail; with a
    /// temp file each, every rename installs one writer's complete bytes.
    fn write<T: Serialize>(&self, scope: &StorageScope, key: &str, suffix: &str, value: &T) {
        let path = self.path(scope, key, suffix);
        let env = Envelope {
            format_version: CACHE_FORMAT_VERSION,
            key: scope.qualify(key).into_owned(),
            payload: value,
        };
        let Ok(bytes) = serde_json::to_vec(&env) else {
            return;
        };
        static WRITE_SEQ: AtomicU64 = AtomicU64::new(0);
        let tmp = path.with_extension(format!(
            "{}.{}.tmp",
            std::process::id(),
            WRITE_SEQ.fetch_add(1, Ordering::Relaxed)
        ));
        if std::fs::write(&tmp, &bytes).is_ok() && std::fs::rename(&tmp, &path).is_err() {
            let _ = std::fs::remove_file(&tmp);
        }
    }

    pub(crate) fn get_metadata(
        &self,
        scope: &StorageScope,
        key: &MetadataKey,
    ) -> Option<Arc<TableMetadata>> {
        if !self.enabled {
            return None;
        }
        self.read::<TableMetadata>(scope, &key.as_key(), "metadata")
            .map(Arc::new)
    }

    pub(crate) fn put_metadata(
        &self,
        scope: &StorageScope,
        key: &MetadataKey,
        metadata: &TableMetadata,
    ) {
        if !self.enabled {
            return;
        }
        self.write(scope, &key.as_key(), "metadata", metadata);
    }

    pub(crate) fn get_scan_files(
        &self,
        scope: &StorageScope,
        key: &SnapshotFilesKey,
    ) -> Option<Arc<CachedScanFiles>> {
        if !self.enabled {
            return None;
        }
        let p: PersistedScanFiles = self.read(scope, key.as_str(), "scanfiles")?;
        Some(Arc::new(CachedScanFiles::new(
            p.data_files,
            p.has_delete_manifests,
        )))
    }

    pub(crate) fn put_scan_files(
        &self,
        scope: &StorageScope,
        key: &SnapshotFilesKey,
        sf: &CachedScanFiles,
    ) {
        if !self.enabled {
            return;
        }
        let p = PersistedScanFilesRef {
            data_files: &sf.data_files,
            estimated_row_count: sf.record_count(),
            files_selected: sf.data_files.len(),
            files_pruned: 0,
            has_delete_manifests: sf.has_delete_manifests,
        };
        self.write(scope, key.as_str(), "scanfiles", &p);
    }

    /// [`Self::put_scan_files`] on a blocking thread, off the caller's path:
    /// a list of thousands of files is megabytes of JSON, and the first scan of
    /// a snapshot should not wait for it. Without a tokio runtime it writes
    /// before returning. The entry may land after the caller returns; a reader
    /// that looks before then misses and reads the manifests, as it would have
    /// with no entry. (A runtime dropped normally waits for running blocking
    /// tasks, so a process that returns from `main` still writes it.)
    pub(crate) fn put_scan_files_in_background(
        self,
        scope: StorageScope,
        key: SnapshotFilesKey,
        sf: Arc<CachedScanFiles>,
    ) {
        if !self.enabled {
            return;
        }
        match tokio::runtime::Handle::try_current() {
            Ok(runtime) => {
                runtime.spawn_blocking(move || {
                    self.put_scan_files(&scope, &key, &sf);
                });
            }
            Err(_) => self.put_scan_files(&scope, &key, &sf),
        }
    }

    pub(crate) fn get_count_stats(
        &self,
        scope: &StorageScope,
        key: &SnapshotFilesKey,
    ) -> Option<(Vec<DataFile>, bool)> {
        if !self.enabled {
            return None;
        }
        let p: PersistedCountStats = self.read(scope, key.as_str(), "countstats")?;
        Some((p.data_files, p.has_delete_manifests))
    }

    pub(crate) fn put_count_stats(
        &self,
        scope: &StorageScope,
        key: &SnapshotFilesKey,
        data_files: &[DataFile],
        has_delete_manifests: bool,
    ) {
        if !self.enabled {
            return;
        }
        let p = PersistedCountStats {
            data_files: data_files.to_vec(),
            has_delete_manifests,
        };
        self.write(scope, key.as_str(), "countstats", &p);
    }

    /// Resolve the persisted metadata for `lt_key` WITHOUT a REST GET — its
    /// location and the content read there, as one [`MetadataKey`] — or `None`
    /// (a miss ⇒ the caller does the GET). Gated by the master switch, the
    /// pointer switch, and a positive TTL; then the freshness + `as_of_t`-rider
    /// check ([`pointer_is_usable`]). `min_snapshot_ms` is the caller's
    /// requested-snapshot lower bound (`None` = latest, the current default; a
    /// future time-travel read passes the requested `timestamp_ms`). An expired or
    /// rider-rejected entry is a miss; an expired one is also deleted so it stops
    /// occupying the cap. A pointer to a reused name that recorded no content
    /// (written before contents were) is a miss too.
    pub(crate) fn get_metadata_location(
        &self,
        lt_key: &str,
        min_snapshot_ms: Option<i64>,
    ) -> Option<MetadataKey> {
        let ttl_secs = loadtable_ptr_ttl_secs();
        if !self.enabled || !loadtable_ptr_cache_enabled() || ttl_secs == 0 {
            return None;
        }
        let p: PersistedMetadataPointer = self.read(&StorageScope::shared(), lt_key, "pointer")?;
        let ttl_ms = ttl_secs.saturating_mul(1000);
        if pointer_is_usable(&p, now_ms(), ttl_ms, min_snapshot_ms) {
            MetadataKey::restore(p.metadata_location, p.content)
        } else {
            // A TTL-expired entry is dead weight; drop it. (A rider miss keeps the
            // entry — it is still valid for a latest-snapshot read.)
            if now_ms().saturating_sub(p.cached_at_ms) > ttl_ms {
                let _ = std::fs::remove_file(self.path(&StorageScope::shared(), lt_key, "pointer"));
            }
            None
        }
    }

    /// Persist the credential-free `lt_key → metadata` pointer (the location and
    /// what identifies the content read there) with the current snapshot's
    /// `timestamp_ms` (for the rider) and the cache time (for the TTL). No-op
    /// when disabled or TTL=0.
    pub(crate) fn put_metadata_location(
        &self,
        lt_key: &str,
        metadata: &MetadataKey,
        snapshot_ms: i64,
    ) {
        if !self.enabled || !loadtable_ptr_cache_enabled() || loadtable_ptr_ttl_secs() == 0 {
            return;
        }
        let p = PersistedMetadataPointer {
            metadata_location: metadata.location().to_string(),
            content: metadata.content().map(str::to_string),
            snapshot_ms,
            cached_at_ms: now_ms(),
        };
        self.write(&StorageScope::shared(), lt_key, "pointer", &p);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The shared scope: what every entry was keyed under before scopes.
    fn sh() -> StorageScope {
        StorageScope::shared()
    }

    /// The current-snapshot key of the metadata file at `location`.
    fn sk(location: &str) -> SnapshotFilesKey {
        SnapshotFilesKey::new(&MetadataKey::for_test(location), None)
    }

    fn tmp_dir(tag: &str) -> PathBuf {
        let d = tmp_dir_path(tag);
        let _ = std::fs::remove_dir_all(&d);
        d
    }

    /// [`tmp_dir`]'s path, without clearing it.
    fn tmp_dir_path(tag: &str) -> PathBuf {
        std::env::temp_dir().join(format!("fluree-catcache-test-{tag}-{}", std::process::id()))
    }

    fn data_file(path: &str, rows: i64) -> DataFile {
        DataFile {
            file_path: path.to_string(),
            file_format: fluree_db_iceberg::manifest::FileFormat::Parquet,
            record_count: rows,
            file_size_in_bytes: 1024,
            partition: fluree_db_iceberg::manifest::PartitionData::default(),
            column_sizes: None,
            value_counts: None,
            null_value_counts: None,
            nan_value_counts: None,
            lower_bounds: None,
            upper_bounds: None,
            split_offsets: None,
            sort_order_id: None,
        }
    }

    /// The single `.json` entry the cache wrote under `dir` (test helper).
    fn only_entry(dir: &Path) -> PathBuf {
        std::fs::read_dir(dir)
            .unwrap()
            .flatten()
            .map(|e| e.path())
            .find(|p| p.extension().and_then(|x| x.to_str()) == Some("json"))
            .expect("one cache entry")
    }

    #[test]
    fn corrupt_entry_is_a_miss() {
        let dir = tmp_dir("corrupt");
        let cache = DiskCatalogCache::for_dir(&dir);
        let loc = "s3://b/m.json";
        cache.put_count_stats(&sh(), &sk(loc), &[data_file("s3://b/f.parquet", 1)], false);
        assert!(
            cache.get_count_stats(&sh(), &sk(loc)).is_some(),
            "valid entry hits"
        );
        // Simulate a torn/garbage file (e.g. a crash mid-write on a non-atomic FS).
        std::fs::write(only_entry(&dir), b"{ not valid json").unwrap();
        assert!(
            cache.get_count_stats(&sh(), &sk(loc)).is_none(),
            "a corrupt entry is a miss, never a surfaced error"
        );
    }

    #[test]
    fn version_mismatch_is_a_miss() {
        let dir = tmp_dir("version");
        let cache = DiskCatalogCache::for_dir(&dir);
        let loc = "s3://b/m.json";
        cache.put_count_stats(&sh(), &sk(loc), &[data_file("s3://b/f.parquet", 1)], false);
        // Rewrite the envelope with a bumped version, payload untouched — models a
        // future release whose value schema changed.
        let path = only_entry(&dir);
        let mut v: serde_json::Value =
            serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
        v["format_version"] = serde_json::json!(CACHE_FORMAT_VERSION + 1);
        std::fs::write(&path, serde_json::to_vec(&v).unwrap()).unwrap();
        assert!(
            cache.get_count_stats(&sh(), &sk(loc)).is_none(),
            "a version-mismatched entry is dropped and refetched, never misread"
        );
    }

    #[test]
    fn scan_files_round_trip_by_metadata_location() {
        let cache = DiskCatalogCache::for_dir(&tmp_dir("scanfiles"));
        let loc = "s3://bucket/warehouse/t/metadata/00042-abc.metadata.json";
        assert!(
            cache.get_scan_files(&sh(), &sk(loc)).is_none(),
            "empty is a miss"
        );
        let sf = CachedScanFiles::new(
            vec![
                data_file("s3://b/f1.parquet", 23),
                data_file("s3://b/f2.parquet", 7),
            ],
            false,
        );
        cache.put_scan_files(&sh(), &sk(loc), &sf);
        let got = cache
            .get_scan_files(&sh(), &sk(loc))
            .expect("hit after put");
        let paths: Vec<_> = got
            .data_files
            .iter()
            .map(|f| f.file_path.as_str())
            .collect();
        assert_eq!(
            paths,
            ["s3://b/f1.parquet", "s3://b/f2.parquet"],
            "order kept"
        );
        assert_eq!(got.data_files[0].record_count, 23);
        assert!(!got.has_delete_manifests, "delete flag round-trips");
        assert_eq!(got.weight_kib(), sf.weight_kib(), "weight is recomputed");
        // The format-v3 counters are written as the unfiltered list's, so an
        // entry stays what an older reader of this version expects.
        let dir_entry = only_entry(&tmp_dir_path("scanfiles"));
        let v: serde_json::Value =
            serde_json::from_slice(&std::fs::read(dir_entry).unwrap()).unwrap();
        assert_eq!(v["payload"]["estimated_row_count"], 30);
        assert_eq!(v["payload"]["files_selected"], 2);
        assert_eq!(v["payload"]["files_pruned"], 0);
        // A different (content-addressed) location is a clean miss.
        assert!(cache
            .get_scan_files(
                &sh(),
                &sk("s3://bucket/warehouse/t/metadata/00043-def.metadata.json")
            )
            .is_none());
    }

    /// Writers racing on one key never leave a spliced or partial entry: every
    /// read, during the race and after it, is a miss before the first write
    /// lands and afterwards exactly one writer's complete list. The writers'
    /// lists differ in length, so a writer whose bytes landed over a longer
    /// one's would leave a tail that does not parse.
    #[test]
    fn writers_racing_on_one_key_never_leave_a_spliced_entry() {
        use std::sync::atomic::AtomicBool;
        let dir = tmp_dir("race");
        let loc = "s3://bucket/warehouse/t/metadata/00045-race.metadata.json";
        let lists: Vec<Vec<String>> = (0..4)
            .map(|w| {
                (0..(w + 1) * 60)
                    .map(|k| format!("s3://b/w{w}/file-{k:05}.parquet"))
                    .collect()
            })
            .collect();
        let entry = |paths: &[String]| {
            CachedScanFiles::new(paths.iter().map(|p| data_file(p, 1)).collect(), false)
        };
        let paths_of = |sf: &CachedScanFiles| {
            sf.data_files
                .iter()
                .map(|f| f.file_path.clone())
                .collect::<Vec<_>>()
        };
        let done = AtomicBool::new(false);
        std::thread::scope(|scope| {
            let reader = scope.spawn(|| {
                let cache = DiskCatalogCache::for_dir(&dir);
                let mut seen = false;
                while !done.load(Ordering::Relaxed) {
                    match cache.get_scan_files(&sh(), &sk(loc)) {
                        Some(sf) => {
                            seen = true;
                            assert!(lists.contains(&paths_of(&sf)), "a spliced entry");
                        }
                        None => assert!(!seen, "an entry vanished or was unreadable mid-race"),
                    }
                }
            });
            let writers: Vec<_> = lists
                .iter()
                .map(|paths| {
                    let sf = entry(paths);
                    let dir = &dir;
                    scope.spawn(move || {
                        let cache = DiskCatalogCache::for_dir(dir);
                        for _ in 0..150 {
                            cache.put_scan_files(&sh(), &sk(loc), &sf);
                        }
                    })
                })
                .collect();
            for writer in writers {
                writer.join().unwrap();
            }
            done.store(true, Ordering::Relaxed);
            reader.join().unwrap();
        });
        let last = DiskCatalogCache::for_dir(&dir)
            .get_scan_files(&sh(), &sk(loc))
            .expect("the final entry parses");
        assert!(lists.contains(&paths_of(&last)));
        let leftovers = std::fs::read_dir(&dir)
            .unwrap()
            .flatten()
            .filter(|e| e.path().extension().and_then(|x| x.to_str()) == Some("tmp"))
            .count();
        assert_eq!(leftovers, 0, "every temp file was renamed into place");
    }

    /// Without a runtime the background write is synchronous; inside one it
    /// lands shortly after, off the caller's thread.
    #[test]
    fn scan_files_written_in_background_land_on_disk() {
        let loc = "s3://bucket/warehouse/t/metadata/00044-bg.metadata.json";
        let sf = || {
            Arc::new(CachedScanFiles::new(
                vec![data_file("s3://b/f.parquet", 9)],
                false,
            ))
        };

        let sync_dir = tmp_dir("bgsync");
        DiskCatalogCache::for_dir(&sync_dir).put_scan_files_in_background(sh(), sk(loc), sf());
        let got = DiskCatalogCache::for_dir(&sync_dir).get_scan_files(&sh(), &sk(loc));
        assert_eq!(got.expect("written before returning").data_files.len(), 1);

        let rt_dir = tmp_dir("bgruntime");
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        runtime.block_on(async {
            DiskCatalogCache::for_dir(&rt_dir).put_scan_files_in_background(sh(), sk(loc), sf());
        });
        // Dropping the runtime waits for the blocking write.
        drop(runtime);
        let got = DiskCatalogCache::for_dir(&rt_dir).get_scan_files(&sh(), &sk(loc));
        assert_eq!(
            got.expect("written by the blocking task").data_files.len(),
            1
        );
    }

    #[test]
    fn count_stats_round_trip() {
        let cache = DiskCatalogCache::for_dir(&tmp_dir("countstats"));
        let loc = "s3://bucket/t/metadata/00001-x.metadata.json";
        assert!(cache.get_count_stats(&sh(), &sk(loc)).is_none());
        cache.put_count_stats(&sh(), &sk(loc), &[data_file("s3://b/a.parquet", 100)], true);
        let (files, has_deletes) = cache.get_count_stats(&sh(), &sk(loc)).expect("hit");
        assert_eq!(files.len(), 1);
        assert_eq!(files[0].record_count, 100);
        assert!(has_deletes);
    }

    #[test]
    fn collided_entry_carrying_another_key_is_a_miss() {
        // Hash-collision guard (#1491/#1503 review): the filename is only a 64-bit
        // DefaultHasher of the key, so two distinct keys can collide onto one path. A
        // read must verify the stored FULL key and MISS on a mismatch — never serve
        // another table's payload. Simulate the collision deterministically by
        // placing entry A's stored file at B's path.
        let cache = DiskCatalogCache::for_dir(&tmp_dir("collision"));
        let a = "s3://bucket/TABLE_A/metadata/00001-a.metadata.json";
        let b = "s3://bucket/TABLE_B/metadata/00002-b.metadata.json";
        cache.put_count_stats(&sh(), &sk(a), &[data_file("s3://b/a.parquet", 100)], true);
        std::fs::copy(
            cache.path(&sh(), sk(a).as_str(), "countstats"),
            cache.path(&sh(), sk(b).as_str(), "countstats"),
        )
        .unwrap();
        assert!(
            cache.get_count_stats(&sh(), &sk(b)).is_none(),
            "a collided entry whose stored key mismatches is a clean miss, not a misread"
        );
        assert!(
            cache.get_count_stats(&sh(), &sk(a)).is_some(),
            "A's own entry still hits"
        );
    }

    #[test]
    fn metadata_location_pointer_round_trip() {
        let cache = DiskCatalogCache::for_dir(&tmp_dir("pointer"));
        let lt_key = "gs:enterprise::DW_SF01::FACT_INVENTORY_SNAPSHOT";
        let loc = "s3://bucket/warehouse/t/metadata/00042-0052ed42-0633-484e-868a-a2ff5ccae9ab.metadata.json";
        assert!(
            cache.get_metadata_location(lt_key, None).is_none(),
            "empty is a miss"
        );
        let key = MetadataKey::by_name(loc).unwrap();
        cache.put_metadata_location(lt_key, &key, 1_700_000_000_000);
        assert_eq!(
            cache.get_metadata_location(lt_key, None),
            Some(key),
            "latest-snapshot read hits the persisted pointer"
        );
        assert!(
            cache
                .get_metadata_location("gs:enterprise::DW_SF01::OTHER_TABLE", None)
                .is_none(),
            "a different lt_key is a clean miss"
        );
    }

    #[test]
    fn pointer_ttl_and_as_of_rider() {
        // Pure freshness + rider logic, independent of the process env/clock.
        let p = PersistedMetadataPointer {
            metadata_location: "s3://b/m.json".to_string(),
            content: None,
            snapshot_ms: 100,
            cached_at_ms: 1_000_000,
        };
        let ttl_ms = 300_000;
        // Fresh + latest read (no bound) ⇒ usable.
        assert!(pointer_is_usable(&p, 1_100_000, ttl_ms, None));
        // Past the TTL ⇒ NOT usable (bounded staleness).
        assert!(!pointer_is_usable(&p, 1_000_000 + ttl_ms + 1, ttl_ms, None));
        // as_of_t rider: a request for a snapshot NEWER than cached (min > 100) ⇒
        // NOT usable, must force a fresh GET.
        assert!(!pointer_is_usable(&p, 1_100_000, ttl_ms, Some(150)));
        // A request satisfiable by the cached snapshot (min ≤ 100) ⇒ usable.
        assert!(pointer_is_usable(&p, 1_100_000, ttl_ms, Some(100)));
        assert!(pointer_is_usable(&p, 1_100_000, ttl_ms, Some(50)));
        // Rider is checked AND-wise with freshness: newer-request on a stale entry
        // is still a miss.
        assert!(!pointer_is_usable(
            &p,
            1_000_000 + ttl_ms + 1,
            ttl_ms,
            Some(50)
        ));
    }

    #[test]
    fn pointer_persists_no_credential_bytes() {
        // The AJ hard constraint, asserted structurally: the on-disk pointer entry
        // contains ONLY the location + timestamps — never a vended credential,
        // token, secret, or catalog config.
        let dir = tmp_dir("pointer-nocreds");
        let cache = DiskCatalogCache::for_dir(&dir);
        cache.put_metadata_location(
            "gs:x::ns::tbl",
            &MetadataKey::by_name("s3://bucket/warehouse/t/metadata/00001-0052ed42-0633-484e-868a-a2ff5ccae9ab.metadata.json")
                .unwrap(),
            1_700_000_000_000,
        );
        let bytes = std::fs::read(only_entry(&dir)).expect("pointer entry written");
        let text = String::from_utf8_lossy(&bytes).to_ascii_lowercase();
        for forbidden in [
            "credential",
            "token",
            "secret",
            "access_key",
            "session",
            "password",
            "sig=",
        ] {
            assert!(
                !text.contains(forbidden),
                "pointer payload must not persist `{forbidden}`: {text}"
            );
        }
        // And the payload envelope carries exactly the three expected fields.
        let v: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        let payload = &v["payload"];
        assert!(payload["metadata_location"].is_string());
        assert!(payload["snapshot_ms"].is_number());
        assert!(payload["cached_at_ms"].is_number());
        assert_eq!(
            payload.as_object().unwrap().len(),
            3,
            "exactly {{metadata_location, snapshot_ms, cached_at_ms}} — no extra fields"
        );
    }

    #[test]
    fn disabled_cache_is_always_a_miss() {
        // A dir that cannot be created (a path under a file) disables the cache.
        let file = tmp_dir("asfile");
        std::fs::write(&file, b"x").ok();
        let cache = DiskCatalogCache::for_dir(&file.join("child"));
        cache.put_count_stats(
            &sh(),
            &sk("s3://b/m.json"),
            &[data_file("s3://b/f.parquet", 1)],
            false,
        );
        assert!(cache.get_count_stats(&sh(), &sk("s3://b/m.json")).is_none());
    }

    /// GOLDEN: pins the stable key hash so cross-toolchain stability is enforced,
    /// not merely intended. If this fails after a toolchain / `xxhash-rust` bump,
    /// the on-disk cache would silently re-key (a one-time full miss) — treat a
    /// change here as a format break (bump `CACHE_FORMAT_VERSION`), never a
    /// rubber-stamp constant update. The input is a fixed, arbitrary test vector.
    #[test]
    fn stable_key_hash_is_pinned() {
        assert_eq!(
            stable_key_hash("s3://fluree-golden/warehouse/t/metadata/00001.metadata.json"),
            0xa577_4957_4046_c156,
            "stable_key_hash(xxh64, seed 0) must be deterministic across toolchains"
        );
        // A different input yields a different value (sanity, not a golden).
        assert_ne!(
            stable_key_hash("s3://fluree-golden/warehouse/t/metadata/00002.metadata.json"),
            stable_key_hash("s3://fluree-golden/warehouse/t/metadata/00001.metadata.json"),
        );
    }

    /// The on-disk filename carries the `{hash}.{scope}.{suffix}.json` shape, so
    /// the scope discriminant slot exists today (constant) for mechanism B later.
    #[test]
    fn path_includes_scope_segment() {
        let cache = DiskCatalogCache::for_dir(&tmp_dir("scope"));
        let p = cache.path(&sh(), "s3://b/m.json", "metadata");
        let name = p.file_name().and_then(|n| n.to_str()).unwrap();
        assert!(
            name.ends_with(".shared.metadata.json"),
            "filename must carry the scope discriminant + suffix: {name}"
        );
        let stem = name.split('.').next().unwrap();
        assert_eq!(stem.len(), 16, "hash stem is a fixed 16 hex chars: {name}");
        assert!(
            stem.chars().all(|c| c.is_ascii_hexdigit()),
            "hash stem is lowercase hex: {name}"
        );
    }

    /// A v1 payload sharing a v2 filename is a miss AND is deleted, so it stops
    /// occupying the size cap. (Real v1 orphans keep their old names and are never
    /// opened; they are pruned oldest-first by the mtime cap instead — see the
    /// `CACHE_FORMAT_VERSION` doc.)
    #[test]
    fn v1_entry_is_a_miss_and_deleted() {
        let dir = tmp_dir("v1drop");
        let cache = DiskCatalogCache::for_dir(&dir);
        let loc = "s3://b/m.json";
        cache.put_count_stats(&sh(), &sk(loc), &[data_file("s3://b/f.parquet", 1)], false);
        let path = only_entry(&dir);
        // Downgrade the envelope version in place, payload untouched.
        let mut v: serde_json::Value =
            serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
        v["format_version"] = serde_json::json!(1u32);
        std::fs::write(&path, serde_json::to_vec(&v).unwrap()).unwrap();
        assert!(
            cache.get_count_stats(&sh(), &sk(loc)).is_none(),
            "a v1-versioned entry is a miss under CACHE_FORMAT_VERSION = 3"
        );
        assert!(
            !path.exists(),
            "a version-mismatched entry is deleted so it stops occupying the cap"
        );
    }

    /// F-AUD-1 cache-arm follow-up: a `scanfiles` entry written by a PRE-GUARD
    /// binary (format v2, before `has_delete_manifests` existed) could describe a
    /// delete-bearing snapshot. The version bump to 3 must make it a clean MISS so
    /// the file list is recomputed THROUGH the merge-on-read guard, never served
    /// silently by the disk-cache-hit arm.
    #[test]
    fn pre_guard_v2_scanfiles_entry_is_a_miss_recomputed() {
        let dir = tmp_dir("v2scanfiles");
        let cache = DiskCatalogCache::for_dir(&dir);
        let loc = "s3://b/warehouse/t/metadata/00007-mor.metadata.json";
        let sf = CachedScanFiles::new(vec![data_file("s3://b/live.parquet", 500)], true);
        cache.put_scan_files(&sh(), &sk(loc), &sf);
        // Downgrade the on-disk envelope to the pre-guard version, payload intact.
        let path = only_entry(&dir);
        let mut v: serde_json::Value =
            serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
        v["format_version"] = serde_json::json!(2u32);
        std::fs::write(&path, serde_json::to_vec(&v).unwrap()).unwrap();
        assert!(
            cache.get_scan_files(&sh(), &sk(loc)).is_none(),
            "a pre-guard v2 scanfiles entry must be a miss (recomputed through the guard)"
        );
    }

    /// An entry written before storage scopes existed — at the filename and
    /// with the envelope key that code wrote — is still a hit under the shared
    /// scope, so an upgrade leaves the default configuration's cache warm.
    #[test]
    fn an_entry_written_before_scopes_is_still_found_under_the_shared_scope() {
        let dir = tmp_dir("prescope");
        let cache = DiskCatalogCache::for_dir(&dir);
        let loc =
            "s3://lake/wh/t/metadata/00001-0052ed42-0633-484e-868a-a2ff5ccae9ab.metadata.json";
        // Exactly what the pre-scope writer produced:
        // `{xxh64(key):016x}.shared.countstats.json`, envelope key = the bare key.
        let legacy_name = format!(
            "{:016x}.shared.countstats.json",
            xxhash_rust::xxh64::xxh64(loc.as_bytes(), 0)
        );
        let legacy = serde_json::json!({
            "format_version": CACHE_FORMAT_VERSION,
            "key": loc,
            "payload": { "data_files": [], "has_delete_manifests": false },
        });
        std::fs::write(dir.join(&legacy_name), serde_json::to_vec(&legacy).unwrap()).unwrap();
        assert!(
            cache.get_count_stats(&sh(), &sk(loc)).is_some(),
            "the legacy entry is a hit"
        );
        assert_eq!(
            cache
                .path(&sh(), sk(loc).as_str(), "countstats")
                .file_name()
                .unwrap()
                .to_str()
                .unwrap(),
            legacy_name
        );
    }

    /// Two storage identities naming one location never share an entry, in any
    /// storage-read layer.
    #[test]
    fn two_identities_never_share_a_catalog_cache_entry() {
        let dir = tmp_dir("crossidentity");
        let cache = DiskCatalogCache::for_dir(&dir);
        let loc = "gs://lake/wh/t/metadata/00001-abc.metadata.json";
        let alice = StorageScope::of(&[("kind", "google"), ("principal", "alice@p.iam")]);
        let bob = StorageScope::of(&[("kind", "google"), ("principal", "bob@p.iam")]);

        cache.put_count_stats(
            &alice,
            &sk(loc),
            &[data_file("gs://lake/f.parquet", 7)],
            false,
        );
        let sf = CachedScanFiles::new(vec![data_file("gs://lake/f.parquet", 7)], false);
        cache.put_scan_files(&alice, &sk(loc), &sf);

        assert!(cache.get_count_stats(&alice, &sk(loc)).is_some());
        assert!(cache.get_scan_files(&alice, &sk(loc)).is_some());
        for other in [&bob, &sh()] {
            assert!(
                cache.get_count_stats(other, &sk(loc)).is_none(),
                "{other:?}"
            );
            assert!(cache.get_scan_files(other, &sk(loc)).is_none(), "{other:?}");
            assert!(
                cache
                    .get_metadata(other, &MetadataKey::for_test(loc))
                    .is_none(),
                "{other:?}"
            );
        }
        assert_ne!(
            cache.path(&alice, sk(loc).as_str(), "scanfiles"),
            cache.path(&bob, sk(loc).as_str(), "scanfiles")
        );

        // A file copied under the other identity's name is still a miss: the
        // envelope carries the scope-qualified key.
        std::fs::copy(
            cache.path(&alice, sk(loc).as_str(), "countstats"),
            cache.path(&bob, sk(loc).as_str(), "countstats"),
        )
        .unwrap();
        assert!(cache.get_count_stats(&bob, &sk(loc)).is_none());
    }

    /// A unique name is keyed as it always was, so an entry an earlier
    /// release wrote for it is still a hit: the warm path a catalog-backed
    /// table takes is unchanged.
    #[test]
    fn a_unique_names_entries_keep_their_key() {
        let dir = tmp_dir("unique-key");
        let cache = DiskCatalogCache::for_dir(&dir);
        let loc =
            "s3://lake/wh/t/metadata/00001-0052ed42-0633-484e-868a-a2ff5ccae9ab.metadata.json";
        let key = MetadataKey::by_name(loc).unwrap();
        cache.put_metadata(&sh(), &key, &metadata_at("file:///lake/t"));
        let file = only_entry(&dir);
        let v: serde_json::Value = serde_json::from_slice(&std::fs::read(&file).unwrap()).unwrap();
        assert_eq!(v["key"], loc, "the bare location, as before");
        assert_eq!(
            file.file_name().unwrap().to_str().unwrap(),
            format!("{:016x}.shared.metadata.json", stable_key_hash(loc))
        );
    }

    /// A reused metadata name (a path-based table's `v1.metadata.json`) is
    /// keyed by what was read there. A table written again at the location
    /// misses the old table's entries in every layer, and a pointer that
    /// recorded no content for it identifies nothing.
    #[test]
    fn a_reused_name_never_serves_the_content_it_held_before() {
        let dir = tmp_dir("reused-key");
        let cache = DiskCatalogCache::for_dir(&dir);
        let loc = "file:///w/db/people/metadata/v1.metadata.json";
        let old = MetadataKey::of_bytes(loc, b"the table first written here");
        let new = MetadataKey::of_bytes(loc, b"the table written here again");
        cache.put_metadata(&sh(), &old, &metadata_at("file:///w/db/people"));
        let files = CachedScanFiles::new(
            vec![data_file("file:///w/db/people/data/a.parquet", 2)],
            false,
        );
        let old_files = SnapshotFilesKey::new(&old, None);
        cache.put_scan_files(&sh(), &old_files, &files);
        cache.put_count_stats(&sh(), &old_files, &files.data_files, false);

        let new_files = SnapshotFilesKey::new(&new, None);
        assert!(cache.get_metadata(&sh(), &new).is_none());
        assert!(cache.get_scan_files(&sh(), &new_files).is_none());
        assert!(cache.get_count_stats(&sh(), &new_files).is_none());
        assert!(
            cache.get_metadata(&sh(), &old).is_some(),
            "the old content's own entry"
        );

        // The pointer records the content, and restores exactly it.
        cache.put_metadata_location("gs:main\u{1f}db.people", &new, 1);
        assert_eq!(
            cache.get_metadata_location("gs:main\u{1f}db.people", None),
            Some(new)
        );
        // A pointer written before contents were recorded names nothing.
        let legacy = PersistedMetadataPointer {
            metadata_location: loc.to_string(),
            content: None,
            snapshot_ms: 1,
            cached_at_ms: now_ms(),
        };
        cache.write(&StorageScope::shared(), "gs:legacy", "pointer", &legacy);
        assert_eq!(cache.get_metadata_location("gs:legacy", None), None);
    }

    fn metadata_at(location: &str) -> TableMetadata {
        TableMetadata::from_json(
            serde_json::json!({
                "format-version": 2,
                "table-uuid": "8702ccae-5df6-4e60-885e-6598cec45671",
                "location": location,
                "last-sequence-number": 0,
                "last-updated-ms": 1,
                "last-column-id": 0,
                "current-schema-id": 0,
                "schemas": [{"type": "struct", "schema-id": 0, "fields": []}],
                "default-spec-id": 0,
                "partition-specs": [{"spec-id": 0, "fields": []}],
                "last-partition-id": 999,
                "default-sort-order-id": 0,
                "sort-orders": [{"order-id": 0, "fields": []}],
            })
            .to_string()
            .as_bytes(),
        )
        .unwrap()
    }
}
