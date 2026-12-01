//! File-based nameservice implementation using ns@v3 format
//!
//! This implementation stores records as JSON files following the ns@v3 format:
//! - `data/ns@v3/{ledger-name}/{branch}.json` - Main record (commit info)
//! - `data/ns@v3/{ledger-name}/{branch}.index.json` - Index record (separate for indexer)
//!
//! The separation of commit and index files allows transactors and indexers
//! to update independently without contention.
//!
//! # Concurrency
//!
//! This implementation uses `FileStorage::compare_and_swap` for atomic
//! read-modify-write operations. `FileStorage` uses `fs2` file locking
//! internally, providing mutual exclusion across processes on the same host.
//!
//! For single-writer scenarios (one transactor per ledger, one indexer per ledger),
//! this implementation is safe. The separation of commit and index files enables
//! a transactor and indexer to operate independently on the same ledger.
//!
//! For multi-writer scenarios across machines (or filesystems where OS locks are not
//! reliable, e.g. some networked FS), use a nameservice backend with CAS semantics:
//! - S3 with ETag conditional writes
//! - DynamoDB with conditional expressions
//! - A database with transactions

use crate::binding::{
    BranchRecordStore, DroppedLedger, Fence, FenceOutcome, LedgerRegistry, NameBinding,
    RegistryCas, Versioned,
};
use crate::lifecycle::MigrationReport;
use crate::migration::{
    FormatMarker, ProgressMarker, FORMAT_MARKER, LEGACY_BACKUP, LEGACY_NS_VERSION, PROGRESS_MARKER,
    RETIRED_FILE,
};
use crate::ns_cas::{self, index_admits, main_admits, FenceRefused, RecordKeys};
use crate::ns_format::{
    merge_heads, next_index_seq, ns_context, parse_record, publish_moves_head, same_index,
    snapshot_index, IndexRef, NsFileV2, NsIndexFileV2, NS_VERSION,
};
use crate::WriteBasis;
use crate::{
    check_cas_expectation, deserialize_json, ref_values_match, serialize_json, AdminPublisher,
    CasResult, CommitPublisher, ConfigCasResult, ConfigLookup, ConfigPublisher, ConfigValue,
    GraphSourceLookup, GraphSourcePublisher, GraphSourceRecord, GraphSourceType, IndexPublisher,
    LedgerHeads, LiveHead, NameServiceError, NsLookupResult, NsRecord, RefKind, RefLookup,
    RefPublisher, RefValue, Result, StatusCasResult, StatusLookup, StatusPublisher, StatusValue,
};
use async_trait::async_trait;
use fluree_db_core::ledger_id::{format_ledger_id, split_ledger_id, split_persisted_ledger_id};
use fluree_db_core::{
    CasAction, CasOutcome, ContentId, FileStorage, InstanceId, LedgerId, StorageCas,
};
use serde::{Deserialize, Serialize};
use std::fmt::Debug;
use std::path::{Path, PathBuf};

/// File-based nameservice using ns@v3 format
#[derive(Clone)]
pub struct FileNameService {
    /// File storage for atomic read-modify-write operations
    storage: FileStorage,
}

impl Debug for FileNameService {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FileNameService")
            .field("storage", &self.storage)
            .finish()
    }
}

/// JSON structure for graph source ns@v3 config record file
///
/// Graph source records use the same ns@v3 path pattern but have different fields:
/// - `@type` includes "f:IndexSource" (or "f:MappedSource") and a source-specific type
/// - `f:graphSourceConfig` contains the graph source configuration as a JSON string
/// - `f:graphSourceDependencies` lists dependent ledger IDs
#[derive(Debug, Serialize, Deserialize)]
struct GraphSourceNsFileV2 {
    /// Context uses f: namespace
    #[serde(rename = "@context")]
    context: serde_json::Value,

    #[serde(rename = "@id")]
    id: String,

    /// Type array includes kind type and source-specific type
    #[serde(rename = "@type")]
    record_type: Vec<String>,

    /// Base name of the graph source
    #[serde(rename = "f:name")]
    name: String,

    /// Branch name
    #[serde(rename = "f:branch")]
    branch: String,

    /// Graph source configuration as JSON string
    #[serde(rename = "f:graphSourceConfig")]
    config: ConfigRef,

    /// Dependent ledger IDs
    #[serde(rename = "f:graphSourceDependencies")]
    dependencies: Vec<String>,

    /// Status (ready/retracted)
    #[serde(rename = "f:status")]
    status: String,
}

/// Config stored as JSON string with @value wrapper
#[derive(Debug, Serialize, Deserialize)]
struct ConfigRef {
    #[serde(rename = "@value")]
    value: String,
}

/// Reference to a graph source index CID
#[derive(Debug, Serialize, Deserialize)]
struct GraphSourceIndexRef {
    /// Content identifier string for the graph source index snapshot
    #[serde(rename = "f:graphSourceIndexCid")]
    cid: String,
}

/// JSON structure for graph source index record (separate from config)
///
/// Stored at `ns@v3/{graph-source-name}/{branch}.index.json` to avoid contention
/// between config updates and index updates. Uses monotonic update rule:
/// only write if new index_t > existing index_t.
#[derive(Debug, Serialize, Deserialize)]
struct GraphSourceIndexFileV2WithT {
    #[serde(rename = "@context")]
    context: serde_json::Value,

    #[serde(rename = "@id")]
    id: String,

    #[serde(rename = "f:graphSourceIndex")]
    index: GraphSourceIndexRef,

    #[serde(rename = "f:graphSourceIndexT")]
    index_t: i64,
}

fn commit_index_line(t: i64, cid_str: &str) -> String {
    format!("{{\"t\":{t},\"cid\":\"{cid_str}\"}}\n")
}

async fn append_commit_index_line(path: &Path, line: &str) -> std::io::Result<()> {
    use tokio::io::AsyncWriteExt;
    if let Some(parent) = path.parent() {
        tokio::fs::create_dir_all(parent).await?;
    }
    let mut file = tokio::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)
        .await?;
    file.write_all(line.as_bytes()).await?;
    file.flush().await
}

/// Run `fut` without the caller waiting on it. Outside a tokio runtime the
/// work is skipped: it is only ever the best-effort index line, which the
/// reader recovers from by walking the chain.
fn spawn_detached<F>(fut: F)
where
    F: std::future::Future<Output = ()> + Send + 'static,
{
    match tokio::runtime::Handle::try_current() {
        Ok(handle) => {
            handle.spawn(fut);
        }
        Err(_) => tracing::debug!("no runtime to append the commit-index line on; skipped"),
    }
}

impl FileNameService {
    /// Create a new file-based nameservice
    pub fn new(base_path: impl Into<PathBuf>) -> Self {
        Self::with_storage(FileStorage::new(base_path))
    }

    /// Bring a store written before name bindings to the current format,
    /// once: see [`crate::migration`]. Returns what it bound, or `None` when
    /// the store was already current. Safe to repeat, to resume, and to run
    /// from several processes at once.
    pub async fn migrate(&self) -> Result<Option<MigrationReport>> {
        let base = self.storage.base_path();
        if let Some(marker) = read_format_marker(&base.join(NS_VERSION).join(FORMAT_MARKER))? {
            warn_about_legacy_writes(base, &marker);
            return Ok(None);
        }

        let legacy = base.join(LEGACY_NS_VERSION);
        let relatives = walk_files(&legacy)?;
        let (mut files, mut retired) = (Vec::with_capacity(relatives.len()), Vec::new());
        for relative in &relatives {
            let bytes = tokio::fs::read(legacy.join(relative))
                .await
                .map_err(|e| NameServiceError::storage(format!("reading {relative}: {e}")))?;
            // Retired by an interrupted attempt, which copied it first.
            if bytes == RETIRED_FILE {
                retired.push(relative.clone());
            } else {
                files.push((relative.clone(), bytes));
            }
        }
        let refused = crate::migration::unmigratable_files(&files);
        if !refused.is_empty() {
            return Err(crate::migration::unmigratable_store(&refused));
        }
        let progress = ProgressMarker::of(&files);
        let progress_address = format!("fluree:file://{NS_VERSION}/{PROGRESS_MARKER}");
        if !self
            .storage
            .insert(&progress_address, &serde_json::to_vec(&progress)?)
            .await
            .map_err(|e| NameServiceError::storage(format!("writing the progress marker: {e}")))?
        {
            let bytes = tokio::fs::read(base.join(NS_VERSION).join(PROGRESS_MARKER))
                .await
                .map_err(|e| {
                    NameServiceError::storage(format!("reading the progress marker: {e}"))
                })?;
            let earlier: ProgressMarker = serde_json::from_slice(&bytes)?;
            if !earlier.still_current(&files, &retired) {
                return Err(crate::migration::stale_migration());
            }
        }
        for (relative, bytes) in &files {
            self.storage
                .insert(&format!("fluree:file://{NS_VERSION}/{relative}"), bytes)
                .await
                .map_err(|e| NameServiceError::storage(format!("copying {relative}: {e}")))?;
        }

        let report = crate::lifecycle::migrate_legacy(self).await?;
        self.retire_legacy(&relatives).await?;
        let marker = serde_json::to_vec_pretty(&FormatMarker::current(None))?;
        self.storage
            .insert(
                &format!("fluree:file://{NS_VERSION}/{FORMAT_MARKER}"),
                &marker,
            )
            .await
            .map_err(|e| NameServiceError::storage(format!("writing the format marker: {e}")))?;
        if !report.is_empty() {
            tracing::info!(
                bound = report.bound.len(),
                dropped = report.dropped.len(),
                "nameservice migrated from {LEGACY_NS_VERSION} to {NS_VERSION}"
            );
        }
        Ok(Some(report))
    }

    /// Keep each `ns@v2/` file under `ns@v2.bak/`, then replace it with
    /// [`RETIRED_FILE`]; see [`crate::migration`]. Every file is kept before
    /// any is replaced, and a kept file is never overwritten, so an
    /// interrupted attempt resumes without losing an original.
    async fn retire_legacy(&self, relatives: &[String]) -> Result<()> {
        use fluree_db_core::StorageWrite;
        let legacy = self.storage.base_path().join(LEGACY_NS_VERSION);
        for relative in relatives {
            let bytes = match tokio::fs::read(legacy.join(relative)).await {
                Ok(bytes) => bytes,
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
                Err(e) => {
                    return Err(NameServiceError::storage(format!(
                        "reading {relative}: {e}"
                    )))
                }
            };
            if bytes == RETIRED_FILE {
                continue;
            }
            self.storage
                .insert(&format!("fluree:file://{LEGACY_BACKUP}/{relative}"), &bytes)
                .await
                .map_err(|e| NameServiceError::storage(format!("keeping {relative}: {e}")))?;
        }
        for relative in relatives {
            self.storage
                .write_bytes(
                    &format!("fluree:file://{LEGACY_NS_VERSION}/{relative}"),
                    RETIRED_FILE,
                )
                .await
                .map_err(|e| NameServiceError::storage(format!("retiring {relative}: {e}")))?;
        }
        Ok(())
    }

    /// [`migrate`](Self::migrate) for synchronous startup, which may be on an
    /// async runtime's thread: a current store is recognised without a
    /// runtime, and a migration runs on a thread of its own.
    pub fn migrate_blocking(&self) -> Result<Option<MigrationReport>> {
        let base = self.storage.base_path();
        if let Some(marker) = read_format_marker(&base.join(NS_VERSION).join(FORMAT_MARKER))? {
            warn_about_legacy_writes(base, &marker);
            return Ok(None);
        }
        std::thread::scope(|scope| {
            scope
                .spawn(|| {
                    tokio::runtime::Builder::new_current_thread()
                        .enable_all()
                        .build()
                        .map_err(|e| NameServiceError::storage(format!("migration runtime: {e}")))?
                        .block_on(self.migrate())
                })
                .join()
                .map_err(|_| NameServiceError::storage("the nameservice migration panicked"))?
        })
    }

    /// Share an already configured storage handle, so the nameservice
    /// inherits its durability and, under the WAL, its ownership of the
    /// root's log rather than opening the root a second time.
    pub fn with_storage(storage: FileStorage) -> Self {
        Self { storage }
    }

    /// Build a `fluree:file://` address for the main ns record.
    fn ns_address(ledger_name: &str, branch: &str) -> String {
        format!("fluree:file://{NS_VERSION}/{ledger_name}/{branch}.json")
    }

    /// The address of `name`'s binding.
    fn binding_address(name: &str) -> String {
        format!("fluree:file://{NS_VERSION}/{name}/@binding.json")
    }

    /// The directory of the dropped-ledger registry.
    fn dropped_dir(&self) -> PathBuf {
        self.storage.base_path().join(NS_VERSION).join("@dropped")
    }

    /// The address of a registry entry.
    fn dropped_address(instance: &InstanceId) -> String {
        format!("fluree:file://{NS_VERSION}/@dropped/{instance}.json")
    }

    fn record_keys(ledger_id: &str) -> Result<(String, String)> {
        let (name, branch) = split_ledger_id(ledger_id)?;
        Ok((
            Self::ns_address(&name, &branch),
            Self::index_address(&name, &branch),
        ))
    }

    /// [`Self::record_keys`] under the stored-record grammar, for the record
    /// store's own operations. They act on ids a binding or a listing holds,
    /// and so must reach a branch an earlier release wrote under a name no
    /// request can address.
    fn persisted_record_keys(ledger_id: &str) -> Result<(String, String)> {
        let (name, branch) = split_persisted_ledger_id(ledger_id)?;
        Ok((
            Self::ns_address(&name, &branch),
            Self::index_address(&name, &branch),
        ))
    }

    /// Build a `fluree:file://` address for the index-only ns record.
    fn index_address(ledger_name: &str, branch: &str) -> String {
        format!("fluree:file://{NS_VERSION}/{ledger_name}/{branch}.index.json")
    }

    /// Build a `fluree:file://` address for the append-only commit-CID index.
    fn commits_address(ledger_name: &str, branch: &str) -> String {
        format!("fluree:file://{NS_VERSION}/{ledger_name}/{branch}.commits.jsonl")
    }

    /// The file the main ns record's address names.
    fn ns_path(&self, ledger_name: &str, branch: &str) -> Result<PathBuf> {
        Ok(self
            .storage
            .path_of(&Self::ns_address(ledger_name, branch))?)
    }

    /// The file of the append-only commit-CID index.
    ///
    /// One JSON line per advanced commit head (`{"t":<t>,"cid":"<cid>"}`).
    /// Append-only on the write path; full-rewrite only on prune. Readers
    /// dedup by `t` (last-wins), so re-appending the same `t` is harmless.
    fn commits_path(&self, ledger_name: &str, branch: &str) -> Result<PathBuf> {
        Ok(self
            .storage
            .path_of(&Self::commits_address(ledger_name, branch))?)
    }

    /// Append one `{"t","cid"}` line to the commit-CID index. Best-effort:
    /// the index is a discovery accelerator, never a source of truth, so a
    /// failure here must not fail the commit publish (callers log + ignore).
    async fn append_commit_index_entry(
        &self,
        ledger_name: &str,
        branch: &str,
        t: i64,
        cid_str: &str,
    ) -> std::io::Result<()> {
        let path = self
            .commits_path(ledger_name, branch)
            .map_err(|e| std::io::Error::other(e.to_string()))?;
        append_commit_index_line(&path, &commit_index_line(t, cid_str)).await
    }

    /// Recursively walk `root` and return the relative paths of main ns record
    /// `.json` files, skipping index, snapshot, lock, and tmp files.
    ///
    /// Returns an empty vec if `root` does not exist.
    async fn walk_ns_json_files(root: &Path) -> Result<Vec<PathBuf>> {
        if !root.exists() {
            return Ok(vec![]);
        }

        let mut paths = Vec::new();
        let mut stack = vec![root.to_path_buf()];

        while let Some(current_dir) = stack.pop() {
            let mut dir_entries = tokio::fs::read_dir(&current_dir).await.map_err(|e| {
                NameServiceError::storage(format!("Failed to read directory {current_dir:?}: {e}"))
            })?;

            while let Some(entry) = dir_entries.next_entry().await.map_err(|e| {
                NameServiceError::storage(format!("Failed to read directory entry: {e}"))
            })? {
                let path = entry.path();

                // Bindings (`{name}/@binding.json`) and the dropped-ledger
                // registry (`@dropped/`) sit beside the records; `@` is
                // reserved in names and branches, so no record starts with it.
                if entry.file_name().to_string_lossy().starts_with('@') {
                    continue;
                }

                if path.is_dir() {
                    stack.push(path);
                    continue;
                }

                if !path.is_file() {
                    continue;
                }

                let file_name = entry.file_name().to_string_lossy().to_string();

                // Sidecars (`.index.json`, `.snapshots.json`) are not skipped
                // by name: a branch may be named `x.index`. `read_record_at`
                // tells them apart by content.
                if file_name.ends_with(".lock")
                    || file_name.ends_with(".tmp")
                    || !file_name.ends_with(".json")
                {
                    continue;
                }

                if let Ok(relative) = path.strip_prefix(root) {
                    paths.push(relative.to_path_buf());
                }
            }
        }

        Ok(paths)
    }

    /// Read and deserialize JSON from a `fluree:file://` address.
    ///
    /// Returns `None` if the address does not exist (NotFound error from storage).
    async fn read_json_from_address<T: for<'de> Deserialize<'de>>(
        &self,
        address: &str,
    ) -> Result<Option<T>> {
        use fluree_db_core::StorageRead;
        match self.storage.read_bytes(address).await {
            Ok(bytes) => Ok(Some(parse_record(&bytes, address)?)),
            Err(fluree_db_core::Error::NotFound(_)) => Ok(None),
            Err(e) => Err(NameServiceError::from(e)),
        }
    }

    /// Load and merge main record with index file
    async fn load_record(&self, ledger_name: &str, branch: &str) -> Result<Option<NsRecord>> {
        let record = self
            .read_record_at(&format!("{ledger_name}/{branch}"))
            .await?;
        // The file is authoritative for identity. A file whose name/branch
        // differ from the requested ones belongs to another ledger that maps
        // to the same path (`a:b/c` vs `a/b:c`), so this ledger does not exist.
        Ok(record.filter(|r| r.name == ledger_name && r.branch == branch))
    }

    /// Read the ledger record stored at `ns@v3/{relative}.json`, taking its
    /// identity from the file rather than the path: a path does not determine
    /// `name:branch` once names and branches may both contain `/`.
    async fn read_record_at(&self, relative: &str) -> Result<Option<NsRecord>> {
        let index_address = format!("fluree:file://{NS_VERSION}/{relative}.index.json");
        let Some((ledger_id, main)) = self.read_main_at(relative).await? else {
            return Ok(None);
        };

        // Read index file (if exists)
        let index_file: Option<NsIndexFileV2> = self.read_json_from_address(&index_address).await?;

        main.into_record(ledger_id, index_file)
    }

    /// The main file at `ns@v3/{relative}.json`, without its index file, and
    /// the ledger it names. `None` when there is none, or it is not a ledger's
    /// main file.
    async fn read_main_at(&self, relative: &str) -> Result<Option<(LedgerId, NsFileV2)>> {
        use fluree_db_core::StorageRead;
        let main_address = format!("fluree:file://{NS_VERSION}/{relative}.json");

        // Read the main record bytes once.
        let main_bytes = match self.storage.read_bytes(&main_address).await {
            Ok(bytes) => bytes,
            Err(fluree_db_core::Error::NotFound(_)) => return Ok(None),
            Err(e) => return Err(NameServiceError::from(e)),
        };

        // A graph-source record shares the `ns@v3/{name}/{branch}.json` address
        // space with ledger records but uses a different schema (no `f:ledger`).
        // Report it as "not a ledger" (Ok(None)) so single-alias resolution
        // yields a clean not-found and callers fall back to graph-source
        // resolution — instead of failing to deserialize NsFileV2 with a
        // "missing field `f:ledger`" error. This is the single guard shared by
        // all ledger read paths (`lookup`, `branch_records`, `all_records`).
        if Self::is_graph_source_from_bytes(&main_bytes) {
            return Ok(None);
        }

        // Enumeration hands us sidecar keys too (`{branch}.index.json`,
        // `{gs}.snapshots.json`): a branch may legitimately be named
        // `x.index`, so the suffix alone cannot say which file this is.
        if crate::ns_format::has_sidecar_suffix(&main_address)
            && !crate::ns_format::is_ledger_main_record(&main_bytes)
        {
            return Ok(None);
        }

        let main: NsFileV2 = parse_record(&main_bytes, &main_address)?;
        let Some(ledger_id) =
            crate::ns_format::persisted_ledger_id(&main.ledger.id, &main.branch, &main_address)
        else {
            return Ok(None);
        };

        Ok(Some((ledger_id, main)))
    }

    /// The index head the main file of `ledger_name:branch` holds, which a
    /// publish compares with until the index file holds the head.
    async fn inline_index(&self, ledger_name: &str, branch: &str) -> Result<Option<IndexRef>> {
        Ok(self
            .read_main_at(&format!("{ledger_name}/{branch}"))
            .await?
            .and_then(|(_, main)| main.index))
    }

    /// The record of `ledger_name:branch` from its main file alone. Its index
    /// head is the one the main file holds, which may be behind the index
    /// file's.
    async fn load_main_record(&self, ledger_name: &str, branch: &str) -> Result<Option<NsRecord>> {
        let Some((ledger_id, main)) = self
            .read_main_at(&format!("{ledger_name}/{branch}"))
            .await?
        else {
            return Ok(None);
        };
        // As in `load_record`: the file is authoritative for identity.
        Ok(main
            .into_record(ledger_id, None)?
            .filter(|r| r.name == ledger_name && r.branch == branch))
    }

    /// Head pointers only: same files and merge rule as `load_record`, minus
    /// the config/context/status fields.
    async fn load_heads(&self, ledger_name: &str, branch: &str) -> Result<Option<LedgerHeads>> {
        use fluree_db_core::StorageRead;
        let main_address = Self::ns_address(ledger_name, branch);
        let main_bytes = match self.storage.read_bytes(&main_address).await {
            Ok(bytes) => bytes,
            Err(fluree_db_core::Error::NotFound(_)) => return Ok(None),
            Err(e) => return Err(NameServiceError::from(e)),
        };
        if Self::is_graph_source_from_bytes(&main_bytes) {
            return Ok(None);
        }
        let main: NsFileV2 = parse_record(&main_bytes, &main_address)?;
        if main.is_deleted() {
            return Ok(None);
        }
        let index_file: Option<NsIndexFileV2> = self
            .read_json_from_address(&Self::index_address(ledger_name, branch))
            .await?;
        Ok(Some(merge_heads(&main, index_file.as_ref())))
    }

    /// Check if a record file is a graph source record (based on @type).
    /// Matches "f:IndexSource"/"f:MappedSource" compact prefixes and full IRIs.
    async fn is_graph_source_record(&self, name: &str, branch: &str) -> Result<bool> {
        let main_path = self.ns_path(name, branch)?;
        if !main_path.exists() {
            return Ok(false);
        }

        let content = tokio::fs::read_to_string(&main_path)
            .await
            .map_err(|e| NameServiceError::storage(format!("Failed to read {main_path:?}: {e}")))?;

        // Parse just enough to check @type
        let parsed: serde_json::Value =
            parse_record(content.as_bytes(), &main_path.display().to_string())?;
        Ok(Self::is_graph_source_from_json(&parsed))
    }

    /// Check if raw JSON bytes represent a graph source record. Unparseable
    /// bytes are treated as "not a graph source" so the caller surfaces the
    /// underlying deserialization error for the concrete record type.
    fn is_graph_source_from_bytes(bytes: &[u8]) -> bool {
        serde_json::from_slice::<serde_json::Value>(bytes)
            .map(|v| Self::is_graph_source_from_json(&v))
            .unwrap_or(false)
    }

    /// Check if parsed JSON represents a graph source record (exact match).
    /// Matches `"f:"` compact prefixes and full IRIs.
    fn is_graph_source_from_json(parsed: &serde_json::Value) -> bool {
        if let Some(types) = parsed.get("@type").and_then(|t| t.as_array()) {
            for t in types {
                if let Some(s) = t.as_str() {
                    // Match on kind types (f: compact prefix and full IRIs)
                    if s == "f:IndexSource"
                        || s == "f:MappedSource"
                        || s == fluree_vocab::ns_types::INDEX_SOURCE
                        || s == fluree_vocab::ns_types::MAPPED_SOURCE
                    {
                        return true;
                    }
                }
            }
        }
        false
    }

    /// Load a graph source config record and merge with index file
    async fn load_graph_source_record(
        &self,
        name: &str,
        branch: &str,
    ) -> Result<Option<GraphSourceRecord>> {
        let main_address = Self::ns_address(name, branch);
        let index_address = Self::index_address(name, branch);

        // Read main record
        let main_file: Option<GraphSourceNsFileV2> =
            self.read_json_from_address(&main_address).await?;

        let Some(main) = main_file else {
            return Ok(None);
        };

        // Determine graph source type from @type array (exclude the kind types).
        let source_type = main
            .record_type
            .iter()
            .find(|t| {
                !matches!(
                    t.as_str(),
                    "f:IndexSource"
                        | "f:MappedSource"
                        | fluree_vocab::ns_types::INDEX_SOURCE
                        | fluree_vocab::ns_types::MAPPED_SOURCE
                )
            })
            .map(|t| GraphSourceType::from_type_string(t))
            .unwrap_or(GraphSourceType::Unknown("unknown".to_string()));

        // Convert to GraphSourceRecord. The file is authoritative for
        // identity; a different name/branch at this path is another source.
        let graph_source_id = LedgerId::from_persisted_parts(&main.name, &main.branch)?;
        if graph_source_id.name() != name || graph_source_id.branch() != branch {
            return Ok(None);
        }
        let mut record = GraphSourceRecord {
            graph_source_id,
            name: main.name,
            branch: main.branch,
            source_type,
            config: main.config.value,
            dependencies: main.dependencies,
            index_id: None,
            index_t: 0,
            retracted: main.status == "retracted",
        };

        // Read and merge graph source index file (if exists)
        let index_file: Option<GraphSourceIndexFileV2WithT> =
            self.read_json_from_address(&index_address).await?;
        if let Some(index_data) = index_file {
            if index_data.index_t > record.index_t {
                record.index_id = index_data.index.cid.parse::<ContentId>().ok();
                record.index_t = index_data.index_t;
            }
        }

        Ok(Some(record))
    }
}

#[async_trait]
impl crate::NameServiceLookup for FileNameService {
    async fn lookup(&self, ledger_id: &str) -> Result<Option<NsRecord>> {
        let (ledger_name, branch) = split_ledger_id(ledger_id)?;
        // A graph-source record is not a ledger (#1369). `load_record` reports it
        // as Ok(None) so the caller can fall back to the graph-source path.
        crate::lookup_resolved(self, &ledger_name, self.load_record(&ledger_name, &branch)).await
    }

    async fn heads(&self, ledger_id: &str) -> Result<Option<LedgerHeads>> {
        let (ledger_name, branch) = split_ledger_id(ledger_id)?;
        self.load_heads(&ledger_name, &branch).await
    }

    /// The main file and the binding, read together: the main file holds the
    /// commit head, and the binding says whether the record is live.
    async fn live_head(&self, ledger_id: &str) -> Result<Option<LiveHead>> {
        let (name, branch) = split_ledger_id(ledger_id)?;
        let record =
            crate::lookup_resolved(self, &name, self.load_main_record(&name, &branch)).await?;
        Ok(record.filter(|r| !r.retracted).map(LiveHead::from))
    }

    async fn branch_records(&self, ledger_name: &str) -> Result<Vec<NsRecord>> {
        let ledger_dir = self
            .storage
            .path_of(&format!("fluree:file://{NS_VERSION}/{ledger_name}"))?;
        let mut records = Vec::new();

        for relative in Self::walk_ns_json_files(&ledger_dir).await? {
            // Files under `{ledger_name}/` also include nested ledgers
            // (`{ledger_name}/sub/main.json`); the record says which it is.
            // Graph-source records are skipped by `read_record_at` (Ok(None)).
            let relative = format!("{ledger_name}/{}", ns_record_stem(&relative));
            if let Some(record) = self.read_record_at(&relative).await? {
                if record.name == ledger_name {
                    records.push(record);
                }
            }
        }

        crate::read_all_resolved(self, records).await
    }

    async fn all_records(&self) -> Result<Vec<NsRecord>> {
        let records = BranchRecordStore::all_raw_records(self).await?;
        crate::read_all_resolved(self, records).await
    }
}

/// The format marker at `path`, if the store has one.
fn read_format_marker(path: &Path) -> Result<Option<FormatMarker>> {
    match std::fs::read(path) {
        Ok(bytes) => FormatMarker::parse(&bytes).map(Some),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(NameServiceError::storage(format!(
            "reading the format marker: {e}"
        ))),
    }
}

/// Every file under `root`, as a `/`-separated relative path, except lock
/// and staging files.
fn walk_files(root: &Path) -> Result<Vec<String>> {
    let mut files = Vec::new();
    if !root.exists() {
        return Ok(files);
    }
    let mut stack = vec![root.to_path_buf()];
    while let Some(dir) = stack.pop() {
        let entries = std::fs::read_dir(&dir)
            .map_err(|e| NameServiceError::storage(format!("reading {dir:?}: {e}")))?;
        for entry in entries {
            let entry =
                entry.map_err(|e| NameServiceError::storage(format!("reading {dir:?}: {e}")))?;
            let path = entry.path();
            if path.is_dir() {
                stack.push(path);
                continue;
            }
            let name = entry.file_name().to_string_lossy().to_string();
            if name.ends_with(".lock") || name.ends_with(".tmp") || !path.is_file() {
                continue;
            }
            if let Ok(relative) = path.strip_prefix(root) {
                files.push(fluree_db_core::storage::address_path(relative));
            }
        }
    }
    Ok(files)
}

/// How many files under `ns@v2/` changed after the migration, which a
/// binary from before name bindings wrote: this binary does not see them.
fn legacy_writes(base: &Path, marker: &FormatMarker) -> usize {
    let legacy = base.join(LEGACY_NS_VERSION);
    let Ok(files) = walk_files(&legacy) else {
        return 0;
    };
    // The end of the millisecond `migrated_at` truncates: the migration's
    // own retiring of these files happens before it.
    let since =
        std::time::UNIX_EPOCH + std::time::Duration::from_millis(marker.migrated_at as u64 + 1);
    files
        .iter()
        .filter(|relative| {
            std::fs::metadata(legacy.join(relative))
                .and_then(|m| m.modified())
                .is_ok_and(|modified| modified > since)
        })
        .count()
}

fn warn_about_legacy_writes(base: &Path, marker: &FormatMarker) {
    let written = legacy_writes(base, marker);
    if written > 0 {
        tracing::warn!(
            written,
            "{written} nameservice files under {LEGACY_NS_VERSION}/ changed after the migration \
             to {NS_VERSION}/: an older Fluree binary is still using this store, most likely \
             creating a ledger there, which this binary does not see"
        );
    }
}

/// `a/b/main.json` → `a/b/main`, with `/` separators on every platform.
fn ns_record_stem(relative: &std::path::Path) -> String {
    let joined = fluree_db_core::storage::address_path(relative);
    joined
        .strip_suffix(".json")
        .map_or(joined.clone(), str::to_string)
}

#[async_trait]
impl LedgerRegistry for FileNameService {
    async fn get_binding(&self, name: &str) -> Result<Option<Versioned<NameBinding>>> {
        ns_cas::read_versioned(&self.storage, &Self::binding_address(name)).await
    }

    async fn cas_binding(
        &self,
        name: &str,
        expected: Option<u64>,
        new: Option<&NameBinding>,
    ) -> Result<RegistryCas<NameBinding>> {
        ns_cas::cas_versioned(&self.storage, &Self::binding_address(name), expected, new).await
    }

    async fn list_bindings(&self) -> Result<Vec<(String, Versioned<NameBinding>)>> {
        let root = self.storage.base_path().join(NS_VERSION);
        let mut found = Vec::new();
        let mut stack = vec![root.clone()];
        while let Some(dir) = stack.pop() {
            let mut entries = match tokio::fs::read_dir(&dir).await {
                Ok(entries) => entries,
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
                Err(e) => return Err(e.into()),
            };
            while let Some(entry) = entries.next_entry().await? {
                let file_name = entry.file_name().to_string_lossy().to_string();
                let path = entry.path();
                if file_name == "@binding.json" {
                    let Ok(relative) = dir.strip_prefix(&root) else {
                        continue;
                    };
                    let name = relative.to_string_lossy().replace('\\', "/");
                    if let Some(binding) = self.get_binding(&name).await? {
                        found.push((name, binding));
                    }
                } else if !file_name.starts_with('@') && path.is_dir() {
                    stack.push(path);
                }
            }
        }
        Ok(found)
    }

    async fn get_dropped(&self, instance: &InstanceId) -> Result<Option<Versioned<DroppedLedger>>> {
        ns_cas::read_versioned(&self.storage, &Self::dropped_address(instance)).await
    }

    async fn cas_dropped(
        &self,
        instance: &InstanceId,
        expected: Option<u64>,
        new: Option<&DroppedLedger>,
    ) -> Result<RegistryCas<DroppedLedger>> {
        ns_cas::cas_versioned(
            &self.storage,
            &Self::dropped_address(instance),
            expected,
            new,
        )
        .await
    }

    async fn list_dropped(&self) -> Result<Vec<Versioned<DroppedLedger>>> {
        let mut entries = match tokio::fs::read_dir(self.dropped_dir()).await {
            Ok(entries) => entries,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
            Err(e) => return Err(e.into()),
        };
        let mut found = Vec::new();
        while let Some(entry) = entries.next_entry().await? {
            let file_name = entry.file_name().to_string_lossy().to_string();
            let Some(stem) = file_name.strip_suffix(".json") else {
                continue;
            };
            let Ok(instance) = InstanceId::parse(stem) else {
                continue;
            };
            if let Some(dropped) = self.get_dropped(&instance).await? {
                found.push(dropped);
            }
        }
        Ok(found)
    }

    fn max_dropped_entry_bytes(&self) -> Option<usize> {
        None
    }
}

#[async_trait]
impl BranchRecordStore for FileNameService {
    async fn all_raw_records(&self) -> Result<Vec<NsRecord>> {
        let ns_dir = self.storage.base_path().join(NS_VERSION);
        let mut records = Vec::new();

        for relative in Self::walk_ns_json_files(&ns_dir).await? {
            if relative.parent().is_none_or(|p| p.as_os_str().is_empty()) {
                continue;
            }
            // Graph-source records, and ids whose path could alias another
            // ledger's, are skipped by `read_record_at` (Ok(None)).
            // A read failure must not silently shrink the result: callers
            // that decide what to delete treat a missing branch as one with
            // nothing to protect.
            if let Some(record) = self.read_record_at(&ns_record_stem(&relative)).await? {
                records.push(record);
            }
        }
        Ok(records)
    }

    async fn raw_record(&self, ledger_id: &str) -> Result<Option<NsRecord>> {
        let (main, index) = Self::persisted_record_keys(ledger_id)?;
        ns_cas::raw_record(
            &self.storage,
            RecordKeys {
                main: &main,
                index: &index,
            },
        )
        .await
    }

    async fn insert_record(&self, record: &NsRecord) -> Result<Option<NsRecord>> {
        let (main, index) = Self::persisted_record_keys(&record.ledger_id)?;
        ns_cas::insert_record(
            &self.storage,
            RecordKeys {
                main: &main,
                index: &index,
            },
            record,
        )
        .await
    }

    async fn adopt_record(&self, ledger_id: &str, fence: Fence) -> Result<FenceOutcome> {
        let (main, index) = Self::persisted_record_keys(ledger_id)?;
        ns_cas::adopt_record(
            &self.storage,
            RecordKeys {
                main: &main,
                index: &index,
            },
            fence,
        )
        .await
    }

    async fn freeze_record(&self, ledger_id: &str, fence: Fence) -> Result<FenceOutcome> {
        let (main, index) = Self::persisted_record_keys(ledger_id)?;
        ns_cas::freeze_record(
            &self.storage,
            RecordKeys {
                main: &main,
                index: &index,
            },
            fence,
        )
        .await
    }

    async fn thaw_record(&self, ledger_id: &str, fence: Fence) -> Result<FenceOutcome> {
        let (main, index) = Self::record_keys(ledger_id)?;
        ns_cas::thaw_record(
            &self.storage,
            RecordKeys {
                main: &main,
                index: &index,
            },
            fence,
        )
        .await
    }

    async fn delete_record(&self, ledger_id: &str, fence: Fence) -> Result<FenceOutcome> {
        let (main, _) = Self::persisted_record_keys(ledger_id)?;
        ns_cas::delete_record(&self.storage, &main, fence).await
    }
}

#[async_trait]
impl crate::BranchLifecycle for FileNameService {
    async fn reset_head_fenced(
        &self,
        ledger_id: &str,
        basis: WriteBasis,
        snapshot: crate::NsRecordSnapshot,
    ) -> Result<()> {
        let fence = basis.fence;
        let (ledger_name, branch) = split_ledger_id(ledger_id)?;
        let address = Self::ns_address(&ledger_name, &branch);
        let index = snapshot_index(&snapshot);
        let head = snapshot
            .commit_head_id
            .as_ref()
            .map(|id| (snapshot.commit_t, id.to_string()));

        let outcome = self
            .storage
            .compare_and_swap(&address, move |bytes| {
                let current: Option<NsFileV2> = bytes.map(deserialize_json).transpose()?;
                let Some(mut file) = current.filter(|f| !f.is_deleted()) else {
                    return Ok(CasAction::Abort(fence.is_some()));
                };
                if !file.admits(fence) {
                    return Ok(CasAction::Abort(true));
                }
                file.apply_snapshot(&snapshot);
                let new_bytes = serialize_json(&file)?;
                Ok(CasAction::Write(new_bytes))
            })
            .await?;

        match outcome {
            CasOutcome::Written => {}
            CasOutcome::Aborted(true) => return Err(NameServiceError::fenced(ledger_id)),
            CasOutcome::Aborted(false) => return Err(NameServiceError::not_found(ledger_id)),
        }

        // A separate index file wins at an equal or higher `t`, so it is
        // reset too, or the index could not move back.
        let index_address = Self::index_address(&ledger_name, &branch);
        self.storage
            .compare_and_swap(&index_address, move |bytes| {
                let Some(data) = bytes else {
                    return Ok(CasAction::Abort(()));
                };
                let mut file: NsIndexFileV2 = deserialize_json(data)?;
                if !same_index(Some(&file.index), Some(&index)) {
                    file.index_seq += 1;
                }
                file.index = index.clone();
                Ok(CasAction::Write(serialize_json(&file)?))
            })
            .await?;

        // As `publish_commit` does: the commit-CID index lists the head, so a
        // build over it keeps its fast path. Entries the reset replaced stay
        // below it; a build checks their linkage before using them.
        if let Some((commit_t, cid)) = head {
            if let Err(e) = self
                .append_commit_index_entry(&ledger_name, &branch, commit_t, &cid)
                .await
            {
                tracing::debug!(error = %e, ledger_id, commit_t, "commit-index append failed (non-fatal)");
            }
        }

        Ok(())
    }

    async fn pending_commit_cids(
        &self,
        ledger_id: &str,
        since_t: i64,
    ) -> Result<Option<Vec<(i64, ContentId)>>> {
        let (ledger_name, branch) = split_ledger_id(ledger_id)?;
        let path = self.commits_path(&ledger_name, &branch)?;

        // No file = old ledger predating the index; signal fallback to the walk.
        let content = match tokio::fs::read_to_string(&path).await {
            Ok(c) => c,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(e) => return Err(NameServiceError::storage(e.to_string())),
        };

        // Dedup by (t, cid) pair since appends are idempotent, but preserve
        // distinct commits that share the same t (possible in merge DAGs where
        // two branches independently increment t from the same base). Keying
        // on t alone would silently drop one of them, letting an incomplete
        // pending list pass the coverage check in the indexer.
        let mut seen: std::collections::HashSet<(i64, String)> = std::collections::HashSet::new();
        let mut out: Vec<(i64, ContentId)> = Vec::new();
        for line in content.lines() {
            let line = line.trim();
            if line.is_empty() {
                continue;
            }
            let entry: CommitIndexEntry = match serde_json::from_str(line) {
                Ok(e) => e,
                // A torn/partial trailing line can't be trusted; treat the
                // whole index as unusable and fall back to the serial walk.
                Err(_) => return Ok(None),
            };
            if entry.t <= since_t {
                continue;
            }
            let Ok(cid) = entry.cid.parse::<ContentId>() else {
                return Ok(None);
            };
            if seen.insert((entry.t, entry.cid)) {
                out.push((entry.t, cid));
            }
        }
        out.sort_by_key(|(t, _)| *t);

        Ok(Some(out))
    }

    async fn prune_commit_index(&self, ledger_id: &str, up_to_t: i64) -> Result<()> {
        let (ledger_name, branch) = split_ledger_id(ledger_id)?;
        let path = self.commits_path(&ledger_name, &branch)?;

        let content = match tokio::fs::read_to_string(&path).await {
            Ok(c) => c,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
            Err(e) => return Err(NameServiceError::storage(e.to_string())),
        };

        let mut kept = String::with_capacity(content.len());
        for line in content.lines() {
            let line = line.trim();
            if line.is_empty() {
                continue;
            }
            if let Ok(entry) = serde_json::from_str::<CommitIndexEntry>(line) {
                if entry.t > up_to_t {
                    kept.push_str(line);
                    kept.push('\n');
                }
            }
        }

        // Crash-atomic rewrite: write to a temp file in the same dir then
        // rename over the target (a partial write can't truncate the index).
        let mut tmp_os = path.clone().into_os_string();
        tmp_os.push(format!(".tmp.{}", std::process::id()));
        let tmp_path = PathBuf::from(tmp_os);
        tokio::fs::write(&tmp_path, kept.as_bytes())
            .await
            .map_err(|e| NameServiceError::storage(e.to_string()))?;
        if let Err(e) = tokio::fs::rename(&tmp_path, &path).await {
            let _ = tokio::fs::remove_file(&tmp_path).await;
            return Err(NameServiceError::storage(e.to_string()));
        }
        Ok(())
    }
}

/// One line of the append-only commit-CID index (`<branch>.commits.jsonl`).
#[derive(Serialize, Deserialize)]
struct CommitIndexEntry {
    t: i64,
    cid: String,
}

#[async_trait]
impl CommitPublisher for FileNameService {
    async fn publish_commit_fenced(
        &self,
        ledger_id: &str,
        basis: WriteBasis,
        commit_t: i64,
        commit_id: &ContentId,
    ) -> Result<()> {
        let fence = basis.fence;
        let (ledger_name, branch) = split_ledger_id(ledger_id)?;
        let address = Self::ns_address(&ledger_name, &branch);
        let cid_str = commit_id.to_string();
        let cid_c = cid_str.clone();

        let outcome = self
            .storage
            .compare_and_swap(&address, move |bytes| {
                let cid_val = Some(cid_c.clone());
                let current: Option<NsFileV2> = bytes.map(deserialize_json).transpose()?;
                // Admitted means a live record: publication never creates one.
                let Some(mut file) = current.filter(|f| main_admits(Some(f), fence)) else {
                    return Ok(CasAction::Abort(Err(FenceRefused)));
                };
                // Strictly monotonic update
                if commit_t <= file.t {
                    return Ok(CasAction::Abort(Ok(())));
                }
                file.commit_cid = cid_val;
                file.t = commit_t;
                Ok(CasAction::Write(serialize_json(&file)?))
            })
            .await?;

        if matches!(outcome, CasOutcome::Aborted(Err(FenceRefused))) {
            return Err(NameServiceError::fenced(ledger_id));
        }
        if matches!(outcome, CasOutcome::Written) {
            if let Err(e) = self
                .append_commit_index_entry(&ledger_name, &branch, commit_t, &cid_str)
                .await
            {
                tracing::debug!(error = %e, ledger_id, commit_t, "commit-index append failed (non-fatal)");
            }
        }

        Ok(())
    }

    fn publishing_ledger_id(&self, ledger_id: &str) -> Option<String> {
        // File nameservice returns the normalized ledger ID for publishing
        LedgerId::parse(ledger_id).ok().map(String::from)
    }
}

impl FileNameService {
    /// Run `write`, an index-file write presenting `fence`, once more when
    /// its refusal was a stale caller's index file, which
    /// [`ns_cas::repair_index_file`] replaces.
    async fn with_index_repair<T, Fut>(
        &self,
        ledger_id: &str,
        fence: Option<Fence>,
        write: impl Fn() -> Fut,
    ) -> Result<T>
    where
        Fut: std::future::Future<Output = Result<T>>,
    {
        let outcome = write().await;
        if matches!(outcome, Err(NameServiceError::Fenced(_))) {
            let (main, index) = Self::record_keys(ledger_id)?;
            let keys = RecordKeys {
                main: &main,
                index: &index,
            };
            if ns_cas::repair_index_file(&self.storage, keys, fence).await? {
                return write().await;
            }
        }
        outcome
    }
}

#[async_trait]
impl IndexPublisher for FileNameService {
    async fn publish_index_fenced(
        &self,
        ledger_id: &str,
        basis: WriteBasis,
        index_t: i64,
        index_id: &ContentId,
    ) -> Result<()> {
        let fence = basis.fence;
        self.with_index_repair(ledger_id, fence, || async move {
            let (ledger_name, branch) = split_ledger_id(ledger_id)?;
            let address = Self::index_address(&ledger_name, &branch);
            let cid_str = index_id.to_string();
            let inline = self.inline_index(&ledger_name, &branch).await?;

            let outcome = self
                .storage
                .compare_and_swap(&address, move |bytes| {
                    let existing: Option<NsIndexFileV2> =
                        bytes.map(deserialize_json).transpose()?;
                    if !index_admits(existing.as_ref(), fence) {
                        return Ok(CasAction::Abort(Err(FenceRefused)));
                    }
                    if !publish_moves_head(
                        existing.as_ref(),
                        fence,
                        inline.as_ref(),
                        index_t,
                        &cid_str,
                        false,
                    ) {
                        return Ok(CasAction::Abort(Ok(())));
                    }

                    let file = NsIndexFileV2 {
                        context: ns_context(),
                        index: IndexRef {
                            cid: Some(cid_str.clone()),
                            t: index_t,
                        },
                        index_seq: next_index_seq(existing.as_ref(), fence),
                        fence,
                        frozen: false,
                        extra: Default::default(),
                    };
                    let new_bytes = serialize_json(&file)?;
                    Ok(CasAction::Write(new_bytes))
                })
                .await?;

            match outcome {
                CasOutcome::Aborted(Err(FenceRefused)) => Err(NameServiceError::fenced(ledger_id)),
                _ => Ok(()),
            }
        })
        .await
    }
}

#[async_trait]
impl AdminPublisher for FileNameService {
    async fn publish_index_allow_equal_fenced(
        &self,
        ledger_id: &str,
        basis: WriteBasis,
        index_t: i64,
        index_id: &ContentId,
    ) -> Result<()> {
        let fence = basis.fence;
        self.with_index_repair(ledger_id, fence, || async move {
            let (ledger_name, branch) = split_ledger_id(ledger_id)?;
            let address = Self::index_address(&ledger_name, &branch);
            let cid_str = index_id.to_string();
            let inline = self.inline_index(&ledger_name, &branch).await?;

            let outcome = self
                .storage
                .compare_and_swap(&address, move |bytes| {
                    let existing: Option<NsIndexFileV2> =
                        bytes.map(deserialize_json).transpose()?;
                    if !index_admits(existing.as_ref(), fence) {
                        return Ok(CasAction::Abort(Err(FenceRefused)));
                    }
                    // Allow equal; the same root again changes nothing.
                    let should_update = publish_moves_head(
                        existing.as_ref(),
                        fence,
                        inline.as_ref(),
                        index_t,
                        &cid_str,
                        true,
                    );

                    if should_update {
                        let file = NsIndexFileV2 {
                            context: ns_context(),
                            index: IndexRef {
                                cid: Some(cid_str.clone()),
                                t: index_t,
                            },
                            index_seq: next_index_seq(existing.as_ref(), fence),
                            fence,
                            frozen: false,
                            extra: Default::default(),
                        };
                        let new_bytes = serialize_json(&file)?;
                        Ok(CasAction::Write(new_bytes))
                    } else {
                        Ok(CasAction::Abort(Ok(())))
                    }
                })
                .await?;

            match outcome {
                CasOutcome::Aborted(Err(FenceRefused)) => Err(NameServiceError::fenced(ledger_id)),
                _ => Ok(()),
            }
        })
        .await
    }

    async fn clear_frozen_index(&self, ledger_id: &str) -> Result<bool> {
        let (ledger_name, branch) = split_ledger_id(ledger_id)?;
        let address = Self::index_address(&ledger_name, &branch);
        let outcome = self
            .storage
            .compare_and_swap(&address, move |bytes| {
                let Some(data) = bytes else {
                    return Ok(CasAction::Abort(false));
                };
                let mut file: NsIndexFileV2 = deserialize_json(data)?;
                if !file.frozen {
                    return Ok(CasAction::Abort(false));
                }
                let cleared = IndexRef { cid: None, t: 0 };
                if !same_index(Some(&file.index), Some(&cleared)) {
                    file.index_seq += 1;
                }
                file.index = cleared;
                Ok(CasAction::Write(serialize_json(&file)?))
            })
            .await?;
        Ok(match outcome {
            CasOutcome::Aborted(cleared) => cleared,
            _ => true,
        })
    }
}

#[async_trait]
impl GraphSourcePublisher for FileNameService {
    async fn publish_graph_source(
        &self,
        name: &str,
        branch: &str,
        source_type: GraphSourceType,
        config: &str,
        dependencies: &[String],
    ) -> Result<()> {
        let address = Self::ns_address(name, branch);
        let name_c = name.to_string();
        let branch_c = branch.to_string();
        let config_c = config.to_string();
        let dependencies_c = dependencies.to_vec();
        let kind_type_str = match source_type.kind() {
            crate::GraphSourceKind::Index => "f:IndexSource".to_string(),
            crate::GraphSourceKind::Mapped => "f:MappedSource".to_string(),
            crate::GraphSourceKind::Ledger => "f:LedgerSource".to_string(),
        };
        let source_type_str = source_type.to_type_string();

        self.storage
            .compare_and_swap::<(), _>(&address, move |bytes| {
                // Publishing config is what creating or reconfiguring a graph
                // source does, so the record comes out active — including a
                // record retracted by an earlier drop. Preserving the
                // retraction here made `drop` then `create` under the same
                // name report success and publish an invisible index.
                // Retraction is `retract_graph_source`'s to set, and the
                // index pointer is left to `publish_graph_source_index`.
                let _ = bytes;
                let status = "ready".to_string();

                let file = GraphSourceNsFileV2 {
                    context: ns_context(),
                    id: format_ledger_id(&name_c, &branch_c),
                    record_type: vec![kind_type_str.clone(), source_type_str.clone()],
                    name: name_c.clone(),
                    branch: branch_c.clone(),
                    config: ConfigRef {
                        value: config_c.clone(),
                    },
                    dependencies: dependencies_c.clone(),
                    status,
                };
                let new_bytes = serialize_json(&file)?;
                Ok(CasAction::<()>::Write(new_bytes))
            })
            .await?;

        Ok(())
    }

    async fn publish_graph_source_index(
        &self,
        name: &str,
        branch: &str,
        index_id: &ContentId,
        index_t: i64,
        _sources: &[(String, u64)],
    ) -> Result<()> {
        let address = Self::index_address(name, branch);
        let cid_str = index_id.to_string();
        let name_c = name.to_string();
        let branch_c = branch.to_string();

        self.storage
            .compare_and_swap(&address, move |bytes| {
                // Strictly monotonic: only update if new_t > existing_t
                if let Some(data) = bytes {
                    let existing: GraphSourceIndexFileV2WithT = deserialize_json(data)?;
                    if index_t <= existing.index_t {
                        return Ok(CasAction::Abort(()));
                    }
                }

                let file = GraphSourceIndexFileV2WithT {
                    context: ns_context(),
                    id: format_ledger_id(&name_c, &branch_c),
                    index: GraphSourceIndexRef {
                        cid: cid_str.clone(),
                    },
                    index_t,
                };
                let new_bytes = serialize_json(&file)?;
                Ok(CasAction::Write(new_bytes))
            })
            .await?;

        Ok(())
    }

    async fn retract_graph_source(&self, name: &str, branch: &str) -> Result<()> {
        let address = Self::ns_address(name, branch);
        self.storage
            .compare_and_swap(&address, move |bytes| {
                let Some(data) = bytes else {
                    return Ok(CasAction::Abort(()));
                };
                let mut file: GraphSourceNsFileV2 = deserialize_json(data)?;
                if file.status == "retracted" {
                    return Ok(CasAction::Abort(()));
                }
                file.status = "retracted".to_string();
                let new_bytes = serialize_json(&file)?;
                Ok(CasAction::Write(new_bytes))
            })
            .await?;

        Ok(())
    }

    async fn reset_graph_source_index(&self, name: &str, branch: &str) -> Result<()> {
        let main: Option<GraphSourceNsFileV2> = self
            .read_json_from_address(&Self::ns_address(name, branch))
            .await?;
        if main.is_some_and(|m| m.status == "retracted") {
            fluree_db_core::StorageWrite::delete(&self.storage, &Self::index_address(name, branch))
                .await?;
        }
        Ok(())
    }

    async fn publish_graph_source_index_allow_equal(
        &self,
        name: &str,
        branch: &str,
        index_id: &ContentId,
        index_t: i64,
        _sources: &[(String, u64)],
    ) -> Result<()> {
        let address = Self::index_address(name, branch);
        let cid_str = index_id.to_string();
        let id = format_ledger_id(name, branch);
        self.storage
            .compare_and_swap(&address, move |bytes| {
                if let Some(data) = bytes {
                    let existing: GraphSourceIndexFileV2WithT = deserialize_json(data)?;
                    if index_t < existing.index_t {
                        return Ok(CasAction::Abort(()));
                    }
                }
                let file = GraphSourceIndexFileV2WithT {
                    context: ns_context(),
                    id: id.clone(),
                    index: GraphSourceIndexRef {
                        cid: cid_str.clone(),
                    },
                    index_t,
                };
                Ok(CasAction::Write(serialize_json(&file)?))
            })
            .await?;
        Ok(())
    }
}

#[async_trait]
impl GraphSourceLookup for FileNameService {
    async fn lookup_graph_source(
        &self,
        graph_source_id: &str,
    ) -> Result<Option<GraphSourceRecord>> {
        let (name, branch) = split_ledger_id(graph_source_id)?;

        // First check if it's a graph source record
        if !self.is_graph_source_record(&name, &branch).await? {
            return Ok(None);
        }

        self.load_graph_source_record(&name, &branch).await
    }

    async fn lookup_any(&self, resource_id: &str) -> Result<NsLookupResult> {
        let (name, branch) = split_ledger_id(resource_id)?;
        let main_path = self.ns_path(&name, &branch)?;

        if !main_path.exists() {
            return Ok(NsLookupResult::NotFound);
        }

        // Check if it's a graph source record
        if self.is_graph_source_record(&name, &branch).await? {
            match self.load_graph_source_record(&name, &branch).await? {
                Some(record) => Ok(NsLookupResult::GraphSource(record)),
                None => Ok(NsLookupResult::NotFound),
            }
        } else {
            // It's a ledger record
            let record = self.load_record(&name, &branch).await?;
            match crate::read_resolved(self, record).await? {
                Some(record) => Ok(NsLookupResult::Ledger(record)),
                None => Ok(NsLookupResult::NotFound),
            }
        }
    }

    async fn all_graph_source_records(&self) -> Result<Vec<GraphSourceRecord>> {
        let ns_dir = self.storage.base_path().join(NS_VERSION);

        if !ns_dir.exists() {
            return Ok(vec![]);
        }

        let mut records = Vec::new();

        // Walk the ns@v3 directory recursively
        let mut stack = vec![ns_dir];

        while let Some(current_dir) = stack.pop() {
            let mut dir_entries = tokio::fs::read_dir(&current_dir).await.map_err(|e| {
                NameServiceError::storage(format!("Failed to read directory {current_dir:?}: {e}"))
            })?;

            while let Some(entry) = dir_entries.next_entry().await.map_err(|e| {
                NameServiceError::storage(format!("Failed to read directory entry: {e}"))
            })? {
                let path = entry.path();

                if path.is_dir() {
                    // Add subdirectory to stack for recursive processing
                    stack.push(path);
                } else if path.is_file() {
                    let file_name = entry.file_name().to_string_lossy().to_string();

                    // Skip index files and snapshot files, only process main .json files
                    if file_name.ends_with(".index.json") || file_name.ends_with(".snapshots.json")
                    {
                        continue;
                    }

                    if file_name.ends_with(".json") {
                        // Extract name and branch from path
                        // Path structure: ns@v3/{name}/{branch}.json or ns@v3/{name}/{subdir}/.../{branch}.json
                        let ns_dir_base = self.storage.base_path().join(NS_VERSION);
                        if let Ok(relative_path) = path.strip_prefix(&ns_dir_base) {
                            // relative_path is like "gs-name/main.json" or "tenant/gs/main.json"
                            let parent = relative_path
                                .parent()
                                .map(|p| p.to_string_lossy().to_string())
                                .unwrap_or_default();
                            let branch = file_name.trim_end_matches(".json");

                            // Check if this is a graph source record
                            if self.is_graph_source_record(&parent, branch).await? {
                                if let Ok(Some(record)) =
                                    self.load_graph_source_record(&parent, branch).await
                                {
                                    records.push(record);
                                }
                            }
                        }
                    }
                }
            }
        }

        Ok(records)
    }
}

#[async_trait]
impl RefLookup for FileNameService {
    async fn get_ref(&self, ledger_id: &str, kind: RefKind) -> Result<Option<RefValue>> {
        let (ledger_name, branch) = split_ledger_id(ledger_id)?;
        match kind {
            RefKind::CommitHead => {
                let address = Self::ns_address(&ledger_name, &branch);
                let main_file: Option<NsFileV2> = self.read_json_from_address(&address).await?;
                match main_file.filter(|f| !f.is_deleted()) {
                    None => Ok(None),
                    Some(f) => Ok(Some(RefValue {
                        id: f
                            .commit_cid
                            .as_deref()
                            .and_then(|s| s.parse::<ContentId>().ok()),
                        t: f.t,
                    })),
                }
            }
            RefKind::IndexHead => Ok(self
                .load_heads(&ledger_name, &branch)
                .await?
                .map(|heads| heads.index)),
        }
    }
}

#[async_trait]
impl RefPublisher for FileNameService {
    async fn compare_and_set_ref_fenced(
        &self,
        ledger_id: &str,
        basis: WriteBasis,
        kind: RefKind,
        expected: Option<&RefValue>,
        new: &RefValue,
    ) -> Result<CasResult> {
        let fence = basis.fence;
        let (ledger_name, branch) = split_ledger_id(ledger_id)?;
        let expected_clone = expected.cloned();
        let new_clone = new.clone();

        match kind {
            RefKind::CommitHead => {
                let address = Self::ns_address(&ledger_name, &branch);

                let phase = std::time::Instant::now();
                let outcome = self
                    .storage
                    .compare_and_swap(&address, move |bytes| {
                        let existing: Option<NsFileV2> = bytes.map(deserialize_json).transpose()?;
                        // Admitted means a live record: publication never
                        // creates one.
                        let Some(mut file) = existing.filter(|f| main_admits(Some(f), fence))
                        else {
                            return Ok(CasAction::Abort(Err(FenceRefused)));
                        };
                        let current_ref = Some(RefValue {
                            id: file
                                .commit_cid
                                .as_deref()
                                .and_then(|s| s.parse::<ContentId>().ok()),
                            t: file.t,
                        });

                        if let Some(conflict) = check_cas_expectation(
                            &expected_clone,
                            &current_ref,
                            false,
                            ref_values_match,
                            |actual| CasResult::Conflict { actual },
                        ) {
                            return Ok(CasAction::Abort(Ok(conflict)));
                        }
                        // Monotonic guard: CommitHead requires strict new.t > current.t
                        if new_clone.t <= file.t {
                            return Ok(CasAction::Abort(Ok(CasResult::Conflict {
                                actual: current_ref,
                            })));
                        }

                        // CID goes into the commit_cid field.
                        file.commit_cid =
                            new_clone.id.as_ref().map(std::string::ToString::to_string);
                        file.t = new_clone.t;

                        let new_bytes = serialize_json(&file)?;
                        Ok(CasAction::Write(new_bytes))
                    })
                    .await?;

                let result = match outcome {
                    CasOutcome::Written => CasResult::Updated,
                    CasOutcome::Aborted(Ok(r)) => r,
                    CasOutcome::Aborted(Err(FenceRefused)) => {
                        return Err(NameServiceError::fenced(ledger_id))
                    }
                };
                let cas_us = phase.elapsed().as_micros() as u64;
                let phase = std::time::Instant::now();

                // Mirror the advanced head into the commit-CID index so
                // incremental indexing can discover the chain without a serial
                // DAG walk. The normal `fluree.insert_*` commit publishes its
                // head through this path (transact/commit.rs → compare_and_set_ref
                // / fast_forward_commit). Best-effort; never fail the publish.
                if matches!(result, CasResult::Updated) {
                    if let Some(cid) = new.id.as_ref() {
                        // Appended off this call: the publish is inside a
                        // ledger's commit window, and the index is a
                        // discovery accelerator whose reader sorts by `t`
                        // and falls back to the chain walk for any gap, so
                        // neither ordering nor timing is load-bearing.
                        let line = commit_index_line(new.t, &cid.to_string());
                        let ledger_id = ledger_id.to_string();
                        let t = new.t;
                        match self.commits_path(&ledger_name, &branch) {
                            Ok(path) => spawn_detached(async move {
                                if let Err(e) = append_commit_index_line(&path, &line).await {
                                    tracing::debug!(error = %e, ledger_id, t, "commit-index append failed (non-fatal)");
                                }
                            }),
                            Err(e) => {
                                tracing::debug!(error = %e, ledger_id, t, "commit-index append skipped (non-fatal)");
                            }
                        }
                    }
                }

                tracing::debug!(
                    target: "fluree::write_path",
                    cas_us,
                    index_us = phase.elapsed().as_micros() as u64,
                    "publish phases"
                );
                Ok(result)
            }

            RefKind::IndexHead => {
                let (main, index) = Self::record_keys(ledger_id)?;
                let keys = RecordKeys {
                    main: &main,
                    index: &index,
                };
                self.with_index_repair(ledger_id, fence, || {
                    ns_cas::cas_index_head(&self.storage, keys, ledger_id, fence, expected, new)
                })
                .await
            }
        }
    }
}

// ---------------------------------------------------------------------------
// V2 Extension: StatusPublisher and ConfigPublisher
// ---------------------------------------------------------------------------

#[async_trait]
impl StatusLookup for FileNameService {
    async fn get_status(&self, ledger_id: &str) -> Result<Option<StatusValue>> {
        let (ledger_name, branch) = split_ledger_id(ledger_id)?;
        let address = Self::ns_address(&ledger_name, &branch);

        let main_file: Option<NsFileV2> = self.read_json_from_address(&address).await?;

        Ok(main_file
            .filter(|f| !f.is_deleted())
            .map(|f| f.to_status_value()))
    }
}

#[async_trait]
impl StatusPublisher for FileNameService {
    async fn push_status_fenced(
        &self,
        ledger_id: &str,
        fence: Option<Fence>,
        expected: Option<&StatusValue>,
        new: &StatusValue,
    ) -> Result<StatusCasResult> {
        let (ledger_name, branch) = split_ledger_id(ledger_id)?;
        let address = Self::ns_address(&ledger_name, &branch);

        // Clone values for the closure
        let expected_clone = expected.cloned();
        let new_clone = new.clone();

        let outcome = self
            .storage
            .compare_and_swap(&address, move |bytes| {
                let existing: Option<NsFileV2> = bytes.map(deserialize_json).transpose()?;
                if !main_admits(existing.as_ref(), fence) {
                    return Ok(CasAction::Abort(Err(FenceRefused)));
                }

                let current = existing.as_ref().map(NsFileV2::to_status_value);

                if let Some(conflict) = check_cas_expectation(
                    &expected_clone,
                    &current,
                    false,
                    |exp, actual| exp.v == actual.v && exp.payload == actual.payload,
                    |actual| StatusCasResult::Conflict { actual },
                ) {
                    return Ok(CasAction::Abort(Ok(conflict)));
                }

                // Monotonic guard: new.v > current.v
                let current_v = current.as_ref().map(|c| c.v).unwrap_or(0);
                if new_clone.v <= current_v {
                    return Ok(CasAction::Abort(Ok(StatusCasResult::Conflict {
                        actual: current,
                    })));
                }

                // Apply update
                let mut file = existing.unwrap();
                file.status = new_clone.payload.state.clone();
                file.status_v = Some(new_clone.v);
                file.status_meta = if new_clone.payload.extra.is_empty() {
                    None
                } else {
                    Some(new_clone.payload.extra.clone())
                };

                let new_bytes = serialize_json(&file)?;
                Ok(CasAction::Write(new_bytes))
            })
            .await?;

        match outcome {
            CasOutcome::Written => Ok(StatusCasResult::Updated),
            CasOutcome::Aborted(Ok(r)) => Ok(r),
            CasOutcome::Aborted(Err(FenceRefused)) => Err(NameServiceError::fenced(ledger_id)),
        }
    }
}

#[async_trait]
impl crate::ReasoningIndexesLookup for FileNameService {
    async fn get_reasoning_indexes(
        &self,
        ledger_id: &str,
    ) -> Result<Option<crate::ReasoningIndexes>> {
        let (ledger_name, branch) = split_ledger_id(ledger_id)?;
        let key = Self::ns_address(&ledger_name, &branch);
        crate::ns_cas::read_reasoning_indexes(&self.storage, &key).await
    }
}

#[async_trait]
impl crate::ReasoningIndexesPublisher for FileNameService {
    async fn push_reasoning_indexes_fenced(
        &self,
        ledger_id: &str,
        fence: Option<Fence>,
        expected_v: i64,
        new: &crate::ReasoningIndexes,
    ) -> Result<crate::ReasoningIndexesCasResult> {
        let (ledger_name, branch) = split_ledger_id(ledger_id)?;
        let key = Self::ns_address(&ledger_name, &branch);
        crate::ns_cas::push_reasoning_indexes(
            &self.storage,
            &key,
            ledger_id,
            fence,
            expected_v,
            new,
        )
        .await
    }

    fn max_reasoning_indexes_bytes(&self) -> Option<usize> {
        None
    }
}

#[async_trait]
impl ConfigLookup for FileNameService {
    async fn get_config(&self, ledger_id: &str) -> Result<Option<ConfigValue>> {
        let (ledger_name, branch) = split_ledger_id(ledger_id)?;
        let address = Self::ns_address(&ledger_name, &branch);

        let main_file: Option<NsFileV2> = self.read_json_from_address(&address).await?;

        Ok(main_file
            .filter(|f| !f.is_deleted())
            .map(|f| f.to_config_value()))
    }
}

#[async_trait]
impl ConfigPublisher for FileNameService {
    async fn push_config_fenced(
        &self,
        ledger_id: &str,
        fence: Option<Fence>,
        expected: Option<&ConfigValue>,
        new: &ConfigValue,
    ) -> Result<ConfigCasResult> {
        let (ledger_name, branch) = split_ledger_id(ledger_id)?;
        let address = Self::ns_address(&ledger_name, &branch);

        // Clone values for the closure
        let expected_clone = expected.cloned();
        let new_clone = new.clone();

        let outcome = self
            .storage
            .compare_and_swap(&address, move |bytes| {
                let existing: Option<NsFileV2> = bytes.map(deserialize_json).transpose()?;
                if !main_admits(existing.as_ref(), fence) {
                    return Ok(CasAction::Abort(Err(FenceRefused)));
                }

                let current = existing.as_ref().map(NsFileV2::to_config_value);

                if let Some(conflict) = check_cas_expectation(
                    &expected_clone,
                    &current,
                    false,
                    |exp, actual| exp.v == actual.v && exp.payload == actual.payload,
                    |actual| ConfigCasResult::Conflict { actual },
                ) {
                    return Ok(CasAction::Abort(Ok(conflict)));
                }

                // Monotonic guard: new.v > current.v
                let current_v = current.as_ref().map(|c| c.v).unwrap_or(0);
                if new_clone.v <= current_v {
                    return Ok(CasAction::Abort(Ok(ConfigCasResult::Conflict {
                        actual: current,
                    })));
                }

                // Apply update
                let mut file = existing.unwrap();
                file.config_v = Some(new_clone.v);

                if let Some(ref payload) = new_clone.payload {
                    // Write CID to field (CID-only)
                    file.default_context_cid = payload
                        .default_context
                        .as_ref()
                        .map(std::string::ToString::to_string);
                    file.config_meta = if payload.extra.is_empty() {
                        None
                    } else {
                        Some(payload.extra.clone())
                    };
                    file.config_cid = payload
                        .config_id
                        .as_ref()
                        .map(std::string::ToString::to_string);
                } else {
                    file.default_context_cid = None;
                    file.config_meta = None;
                    file.config_cid = None;
                }

                let new_bytes = serialize_json(&file)?;
                Ok(CasAction::Write(new_bytes))
            })
            .await?;

        match outcome {
            CasOutcome::Written => Ok(ConfigCasResult::Updated),
            CasOutcome::Aborted(Ok(r)) => Ok(r),
            CasOutcome::Aborted(Err(FenceRefused)) => Err(NameServiceError::fenced(ledger_id)),
        }
    }
}

#[cfg(test)]
mod lifecycle_conformance {
    crate::lifecycle_conformance_tests!({
        let dir = tempfile::tempdir().unwrap();
        (super::FileNameService::new(dir.path()), dir)
    });
}

#[cfg(test)]
mod purge_conformance {
    crate::purge_conformance_tests!({
        let dir = tempfile::tempdir().unwrap();
        (super::FileNameService::new(dir.path()), dir)
    });
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::testing::CurrentFence;
    use crate::NameServiceLookup;
    use fluree_db_core::ContentKind;
    use tempfile::TempDir;

    /// Write `record` as a binary from before name bindings would have: under
    /// `ns@v2/`, unfenced, with its index head in the index file.
    fn write_legacy_record(root: &Path, record: &NsRecord) {
        let dir = root.join(LEGACY_NS_VERSION).join(&record.name);
        std::fs::create_dir_all(&dir).unwrap();
        let main = NsFileV2 {
            index: None,
            ..NsFileV2::for_record(record)
        };
        std::fs::write(
            dir.join(format!("{}.json", record.branch)),
            serde_json::to_vec_pretty(&main).unwrap(),
        )
        .unwrap();
        if let Some(index) = &record.index_head_id {
            let file = NsIndexFileV2 {
                context: ns_context(),
                index: IndexRef {
                    cid: Some(index.to_string()),
                    t: record.index_t,
                },
                index_seq: 0,
                fence: None,
                frozen: false,
                extra: Default::default(),
            };
            std::fs::write(
                dir.join(format!("{}.index.json", record.branch)),
                serde_json::to_vec_pretty(&file).unwrap(),
            )
            .unwrap();
        }
    }

    fn legacy_record(id: &str, t: i64, retracted: bool) -> NsRecord {
        let mut record = NsRecord::new(LedgerId::parse(id).unwrap());
        record.commit_t = t;
        record.commit_head_id = Some(ContentId::new(ContentKind::Commit, id.as_bytes()));
        record.retracted = retracted;
        record
    }

    #[tokio::test]
    async fn migrate_moves_a_legacy_store_to_the_current_address() {
        let temp = TempDir::new().unwrap();
        let mut main = legacy_record("mydb:main", 3, false);
        main.index_head_id = Some(ContentId::new(ContentKind::IndexRoot, b"index"));
        main.index_t = 2;
        write_legacy_record(temp.path(), &main);
        write_legacy_record(temp.path(), &legacy_record("gone:main", 1, true));
        let legacy_bytes = std::fs::read(temp.path().join("ns@v2/mydb/main.json")).unwrap();

        let ns = FileNameService::new(temp.path());
        let report = ns.migrate().await.unwrap().expect("migrated");
        assert_eq!(report.bound, vec!["mydb".to_string()]);
        assert_eq!(report.dropped, vec!["gone".to_string()]);

        let migrated = ns.lookup("mydb:main").await.unwrap().expect("bound");
        assert!(migrated.fence.is_some());
        assert_eq!(migrated.commit_t, 3);
        assert_eq!(migrated.index_head_id, main.index_head_id);
        assert_eq!(migrated.index_t, 2);
        assert!(ns.lookup("gone:main").await.unwrap().is_none());
        assert_eq!(ns.list_dropped().await.unwrap().len(), 1);

        // The old address is retired, its files kept for a rollback, and
        // the marker makes the migration run once.
        assert_eq!(
            std::fs::read(temp.path().join("ns@v2/mydb/main.json")).unwrap(),
            RETIRED_FILE
        );
        assert_eq!(
            std::fs::read(temp.path().join("ns@v2.bak/mydb/main.json")).unwrap(),
            legacy_bytes
        );
        assert!(serde_json::from_slice::<NsFileV2>(RETIRED_FILE).is_err());
        assert!(temp.path().join("ns@v3/@format.json").exists());
        assert!(ns.migrate().await.unwrap().is_none());
    }

    /// What a migration that stopped after its copy leaves: `ns@v2/`'s files
    /// under `ns@v3/`, and the progress marker saying what they were.
    fn stop_after_copy(root: &Path) {
        let legacy = root.join("ns@v2");
        let mut files = Vec::new();
        for relative in walk_files(&legacy).unwrap() {
            let bytes = std::fs::read(legacy.join(&relative)).unwrap();
            let copy = root.join(NS_VERSION).join(&relative);
            std::fs::create_dir_all(copy.parent().unwrap()).unwrap();
            std::fs::write(copy, &bytes).unwrap();
            files.push((relative, bytes));
        }
        std::fs::write(
            root.join(NS_VERSION).join(PROGRESS_MARKER),
            serde_json::to_vec(&ProgressMarker::of(&files)).unwrap(),
        )
        .unwrap();
    }

    /// A migration resuming one that stopped after its copy finishes it
    /// while `ns@v2/` is as the copy found it, and refuses once an older
    /// binary has rewritten or added a record there: binding the copy would
    /// lose those changes.
    #[tokio::test]
    async fn a_resumed_migration_refuses_a_copy_an_older_binary_outdated() {
        let unchanged = TempDir::new().unwrap();
        write_legacy_record(unchanged.path(), &legacy_record("mydb:main", 3, false));
        stop_after_copy(unchanged.path());
        let ns = FileNameService::new(unchanged.path());
        ns.migrate().await.unwrap().expect("resumed");
        assert_eq!(ns.lookup("mydb:main").await.unwrap().unwrap().commit_t, 3);

        for change in ["rewritten", "added"] {
            let temp = TempDir::new().unwrap();
            write_legacy_record(temp.path(), &legacy_record("mydb:main", 3, false));
            stop_after_copy(temp.path());
            let written = match change {
                "rewritten" => legacy_record("mydb:main", 5, false),
                _ => legacy_record("other:main", 1, false),
            };
            write_legacy_record(temp.path(), &written);
            let err = FileNameService::new(temp.path())
                .migrate()
                .await
                .expect_err(change)
                .to_string();
            assert!(err.contains("Delete ns@v3/"), "{change}: {err}");
        }
    }

    /// A migration interrupted after retiring `ns@v2/` resumes without
    /// copying a retired file over the current format or over the kept
    /// original.
    #[tokio::test]
    async fn an_interrupted_retirement_resumes() {
        let temp = TempDir::new().unwrap();
        write_legacy_record(temp.path(), &legacy_record("mydb:main", 3, false));
        let legacy_bytes = std::fs::read(temp.path().join("ns@v2/mydb/main.json")).unwrap();
        let ns = FileNameService::new(temp.path());
        ns.migrate().await.unwrap().expect("migrated");
        std::fs::remove_file(temp.path().join("ns@v3/@format.json")).unwrap();

        ns.migrate().await.unwrap().expect("resumed");
        assert_eq!(
            std::fs::read(temp.path().join("ns@v2.bak/mydb/main.json")).unwrap(),
            legacy_bytes
        );
        assert_eq!(ns.lookup("mydb:main").await.unwrap().unwrap().commit_t, 3);
    }

    #[tokio::test]
    async fn migrate_blocking_runs_on_an_async_runtime_thread() {
        let temp = TempDir::new().unwrap();
        write_legacy_record(temp.path(), &legacy_record("mydb:main", 1, false));
        let ns = FileNameService::new(temp.path());
        let report = ns.migrate_blocking().unwrap().expect("migrated");
        assert_eq!(report.bound, vec!["mydb".to_string()]);
        assert!(ns.migrate_blocking().unwrap().is_none());
        assert!(ns.lookup("mydb:main").await.unwrap().is_some());
    }

    /// A newer binary may add fields to a record; rewriting the record here
    /// keeps them.
    #[tokio::test]
    async fn rewriting_a_record_keeps_fields_this_binary_does_not_know() {
        let temp = TempDir::new().unwrap();
        let ns = FileNameService::new(temp.path());
        let record = crate::lifecycle::create_ledger(&ns, &LedgerId::parse("mydb:main").unwrap())
            .await
            .unwrap();
        let path = temp.path().join(NS_VERSION).join("mydb/main.json");
        let mut file: serde_json::Value =
            serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
        file["f:fromTheFuture"] = serde_json::json!({"kept": true});
        std::fs::write(&path, serde_json::to_vec(&file).unwrap()).unwrap();

        let head = crate::RefValue {
            id: Some(ContentId::new(ContentKind::Commit, b"c")),
            t: 1,
        };
        let current = ns
            .get_ref("mydb:main", crate::RefKind::CommitHead)
            .await
            .unwrap();
        assert_eq!(
            ns.compare_and_set_ref_fenced(
                "mydb:main",
                record.write_basis(),
                crate::RefKind::CommitHead,
                current.as_ref(),
                &head
            )
            .await
            .unwrap(),
            crate::CasResult::Updated
        );
        let file: serde_json::Value =
            serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
        assert_eq!(file["f:t"], 1);
        assert_eq!(file["f:fromTheFuture"], serde_json::json!({"kept": true}));
    }

    #[tokio::test]
    async fn a_store_in_a_newer_format_is_refused() {
        let temp = TempDir::new().unwrap();
        std::fs::create_dir_all(temp.path().join(NS_VERSION)).unwrap();
        std::fs::write(
            temp.path().join(NS_VERSION).join(FORMAT_MARKER),
            br#"{"version": 4, "migrated_at": 0}"#,
        )
        .unwrap();
        let err = FileNameService::new(temp.path())
            .migrate()
            .await
            .unwrap_err();
        assert!(err.to_string().contains("newer"), "{err}");
    }

    /// A file an older binary writes under `ns@v2/` after the migration is
    /// counted, so startup can warn that this binary does not see it.
    #[tokio::test]
    async fn legacy_writes_after_the_migration_are_counted() {
        let temp = TempDir::new().unwrap();
        let legacy = temp.path().join(LEGACY_NS_VERSION).join("mydb");
        std::fs::create_dir_all(&legacy).unwrap();
        let record = NsRecord::new(LedgerId::parse("mydb:main").unwrap());
        std::fs::write(
            legacy.join("main.json"),
            serde_json::to_vec(&NsFileV2::for_record(&record)).unwrap(),
        )
        .unwrap();
        let ns = FileNameService::new(temp.path());
        ns.migrate().await.unwrap().expect("migrated");
        let marker = read_format_marker(&temp.path().join(NS_VERSION).join(FORMAT_MARKER)).unwrap();
        let marker = marker.expect("marker");
        assert_eq!(legacy_writes(temp.path(), &marker), 0);

        std::thread::sleep(std::time::Duration::from_millis(5));
        std::fs::write(legacy.join("dev.json"), b"{}").unwrap();
        assert_eq!(legacy_writes(temp.path(), &marker), 1);
    }

    /// A binding in a state this binary does not know, written by a newer
    /// one, is refused rather than read as a free name: nothing resolves
    /// under it, and no create can claim the name.
    #[tokio::test]
    async fn a_binding_in_an_unknown_state_is_refused() {
        let (temp, ns) = setup().await;
        crate::testing::create(&ns, "mydb:main").await.unwrap();
        let path = temp.path().join(NS_VERSION).join("mydb/@binding.json");
        let text = std::fs::read_to_string(&path).unwrap();
        assert!(text.contains(r#""state": "active""#), "{text}");
        std::fs::write(
            &path,
            text.replace(r#""state": "active""#, r#""state": "archived""#),
        )
        .unwrap();

        assert!(ns.lookup("mydb:main").await.is_err());
        assert!(
            crate::lifecycle::create_ledger(&ns, &LedgerId::parse("mydb:main").unwrap())
                .await
                .is_err()
        );
    }

    /// Create a test ContentId from a label string (deterministic, reproducible).
    fn test_cid(label: &str) -> ContentId {
        ContentId::new(ContentKind::Commit, label.as_bytes())
    }

    async fn setup() -> (TempDir, FileNameService) {
        let temp_dir = TempDir::new().unwrap();
        let ns = FileNameService::new(temp_dir.path());
        (temp_dir, ns)
    }

    #[tokio::test]
    async fn test_file_ns_publish_commit() {
        let (_temp, ns) = setup().await;

        let cid1 = test_cid("commit-1");
        let cid2 = test_cid("commit-2");
        let cid_old = test_cid("commit-old");

        // First publish
        crate::testing::create(&ns, "mydb:main").await.unwrap();
        ns.publish_commit("mydb:main", 1, &cid1).await.unwrap();

        let record = ns.lookup("mydb:main").await.unwrap().unwrap();
        assert_eq!(record.commit_head_id, Some(cid1.clone()));
        assert_eq!(record.commit_t, 1);

        // Higher t should update
        ns.publish_commit("mydb:main", 5, &cid2).await.unwrap();

        let record = ns.lookup("mydb:main").await.unwrap().unwrap();
        assert_eq!(record.commit_head_id, Some(cid2.clone()));
        assert_eq!(record.commit_t, 5);

        // Lower t should be ignored
        ns.publish_commit("mydb:main", 3, &cid_old).await.unwrap();

        let record = ns.lookup("mydb:main").await.unwrap().unwrap();
        assert_eq!(record.commit_head_id, Some(cid2.clone()));
        assert_eq!(record.commit_t, 5);
    }

    #[tokio::test]
    async fn test_file_ns_separate_index_file() {
        let (_temp, ns) = setup().await;

        let commit_cid = test_cid("commit-1");
        let index_cid = ContentId::new(ContentKind::IndexRoot, b"index-1");

        // Publish commit
        crate::testing::create(&ns, "mydb:main").await.unwrap();
        ns.publish_commit("mydb:main", 10, &commit_cid)
            .await
            .unwrap();

        // Publish index (written to separate file)
        ns.publish_index("mydb:main", 5, &index_cid).await.unwrap();

        let record = ns.lookup("mydb:main").await.unwrap().unwrap();
        assert_eq!(record.commit_t, 10);
        assert_eq!(record.index_t, 5);
        assert_eq!(record.index_head_id, Some(index_cid));
        assert!(record.has_novelty());
    }

    #[tokio::test]
    async fn test_file_ns_index_merge_rule() {
        let (temp, ns) = setup().await;

        let commit_cid = test_cid("commit-1");
        let index_new_cid = ContentId::new(ContentKind::IndexRoot, b"index-new");

        // Publish commit with embedded index
        crate::testing::create(&ns, "mydb:main").await.unwrap();
        ns.publish_commit("mydb:main", 10, &commit_cid)
            .await
            .unwrap();

        // Manually add index to main file
        let main_path = temp.path().join("ns@v3/mydb/main.json");
        let index_old_cid = ContentId::new(ContentKind::IndexRoot, b"index-old");
        let mut content: NsFileV2 =
            serde_json::from_str(&tokio::fs::read_to_string(&main_path).await.unwrap()).unwrap();
        content.index = Some(IndexRef {
            cid: Some(index_old_cid.to_string()),
            t: 5,
        });
        tokio::fs::write(&main_path, serde_json::to_string_pretty(&content).unwrap())
            .await
            .unwrap();

        // Publish newer index to separate file
        ns.publish_index("mydb:main", 8, &index_new_cid)
            .await
            .unwrap();

        // Lookup should prefer the index file (8 >= 5)
        let record = ns.lookup("mydb:main").await.unwrap().unwrap();
        assert_eq!(record.index_head_id, Some(index_new_cid));
        assert_eq!(record.index_t, 8);
    }

    /// Enumeration takes identity from each record, never from its path:
    /// nested names, legacy `/` branches, and branches spelled like sidecar
    /// files all round-trip (a record missing here reads as unprotected to GC).
    #[tokio::test]
    async fn test_file_ns_enumeration_round_trips_ambiguous_layouts() {
        let (_temp, ns) = setup().await;
        for id in [
            "acme:main",
            "acme/inventory:main",
            "mydb:release/v1.0",
            "mydb:feature.index",
            "mydb:main.json",
        ] {
            crate::testing::create(&ns, id).await.unwrap();
            ns.publish_commit(id, 1, &test_cid(id)).await.unwrap();
        }

        let mut all: Vec<String> = ns
            .all_records()
            .await
            .unwrap()
            .into_iter()
            .map(|r| {
                assert_eq!(r.ledger_id, format!("{}:{}", r.name, r.branch));
                r.ledger_id.to_string()
            })
            .collect();
        all.sort();
        assert_eq!(
            all,
            [
                "acme/inventory:main",
                "acme:main",
                "mydb:feature.index",
                "mydb:main.json",
                "mydb:release/v1.0"
            ]
        );

        let acme: Vec<_> = ns.branch_records("acme").await.unwrap();
        assert_eq!(acme.len(), 1, "nested ledger is not a branch: {acme:?}");
        let mut mydb: Vec<String> = ns
            .branch_records("mydb")
            .await
            .unwrap()
            .into_iter()
            .map(|r| r.branch)
            .collect();
        mydb.sort();
        assert_eq!(mydb, ["feature.index", "main.json", "release/v1.0"]);

        // Same path, different identity: not this ledger.
        assert!(ns.lookup("mydb/release:v1.0").await.unwrap().is_none());
        assert!(ns.lookup("mydb:release/v1.0").await.unwrap().is_some());
    }

    /// A store holding ids an older release accepted but bindings cannot
    /// carry (`@`, `#`) is refused before anything is written, so it still
    /// works with that release; the refusal names every such ledger. A
    /// name whose path can alias another ledger's is skipped, as everywhere.
    #[tokio::test]
    async fn a_store_holding_ids_bindings_cannot_carry_is_left_as_it_was() {
        let temp = TempDir::new().unwrap();
        for (name, branch) in [
            ("plain", "main"),
            ("rep@2026", "main"),
            ("mydb", "feature#1"),
        ] {
            let mut record = NsRecord::new(LedgerId::from_persisted_parts(name, branch).unwrap());
            record.commit_t = 1;
            write_legacy_record(temp.path(), &record);
        }
        write_legacy_record(temp.path(), &legacy_record("unsafeQ:main", 1, false));
        let path = temp.path().join("ns@v2/unsafeQ/main.json");
        let json = std::fs::read_to_string(&path)
            .unwrap()
            .replace("unsafeQ", "/unsafe");
        std::fs::write(&path, json).unwrap();
        let legacy_before = walk_files(&temp.path().join("ns@v2")).unwrap();

        let ns = FileNameService::new(temp.path());
        let err = ns.migrate().await.unwrap_err().to_string();
        for id in ["rep@2026:main", "mydb:feature#1"] {
            assert!(err.contains(id), "{err}");
        }
        assert!(!err.contains("plain") && !err.contains("unsafe"), "{err}");
        assert!(walk_files(&temp.path().join(NS_VERSION))
            .unwrap()
            .is_empty());
        assert_eq!(
            walk_files(&temp.path().join("ns@v2")).unwrap(),
            legacy_before
        );
        assert_ne!(
            std::fs::read(temp.path().join("ns@v2/plain/main.json")).unwrap(),
            RETIRED_FILE
        );
    }

    /// An index file a stale writer left under another fence does not keep
    /// the record's own writer from publishing its index.
    #[tokio::test]
    async fn an_index_file_left_under_another_fence_is_repaired() {
        let (temp, ns) = setup().await;
        let record = crate::testing::create(&ns, "mydb:main").await.unwrap();
        let stale = NsIndexFileV2 {
            context: ns_context(),
            index: IndexRef { cid: None, t: 0 },
            index_seq: 0,
            fence: Some(Fence::generate()),
            frozen: false,
            extra: Default::default(),
        };
        std::fs::write(
            temp.path().join("ns@v3/mydb/main.index.json"),
            serde_json::to_vec(&stale).unwrap(),
        )
        .unwrap();

        let index = ContentId::new(ContentKind::IndexRoot, b"index");
        ns.publish_index_fenced("mydb:main", record.write_basis(), 5, &index)
            .await
            .unwrap();
        let after = ns.lookup("mydb:main").await.unwrap().unwrap();
        assert_eq!((after.index_head_id, after.index_t), (Some(index), 5));
    }

    #[tokio::test]
    async fn test_file_ns_all_records() {
        let (_temp, ns) = setup().await;

        crate::testing::create(&ns, "db1:main").await.unwrap();
        ns.publish_commit("db1:main", 1, &test_cid("commit-1"))
            .await
            .unwrap();
        crate::testing::create(&ns, "db2:main").await.unwrap();
        ns.publish_commit("db2:main", 1, &test_cid("commit-2"))
            .await
            .unwrap();
        crate::testing::create(&ns, "db3:dev").await.unwrap();
        ns.publish_commit("db3:dev", 1, &test_cid("commit-3"))
            .await
            .unwrap();

        let records = ns.all_records().await.unwrap();
        assert_eq!(records.len(), 3);
    }

    #[tokio::test]
    async fn test_file_ns_ledger_with_slash() {
        let (_temp, ns) = setup().await;

        crate::testing::create(&ns, "tenant/customers:main")
            .await
            .unwrap();
        ns.publish_commit("tenant/customers:main", 1, &test_cid("commit-1"))
            .await
            .unwrap();

        let record = ns.lookup("tenant/customers:main").await.unwrap().unwrap();
        assert_eq!(record.name, "tenant/customers");
        assert_eq!(record.branch, "main");
    }

    /// Each file the nameservice names for a ledger is the file its storage
    /// address names, under the data directory. A name or branch with a `..`
    /// component names no file.
    #[tokio::test]
    async fn record_paths_stay_inside_the_data_directory() {
        let (temp, ns) = setup().await;
        let root = temp.path();
        for (name, branch) in [
            ("mydb", "main"),
            ("tenant/db", "dev"),
            ("mydb", "/x/b"),
            ("http", "//example.org/g"),
        ] {
            let paths = [
                ns.ns_path(name, branch).unwrap(),
                ns.commits_path(name, branch).unwrap(),
            ];
            for path in &paths {
                assert!(
                    path.starts_with(root),
                    "{name}:{branch}: {}",
                    path.display()
                );
            }
            let address = FileNameService::ns_address(name, branch);
            assert_eq!(paths[0], ns.storage.path_of(&address).unwrap());
        }
        for (name, branch) in [("../beside", "main"), ("mydb", "../../beside")] {
            assert!(ns.ns_path(name, branch).is_err(), "{name}:{branch}");
            assert!(ns.commits_path(name, branch).is_err(), "{name}:{branch}");
        }
        assert!(ns.branch_records("../beside").await.is_err());
    }

    /// A branch whose name begins with `/` is no ledger address: publishing
    /// and looking it up are refused, and nothing is written for it. A record
    /// an older version wrote for one stays under the ledger's directory
    /// until it is frozen and deleted, which a whole-ledger drop does from
    /// the listed record's own id.
    #[tokio::test]
    async fn a_branch_beginning_with_a_slash_is_refused_but_its_record_can_be_dropped() {
        let (temp, ns) = setup().await;
        // Rooted in this test's directory, so the name stays inside it however
        // it is read.
        let branch = format!("{}/legacy", temp.path().display());
        assert!(branch.starts_with('/'));
        let ledger_id = format!("lg:{branch}");
        let record = ns.ns_path("lg", &branch).unwrap();
        assert!(record.starts_with(temp.path().join(NS_VERSION).join("lg")));

        let refused = ns
            .publish_commit(&ledger_id, 1, &test_cid("commit-1"))
            .await;
        assert!(matches!(refused, Err(NameServiceError::InvalidId(_))));
        assert!(!record.exists());
        assert!(!PathBuf::from(format!("{branch}.json")).exists());

        crate::testing::create(&ns, "lg:placeholder").await.unwrap();
        ns.publish_commit("lg:placeholder", 1, &test_cid("commit-1"))
            .await
            .unwrap();
        let placeholder = ns.ns_path("lg", "placeholder").unwrap();
        let json = std::fs::read_to_string(&placeholder)
            .unwrap()
            .replace("placeholder", &branch);
        std::fs::remove_file(&placeholder).unwrap();
        std::fs::create_dir_all(record.parent().unwrap()).unwrap();
        std::fs::write(&record, &json).unwrap();

        let lookup = ns.lookup(&ledger_id).await;
        assert!(matches!(lookup, Err(NameServiceError::InvalidId(_))));
        let name = fluree_db_core::LedgerName::parse("lg").unwrap();
        let dropped = crate::lifecycle::begin_drop_branch(&ns, &name, &branch).await;
        assert!(dropped.is_err(), "{dropped:?}");
        assert_eq!(std::fs::read_to_string(&record).unwrap(), json);

        let listed = ns.all_raw_records().await.unwrap();
        assert_eq!(listed.len(), 1, "{listed:?}");
        assert_eq!(listed[0].ledger_id.as_ref(), ledger_id);
        let fence = listed[0].fence.expect("fenced");
        assert_eq!(
            ns.freeze_record(&ledger_id, fence).await.unwrap(),
            FenceOutcome::Applied
        );
        assert!(ns.raw_record(&ledger_id).await.unwrap().unwrap().frozen);
        assert_eq!(
            ns.delete_record(&ledger_id, fence).await.unwrap(),
            FenceOutcome::Applied
        );
        assert!(ns.raw_record(&ledger_id).await.unwrap().is_none());
        assert!(ns.all_raw_records().await.unwrap().is_empty());
    }

    // ========== Graph Source Tests ==========

    #[tokio::test]
    async fn lookup_skips_graph_source_records() {
        // Regression for #1369: the ledger `lookup` must not deserialize a
        // graph-source record as a ledger `NsFileV2` (which lacks `f:ledger`).
        // Before the fix this returned a "missing field f:ledger" error.
        let (_temp, ns) = setup().await;
        ns.publish_graph_source("actor", "main", GraphSourceType::Bm25, r"{}", &[])
            .await
            .unwrap();
        let record = ns
            .lookup("actor:main")
            .await
            .expect("lookup of a graph-source alias must not error");
        assert!(record.is_none(), "a graph source is not a ledger record");
    }

    #[tokio::test]
    async fn test_graph_source_publish_and_lookup() {
        let (_temp, ns) = setup().await;

        let config = r#"{"k1":1.2,"b":0.75}"#;
        let deps = vec!["source-ledger:main".to_string()];

        ns.publish_graph_source("my-search", "main", GraphSourceType::Bm25, config, &deps)
            .await
            .unwrap();

        let record = ns
            .lookup_graph_source("my-search:main")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(record.name, "my-search");
        assert_eq!(record.branch, "main");
        assert_eq!(record.source_type, GraphSourceType::Bm25);
        assert_eq!(record.config, config);
        assert_eq!(record.dependencies, deps);
        assert_eq!(record.index_id, None);
        assert_eq!(record.index_t, 0);
        assert!(!record.retracted);
    }

    #[tokio::test]
    async fn test_graph_source_publish_index_merge() {
        let (_temp, ns) = setup().await;

        let config = r#"{"k1":1.2}"#;
        let deps = vec!["source:main".to_string()];

        // Publish graph source config
        ns.publish_graph_source("my-gs", "main", GraphSourceType::Bm25, config, &deps)
            .await
            .unwrap();

        // Publish graph source index
        let gs_index_cid = ContentId::new(ContentKind::IndexRoot, b"gs-index-1");
        ns.publish_graph_source_index("my-gs", "main", &gs_index_cid, 42, &[])
            .await
            .unwrap();

        // Lookup should merge config + index
        let record = ns.lookup_graph_source("my-gs:main").await.unwrap().unwrap();
        assert_eq!(record.config, config);
        assert_eq!(record.index_id, Some(gs_index_cid));
        assert_eq!(record.index_t, 42);
    }

    #[tokio::test]
    async fn test_graph_source_index_monotonic_update() {
        let (_temp, ns) = setup().await;

        let config = r"{}";
        ns.publish_graph_source("gs", "main", GraphSourceType::Bm25, config, &[])
            .await
            .unwrap();

        // First index publish
        let gs_cid_v1 = ContentId::new(ContentKind::IndexRoot, b"index-v1");
        let gs_cid_v2 = ContentId::new(ContentKind::IndexRoot, b"index-v2");
        let gs_cid_old = ContentId::new(ContentKind::IndexRoot, b"index-old");
        let gs_cid_same = ContentId::new(ContentKind::IndexRoot, b"index-same");

        ns.publish_graph_source_index("gs", "main", &gs_cid_v1, 10, &[])
            .await
            .unwrap();

        // Higher t should update
        ns.publish_graph_source_index("gs", "main", &gs_cid_v2, 20, &[])
            .await
            .unwrap();

        let record = ns.lookup_graph_source("gs:main").await.unwrap().unwrap();
        assert_eq!(record.index_id, Some(gs_cid_v2.clone()));
        assert_eq!(record.index_t, 20);

        // Lower t should be ignored (monotonic rule)
        ns.publish_graph_source_index("gs", "main", &gs_cid_old, 15, &[])
            .await
            .unwrap();

        let record = ns.lookup_graph_source("gs:main").await.unwrap().unwrap();
        assert_eq!(record.index_id, Some(gs_cid_v2.clone()));
        assert_eq!(record.index_t, 20);

        // Equal t should also be ignored
        ns.publish_graph_source_index("gs", "main", &gs_cid_same, 20, &[])
            .await
            .unwrap();

        let record = ns.lookup_graph_source("gs:main").await.unwrap().unwrap();
        assert_eq!(record.index_id, Some(gs_cid_v2));
    }

    #[tokio::test]
    async fn test_graph_source_retract() {
        let (_temp, ns) = setup().await;

        ns.publish_graph_source("gs", "main", GraphSourceType::Bm25, "{}", &[])
            .await
            .unwrap();

        let record = ns.lookup_graph_source("gs:main").await.unwrap().unwrap();
        assert!(!record.retracted);

        ns.retract_graph_source("gs", "main").await.unwrap();

        let record = ns.lookup_graph_source("gs:main").await.unwrap().unwrap();
        assert!(record.retracted);
    }

    #[tokio::test]
    async fn test_graph_source_recreate_after_retract_is_active() {
        let (_temp, ns) = setup().await;

        ns.publish_graph_source("gs", "main", GraphSourceType::Bm25, "{}", &[])
            .await
            .unwrap();
        ns.retract_graph_source("gs", "main").await.unwrap();
        assert!(
            ns.lookup_graph_source("gs:main")
                .await
                .unwrap()
                .unwrap()
                .retracted
        );

        ns.publish_graph_source("gs", "main", GraphSourceType::Bm25, "{\"v\":2}", &[])
            .await
            .unwrap();
        let record = ns.lookup_graph_source("gs:main").await.unwrap().unwrap();
        assert!(
            !record.retracted,
            "a re-published graph source is active again"
        );
        assert_eq!(record.config, "{\"v\":2}");
    }

    #[tokio::test]
    async fn test_graph_source_lookup_any_distinguishes_types() {
        let (_temp, ns) = setup().await;

        // Create a regular ledger
        crate::testing::create(&ns, "ledger:main").await.unwrap();
        ns.publish_commit("ledger:main", 1, &test_cid("commit-1"))
            .await
            .unwrap();

        // Create a graph source
        ns.publish_graph_source("gs", "main", GraphSourceType::Bm25, "{}", &[])
            .await
            .unwrap();

        // lookup_any should return correct type
        match ns.lookup_any("ledger:main").await.unwrap() {
            NsLookupResult::Ledger(r) => assert_eq!(r.name, "ledger"),
            other => panic!("Expected Ledger, got {other:?}"),
        }

        match ns.lookup_any("gs:main").await.unwrap() {
            NsLookupResult::GraphSource(r) => assert_eq!(r.name, "gs"),
            other => panic!("Expected GraphSource, got {other:?}"),
        }

        // Non-existent should return NotFound
        match ns.lookup_any("nonexistent:main").await.unwrap() {
            NsLookupResult::NotFound => {}
            other => panic!("Expected NotFound, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn test_graph_source_lookup_returns_none_for_ledger() {
        let (_temp, ns) = setup().await;

        // Create a regular ledger
        crate::testing::create(&ns, "ledger:main").await.unwrap();
        ns.publish_commit("ledger:main", 1, &test_cid("commit-1"))
            .await
            .unwrap();

        // lookup_graph_source should return None for a ledger
        let result = ns.lookup_graph_source("ledger:main").await.unwrap();
        assert!(result.is_none());
    }

    /// The graph-source skip is now a single guard fused into `load_record`, so
    /// the listing paths (`branch_records` / `all_records`) must keep excluding
    /// graph-source records without their own pre-check. A coexisting real ledger
    /// still resolves (#1369).
    #[tokio::test]
    async fn test_listings_exclude_graph_source_records() {
        let (_temp, ns) = setup().await;

        crate::testing::create(&ns, "realdb:main").await.unwrap();
        ns.publish_commit("realdb:main", 1, &test_cid("commit-1"))
            .await
            .unwrap();
        ns.publish_graph_source("gs", "main", GraphSourceType::Iceberg, "{}", &[])
            .await
            .unwrap();

        // The real ledger resolves; the graph-source alias is a clean not-found.
        assert!(ns.lookup("realdb:main").await.unwrap().is_some());
        assert!(matches!(ns.lookup("gs:main").await, Ok(None)));

        // branch_records / all_records exclude the graph-source record.
        assert!(ns.branch_records("gs").await.unwrap().is_empty());
        let all = ns.all_records().await.unwrap();
        assert_eq!(all.len(), 1, "all_records should list only the ledger");
        assert_eq!(all[0].ledger_id, "realdb:main");
    }

    #[tokio::test]
    async fn test_graph_source_config_update_preserves_index() {
        let (_temp, ns) = setup().await;

        // Publish initial config
        ns.publish_graph_source("gs", "main", GraphSourceType::Bm25, r#"{"v":1}"#, &[])
            .await
            .unwrap();

        // Publish index
        let gs_idx_cid = ContentId::new(ContentKind::IndexRoot, b"gs-index-1");
        ns.publish_graph_source_index("gs", "main", &gs_idx_cid, 10, &[])
            .await
            .unwrap();

        // Update config (should not affect index)
        ns.publish_graph_source("gs", "main", GraphSourceType::Bm25, r#"{"v":2}"#, &[])
            .await
            .unwrap();

        let record = ns.lookup_graph_source("gs:main").await.unwrap().unwrap();
        assert_eq!(record.config, r#"{"v":2}"#);
        // Index should still be present (from separate file)
        assert_eq!(record.index_id, Some(gs_idx_cid));
        assert_eq!(record.index_t, 10);
    }

    #[tokio::test]
    async fn test_graph_source_type_variants() {
        let (_temp, ns) = setup().await;

        // Test different graph source types
        ns.publish_graph_source("bm25-gs", "main", GraphSourceType::Bm25, "{}", &[])
            .await
            .unwrap();
        ns.publish_graph_source("r2rml-gs", "main", GraphSourceType::R2rml, "{}", &[])
            .await
            .unwrap();
        ns.publish_graph_source("iceberg-gs", "main", GraphSourceType::Iceberg, "{}", &[])
            .await
            .unwrap();
        ns.publish_graph_source(
            "custom-gs",
            "main",
            GraphSourceType::Unknown("f:CustomType".to_string()),
            "{}",
            &[],
        )
        .await
        .unwrap();

        assert_eq!(
            ns.lookup_graph_source("bm25-gs:main")
                .await
                .unwrap()
                .unwrap()
                .source_type,
            GraphSourceType::Bm25
        );
        assert_eq!(
            ns.lookup_graph_source("r2rml-gs:main")
                .await
                .unwrap()
                .unwrap()
                .source_type,
            GraphSourceType::R2rml
        );
        assert_eq!(
            ns.lookup_graph_source("iceberg-gs:main")
                .await
                .unwrap()
                .unwrap()
                .source_type,
            GraphSourceType::Iceberg
        );
        assert_eq!(
            ns.lookup_graph_source("custom-gs:main")
                .await
                .unwrap()
                .unwrap()
                .source_type,
            GraphSourceType::Unknown("f:CustomType".to_string())
        );
    }

    // =========================================================================
    // RefPublisher tests
    // =========================================================================

    #[tokio::test]
    async fn test_file_ref_get_ref_unknown_alias() {
        let (_dir, ns) = setup().await;
        let result = ns
            .get_ref("nonexistent:main", RefKind::CommitHead)
            .await
            .unwrap();
        assert_eq!(result, None);
    }

    #[tokio::test]
    async fn test_file_ref_get_ref_after_publish() {
        let (_dir, ns) = setup().await;
        let cid1 = test_cid("commit-1");
        crate::testing::create(&ns, "mydb:main").await.unwrap();
        ns.publish_commit("mydb:main", 5, &cid1).await.unwrap();

        let commit = ns
            .get_ref("mydb:main", RefKind::CommitHead)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(commit.id, Some(cid1));
        assert_eq!(commit.t, 5);
    }

    #[tokio::test]
    async fn test_file_ref_cas_create_new() {
        let (_dir, ns) = setup().await;
        let new_ref = RefValue { id: None, t: 1 };

        crate::testing::create(&ns, "mydb:main").await.unwrap();

        let unborn = ns.get_ref("mydb:main", RefKind::CommitHead).await.unwrap();

        let result = ns
            .compare_and_set_ref("mydb:main", RefKind::CommitHead, unborn.as_ref(), &new_ref)
            .await
            .unwrap();
        assert_eq!(result, CasResult::Updated);

        let current = ns
            .get_ref("mydb:main", RefKind::CommitHead)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(current.id, None);
        assert_eq!(current.t, 1);
    }

    #[tokio::test]
    async fn test_file_ref_cas_conflict_already_exists() {
        let (_dir, ns) = setup().await;
        let cid1 = test_cid("commit-1");
        crate::testing::create(&ns, "mydb:main").await.unwrap();
        ns.publish_commit("mydb:main", 1, &cid1).await.unwrap();

        let new_ref = RefValue { id: None, t: 2 };
        let result = ns
            .compare_and_set_ref("mydb:main", RefKind::CommitHead, None, &new_ref)
            .await
            .unwrap();
        match result {
            CasResult::Conflict { actual } => {
                let a = actual.unwrap();
                assert_eq!(a.id, Some(cid1));
            }
            _ => panic!("expected conflict"),
        }
    }

    #[tokio::test]
    async fn test_file_ref_cas_cid_mismatch() {
        let (_dir, ns) = setup().await;
        let cid1 = test_cid("commit-1");
        crate::testing::create(&ns, "mydb:main").await.unwrap();
        ns.publish_commit("mydb:main", 1, &cid1).await.unwrap();

        let wrong_cid = test_cid("wrong");
        let expected = RefValue {
            id: Some(wrong_cid),
            t: 1,
        };
        let new_ref = RefValue {
            id: Some(test_cid("commit-2")),
            t: 2,
        };
        let result = ns
            .compare_and_set_ref("mydb:main", RefKind::CommitHead, Some(&expected), &new_ref)
            .await
            .unwrap();
        match result {
            CasResult::Conflict { .. } => {}
            _ => panic!("expected conflict"),
        }
    }

    #[tokio::test]
    async fn test_file_ref_cas_success() {
        let (_dir, ns) = setup().await;
        let cid1 = test_cid("commit-1");
        crate::testing::create(&ns, "mydb:main").await.unwrap();
        ns.publish_commit("mydb:main", 1, &cid1).await.unwrap();

        // Expected must match what's stored: id from CID
        let expected = RefValue {
            id: Some(cid1.clone()),
            t: 1,
        };
        let cid2 = test_cid("commit-2");
        let new_ref = RefValue {
            id: Some(cid2.clone()),
            t: 2,
        };
        let result = ns
            .compare_and_set_ref("mydb:main", RefKind::CommitHead, Some(&expected), &new_ref)
            .await
            .unwrap();
        assert_eq!(result, CasResult::Updated);

        let current = ns
            .get_ref("mydb:main", RefKind::CommitHead)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(current.id, Some(cid2));
        assert_eq!(current.t, 2);
    }

    #[tokio::test]
    async fn test_file_ref_cas_commit_strict_monotonic() {
        let (_dir, ns) = setup().await;
        let cid1 = test_cid("commit-1");
        crate::testing::create(&ns, "mydb:main").await.unwrap();
        ns.publish_commit("mydb:main", 5, &cid1).await.unwrap();

        let expected = RefValue {
            id: Some(cid1),
            t: 5,
        };
        let new_ref = RefValue {
            id: Some(test_cid("commit-2")),
            t: 5,
        };
        let result = ns
            .compare_and_set_ref("mydb:main", RefKind::CommitHead, Some(&expected), &new_ref)
            .await
            .unwrap();
        match result {
            CasResult::Conflict { .. } => {}
            _ => panic!("expected conflict for same t"),
        }
    }

    #[tokio::test]
    async fn test_file_ref_cas_index_allows_equal_t() {
        let (_dir, ns) = setup().await;
        let commit_cid = test_cid("commit-1");
        let index_cid = ContentId::new(ContentKind::IndexRoot, b"index-1");
        crate::testing::create(&ns, "mydb:main").await.unwrap();
        ns.publish_commit("mydb:main", 5, &commit_cid)
            .await
            .unwrap();
        ns.publish_index("mydb:main", 5, &index_cid).await.unwrap();

        // Expected must match stored: id from CID
        let expected = RefValue {
            id: Some(index_cid),
            t: 5,
        };
        let index_cid2 = ContentId::new(ContentKind::IndexRoot, b"index-2");
        let new_ref = RefValue {
            id: Some(index_cid2),
            t: 5,
        };
        let result = ns
            .compare_and_set_ref("mydb:main", RefKind::IndexHead, Some(&expected), &new_ref)
            .await
            .unwrap();
        assert_eq!(result, CasResult::Updated);
    }

    #[tokio::test]
    async fn test_file_ref_fast_forward_commit() {
        let (_dir, ns) = setup().await;
        let cid1 = test_cid("commit-1");
        crate::testing::create(&ns, "mydb:main").await.unwrap();
        ns.publish_commit("mydb:main", 1, &cid1).await.unwrap();

        let new_ref = RefValue {
            id: Some(test_cid("commit-5")),
            t: 5,
        };
        let result = ns
            .fast_forward_commit("mydb:main", &new_ref, 3)
            .await
            .unwrap();
        assert_eq!(result, CasResult::Updated);

        let current = ns
            .get_ref("mydb:main", RefKind::CommitHead)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(current.t, 5);
    }

    #[tokio::test]
    async fn test_file_ref_fast_forward_rejected_stale() {
        let (_dir, ns) = setup().await;
        let cid1 = test_cid("commit-1");
        crate::testing::create(&ns, "mydb:main").await.unwrap();
        ns.publish_commit("mydb:main", 10, &cid1).await.unwrap();

        let new_ref = RefValue {
            id: Some(test_cid("old")),
            t: 5,
        };
        let result = ns
            .fast_forward_commit("mydb:main", &new_ref, 3)
            .await
            .unwrap();
        match result {
            CasResult::Conflict { actual } => {
                assert_eq!(actual.unwrap().t, 10);
            }
            _ => panic!("expected conflict"),
        }
    }

    #[tokio::test]
    async fn test_file_ref_cas_index_get_ref() {
        let (_dir, ns) = setup().await;
        let commit_cid = test_cid("commit-1");
        let index_cid = ContentId::new(ContentKind::IndexRoot, b"index-1");
        crate::testing::create(&ns, "mydb:main").await.unwrap();
        ns.publish_commit("mydb:main", 5, &commit_cid)
            .await
            .unwrap();
        ns.publish_index("mydb:main", 3, &index_cid).await.unwrap();

        let index = ns
            .get_ref("mydb:main", RefKind::IndexHead)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(index.id, Some(index_cid));
        assert_eq!(index.t, 3);
    }

    #[tokio::test]
    async fn test_file_heads_unknown_and_graph_source() {
        let (_dir, ns) = setup().await;
        assert_eq!(ns.heads("nonexistent:main").await.unwrap(), None);

        ns.publish_graph_source("search", "main", GraphSourceType::Bm25, "{}", &[])
            .await
            .unwrap();
        assert_eq!(ns.heads("search:main").await.unwrap(), None);
    }

    #[tokio::test]
    async fn test_file_heads_matches_lookup() {
        let (_dir, ns) = setup().await;
        let commit_cid = test_cid("commit-1");
        let index_cid = ContentId::new(ContentKind::IndexRoot, b"index-1");
        crate::testing::create(&ns, "mydb:main").await.unwrap();
        ns.publish_commit("mydb:main", 5, &commit_cid)
            .await
            .unwrap();

        // Commit only: index unborn.
        let heads = ns.heads("mydb:main").await.unwrap().unwrap();
        assert_eq!(
            heads.commit,
            RefValue {
                id: Some(commit_cid.clone()),
                t: 5
            }
        );
        assert_eq!(heads.index, RefValue { id: None, t: 0 });

        // Separate index file merges in; heads agrees with lookup and get_ref.
        ns.publish_index("mydb:main", 3, &index_cid).await.unwrap();
        let heads = ns.heads("mydb:main").await.unwrap().unwrap();
        let record = ns.lookup("mydb:main").await.unwrap().unwrap();
        assert_eq!(heads, LedgerHeads::from_record(&record));
        assert_eq!(
            Some(heads.index.clone()),
            ns.get_ref("mydb:main", RefKind::IndexHead).await.unwrap()
        );
        assert_eq!(heads.index.id, Some(index_cid));
        assert_eq!(crate::NsRecordSnapshot::from(&heads).index_t, 3);
    }

    /// `heads` and `lookup` must apply the SAME index merge rule. The
    /// interesting boundary is equal `t` with different cids: `load_record`
    /// takes `>=`, so the separate index file wins, and `merge_heads` claims
    /// to match. Constructed by writing both ns files directly, since
    /// `publish_index` only ever writes the separate one.
    #[tokio::test]
    async fn test_file_heads_agrees_with_lookup_at_equal_index_t() {
        let (dir, ns) = setup().await;
        let inline = ContentId::new(ContentKind::IndexRoot, b"inline");
        let separate = ContentId::new(ContentKind::IndexRoot, b"separate");

        let fence = crate::testing::create(&ns, "mydb:main")
            .await
            .unwrap()
            .fence
            .unwrap();
        ns.publish_commit("mydb:main", 9, &test_cid("commit-1"))
            .await
            .unwrap();

        // Give the main file an inline index at t=5 ...
        let main_path = dir.path().join(NS_VERSION).join("mydb").join("main.json");
        let mut main: serde_json::Value =
            serde_json::from_slice(&std::fs::read(&main_path).unwrap()).unwrap();
        main["f:ledgerIndex"] = serde_json::json!({
            "f:cid": inline.to_string(),
            "f:t": 5,
        });
        std::fs::write(&main_path, serde_json::to_vec(&main).unwrap()).unwrap();

        // ... and the separate index file a DIFFERENT cid at the same t.
        let index_path = dir
            .path()
            .join(NS_VERSION)
            .join("mydb")
            .join("main.index.json");
        std::fs::write(
            &index_path,
            serde_json::to_vec(&serde_json::json!({
                "@context": ns_context(),
                "f:ledgerIndex": { "f:cid": separate.to_string(), "f:t": 5 },
                "f:fence": fence.to_string(),
            }))
            .unwrap(),
        )
        .unwrap();

        let heads = ns.heads("mydb:main").await.unwrap().unwrap();
        let record = ns.lookup("mydb:main").await.unwrap().unwrap();
        assert_eq!(
            heads,
            LedgerHeads::from_record(&record),
            "heads must not drift from lookup at the equal-t boundary"
        );
        assert_eq!(heads.index.id, Some(separate));
        assert_eq!(heads.index.t, 5);
    }

    // =========================================================================
    // StatusPublisher tests
    // =========================================================================

    #[tokio::test]
    async fn test_file_status_get_nonexistent() {
        let (_dir, ns) = setup().await;
        let result = ns.get_status("nonexistent:main").await.unwrap();
        assert!(result.is_none());
    }

    #[tokio::test]
    async fn test_file_status_get_initial() {
        let (_dir, ns) = setup().await;
        crate::testing::create(&ns, "mydb:main").await.unwrap();

        let status = ns.get_status("mydb:main").await.unwrap().unwrap();
        assert_eq!(status.v, 1);
        assert_eq!(status.payload.state, "ready");
    }

    #[tokio::test]
    async fn test_file_status_push_update() {
        let (_dir, ns) = setup().await;
        crate::testing::create(&ns, "mydb:main").await.unwrap();

        let initial = ns.get_status("mydb:main").await.unwrap().unwrap();

        // Push new status
        let new_status = crate::StatusValue::new(2, crate::StatusPayload::new("indexing"));
        let result = ns
            .push_status("mydb:main", Some(&initial), &new_status)
            .await
            .unwrap();
        assert!(matches!(result, crate::StatusCasResult::Updated));

        // Verify update
        let current = ns.get_status("mydb:main").await.unwrap().unwrap();
        assert_eq!(current.v, 2);
        assert_eq!(current.payload.state, "indexing");
    }

    #[tokio::test]
    async fn test_file_status_push_conflict() {
        let (_dir, ns) = setup().await;
        crate::testing::create(&ns, "mydb:main").await.unwrap();

        // Try to push with wrong expected value
        let wrong_expected = crate::StatusValue::new(5, crate::StatusPayload::new("wrong"));
        let new_status = crate::StatusValue::new(6, crate::StatusPayload::new("indexing"));
        let result = ns
            .push_status("mydb:main", Some(&wrong_expected), &new_status)
            .await
            .unwrap();

        match result {
            crate::StatusCasResult::Conflict { actual } => {
                let a = actual.unwrap();
                assert_eq!(a.v, 1);
                assert_eq!(a.payload.state, "ready");
            }
            _ => panic!("expected conflict"),
        }
    }

    // =========================================================================
    // ConfigPublisher tests
    // =========================================================================

    #[tokio::test]
    async fn test_file_config_get_nonexistent() {
        let (_dir, ns) = setup().await;
        let result = ns.get_config("nonexistent:main").await.unwrap();
        assert!(result.is_none());
    }

    #[tokio::test]
    async fn test_file_config_get_unborn() {
        let (_dir, ns) = setup().await;
        crate::testing::create(&ns, "mydb:main").await.unwrap();

        let config = ns.get_config("mydb:main").await.unwrap().unwrap();
        assert!(config.is_unborn());
        assert_eq!(config.v, 0);
    }

    #[tokio::test]
    async fn test_file_config_push_from_unborn() {
        let (_dir, ns) = setup().await;
        crate::testing::create(&ns, "mydb:main").await.unwrap();

        let unborn = ns.get_config("mydb:main").await.unwrap().unwrap();
        assert!(unborn.is_unborn());

        // Push first config
        let ctx_cid = ContentId::new(fluree_db_core::ContentKind::LedgerConfig, b"test-ctx-v1");
        let new_config = crate::ConfigValue::new(
            1,
            Some(crate::ConfigPayload::with_default_context(ctx_cid.clone())),
        );
        let result = ns
            .push_config("mydb:main", Some(&unborn), &new_config)
            .await
            .unwrap();
        assert!(matches!(result, crate::ConfigCasResult::Updated));

        // Verify update
        let current = ns.get_config("mydb:main").await.unwrap().unwrap();
        assert!(!current.is_unborn());
        assert_eq!(current.v, 1);
        assert_eq!(
            current.payload.as_ref().unwrap().default_context,
            Some(ctx_cid)
        );
    }

    #[tokio::test]
    async fn test_file_config_push_conflict() {
        let (_dir, ns) = setup().await;
        crate::testing::create(&ns, "mydb:main").await.unwrap();

        // Try to push with wrong expected value
        let wrong_expected = crate::ConfigValue::new(5, Some(crate::ConfigPayload::new()));
        let new_config = crate::ConfigValue::new(6, Some(crate::ConfigPayload::new()));
        let result = ns
            .push_config("mydb:main", Some(&wrong_expected), &new_config)
            .await
            .unwrap();

        match result {
            crate::ConfigCasResult::Conflict { actual } => {
                let a = actual.unwrap();
                assert!(a.is_unborn());
            }
            _ => panic!("expected conflict"),
        }
    }

    // =========================================================================
    // Branch tests
    // =========================================================================

    #[tokio::test]
    async fn test_file_create_branch_from_main() {
        let (_temp, ns) = setup().await;
        crate::testing::create(&ns, "mydb:main").await.unwrap();
        let cid = test_cid("commit-5");
        ns.publish_commit("mydb:main", 5, &cid).await.unwrap();

        crate::testing::create(&ns, "mydb:feature-x").await.unwrap();

        let record = ns.lookup("mydb:feature-x").await.unwrap().unwrap();
        assert_eq!(record.name, "mydb");
        assert_eq!(record.branch, "feature-x");
        assert_eq!(record.commit_head_id, Some(cid.clone()));
        assert_eq!(record.commit_t, 5);
        assert_eq!(record.source_branch.as_deref(), Some("main"));
    }

    #[tokio::test]
    async fn test_file_create_branch_duplicate_fails() {
        let (_temp, ns) = setup().await;
        crate::testing::create(&ns, "mydb:main").await.unwrap();
        let cid = test_cid("commit-1");
        ns.publish_commit("mydb:main", 1, &cid).await.unwrap();

        crate::testing::create(&ns, "mydb:dev").await.unwrap();

        let result = crate::testing::create(&ns, "mydb:dev").await;
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn test_file_branch_records() {
        let (_temp, ns) = setup().await;
        crate::testing::create(&ns, "mydb:main").await.unwrap();
        let cid = test_cid("commit-3");
        ns.publish_commit("mydb:main", 3, &cid).await.unwrap();

        crate::testing::create(&ns, "mydb:dev").await.unwrap();
        crate::testing::create(&ns, "mydb:staging").await.unwrap();

        // Also create a different ledger to ensure filtering works
        crate::testing::create(&ns, "other:main").await.unwrap();

        let branches = ns.branch_records("mydb").await.unwrap();
        assert_eq!(branches.len(), 3);
        let mut names: Vec<&str> = branches.iter().map(|r| r.branch.as_str()).collect();
        names.sort();
        assert_eq!(names, vec!["dev", "main", "staging"]);
    }

    #[tokio::test]
    async fn test_file_branch_records_with_slashes() {
        let (_temp, ns) = setup().await;
        crate::testing::create(&ns, "mydb:main").await.unwrap();
        let cid = test_cid("commit-1");
        ns.publish_commit("mydb:main", 1, &cid).await.unwrap();

        crate::testing::create(&ns, "mydb:release/v1.0")
            .await
            .unwrap();
        crate::testing::create(&ns, "mydb:feature/auth")
            .await
            .unwrap();

        let branches = ns.branch_records("mydb").await.unwrap();
        assert_eq!(branches.len(), 3);
        let mut names: Vec<&str> = branches.iter().map(|r| r.branch.as_str()).collect();
        names.sort();
        assert_eq!(names, vec!["feature/auth", "main", "release/v1.0"]);
    }

    #[tokio::test]
    async fn test_file_branch_records_unknown_ledger() {
        let (_temp, ns) = setup().await;
        let branches = ns.branch_records("nonexistent").await.unwrap();
        assert!(branches.is_empty());
    }

    /// `branch_records` lists one ledger's branches, retracted ones included,
    /// and fails on a record it cannot read rather than leave it out: GC reads
    /// a missing branch as one with nothing to protect. Another ledger's
    /// records are never read.
    #[tokio::test]
    async fn test_file_branch_records_lists_one_ledger_strictly() {
        let (temp, ns) = setup().await;
        for id in ["mydb:main", "mydb:dev", "mydb/nested:main", "other:main"] {
            crate::testing::create(&ns, id).await.unwrap();
            ns.publish_commit(id, 1, &test_cid(id)).await.unwrap();
        }
        crate::lifecycle::begin_drop_branch(
            &ns,
            &fluree_db_core::LedgerName::parse("mydb").unwrap(),
            "dev",
        )
        .await
        .unwrap();
        let ns_dir = temp.path().join(NS_VERSION);
        tokio::fs::write(ns_dir.join("other/main.json"), b"not json")
            .await
            .unwrap();
        assert!(ns.all_records().await.is_err());

        let mut branches: Vec<String> = ns
            .branch_records("mydb")
            .await
            .unwrap()
            .into_iter()
            .map(|r| r.branch)
            .collect();
        branches.sort();
        assert_eq!(
            branches,
            ["dev", "main"],
            "retracted kept, nested ledger left out"
        );

        tokio::fs::write(ns_dir.join("mydb/dev.json"), b"not json")
            .await
            .unwrap();
        let err = ns.branch_records("mydb").await.unwrap_err();
        assert!(
            err.to_string().contains("mydb/dev.json"),
            "an unreadable branch fails the listing, naming its record: {err}"
        );
    }

    #[tokio::test]
    async fn test_file_branch_point_persists_across_reload() {
        let (temp, ns) = setup().await;
        crate::testing::create(&ns, "mydb:main").await.unwrap();
        let cid = test_cid("commit-2");
        ns.publish_commit("mydb:main", 2, &cid).await.unwrap();

        crate::testing::create(&ns, "mydb:persisted").await.unwrap();

        // Create a new FileNameService pointing to the same directory
        let ns2 = FileNameService::new(temp.path());
        let record = ns2.lookup("mydb:persisted").await.unwrap().unwrap();
        assert_eq!(record.source_branch.as_deref(), Some("main"));
        assert_eq!(record.commit_head_id, Some(cid));
        assert_eq!(record.commit_t, 2);
    }
}
