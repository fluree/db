//! Administrative operations for Fluree DB
//!
//! This module provides admin-level operations like `drop_ledger` and
//! `drop_graph_source` that are separate from normal CRUD operations.
//!
//! # Note
//!
//! These operations require `S: Storage`, which provides full read/write/delete
//! capabilities. They work with memory/file/S3 admin backends but are not
//! available on read-only storage.

use crate::{error::ApiError, tx::IndexingMode, GraphPayload, Result};
use fluree_db_core::tracking::{Tracker, TrackingOptions};
use fluree_db_core::ContentId;
use fluree_db_core::{format_ledger_id, DEFAULT_BRANCH};
use fluree_db_core::{InstanceId, LedgerId, LedgerName, StorageNamespace, StorageRoot};
use fluree_db_indexer::{
    current_sibling_heads, execute_sweep_while, nested_namespaces, nested_prefixes, plan_garbage,
    plan_sweep_with, rebuild_index_from_commits_with_tracker, release_garbage_plan,
    shared_refs_of_branches, siblings_of, BranchIndexHead, CleanGarbageConfig, MaintenanceGuard,
    SweepPlan, SweepResult,
};
use fluree_db_nameservice::lifecycle::{self, BranchDrop};
use fluree_db_nameservice::{
    BindingState, DroppedLedger, DroppedState, GraphSourceType, NameBinding, NameServiceError,
    NsRecord,
};
use fluree_db_transact::GraphSel;
use std::collections::HashSet;
use std::time::Duration;
use tracing::{debug, info, warn};

// =============================================================================
// Drop Mode and Status Types
// =============================================================================

/// Mode for drop operation
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum DropMode {
    /// Keep the data: the dropped ledger can be restored or purged later.
    ///
    /// This is the default and safest option.
    #[default]
    Soft,

    /// Delete all storage artifacts (irreversible).
    ///
    /// **WARNING**: This is irreversible. All commit and index files will be
    /// permanently deleted.
    Hard,
}

/// Result status of drop operation
///
/// NOTE: This reflects the **nameservice state at lookup time**, not deletion success.
/// Deletion success is reported via `artifacts_deleted` and `warnings` fields
/// in `DropReport`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum DropStatus {
    /// Record existed and was not retracted at lookup time
    Dropped,
    /// Record was already marked as retracted
    AlreadyRetracted,
    /// No record found for this ledger_id or graph_source_id
    #[default]
    NotFound,
}

// =============================================================================
// Drop Report Types
// =============================================================================

/// Report of what was deleted/retracted for a ledger.
///
/// `drop_ledger` operates on the **whole ledger** (every branch under a
/// ledger name). `artifacts_deleted` is the sum across all branches plus
/// the cross-branch `@shared/dicts/` cleanup; `branch_reports` carries the
/// per-branch detail so partial failures can be inspected.
#[derive(Debug, Clone, Default)]
pub struct DropReport {
    /// The ledger name that was dropped (e.g. `"mydb"`, without `:branch`).
    pub ledger_id: String,
    /// Aggregate status across branches:
    /// - `Dropped` if at least one branch was dropped or already retracted
    /// - `AlreadyRetracted` if every branch was already retracted
    /// - `NotFound` if no branches exist (or never existed)
    pub status: DropStatus,
    /// Number of storage artifacts deleted (Hard mode only), summed across
    /// every branch + the `@shared/dicts/` namespace.
    ///
    /// Includes commits, transactions, index roots, leaves, branches, dicts,
    /// garbage records, config, and context blobs.
    pub artifacts_deleted: usize,
    /// Per-branch reports. One entry per branch we attempted to drop, in
    /// leaf-first order. Empty when the ledger had no branches.
    pub branch_reports: Vec<BranchDropReport>,
    /// Any non-fatal errors or warnings encountered during the operation.
    /// Branch-scoped warnings are also surfaced inside `branch_reports`;
    /// top-level warnings cover whole-ledger steps (shared cleanup,
    /// branch enumeration, etc.).
    pub warnings: Vec<String>,
    /// The dropped ledger's instance: a soft-dropped ledger is restored or
    /// purged by it. `None` when nothing was dropped.
    pub instance: Option<InstanceId>,
    /// Whether the name is free again: always, once a ledger is dropped.
    pub name_released: bool,
    /// What became of the data; `None` when nothing was dropped.
    pub data: Option<DroppedData>,
}

/// What a drop did with a ledger's data.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DroppedData {
    /// Kept: the ledger can be restored or purged from the dropped list.
    Retained,
    /// Deleted.
    Deleted,
    /// Not fully deleted; purging the dropped ledger again finishes it.
    Deleting,
}

/// A dropped ledger held in the registry, where it can be restored or
/// purged.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DroppedLedgerInfo {
    pub instance: InstanceId,
    /// The name it was dropped under.
    pub name: String,
    /// Milliseconds since the Unix epoch.
    pub dropped_at: i64,
    pub state: DroppedLedgerState,
    /// Its branches when it was dropped, not counting branches dropped
    /// before it.
    pub branches: Vec<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DroppedLedgerState {
    /// Soft-dropped: restorable.
    Dropped,
    /// A restore is under way; restoring again finishes it.
    Restoring,
    /// Being deleted; purging again finishes it.
    Purging,
}

impl From<&DroppedLedger> for DroppedLedgerInfo {
    fn from(entry: &DroppedLedger) -> Self {
        Self {
            instance: entry.instance.clone(),
            name: entry.name.clone(),
            dropped_at: entry.dropped_at,
            state: match entry.state {
                DroppedState::Dropped => DroppedLedgerState::Dropped,
                DroppedState::Restoring { .. } => DroppedLedgerState::Restoring,
                DroppedState::Purging => DroppedLedgerState::Purging,
            },
            branches: entry
                .branches
                .iter()
                .filter(|r| !r.retracted)
                .map(|r| r.branch.clone())
                .collect(),
        }
    }
}

/// The instance folders an [orphan sweep](crate::Fluree::sweep_orphan_instances)
/// found no ledger referencing.
#[derive(Debug, Clone, Default)]
pub struct OrphanSweepReport {
    pub orphans: Vec<OrphanInstance>,
    /// Files deleted across them: none on a dry run.
    pub artifacts_deleted: usize,
    pub dry_run: bool,
    pub warnings: Vec<String>,
}

#[derive(Debug, Clone)]
pub struct OrphanInstance {
    /// `{name}/@{instance}`.
    pub root: StorageRoot,
    /// Files found under it.
    pub artifacts: usize,
}

/// Report of what was deleted/retracted for a graph source
#[derive(Debug, Clone, Default)]
pub struct GraphSourceDropReport {
    /// Name of the graph source
    pub name: String,
    /// Branch of the graph source
    pub branch: String,
    /// Status based on nameservice state at lookup time
    pub status: DropStatus,
    /// Number of files deleted (Hard mode only)
    pub files_deleted: usize,
    /// Any non-fatal errors or warnings encountered during the operation
    pub warnings: Vec<String>,
}

/// Report of a `drop_named_graph` call: SPARQL `DROP GRAPH`.
///
/// The drop commits at `t = current + 1` and retracts nothing: the graph and
/// what it held stop being queryable, at the head and as of any earlier `t`,
/// while the commits that wrote it keep it. The graph no longer exists until
/// something writes to it again. A graph that does not exist, the dropped one
/// included, returns `ApiError::NotFound` instead of producing a report.
#[derive(Debug, Clone, Default)]
pub struct DropNamedGraphReport {
    /// Full `ledger:branch` identifier the drop targeted.
    pub ledger_id: String,
    /// Graph IRI that was dropped (echoed for clarity).
    pub graph_iri: String,
    /// Always `0`: a drop retracts nothing. Kept for clients of the
    /// retracting drop, which read it.
    pub retracted: usize,
    /// Whether a new commit was created: always, on success.
    pub committed: bool,
    /// Commit `t` of the drop.
    pub t: i64,
    /// The drop commit's id.
    pub commit_id: Option<ContentId>,
}

/// Options for [`Fluree::sync_named_graph`].
#[derive(Debug, Clone, Default)]
pub struct SyncGraphOpts {
    /// Compute the delta and report counts without committing anything.
    pub dry_run: bool,
    /// Allow an explicitly empty payload (`"@graph": []`), which clears the
    /// graph. Off by default so a truncated or accidentally-empty export
    /// cannot silently wipe the graph.
    pub allow_empty: bool,
    /// Recorded as the commit's `f:message`.
    pub message: Option<String>,
}

/// Report of a [`Fluree::sync_named_graph`] call.
///
/// Graph sync is **transactional and history-preserving**: it produces one
/// normal commit containing exactly the delta between the graph's current
/// contents and the payload (`current − payload` retracted, `payload −
/// current` asserted; unchanged facts produce no flakes). An identical
/// payload produces no commit (`committed = false`).
#[derive(Debug, Clone, Default)]
pub struct SyncGraphReport {
    /// Full `ledger:branch` identifier the sync targeted.
    pub ledger_id: String,
    /// Graph IRI that was synchronized (echoed for clarity); `None` for the
    /// default graph.
    pub graph_iri: Option<String>,
    /// Flakes asserted by the delta (`payload − current`).
    pub asserted: usize,
    /// Flakes retracted by the delta (`current − payload`).
    pub retracted: usize,
    /// Whether a new commit was created. `false` when the payload matched
    /// the graph exactly, and always `false` for a dry run.
    pub committed: bool,
    /// The new commit, when `committed`.
    pub commit_id: Option<fluree_db_core::ContentId>,
    /// Whether this was a dry run (staged and counted, nothing committed).
    pub dry_run: bool,
    /// Current commit `t` for the branch after the call. Equal to the
    /// pre-sync `t` when nothing was committed.
    pub t: i64,
}

/// Report of a branch drop operation
#[derive(Debug, Clone, Default)]
pub struct BranchDropReport {
    /// The normalized ledger ID of the dropped branch
    pub ledger_id: String,
    /// Status based on nameservice state at lookup time
    pub status: DropStatus,
    /// Whether the branch was deferred (retracted but storage preserved for children)
    pub deferred: bool,
    /// Number of storage artifacts deleted
    pub artifacts_deleted: usize,
    /// Ledger IDs of ancestor branches that were cascade-dropped
    pub cascaded: Vec<String>,
    /// Any non-fatal errors or warnings encountered
    pub warnings: Vec<String>,
}

// =============================================================================
// Index Maintenance Types
// =============================================================================

/// Options for trigger_index operation
#[derive(Debug, Clone, Default)]
pub struct TriggerIndexOptions {
    /// Optional wait timeout in milliseconds.
    ///
    /// If `None`, `trigger_index()` waits until indexing completes.
    pub timeout_ms: Option<u64>,
}

impl TriggerIndexOptions {
    /// Set the timeout in milliseconds
    pub fn with_timeout(mut self, timeout_ms: u64) -> Self {
        self.timeout_ms = Some(timeout_ms);
        self
    }
}

/// Options for [`Fluree::maintain_index`](crate::Fluree::maintain_index).
#[derive(Debug, Clone)]
pub struct MaintainIndexOptions {
    /// Wait at most this long for a build the background indexer runs.
    pub timeout_ms: Option<u64>,
    /// Once the index is current, fold the pooled tree's delta runs into
    /// their bases.
    pub compact: bool,
}

impl Default for MaintainIndexOptions {
    fn default() -> Self {
        Self {
            timeout_ms: None,
            compact: true,
        }
    }
}

/// Result of [`Fluree::maintain_index`](crate::Fluree::maintain_index).
#[derive(Debug, Clone)]
pub struct MaintainIndexResult {
    pub ledger_id: String,
    pub index_t: i64,
    pub root_id: Option<fluree_db_core::ContentId>,
    /// This call indexed pending commits.
    pub built: bool,
    /// This call folded the pooled tree's delta runs into their bases.
    pub compacted: bool,
}

/// Options for reindex operation
#[derive(Debug, Clone, Default)]
pub struct ReindexOptions {
    /// Indexer configuration (leaf/branch sizes, GC settings)
    /// If not specified, uses IndexerConfig::default()
    pub indexer_config: Option<fluree_db_indexer::IndexerConfig>,
}

impl ReindexOptions {
    /// Set the indexer configuration for controlling output index structure
    ///
    /// Controls leaf/branch node sizes in the resulting index.
    pub fn with_indexer_config(mut self, config: fluree_db_indexer::IndexerConfig) -> Self {
        self.indexer_config = Some(config);
        self
    }
}

/// Result of trigger_index operation
#[derive(Debug, Clone)]
pub struct TriggerIndexResult {
    /// Ledger ID
    pub ledger_id: String,
    /// Transaction time the index was built to
    pub index_t: i64,
    /// Content identifier of the index root (when available)
    pub root_id: Option<fluree_db_core::ContentId>,
    /// Total fuel charged for the build that satisfied this trigger. The
    /// background orchestrator always measures with a per-build tracker, so
    /// this is normally `Some(N)` (or `Some(0.0)` when the requested t was
    /// already indexed and no work was needed). Coalesced trigger callers
    /// all receive the fuel of the single build that satisfied them.
    pub fuel: Option<f64>,
}

/// Result of reindex operation
#[derive(Debug, Clone)]
pub struct ReindexResult {
    /// Ledger ID
    pub ledger_id: String,
    /// Transaction time the index was built to
    pub index_t: i64,
    /// Content identifier of the index root
    pub root_id: fluree_db_core::ContentId,
    /// Build statistics
    pub stats: fluree_db_indexer::IndexStats,
    /// Total fuel charged for this reindex (decimal). `None` only if fuel
    /// tracking was disabled at the caller; `/reindex` always populates it.
    pub fuel: Option<f64>,
}

/// Result of index_status query
#[derive(Debug, Clone)]
pub struct IndexStatusResult {
    /// Ledger ID
    pub ledger_id: String,
    /// Current index transaction time (from nameservice)
    pub index_t: i64,
    /// Current commit transaction time (from nameservice)
    pub commit_t: i64,
    /// Whether background indexing is enabled
    pub indexing_enabled: bool,
    /// Current indexing phase (Idle/Pending/InProgress)
    pub phase: fluree_db_indexer::IndexPhase,
    /// Pending minimum t (if work is queued)
    pub pending_min_t: Option<i64>,
    /// Last error message (if any)
    pub last_error: Option<String>,
    /// The last build stopped on committed data it cannot index, so commits
    /// start no build until an explicit index request
    /// ([`crate::Fluree::trigger_index`]), a reindex, dropping the ledger, a
    /// restart, or (where catch-up sweeps run) a newer index from another
    /// process; `last_error` says why. See
    /// [`fluree_db_indexer::IndexStatusSnapshot::halted`].
    pub halted: bool,
}

// =============================================================================
// Helper Functions
// =============================================================================

/// Validate that `value` is an absolute IRI suitable for admin lookup.
///
/// This is intentionally a minimal check, not a full RFC 3987 parser. It
/// enforces only the properties the admin path actually needs:
///
/// - No leading/trailing whitespace, and no whitespace anywhere in the
///   value (preserves caller-exact identity in error messages).
/// - None of the characters RFC 3987 excludes from an IRI
///   (`<`, `>`, `"`, `{`, `}`, `|`, `\`, `^`, `` ` ``).
/// - A valid `<scheme>:<rest>` head per RFC 3986 §3.1: `scheme` starts
///   with ALPHA and contains only ALPHA / DIGIT / `+` / `-` / `.`,
///   `rest` is non-empty.
///
/// Returns the error message to surface as `400` on failure.
/// A named sync target must be an absolute IRI and not one of the ledger's
/// system graphs (staging re-checks by g_id).
fn validate_sync_graph_iri(graph_iri: &str, ledger_id: &str) -> std::result::Result<(), String> {
    use fluree_db_core::graph_registry::{config_graph_iri, txn_meta_graph_iri};
    if graph_iri.is_empty() {
        return Err("graph IRI is required; sync targets exactly one named graph".to_string());
    }
    validate_absolute_iri(graph_iri)?;
    if graph_iri == txn_meta_graph_iri(ledger_id) {
        return Err(format!(
            "Cannot sync the txn-meta system graph '{graph_iri}'"
        ));
    }
    if graph_iri == config_graph_iri(ledger_id) {
        return Err(format!("Cannot sync the config system graph '{graph_iri}'"));
    }
    Ok(())
}

fn validate_absolute_iri(value: &str) -> std::result::Result<(), String> {
    if value.is_empty() {
        return Err("graph IRI is required and cannot be empty".to_string());
    }
    // RFC 3987 excludes whitespace, C0 controls (`U+0000..=U+001F`), DEL
    // (`U+007F`), and the bracket/quote characters below. The C0 check is
    // important because callers can otherwise sneak a `U+0000` past
    // `is_whitespace` and have it surface as a SPARQL parse 500 instead
    // of the documented 400.
    if value.chars().any(|c| {
        matches!(c, '<' | '>' | '"' | '{' | '}' | '|' | '\\' | '^' | '`')
            || c.is_whitespace()
            || c <= '\u{20}'
            || c == '\u{7F}'
    }) {
        return Err(format!(
            "Invalid graph IRI '{value}': contains whitespace, a control character, \
             or a character not allowed in an IRI \
             (one of `<`, `>`, `\"`, `{{`, `}}`, `|`, `\\`, `^`, `` ` ``)"
        ));
    }
    // `<scheme>:<rest>` per RFC 3986 §3.1.
    let (scheme, rest) = value.split_once(':').ok_or_else(|| {
        format!("Invalid graph IRI '{value}': missing scheme (expected an absolute IRI like 'urn:...' or 'http://...')")
    })?;
    let mut sc = scheme.chars();
    let first = sc
        .next()
        .ok_or_else(|| format!("Invalid graph IRI '{value}': scheme is empty"))?;
    if !first.is_ascii_alphabetic() {
        return Err(format!(
            "Invalid graph IRI '{value}': scheme must start with an ASCII letter"
        ));
    }
    if !sc.all(|c| c.is_ascii_alphanumeric() || matches!(c, '+' | '-' | '.')) {
        return Err(format!(
            "Invalid graph IRI '{value}': scheme contains a character outside ALPHA / DIGIT / '+' / '-' / '.'"
        ));
    }
    if rest.is_empty() {
        return Err(format!(
            "Invalid graph IRI '{value}': scheme is followed by an empty body"
        ));
    }
    Ok(())
}

#[cfg(test)]
mod validate_absolute_iri_tests {
    use super::validate_absolute_iri;

    #[test]
    fn accepts_typical_iris() {
        assert!(validate_absolute_iri("http://example.org/g").is_ok());
        assert!(validate_absolute_iri("https://example.org/path?x=1").is_ok());
        assert!(validate_absolute_iri("urn:example:org/payroll").is_ok());
        assert!(validate_absolute_iri("urn:fluree:mydb:main#config").is_ok());
        assert!(validate_absolute_iri("ftp://example.org").is_ok());
    }

    #[test]
    fn rejects_empty() {
        assert!(validate_absolute_iri("").is_err());
    }

    #[test]
    fn rejects_relative_iri() {
        assert!(validate_absolute_iri("payroll").is_err());
        assert!(validate_absolute_iri("/absolute/path").is_err());
        assert!(validate_absolute_iri("ex:").is_err());
    }

    #[test]
    fn rejects_whitespace() {
        assert!(validate_absolute_iri(" http://example.org").is_err());
        assert!(validate_absolute_iri("http://example.org ").is_err());
        assert!(validate_absolute_iri("http://example.org/with space").is_err());
        assert!(validate_absolute_iri("http://example.org\n").is_err());
    }

    #[test]
    fn rejects_disallowed_iri_characters() {
        for bad in ['<', '>', '"', '{', '}', '|', '\\', '^', '`'] {
            assert!(
                validate_absolute_iri(&format!("http://example.org/{bad}")).is_err(),
                "should reject {bad}"
            );
        }
    }

    #[test]
    fn rejects_c0_and_del_controls() {
        for cp in [0u32, 0x01, 0x09, 0x0A, 0x0D, 0x1F, 0x7F] {
            let c = char::from_u32(cp).unwrap();
            assert!(
                validate_absolute_iri(&format!("http://example.org/{c}")).is_err(),
                "should reject control U+{cp:04X}"
            );
        }
    }

    #[test]
    fn rejects_bad_scheme() {
        assert!(validate_absolute_iri("1http://example.org").is_err());
        assert!(validate_absolute_iri("ht_tp://example.org").is_err());
        assert!(validate_absolute_iri(":nopath").is_err());
    }
}

/// Parse the input to an operation that acts on a whole ledger.
///
/// Accepted forms:
/// - `"mydb"`: names the whole ledger. Returns `"mydb"`.
/// - Any branch-qualified id (`"mydb:main"`, `"mydb:dev"`, …) is rejected
///   with `ApiError::Http(400)`. `:main` is not special: a caller passing
///   the suffix likely expected branch-level semantics, and silently
///   widening that to every branch is the surprise worth refusing.
///
/// `operation` selects the rejection message, so each caller explains what
/// *it* offers instead — see [`WholeLedgerOperation`].
fn parse_whole_ledger_input(input: &str, operation: WholeLedgerOperation) -> Result<LedgerName> {
    let bad_input = |msg: String| ApiError::Http {
        status: 400,
        message: msg,
    };

    if !input.contains(':') {
        return LedgerName::parse(input)
            .map_err(|e| bad_input(format!("Invalid ledger name '{input}': {e}")));
    }

    let id = LedgerId::parse(input)
        .map_err(|e| bad_input(format!("Invalid ledger id '{input}': {e}")))?;

    // No branch suffix is accepted — including the default-name suffix —
    // so callers can't be surprised by `drop_ledger("mydb:main")` quietly
    // removing every other branch alongside main.
    Err(bad_input(
        operation.branch_suffix_message(id.name(), id.branch()),
    ))
}

/// An operation that acts on a whole ledger and so refuses a branch suffix.
///
/// Named rather than a bare string so each operation's rejection tells the
/// caller what *that* operation offers — pointing a `sweep` caller at
/// `drop_branch` would be worse than unhelpful on a destructive surface.
#[derive(Clone, Copy)]
enum WholeLedgerOperation {
    Drop,
    Sweep,
}

impl WholeLedgerOperation {
    fn branch_suffix_message(self, name: &str, branch: &str) -> String {
        match self {
            Self::Drop => format!(
                "drop_ledger drops the whole ledger and does not accept a branch suffix \
                 '{branch}'. Pass \"{name}\" to drop the whole ledger, or use \
                 drop_branch(\"{name}\", \"{branch}\") to drop a single branch."
            ),
            Self::Sweep => format!(
                "a sweep covers every branch of a ledger and does not accept a branch \
                 suffix '{branch}' — dictionary blobs are shared across branches, so \
                 reclaiming them is only safe with all of them accounted for. Pass \
                 \"{name}\" to sweep the whole ledger."
            ),
        }
    }
}

/// Delete everything under an instance root from one listing, which reaches
/// every storage tier and any bytes a writer left there after losing a race
/// with the drop. `@` is reserved in names, so no other ledger's files sit
/// under the root. Returns `false`, having deleted nothing, when the root
/// can't be listed.
pub(crate) async fn purge_instance_root(
    storage: &dyn fluree_db_core::Storage,
    root: &StorageRoot,
    branches: &[NsRecord],
    report: &mut DropReport,
) -> bool {
    let method = storage.storage_method();
    let files = match storage
        .list_prefix(&format!("fluree:{method}://{root}/"))
        .await
    {
        Ok(files) => files,
        Err(e) => {
            warn!(error = %e, %root, "cannot list instance root; purging per branch");
            return false;
        }
    };
    let failed: HashSet<String> = storage
        .delete_many(&files)
        .await
        .into_iter()
        .map(|(file, e)| {
            report
                .warnings
                .push(format!("Failed to delete {file}: {e}"));
            file
        })
        .collect();

    // Credit each file to the branch whose folder holds it, the longest
    // prefix winning since branch names may contain `/`.
    let prefixes: Vec<String> = branches
        .iter()
        .map(|r| {
            let namespace = root.namespace(r.ledger_id.branch());
            format!("fluree:{method}://{}/", namespace.branch_prefix())
        })
        .collect();
    let mut counts = vec![0usize; branches.len()];
    for file in files.iter().filter(|f| !failed.contains(*f)) {
        report.artifacts_deleted += 1;
        if let Some((i, _)) = prefixes
            .iter()
            .enumerate()
            .filter(|(_, p)| file.starts_with(p.as_str()))
            .max_by_key(|(_, p)| p.len())
        {
            counts[i] += 1;
        }
    }
    for (record, count) in branches.iter().zip(counts) {
        report.branch_reports.push(BranchDropReport {
            ledger_id: record.ledger_id.to_string(),
            status: DropStatus::Dropped,
            artifacts_deleted: count,
            ..Default::default()
        });
    }
    true
}

/// Sort branches so children come before their parents (leaf-first).
///
/// Used by `drop_ledger` so that if the operation aborts mid-way the
/// surviving state is consistent: a parent may end up orphaned of
/// children, but a child never points at a missing parent. Branches
/// whose `source_branch` doesn't resolve to a record in `records`
/// (orphan branches, broken pointers) are placed after their named
/// peers — they'll be dropped after siblings, before genuine roots.
fn sort_leaf_first(records: &mut [NsRecord]) {
    use std::collections::{HashMap, HashSet};

    // Map branch name → index. Then count descendants under each name.
    let by_branch: HashMap<String, usize> = records
        .iter()
        .enumerate()
        .map(|(i, r)| (r.branch.clone(), i))
        .collect();

    // For each record, count how many other records are descended from it
    // (so true leaves get 0; the root gets the largest count).
    let mut descendants: HashMap<usize, usize> = HashMap::new();
    for (i, r) in records.iter().enumerate() {
        let mut walker = r.source_branch.clone();
        let mut seen: HashSet<String> = HashSet::new();
        seen.insert(r.branch.clone());
        while let Some(parent) = walker {
            if !seen.insert(parent.clone()) {
                break; // cycle guard
            }
            if let Some(&pi) = by_branch.get(&parent) {
                *descendants.entry(pi).or_insert(0) += 1;
                walker = records[pi].source_branch.clone();
            } else {
                break;
            }
        }
        descendants.entry(i).or_insert(0);
    }

    records.sort_by(|a, b| {
        let ai = by_branch[&a.branch];
        let bi = by_branch[&b.branch];
        descendants[&ai]
            .cmp(&descendants[&bi])
            .then_with(|| a.branch.cmp(&b.branch))
    });
}

// =============================================================================
// Fluree Drop Implementation
// =============================================================================

impl crate::Fluree {
    /// Drop an entire ledger: every branch under the supplied name.
    ///
    /// # Arguments
    ///
    /// * `ledger_id` - Ledger name. See **Input forms** below for accepted shapes.
    /// * `mode` - `Soft` keeps the data, `Hard` deletes it.
    ///
    /// # Operation
    ///
    /// Either way the name is free as soon as the drop returns, and a new
    /// ledger can be created under it:
    ///
    /// 1. Stops background indexing on each branch.
    /// 2. Marks the ledger dropping: from here it reads as absent, and
    ///    creating the name is refused until the drop finishes.
    /// 3. Freezes every branch, saves the ledger in the dropped-ledger
    ///    registry, deletes its branch records and frees the name. Writers
    ///    that loaded it before are refused from here on.
    /// 4. `Soft`: the ledger stays in the registry, where
    ///    [`restore_dropped`](Self::restore_dropped) brings it back and
    ///    [`purge_dropped`](Self::purge_dropped) deletes it. `Hard`: its
    ///    storage is deleted now, then its registry entry.
    ///
    /// # Input forms
    ///
    /// - `"mydb"` → drop the whole `mydb` ledger.
    /// - `"mydb:<any-branch>"` (including `"mydb:main"`) → rejected with a
    ///   `400`. `:main` carries no special meaning, so the caller probably
    ///   meant `drop_branch("mydb", "<branch>")` if they passed a suffix.
    ///
    /// # Safety
    ///
    /// - `Soft` mode is reversible until the ledger is purged.
    /// - `Hard` mode is **IRREVERSIBLE** — artifacts are permanently deleted.
    ///
    /// # Idempotency
    ///
    /// Safe to call multiple times:
    /// - A drop that was interrupted resumes, keeping the mode it started
    ///   with. A hard drop whose deletion failed reports `data: Deleting`;
    ///   purging the dropped ledger finishes it.
    /// - Returns `NotFound` (without storage action) when nothing holds the
    ///   name.
    ///
    /// # External Indexers
    ///
    /// This only stops the in-process background worker. External indexers
    /// (Lambda, etc.) **MUST** check `NsRecord.retracted` before indexing
    /// and before publishing to prevent recreating files after drop.
    pub async fn drop_ledger(&self, ledger_id: &str, mode: DropMode) -> Result<DropReport> {
        let ledger_name = parse_whole_ledger_input(ledger_id, WholeLedgerOperation::Drop)?;
        info!(ledger_name = %ledger_name, mode = ?mode, "Dropping whole ledger");
        match self.publisher()?.get_binding(&ledger_name).await? {
            // Nothing a drop could keep: the create is rolled back instead.
            Some(binding) if binding.value.state == BindingState::Creating => {
                match self.roll_back_create(&ledger_name, binding.version).await? {
                    Some(report) => Ok(report),
                    // It finished or was rolled back meanwhile.
                    None => Err(ApiError::from(NameServiceError::conflict(format!(
                        "the create of '{ledger_name}' finished while it was being dropped; retry"
                    )))),
                }
            }
            Some(binding) => {
                self.drop_bound_ledger(&ledger_name, binding.value, mode, false)
                    .await
            }
            None => {
                info!(ledger_name = %ledger_name, "No ledger holds the name");
                Ok(DropReport {
                    ledger_id: ledger_name.to_string(),
                    status: DropStatus::NotFound,
                    ..Default::default()
                })
            }
        }
    }

    /// Roll back the create holding `name` in the binding seen at `version`:
    /// free the name, delete the records, then the data the create wrote. A
    /// creator still running finds its claim gone and stops. `None` when the
    /// binding has moved on since it was seen.
    pub(crate) async fn roll_back_create(
        &self,
        name: &LedgerName,
        version: u64,
    ) -> Result<Option<DropReport>> {
        let Some(binding) =
            lifecycle::rollback_create(self.publisher()?, name.as_str(), version).await?
        else {
            return Ok(None);
        };
        let mut report = DropReport {
            ledger_id: name.to_string(),
            status: DropStatus::Dropped,
            instance: Some(binding.instance.clone()),
            name_released: true,
            ..Default::default()
        };
        // A create always has an instance root; a root at the name is never
        // deleted whole.
        let deleted = match (self.admin_storage(), binding.root.instance()) {
            (Some(storage), Some(_)) => {
                purge_instance_root(storage, &binding.root, &[], &mut report).await
            }
            _ => false,
        };
        report.data = Some(if deleted && report.warnings.is_empty() {
            DroppedData::Deleted
        } else {
            DroppedData::Deleting
        });
        info!(
            ledger_name = %name,
            instance = %binding.instance,
            artifacts_deleted = report.artifacts_deleted,
            "Rolled back an unfinished create"
        );
        Ok(Some(report))
    }

    /// Drop a ledger created under a name binding: the name is free at once,
    /// a soft drop keeps the data in the dropped-ledger registry, and a hard
    /// drop deletes it. Resumes a drop already in progress; with `resume`,
    /// does only that, and drops nothing when no drop is in progress.
    pub(crate) async fn drop_bound_ledger(
        &self,
        ledger_name: &LedgerName,
        binding: NameBinding,
        mode: DropMode,
        resume: bool,
    ) -> Result<DropReport> {
        let hard = matches!(mode, DropMode::Hard);
        let mut report = DropReport {
            ledger_id: ledger_name.to_string(),
            ..Default::default()
        };

        // A resumed drop acts only while the drop it saw is still under way:
        // one that finished meanwhile may have handed the name to a new
        // ledger, whose indexing must not be cancelled.
        let store = self.publisher()?;
        if resume {
            let still = store.get_binding(ledger_name).await?.is_some_and(|b| {
                b.value.instance == binding.instance
                    && matches!(b.value.state, BindingState::Dropping { .. })
            });
            if !still {
                return Ok(report);
            }
        }

        // Stop indexing before the records go, so a build cannot publish
        // into a ledger mid-drop.
        let branch_ids: Vec<LedgerId> = binding
            .branches
            .iter()
            .filter_map(|b| ledger_name.with_branch(&b.branch).ok())
            .collect();
        if let IndexingMode::Background(handle) = &self.indexing_mode {
            for id in &branch_ids {
                handle.cancel(id).await;
                handle.wait_for_idle(id).await;
            }
        }

        let dropped = if resume {
            lifecycle::resume_drop_ledger(store, ledger_name).await?
        } else {
            lifecycle::drop_ledger(store, ledger_name, hard).await?
        };
        let Some(dropped) = dropped else {
            // Freed by a concurrent drop between the read and the claim, or
            // no drop to resume.
            return Ok(report);
        };
        // A view of a dropped branch is refused, even on an instance that
        // follows no event bus.
        self.retention
            .watch
            .dropped(dropped.entry.branches.iter().filter_map(|r| r.fence));
        if let Some(mgr) = &self.ledger_manager {
            for id in &branch_ids {
                mgr.disconnect(id).await;
            }
        }

        report.status = DropStatus::Dropped;
        report.instance = Some(dropped.instance.clone());
        report.name_released = true;
        report.data = Some(if dropped.hard {
            self.purge_dropped_data(&dropped.entry, &mut report).await
        } else {
            let mut branches = dropped.entry.branches.clone();
            sort_leaf_first(&mut branches);
            report.branch_reports = branches
                .iter()
                .map(|record| BranchDropReport {
                    ledger_id: record.ledger_id.to_string(),
                    status: DropStatus::Dropped,
                    ..Default::default()
                })
                .collect();
            DroppedData::Retained
        });
        info!(
            ledger_name = %ledger_name,
            instance = %dropped.instance,
            hard = dropped.hard,
            artifacts_deleted = report.artifacts_deleted,
            "Ledger dropped"
        );
        Ok(report)
    }

    /// Delete a dropped ledger's storage, then forget its registry entry.
    /// Leaves the entry in `Purging` when any deletion failed, so purging
    /// again finishes the job.
    async fn purge_dropped_data(
        &self,
        entry: &DroppedLedger,
        report: &mut DropReport,
    ) -> DroppedData {
        let warnings_before = report.warnings.len();
        let mut branches = entry.branches.clone();
        sort_leaf_first(&mut branches);
        let purged_root = match self.admin_storage() {
            Some(storage) if entry.root.instance().is_some() => {
                purge_instance_root(storage, &entry.root, &branches, report).await
            }
            _ => false,
        };
        if !purged_root {
            for mut record in branches {
                record.storage_root = Some(entry.root.clone());
                let (count, warnings) = self.drop_artifacts(&record.ledger_id, &record, None).await;
                report.artifacts_deleted += count;
                report.branch_reports.push(BranchDropReport {
                    ledger_id: record.ledger_id.to_string(),
                    status: DropStatus::Dropped,
                    artifacts_deleted: count,
                    warnings: warnings.clone(),
                    ..Default::default()
                });
                report.warnings.extend(warnings);
            }
            let (count, warnings) = self.drop_shared_artifacts(&entry.root).await;
            report.artifacts_deleted += count;
            report.warnings.extend(warnings);
        }

        if report.warnings.len() > warnings_before {
            return DroppedData::Deleting;
        }
        match self.publisher() {
            Ok(store) => match lifecycle::finish_purge(store, &entry.instance).await {
                Ok(()) => DroppedData::Deleted,
                Err(e) => {
                    report.warnings.push(format!(
                        "Data deleted but the dropped-ledger entry remains: {e}"
                    ));
                    DroppedData::Deleting
                }
            },
            Err(e) => {
                report.warnings.push(e.to_string());
                DroppedData::Deleting
            }
        }
    }

    /// Dropped ledgers held in the registry, most recently dropped first.
    pub async fn list_dropped(&self) -> Result<Vec<DroppedLedgerInfo>> {
        let mut dropped: Vec<DroppedLedgerInfo> = self
            .publisher()?
            .list_dropped()
            .await?
            .iter()
            .map(|entry| DroppedLedgerInfo::from(&entry.value))
            .collect();
        dropped.sort_by_key(|d| std::cmp::Reverse(d.dropped_at));
        Ok(dropped)
    }

    /// Restore a soft-dropped ledger under the name it was dropped under.
    /// Its branches come back with the data they had, under fresh fences, so
    /// writers that loaded it before the drop stay refused; a branch dropped
    /// before its ledger comes back dropped.
    ///
    /// Fails with a conflict when another ledger now holds the name.
    pub async fn restore_dropped(&self, instance: &str) -> Result<DroppedLedgerInfo> {
        let instance = InstanceId::parse(instance)?;
        let store = self.publisher()?;
        let entry = store
            .get_dropped(&instance)
            .await?
            .ok_or_else(|| ApiError::NotFound(format!("Dropped ledger not found: {instance}")))?
            .value;
        // An erasure accepted or published meanwhile would miss the ledger.
        #[cfg(feature = "native")]
        let _admission = match self.retention.erasure.get() {
            Some(erasure) => Some(erasure.admission.read().await),
            None => None,
        };
        let records = lifecycle::restore_dropped_with(store, &instance, |entry, records| {
            self.prepare_restore(entry, records)
        })
        .await
        .map_err(|e| match e {
            NameServiceError::LedgerAlreadyExists(detail) => ApiError::ledger_exists(detail),
            NameServiceError::NotFound(_) => {
                ApiError::NotFound(format!("Dropped ledger not found: {instance}"))
            }
            e => e.into(),
        })?;
        self.resume_restored_retention(&records).await?;
        #[cfg(feature = "native")]
        self.sweep_after_restore(&entry.name).await;
        info!(ledger_name = %entry.name, %instance, "Dropped ledger restored");
        Ok(DroppedLedgerInfo::from(&entry))
    }

    /// What a restored ledger must hold before it serves beyond the configs
    /// its drop kept: what its lineage's checkpoint has removed, including
    /// on other copies since the drop, merged into each branch's journal and
    /// retracted where still current. An entry from before drops kept
    /// configs has only this.
    pub(crate) async fn prepare_restore(
        &self,
        entry: fluree_db_nameservice::DroppedLedger,
        records: Vec<fluree_db_nameservice::NsRecord>,
    ) -> std::result::Result<(), NameServiceError> {
        let failed = |e: ApiError| {
            NameServiceError::storage(format!("restoring {}'s removal journal: {e}", entry.name))
        };
        let records: Vec<_> = records
            .into_iter()
            .map(|r| fluree_db_nameservice::NsRecord {
                storage_root: r.storage_root.clone().or_else(|| Some(entry.root.clone())),
                ..r
            })
            .collect();
        let live: Vec<_> = records
            .iter()
            .filter(|r| !r.frozen && addressable(r))
            .cloned()
            .collect();
        // Branches whose indexes a purge released, rebuilt first: nothing
        // can load them before.
        let released = crate::retention::erasure::purge::release::released_branches(&entry);
        for record in live.iter().filter(|r| released.contains(&r.branch)) {
            let restored = self.restored_record(record).await.map_err(failed)?;
            self.rebuild_released_index(&restored, &records)
                .await
                .map_err(failed)?;
        }
        let Some(lineage) = self
            .restored_lineage(&live, &entry.root_branch)
            .await
            .map_err(failed)?
        else {
            return Ok(());
        };
        for record in &live {
            let rebuilt = released.contains(&record.branch);
            self.restore_retention(record, None, Some(&lineage), &records, rebuilt)
                .await
                .map_err(failed)?;
        }
        Ok(())
    }

    /// Hand the restored branches that have a retention registration back to
    /// the retention worker: their pending work resumes.
    pub(crate) async fn resume_restored_retention(
        &self,
        records: &[fluree_db_nameservice::NsRecord],
    ) -> Result<()> {
        let ns = self.publisher()?;
        for record in records.iter().filter(|r| !r.frozen && addressable(r)) {
            let id = record.ledger_id.to_string();
            if crate::retention::registry::read(ns, self.registry_objects(), &id)
                .await?
                .1
                .is_some()
            {
                self.retention.mark_active(&id);
            }
        }
        Ok(())
    }

    /// Delete a dropped ledger's data and forget it. Resumes a purge left
    /// unfinished.
    pub async fn purge_dropped(&self, instance: &str) -> Result<DropReport> {
        let instance = InstanceId::parse(instance)?;
        let entry = lifecycle::begin_purge(self.publisher()?, &instance)
            .await
            .map_err(|e| match e {
                NameServiceError::NotFound(_) => {
                    ApiError::NotFound(format!("Dropped ledger not found: {instance}"))
                }
                e => e.into(),
            })?;
        let mut report = DropReport {
            ledger_id: entry.name.clone(),
            status: DropStatus::Dropped,
            instance: Some(instance.clone()),
            name_released: true,
            ..Default::default()
        };
        report.data = Some(self.purge_dropped_data(&entry, &mut report).await);
        info!(
            ledger_name = %entry.name,
            %instance,
            artifacts_deleted = report.artifacts_deleted,
            "Dropped ledger purged"
        );
        Ok(report)
    }

    /// Delete the instance folders no ledger and no dropped ledger
    /// references, or with `dry_run` only report them. They hold bytes a
    /// writer stored after its ledger was purged, and the data of creates
    /// that never finished.
    ///
    /// An instance is referenced by a binding or a registry entry from
    /// before its first byte is written until after its folder is purged,
    /// and its id is never reused, so a folder found unreferenced stays
    /// unreferenced. Name roots (`{name}/…`, including `{name}/@shared/`)
    /// are not instance folders and are never touched.
    ///
    /// Lists the whole store. Run it against the nameservice that owns the
    /// storage: a peer's local copy may not know every ledger.
    /// Where every ledger that keeps storage keeps it: each branch a binding
    /// lists, in any state, and each branch of a dropped ledger the registry
    /// keeps. Records alone miss a ledger that is dropped, or being created,
    /// dropped or restored, whose files another ledger's drop or sweep must
    /// still leave alone when they nest under its root.
    pub(crate) async fn storage_namespaces(&self) -> Result<Vec<StorageNamespace>> {
        let store = self.publisher()?;
        let mut namespaces = Vec::new();
        for (_, binding) in store.list_bindings().await? {
            let root = &binding.value.root;
            namespaces.extend(
                binding
                    .value
                    .branches
                    .iter()
                    .map(|b| root.namespace(&b.branch)),
            );
        }
        for entry in store.list_dropped().await? {
            let root = &entry.value.root;
            namespaces.extend(
                entry
                    .value
                    .branches
                    .iter()
                    .map(|r| root.namespace(&r.branch)),
            );
        }
        Ok(namespaces)
    }

    pub async fn sweep_orphan_instances(&self, dry_run: bool) -> Result<OrphanSweepReport> {
        let storage = self.sweepable_storage()?;
        let store = self.publisher()?;
        let method = storage.storage_method();
        let mut folders: std::collections::BTreeMap<StorageRoot, Vec<String>> = Default::default();
        for address in storage.list_prefix(&format!("fluree:{method}://")).await? {
            if let Some(root) = StorageRoot::instance_root_of(&address) {
                folders.entry(root).or_default().push(address);
            }
        }

        // Read after listing: every folder listed was referenced then, and
        // still is unless it has since been purged.
        let mut referenced: HashSet<InstanceId> = HashSet::new();
        for (_, binding) in store.list_bindings().await? {
            referenced.extend(binding.value.root.instance());
            referenced.insert(binding.value.instance);
        }
        for entry in store.list_dropped().await? {
            referenced.extend(entry.value.root.instance());
            referenced.insert(entry.value.instance);
        }

        let mut report = OrphanSweepReport {
            dry_run,
            ..Default::default()
        };
        for (root, files) in folders {
            let Some(instance) = root.instance() else {
                continue;
            };
            // The listings are eventually consistent on some backends and
            // not one snapshot on any: confirm by key, around the binding
            // read, since a drop writes the registry entry before releasing
            // the name and a restore claims the name before deleting it.
            if referenced.contains(&instance)
                || store.get_dropped(&instance).await?.is_some()
                || store
                    .get_binding(root.name())
                    .await?
                    .is_some_and(|b| b.value.instance == instance)
                || store.get_dropped(&instance).await?.is_some()
            {
                continue;
            }
            report.orphans.push(OrphanInstance {
                root: root.clone(),
                artifacts: files.len(),
            });
            if dry_run {
                continue;
            }
            let failed = storage.delete_many(&files).await;
            report.artifacts_deleted += files.len() - failed.len();
            report.warnings.extend(
                failed
                    .into_iter()
                    .map(|(file, e)| format!("Failed to delete {file}: {e}")),
            );
            info!(%root, files = files.len(), "Orphaned instance folder swept");
        }
        Ok(report)
    }

    /// Drop a branch
    ///
    /// This operation:
    /// 1. Refuses to drop the **root** branch (any branch whose
    ///    `source_branch` is `None`) — use [`drop_ledger`](Self::drop_ledger)
    ///    to remove the whole ledger including its root.
    /// 2. If the branch has children (`branches > 0`): retracts (soft-delete),
    ///    preserving storage for children, reports as deferred.
    /// 3. If the branch is a leaf (`branches == 0`): cancels indexing, deletes
    ///    all storage artifacts, purges from nameservice, and cascades upward
    ///    to any retracted ancestors that now have zero children.
    ///
    /// "main" carries no special meaning here — it's just the default branch
    /// name when none is supplied. A ledger created with a different initial
    /// branch (e.g. `mydb:trunk`) has that branch as its root and is the one
    /// `drop_branch` will refuse.
    ///
    /// # Errors
    /// - `ApiError::NotFound` if the branch does not exist
    /// - `ApiError::Http(400)` if attempting to drop the root
    pub async fn drop_branch(&self, ledger_name: &str, branch: &str) -> Result<BranchDropReport> {
        let ledger_id = LedgerId::from_parts(ledger_name, branch)?;
        info!(ledger_id = %ledger_id, "Dropping branch");

        let name = ledger_id.ledger_name();
        if self.publisher()?.get_binding(&name).await?.is_none() {
            return Err(ApiError::NotFound(format!("Branch not found: {ledger_id}")));
        }
        self.drop_bound_branch(&name, &ledger_id, None).await
    }

    /// Drop a branch of a ledger created under a name binding. The branch is
    /// hidden at once; its data goes now, or with its last child when it has
    /// children. A drop left unfinished resumes when dropped again.
    /// With `resume`, finishes only a drop of the branch under that fence
    /// already in progress, and drops nothing otherwise.
    pub(crate) async fn drop_bound_branch(
        &self,
        name: &LedgerName,
        ledger_id: &LedgerId,
        resume: Option<fluree_db_nameservice::Fence>,
    ) -> Result<BranchDropReport> {
        let mut report = BranchDropReport {
            ledger_id: ledger_id.to_string(),
            status: DropStatus::Dropped,
            ..Default::default()
        };
        let store = self.publisher()?;
        let fence = match resume {
            Some(fence) => Some(fence),
            None => store.get_binding(name).await?.and_then(|b| {
                b.value
                    .branches
                    .iter()
                    .find(|l| l.branch == ledger_id.branch())
                    .map(|l| l.fence)
            }),
        };
        let begun = match resume {
            Some(fence) => {
                lifecycle::resume_drop_branch(store, name, ledger_id.branch(), fence).await
            }
            None => lifecycle::begin_drop_branch(store, name, ledger_id.branch())
                .await
                .map(Some),
        };
        let begun = begun.map_err(|e| match e {
            NameServiceError::NotFound(_) => {
                ApiError::NotFound(format!("Branch not found: {ledger_id}"))
            }
            NameServiceError::InvalidId(_) => ApiError::Http {
                status: 400,
                message: format!(
                    "Cannot drop '{}': it is the root of ledger '{name}'. \
                         Use drop_ledger to remove the whole ledger.",
                    ledger_id.branch()
                ),
            },
            e => e.into(),
        })?;
        let Some(begun) = begun else {
            report.status = DropStatus::NotFound;
            return Ok(report);
        };
        self.retention.watch.dropped(fence);
        let mut next = match begun {
            BranchDrop::Deferred { already: true } => {
                report.status = DropStatus::AlreadyRetracted;
                return Ok(report);
            }
            BranchDrop::Deferred { already: false } => {
                report.deferred = true;
                if let Some(mgr) = &self.ledger_manager {
                    mgr.disconnect(ledger_id).await;
                }
                info!(ledger_id = %ledger_id, "Branch dropped (data kept for its children)");
                return Ok(report);
            }
            BranchDrop::Purge(record) => Some(*record),
        };

        // The branch, then each dropped ancestor it was the last child of.
        while let Some(record) = next.take() {
            let branch_id = record.ledger_id.clone();
            let (own_dicts, complete) = self
                .delete_branch_data(&branch_id, &record, &mut report)
                .await;
            if !complete {
                // Still listed: dropping it again finishes the deletion.
                if let Some(mgr) = &self.ledger_manager {
                    mgr.disconnect(&branch_id).await;
                }
                break;
            }
            next = match lifecycle::finish_drop_branch(store, name, &record).await {
                Ok(parent) => parent,
                Err(e) if branch_id != *ledger_id => {
                    report
                        .warnings
                        .push(format!("Cascade drop of {branch_id}: {e}"));
                    break;
                }
                Err(e) => return Err(e.into()),
            };
            self.release_branch_dicts(&branch_id, &record, own_dicts, &mut report)
                .await;
            if branch_id != *ledger_id {
                report.cascaded.push(branch_id.to_string());
            }
        }
        info!(
            ledger_id = %ledger_id,
            artifacts_deleted = report.artifacts_deleted,
            cascaded = ?report.cascaded,
            "Branch dropped"
        );
        Ok(report)
    }

    /// Drop a named graph from a single branch: SPARQL `DROP GRAPH <iri>`.
    ///
    /// One commit at `t = current_t + 1` records the drop and retracts
    /// nothing. The graph and its history stop being queryable — a query
    /// `as-of` an earlier `t` naming it is refused — while the commits that
    /// wrote it keep it, so a branch from before the drop still has it. The
    /// graph no longer exists until something writes to it again, under the
    /// same IRI.
    ///
    /// # Arguments
    ///
    /// * `ledger_id` - Full ledger identifier (`"mydb"` is normalized to
    ///   `"mydb:main"`). The drop only affects the targeted branch.
    /// * `graph_iri` - Full IRI of the named graph to drop (matched exactly
    ///   against the ledger's graph registry).
    ///
    /// # Restrictions
    ///
    /// The following graph identifiers are **always** rejected with
    /// `ApiError::Http(400)`:
    /// - The default graph (`graph_iri` is empty or refers to g_id 0).
    /// - The system `txn-meta` graph (`urn:fluree:{ledger_id}#txn-meta`,
    ///   g_id 1).
    /// - The system `config` graph (`urn:fluree:{ledger_id}#config`, g_id 2).
    ///
    /// A graph that does not exist — not registered in the ledger's graph
    /// registry, or dropped and not written since — returns
    /// `ApiError::NotFound`.
    ///
    /// # Behavior
    ///
    /// 1. Normalizes the ledger id (`":main"` default).
    /// 2. Resolves `graph_iri` against the snapshot's `GraphRegistry`.
    /// 3. Stages [`fluree_db_transact::Txn::drop_graph`] and commits it. The
    ///    drop reads none of the graph's facts, so its cost does not depend
    ///    on the graph's size.
    ///
    /// # Errors
    ///
    /// - `ApiError::Http(400)` — `graph_iri` is empty, malformed, or names a
    ///   protected system graph.
    /// - `ApiError::NotFound` — the ledger does not exist, or the graph does
    ///   not.
    pub async fn drop_named_graph(
        &self,
        ledger_id: &str,
        graph_iri: &str,
    ) -> Result<DropNamedGraphReport> {
        // Boxed, as `restore_ledger` is.
        self.write_scope(Box::pin(self.drop_named_graph_scoped(ledger_id, graph_iri)))
            .await
    }

    /// [`Self::drop_named_graph`], in its write scope.
    async fn drop_named_graph_scoped(
        &self,
        ledger_id: &str,
        graph_iri: &str,
    ) -> Result<DropNamedGraphReport> {
        use fluree_db_core::graph_registry::{
            config_graph_iri, txn_meta_graph_iri, CONFIG_GRAPH_ID, DEFAULT_GRAPH_ID,
            TXN_META_GRAPH_ID,
        };

        let bad_request = |msg: String| ApiError::Http {
            status: 400,
            message: msg,
        };

        if graph_iri.is_empty() {
            return Err(bad_request(
                "graph IRI is required and cannot drop the default graph".to_string(),
            ));
        }
        // The CLI / HTTP contract is "full graph IRI". We enforce that
        // exactly here so an accidentally trimmed value or a relative
        // reference that happens to match a registry entry can't slip
        // through. `validate_absolute_iri` rejects whitespace, the
        // characters RFC 3987 excludes from an IRI, and any value
        // lacking a proper `<scheme>:<rest>` head.
        validate_absolute_iri(graph_iri).map_err(bad_request)?;

        let ledger_id = LedgerId::parse(ledger_id)?;

        // Reject system graphs purely by IRI shape — this catches the case
        // even on ledgers whose registry was seeded permissively without
        // the config graph (legacy roots).
        if graph_iri == txn_meta_graph_iri(&ledger_id) {
            return Err(bad_request(format!(
                "Cannot drop the txn-meta system graph '{graph_iri}'"
            )));
        }
        if graph_iri == config_graph_iri(&ledger_id) {
            return Err(bad_request(format!(
                "Cannot drop the config system graph '{graph_iri}'"
            )));
        }

        info!(ledger_id = %ledger_id, graph_iri = %graph_iri, "Dropping named graph");

        let handle = self.ledger_cached(&ledger_id).await?;
        let view = handle.snapshot().await;
        let snapshot = &view.snapshot;

        let g_id = snapshot
            .graph_registry
            .assigned_graph_id(graph_iri)
            .filter(|g_id| !snapshot.graph_registry.is_dropped(*g_id))
            .ok_or_else(|| {
                ApiError::NotFound(format!(
                    "Named graph '{graph_iri}' does not exist in ledger '{ledger_id}'"
                ))
            })?;

        // Belt-and-suspenders: a registry built from a non-standard root could
        // theoretically map a user-supplied IRI to a system slot. Refuse it.
        if matches!(g_id, DEFAULT_GRAPH_ID | TXN_META_GRAPH_ID | CONFIG_GRAPH_ID) {
            return Err(bad_request(format!(
                "Cannot drop system graph '{graph_iri}' (g_id={g_id})"
            )));
        }

        drop(view);

        let txn = fluree_db_transact::Txn::drop_graph(graph_iri);
        let result = self.stage(&handle).txn(txn).execute().await?;

        info!(
            ledger_id = %ledger_id,
            graph_iri = %graph_iri,
            t = result.receipt.t,
            "Named graph dropped",
        );

        Ok(DropNamedGraphReport {
            ledger_id: ledger_id.to_string(),
            graph_iri: graph_iri.to_string(),
            retracted: 0,
            committed: true,
            t: result.receipt.t,
            commit_id: Some(result.receipt.commit_id),
        })
    }

    /// Synchronize a named graph's contents with `data`, committing only the
    /// delta (see [`SyncGraphReport`]).
    ///
    /// `data` is an insert-shaped JSON-LD document describing the graph's
    /// DESIRED full contents. Staging retracts `current − payload` and
    /// asserts `payload − current`; unchanged facts produce no flakes, so an
    /// identical payload reports `committed = false` without creating a
    /// commit. The scope is exactly the named graph — the payload may not
    /// address named graphs itself, and reserved system graphs are rejected.
    /// [`Self::sync_graph_with`] also syncs the default graph.
    ///
    /// Like `CLEAR`/`COPY`/`MOVE` (and unlike DELETE-WHERE), the
    /// current-contents scan is not view-policy filtered: sync is an
    /// authoritative whole-graph replacement, and a view-filtered scan would
    /// leave rows the caller cannot see in place. Modify-policy is still
    /// enforced on the resulting delta.
    pub async fn sync_named_graph(
        &self,
        ledger_id: &str,
        graph_iri: &str,
        data: &serde_json::Value,
        opts: SyncGraphOpts,
    ) -> Result<SyncGraphReport> {
        self.sync_named_graph_with(
            ledger_id,
            graph_iri,
            data,
            opts,
            fluree_db_transact::TxnOpts::default(),
            None,
        )
        .await
    }

    /// [`Self::sync_named_graph`] with explicit transaction options and an
    /// optional policy context — the form the HTTP layer uses so a dry run
    /// stages under exactly the policy / inline-constraint inputs the real
    /// (consensus-submitted) run will, and therefore reports the same delta
    /// or fails the same way. `policy: None` runs as root.
    pub async fn sync_named_graph_with(
        &self,
        ledger_id: &str,
        graph_iri: &str,
        data: &serde_json::Value,
        opts: SyncGraphOpts,
        txn_opts: fluree_db_transact::TxnOpts,
        policy: Option<crate::PolicyContext>,
    ) -> Result<SyncGraphReport> {
        let graph = GraphSel::Graph(graph_iri.to_string());
        let payload = GraphPayload::JsonLd(data);
        self.sync_graph_with(ledger_id, &graph, payload, opts, txn_opts, policy)
            .await
    }

    /// [`Self::sync_named_graph_with`] for RDF text: Turtle, N-Triples or
    /// TriG, or RDF/XML (see [`GraphPayload::Rdf`] for how a TriG body names
    /// the graph).
    pub async fn sync_named_graph_rdf_with(
        &self,
        ledger_id: &str,
        graph_iri: &str,
        input: fluree_db_transact::RdfInput<'_>,
        opts: SyncGraphOpts,
        txn_opts: fluree_db_transact::TxnOpts,
        policy: Option<crate::PolicyContext>,
    ) -> Result<SyncGraphReport> {
        let graph = GraphSel::Graph(graph_iri.to_string());
        let payload = GraphPayload::Rdf(input);
        self.sync_graph_with(ledger_id, &graph, payload, opts, txn_opts, policy)
            .await
    }

    /// Synchronize `graph`, the default graph or one named graph, with
    /// `payload` (see [`Self::sync_named_graph`]). The general form the other
    /// sync entry points delegate to.
    pub async fn sync_graph_with(
        &self,
        ledger_id: &str,
        graph: &GraphSel,
        payload: GraphPayload<'_>,
        opts: SyncGraphOpts,
        txn_opts: fluree_db_transact::TxnOpts,
        policy: Option<crate::PolicyContext>,
    ) -> Result<SyncGraphReport> {
        let bad_request = |msg: String| ApiError::Http {
            status: 400,
            message: msg,
        };
        let ledger_id = LedgerId::parse(ledger_id)?;
        let graph_iri = match graph {
            GraphSel::Default => None,
            GraphSel::Graph(iri) => {
                validate_sync_graph_iri(iri, &ledger_id).map_err(bad_request)?;
                Some(iri.clone())
            }
        };
        let graph_label = graph_iri.as_deref().unwrap_or("default graph");

        // An explicitly empty payload clears the graph — require the
        // explicit opt-in so a truncated export cannot wipe it silently.
        // Staging makes the same check for an RDF payload once parsed.
        if payload.is_explicitly_empty_jsonld() && !opts.allow_empty {
            return Err(bad_request(
                "sync payload is empty; this would clear the graph — set allowEmpty to confirm"
                    .to_string(),
            ));
        }

        info!(ledger_id = %ledger_id, graph = graph_label, dry_run = opts.dry_run, "Syncing graph");

        let handle = self.ledger_cached(&ledger_id).await?;
        let pre_t = handle.t().await;

        if opts.dry_run {
            let snap = handle.snapshot().await;
            let ledger_state = snap.to_ledger_state();
            // Report the `t` of the state the delta was actually computed
            // against, not a separately-read head.
            let staged_against_t = ledger_state.t();
            let stage_result = self
                .stage_sync_transaction_tracked(
                    ledger_state,
                    graph,
                    payload,
                    opts.allow_empty,
                    txn_opts,
                    None,
                    None,
                    policy.as_ref(),
                )
                .await?;
            let flakes = stage_result.view.staged_flakes();
            let asserted = flakes.iter().filter(|f| f.op).count();
            let retracted = flakes.len() - asserted;
            return Ok(SyncGraphReport {
                ledger_id: ledger_id.to_string(),
                graph_iri,
                asserted,
                retracted,
                committed: false,
                commit_id: None,
                dry_run: true,
                t: staged_against_t,
            });
        }

        let mut commit_opts = fluree_db_transact::CommitOpts::default();
        if let Some(message) = opts.message {
            commit_opts = commit_opts.with_txn_meta(vec![fluree_db_core::TxnMetaEntry::new(
                fluree_vocab::namespaces::FLUREE_DB,
                fluree_vocab::db::MESSAGE,
                fluree_db_core::TxnMetaValue::string(message),
            )]);
        }
        let mut builder = self
            .stage(&handle)
            .sync_graph_payload(graph.clone(), payload, opts.allow_empty)
            .txn_opts(txn_opts)
            .commit_opts(commit_opts);
        if let Some(policy) = policy {
            builder = builder.policy(policy);
        }
        let result = builder.execute().await?;
        // A delta commit always carries flakes. The only zero-flake commit a
        // sync can produce is a registration-only one (an explicitly empty
        // payload into a never-registered graph), which advances `t` under a
        // real commit id; a no-change sync returns either the no-op sentinel
        // id (local path) or the unchanged head (consensus path). Keying on
        // the flake count first keeps the common cases exact even when an
        // unrelated writer advances the head concurrently.
        let noop_sentinel =
            fluree_db_core::ContentId::new(fluree_db_core::ContentKind::Commit, &[]);
        let committed = result.receipt.flake_count > 0
            || (result.receipt.t > pre_t && result.receipt.commit_id != noop_sentinel);
        let t = if committed { result.receipt.t } else { pre_t };

        info!(
            ledger_id = %ledger_id,
            graph = graph_label,
            asserted = result.receipt.assert_count,
            retracted = result.receipt.retract_count,
            committed,
            t,
            "Graph synced",
        );

        Ok(SyncGraphReport {
            ledger_id: ledger_id.to_string(),
            graph_iri,
            asserted: result.receipt.assert_count,
            retracted: result.receipt.retract_count,
            committed,
            commit_id: committed.then_some(result.receipt.commit_id),
            dry_run: false,
            t,
        })
    }

    /// Whether `graph` holds any triple at the ledger head. The default graph
    /// always exists. A named graph exists while it has an asserted triple:
    /// Fluree has no empty named graph, so a graph whose triples were all
    /// retracted (a `DROP`, or a sync to empty) no longer exists. The ledger's
    /// system graphs are never reported as existing.
    ///
    /// Not policy filtered: this answers whether the graph is there, not what
    /// the caller may read of it.
    pub async fn graph_exists(&self, ledger_id: &str, graph: &GraphSel) -> Result<bool> {
        use fluree_db_core::comparator::IndexType;
        use fluree_db_core::graph_registry::FIRST_USER_GRAPH_ID;
        use fluree_db_core::query_bounds::RangeTest;
        use fluree_db_core::range::RangeMatch;

        let GraphSel::Graph(iri) = graph else {
            return Ok(true);
        };
        let handle = self.ledger_cached(ledger_id).await?;
        let ledger = handle.snapshot().await.to_ledger_state();
        let Some(g_id) = ledger.snapshot.graph_registry.assigned_graph_id(iri) else {
            return Ok(false);
        };
        if g_id < FIRST_USER_GRAPH_ID {
            return Ok(false);
        }
        let opts = fluree_db_core::RangeOptions {
            flake_limit: Some(1),
            ..Default::default()
        };
        let flakes = ledger
            .as_graph_db_ref(g_id)
            .range_with_opts(IndexType::Spot, RangeTest::Eq, RangeMatch::new(), opts)
            .await?;
        Ok(!flakes.is_empty())
    }

    /// Whether the ledger holds, or has held, an RDF 1.2 edge annotation
    /// (indexed or in novelty). Lets a reader skip annotation lookups on the
    /// many ledgers that have none.
    pub async fn has_annotations(&self, ledger_id: &str) -> Result<bool> {
        let handle = self.ledger_cached(ledger_id).await?;
        let ledger = handle.snapshot().await.to_ledger_state();
        Ok(ledger.snapshot.has_annotations || ledger.novelty.has_annotations())
    }

    /// Stop indexing the branch and delete its own artifacts. Returns the
    /// dictionary blobs its index chain referenced, for
    /// [`Self::release_branch_dicts`] once its record is gone, and whether
    /// every artifact was deleted.
    async fn delete_branch_data(
        &self,
        ledger_id: &LedgerId,
        record: &NsRecord,
        report: &mut BranchDropReport,
    ) -> (HashSet<ContentId>, bool) {
        if let IndexingMode::Background(handle) = &self.indexing_mode {
            handle.cancel(ledger_id).await;
            handle.wait_for_idle(ledger_id).await;
        }

        // Read before the branch's roots are deleted: the chain is what says
        // which blobs it referenced.
        let own_dicts = self.shared_blobs_of(record, &mut report.warnings).await;

        // Branch path: only the per-branch artifacts. The rest of
        // `@shared/dicts/` stays — sibling/parent branches reference it — and
        // is wiped by `drop_ledger` once every branch is gone.
        //
        // Renewed while it runs, so housekeeping does not take a slow drop
        // for a stopped one and resume it alongside.
        let name = ledger_id.ledger_name();
        let deleting =
            self.drop_artifacts(ledger_id, record, record.fence.map(|fence| (&name, fence)));
        let (count, warnings) = match (self.publisher(), record.fence) {
            (Ok(store), Some(fence)) => crate::ledger::while_dropping_branch(
                store,
                &name,
                ledger_id.branch(),
                fence,
                deleting,
            )
            .await
            .unwrap_or_else(|| {
                (
                    0,
                    vec![format!(
                        "Stopped deleting '{ledger_id}': its drop was finished elsewhere"
                    )],
                )
            }),
            _ => deleting.await,
        };
        report.artifacts_deleted += count;
        let complete = warnings.is_empty();
        report.warnings.extend(warnings);
        (own_dicts, complete)
    }

    /// Once a dropped branch's record is gone: evict it from the cache and
    /// release the dictionary blobs no surviving branch references.
    async fn release_branch_dicts(
        &self,
        ledger_id: &LedgerId,
        record: &NsRecord,
        own_dicts: HashSet<ContentId>,
        report: &mut BranchDropReport,
    ) {
        if let Some(mgr) = &self.ledger_manager {
            mgr.disconnect(ledger_id).await;
        }

        if !own_dicts.is_empty() {
            // Not concurrently with a sibling's collector pass, which decides
            // from the same chains this does, and with every surviving
            // branch's builds held off: what the survivors reference is only
            // true while none of them can publish. See
            // `IndexerHandle::open_release_window`. Reasoning-index builds,
            // which write outside the indexer, are held off too.
            let _reasoning = self
                .reasoning_index_state
                .hold_for_reclaim(ledger_id.ledger_name().as_str())
                .await;
            let _quiet = match &self.indexing_mode {
                IndexingMode::Background(handle) => {
                    let gc_guard = handle.hold_gc(&ledger_id.ledger_name()).await;
                    match handle.open_release_window(&gc_guard).await {
                        Some(window) => Some((window, gc_guard)),
                        None => {
                            report.warnings.push(
                                "A branch of the ledger is held for maintenance; the dropped \
                                 branch's dictionary blobs are left for a sweep"
                                    .to_string(),
                            );
                            return;
                        }
                    }
                }
                _ => None,
            };
            let unique_dicts = self
                .unreferenced_by_survivors(ledger_id, own_dicts, &mut report.warnings)
                .await;
            let store = self.content_store(&record.storage_namespace());
            let fence_window = _quiet.as_ref().and_then(|(w, _)| w.fence_window());
            let failures = match fence_window {
                Some(window) => {
                    use fluree_db_core::ContentStore as _;
                    fluree_db_indexer::fence::GatedStore::new(store.as_ref(), window)
                        .release_many(&unique_dicts)
                        .await
                }
                None => store.release_many(&unique_dicts).await,
            };
            let released = unique_dicts.len() - failures.len();
            report.artifacts_deleted += released;
            for (cid, error) in failures {
                warn!(ledger_id = %ledger_id, %cid, %error, "Failed to release a dropped branch's dictionary blob");
                report
                    .warnings
                    .push(format!("Failed to release dictionary blob {cid}: {error}"));
            }
            info!(
                ledger_id = %ledger_id,
                released, "Released dictionary blobs only the dropped branch referenced"
            );
        }
    }

    /// Dictionary blobs `ledger_id`'s index chain references.
    ///
    /// Here and in [`Self::unreferenced_by_survivors`], any failure to read a
    /// chain or list the branches returns nothing and records a warning:
    /// releasing on an incomplete picture could take a dictionary a surviving
    /// branch still reads, whereas leaving the blobs costs disk until a sweep.
    async fn shared_blobs_of(
        &self,
        record: &NsRecord,
        warnings: &mut Vec<String>,
    ) -> HashSet<ContentId> {
        let backend = self.backend();
        let own = BranchIndexHead::of(record);
        // The branch's reasoning indexes go with it, so what only they reach is
        // released too.
        let mut refs =
            match fluree_db_indexer::gc::reasoning_indexes::shared_refs_of_branch_indexes(
                backend,
                self.nameservice(),
                std::slice::from_ref(&own),
            )
            .await
            {
                Ok(refs) => refs,
                Err(e) => {
                    warnings.push(format!(
                    "Could not read the branch's reasoning indexes; their dictionary blobs are left for a sweep: {e}"
                ));
                    HashSet::new()
                }
            };
        if record.index_head_id.is_none() {
            return refs;
        }
        match shared_refs_of_branches(backend, &[own]).await {
            Ok(own_refs) => refs.extend(own_refs),
            Err(e) => {
                warnings.push(format!(
                    "Could not read the branch's index chain; its dictionary blobs are left for a sweep: {e}"
                ));
                return HashSet::new();
            }
        }
        refs
    }

    /// The blobs in `referenced` that no surviving branch of `ledger_id`'s
    /// ledger reaches, retracted branches included. Listed and walked now
    /// rather than earlier: the caller holds the survivors quiet.
    async fn unreferenced_by_survivors(
        &self,
        ledger_id: &LedgerId,
        referenced: HashSet<ContentId>,
        warnings: &mut Vec<String>,
    ) -> Vec<ContentId> {
        let backend = self.backend();
        let records = match self.nameservice().branch_records(ledger_id.name()).await {
            Ok(records) => records,
            Err(e) => {
                warnings.push(format!(
                    "Could not list branches; the branch's dictionary blobs are left for a sweep: {e}"
                ));
                return Vec::new();
            }
        };
        // The listing's branches plus any this process built that the listing
        // does not show yet (DynamoDB lists through an eventually consistent
        // index), each head re-read.
        let mut candidates: Vec<LedgerId> = siblings_of(&records, ledger_id)
            .into_iter()
            .map(|b| b.ledger_id)
            .collect();
        if let IndexingMode::Background(handle) = &self.indexing_mode {
            candidates.extend(handle.built_branches(&ledger_id.ledger_name()));
        }
        let survivors = match current_sibling_heads(self.nameservice(), ledger_id, &candidates)
            .await
        {
            Ok(survivors) => survivors,
            Err(e) => {
                warnings.push(format!(
                        "Could not read a sibling branch's record; the branch's dictionary blobs are left for a sweep: {e}"
                    ));
                return Vec::new();
            }
        };
        let mut elsewhere = match shared_refs_of_branches(backend, &survivors).await {
            Ok(refs) => refs,
            Err(e) => {
                warnings.push(format!(
                    "Could not read a sibling branch's index chain; the branch's dictionary blobs are left for a sweep: {e}"
                ));
                return Vec::new();
            }
        };
        match fluree_db_indexer::gc::reasoning_indexes::shared_refs_of_branch_indexes(
            backend,
            self.nameservice(),
            &survivors,
        )
        .await
        {
            Ok(refs) => elsewhere.extend(refs),
            Err(e) => {
                warnings.push(format!(
                    "Could not read a sibling branch's reasoning indexes; the branch's dictionary blobs are left for a sweep: {e}"
                ));
                return Vec::new();
            }
        }
        let mut unique: Vec<ContentId> = referenced.difference(&elsewhere).cloned().collect();
        unique.sort();
        unique
    }

    /// Delete the branch-scoped storage artifacts for a single branch.
    ///
    /// Enumerates the per-branch subprefixes (`commit/`, `txn/`, `index/`,
    /// `config/`, `blob/`). Cross-branch `@shared/dicts/` is **not** touched here —
    /// `drop_ledger` cleans it up via [`drop_shared_artifacts`] once every
    /// branch has been dropped.
    ///
    /// Uses a two-path strategy:
    /// - **Fast path**: list each known subprefix and batch delete. Each
    ///   subprefix is listed on the one tier that holds it, and a branch
    ///   folder never lists its sibling branches' folders.
    /// - **Slow path**: If `list_prefix` fails (e.g., IPFS), walks the commit
    ///   chain + index tree to collect all CIDs, derives storage addresses,
    ///   and deletes each individually.
    ///
    /// Returns `(count_deleted, warnings)`.
    ///
    /// `branch_drop`, the ledger name and fence of a branch drop deleting the
    /// branch's own folder, makes it confirm before each subprefix that the
    /// drop is still its own ([`lifecycle::branch_drop_under_way`]): one
    /// finished elsewhere may have let the branch be created again in the
    /// same folder, whose files are not this drop's to delete.
    pub(crate) async fn drop_artifacts(
        &self,
        ledger_id: &LedgerId,
        record: &fluree_db_nameservice::NsRecord,
        branch_drop: Option<(&LedgerName, fluree_db_nameservice::Fence)>,
    ) -> (usize, Vec<String>) {
        let mut warnings = Vec::new();
        let namespace = record.storage_namespace();
        let storage = match self.admin_storage() {
            Some(s) => s,
            None => {
                // Permanent backend (IPFS): no list_prefix or delete — use
                // CID-walk + release to unpin artifacts.
                return self
                    .drop_artifacts_by_cid_walk(&namespace, record, &mut warnings)
                    .await;
            }
        };
        let storage_method = storage.storage_method();
        let branch_prefix = namespace.branch_prefix();

        // Ledger names may contain `/`, so another ledger's files can sit
        // under this branch's prefixes (`a/main/index/child:main` inside
        // `a:main`'s `index/`). Without the listing that says which, refuse
        // to delete rather than guess: leftovers are recoverable, deleting
        // another ledger's data is not.
        let foreign: Vec<String> = match self.storage_namespaces().await {
            Ok(namespaces) => nested_prefixes(
                storage_method,
                &nested_namespaces(&namespaces, namespace.root()),
            ),
            Err(e) => {
                warnings.push(format!(
                    "Not deleting artifacts for '{ledger_id}': could not list ledgers to exclude nested ones: {e}"
                ));
                return (0, warnings);
            }
        };

        // Enumerate explicit subprefixes. `TieredStorage` routes by substring
        // (`/commit/`, `/txn/` → commit tier; a ledger's other paths → index tier), so
        // each lists one tier. `index/` covers index roots, garbage,
        // and all object subkinds (branches, leaves, dicts when per-branch);
        // `config/` covers the LedgerConfig blob and the default-context blob,
        // both stored as `ContentKind::LedgerConfig`; `blob/` holds every kind
        // with no layout of its own, which includes the legacy edge-annotation arenas.
        let subprefixes = vec![
            format!("fluree:{storage_method}://{branch_prefix}/commit/"),
            format!("fluree:{storage_method}://{branch_prefix}/txn/"),
            format!("fluree:{storage_method}://{branch_prefix}/index/"),
            format!("fluree:{storage_method}://{branch_prefix}/config/"),
            format!("fluree:{storage_method}://{branch_prefix}/blob/"),
            // Every reasoning index of the branch, files and manifests.
            format!(
                "fluree:{storage_method}://{branch_prefix}/{}/",
                fluree_db_core::address_path::REASONING_SEGMENT
            ),
        ];

        let mut total = 0usize;
        let mut any_listed = false;
        let mut listing_errors: Vec<String> = Vec::new();

        for sub in &subprefixes {
            if let Some((name, fence)) = branch_drop {
                let under_way = match self.publisher() {
                    Ok(store) => {
                        lifecycle::branch_drop_under_way(store, name, ledger_id.branch(), fence)
                            .await
                            .map_err(ApiError::from)
                    }
                    Err(e) => Err(e),
                };
                match under_way {
                    Ok(true) => {}
                    Ok(false) => {
                        warnings.push(format!(
                            "Stopped deleting '{ledger_id}': its drop was finished elsewhere"
                        ));
                        return (total, warnings);
                    }
                    Err(e) => {
                        warnings.push(format!(
                            "Stopped deleting '{ledger_id}': could not confirm its drop is under way: {e}"
                        ));
                        return (total, warnings);
                    }
                }
            }
            match storage.list_prefix(sub).await {
                Ok(files) => {
                    any_listed = true;
                    let (mut sorted, nested): (Vec<_>, Vec<_>) = files
                        .into_iter()
                        .partition(|f| !foreign.iter().any(|p| f.starts_with(p.as_str())));
                    if !nested.is_empty() {
                        warnings.push(format!(
                            "Kept {} file(s) under {sub} that belong to a nested ledger",
                            nested.len()
                        ));
                    }
                    sorted.sort();
                    for file in &sorted {
                        if let Err(e) = storage.delete(file).await {
                            warn!(file = %file, error = %e, "Failed to delete artifact");
                            warnings.push(format!("Failed to delete {file}: {e}"));
                        } else {
                            total += 1;
                        }
                    }
                }
                Err(e) => {
                    let msg = format!("list_prefix({sub}) failed: {e}");
                    warn!(error = %e, prefix = %sub, "list_prefix failed during drop");
                    listing_errors.push(msg);
                }
            }
        }

        // Two failure modes to handle distinctly:
        //
        // - No subprefix listed successfully: backend doesn't support
        //   list_prefix at all (or every call errored). Fall back to the CID
        //   walk so we still remove what we can address.
        // - Some succeeded, some failed: we likely deleted a partial set of
        //   artifacts. Run the CID walk as a cleanup pass — `release` is
        //   idempotent on already-deleted CIDs — and record the listing
        //   errors as warnings so callers see the partial-failure.
        if !any_listed {
            info!(
                errors = ?listing_errors,
                "list_prefix unavailable for all subprefixes, falling back to CID-walking drop"
            );
            return self
                .drop_artifacts_by_cid_walk(&namespace, record, &mut warnings)
                .await;
        }

        if !listing_errors.is_empty() {
            warn!(
                errors = ?listing_errors,
                "fast-path drop had partial listing failures; running CID walk to clean up"
            );
            warnings.extend(listing_errors);
            let (extra, cid_warnings) = self
                .drop_artifacts_by_cid_walk(&namespace, record, &mut Vec::new())
                .await;
            total += extra;
            warnings.extend(cid_warnings);
        }

        info!(count = total, "Fast-path artifact deletion complete");
        (total, warnings)
    }

    /// Slow-path artifact deletion: walk commit + index chains to collect CIDs,
    /// then release each via `ContentStore::release`.
    ///
    /// For managed backends, `release` deletes by derived address. For permanent
    /// backends (IPFS), it unpins the CID so Kubo's GC can reclaim the block.
    async fn drop_artifacts_by_cid_walk(
        &self,
        namespace: &StorageNamespace,
        record: &fluree_db_nameservice::NsRecord,
        warnings: &mut Vec<String>,
    ) -> (usize, Vec<String>) {
        let content_store = self.content_store(namespace);

        let cids = match fluree_db_indexer::collect_ledger_cids(
            content_store.as_ref(),
            record.commit_head_id.as_ref(),
            record.index_head_id.as_ref(),
            record.config_id.as_ref(),
            record.default_context.as_ref(),
        )
        .await
        {
            Ok(c) => c,
            Err(e) => {
                warn!(error = %e, "Failed to collect ledger CIDs for drop");
                warnings.push(format!("CID collection failed: {e}"));
                return (0, std::mem::take(warnings));
            }
        };

        info!(cid_count = cids.len(), "Collected CIDs for slow-path drop");

        let mut count = 0;
        for cid in &cids {
            if let Err(e) = content_store.release(cid).await {
                let msg = e.to_string();
                if msg.contains("not found")
                    || msg.contains("No such file")
                    || msg.contains("not pinned")
                {
                    tracing::debug!(cid = %cid, error = %e, "artifact already removed");
                } else {
                    warn!(cid = %cid, error = %e, "unexpected error releasing artifact");
                    warnings.push(format!("Release failed for {cid}: {e}"));
                }
            } else {
                count += 1;
            }
        }

        info!(count = count, "Slow-path artifact deletion complete");
        (count, std::mem::take(warnings))
    }

    /// Delete the cross-branch `{root}/@shared/dicts/` namespace.
    ///
    /// Only safe once every branch of the ledger has been dropped —
    /// `drop_ledger` calls this as its final step. Branch drops never call
    /// it, since sibling and parent branches may still reference shared
    /// blobs. Failures are returned as warnings, not errors: orphaned
    /// shared blobs are recoverable via a follow-up admin sweep.
    pub(crate) async fn drop_shared_artifacts(&self, root: &StorageRoot) -> (usize, Vec<String>) {
        let mut warnings = Vec::new();
        let Some(storage) = self.admin_storage() else {
            // Permanent backends (IPFS) reach shared dicts through the CID
            // walk path on each branch; nothing to do here.
            return (0, warnings);
        };
        let storage_method = storage.storage_method();
        let prefix = format!("fluree:{storage_method}://{}/dicts/", root.shared_prefix());

        match storage.list_prefix(&prefix).await {
            Ok(files) => {
                let mut sorted = files;
                sorted.sort();
                let mut count = 0;
                for file in &sorted {
                    if let Err(e) = storage.delete(file).await {
                        warn!(file = %file, error = %e, "Failed to delete shared dict blob");
                        warnings.push(format!("Failed to delete {file}: {e}"));
                    } else {
                        count += 1;
                    }
                }
                info!(count, "@shared/dicts cleanup complete");
                (count, warnings)
            }
            Err(e) => {
                warn!(error = %e, prefix = %prefix, "list_prefix failed on @shared/dicts");
                warnings.push(format!("@shared/dicts list_prefix failed: {e}"));
                (0, warnings)
            }
        }
    }
}

// =============================================================================
// Graph Source Drop Implementation
// =============================================================================

impl crate::Fluree {
    /// Drop a graph source
    ///
    /// This operation:
    /// 1. Looks up the graph source record in the nameservice
    /// 2. In Hard mode: deletes graph source index files (if prefix is defined)
    /// 3. Retracts from nameservice
    ///
    /// # Arguments
    ///
    /// * `name` - Graph source name (e.g., "my-search")
    /// * `branch` - Branch name (defaults to "main" if None)
    /// * `mode` - `Soft` (retract only) or `Hard` (retract + delete files)
    ///
    /// # Note
    ///
    /// Graph source artifact deletion requires a canonical storage prefix defined in the
    /// indexer crate. Until that exists, Hard mode may skip artifact deletion
    /// and report a warning.
    pub async fn drop_graph_source(
        &self,
        name: &str,
        branch: Option<&str>,
        mode: DropMode,
    ) -> Result<GraphSourceDropReport> {
        let branch = branch.unwrap_or(DEFAULT_BRANCH);
        let graph_source_id = format_ledger_id(name, branch);
        info!(name = %name, branch = %branch, mode = ?mode, "Dropping graph source");

        let mut report = GraphSourceDropReport {
            name: name.to_string(),
            branch: branch.to_string(),
            ..Default::default()
        };

        // 1. Lookup graph source record (for status)
        let record = self
            .nameservice()
            .lookup_graph_source(&graph_source_id)
            .await?;
        let status = match &record {
            None => DropStatus::NotFound,
            Some(r) if r.retracted => DropStatus::AlreadyRetracted,
            Some(_) => DropStatus::Dropped,
        };
        report.status = status;

        // 2. Delete graph source artifacts (Hard mode)
        #[cfg(feature = "iceberg")]
        if matches!(mode, DropMode::Hard) {
            if let Some(ref record) = record {
                // Try to delete the CAS-stored mapping blob (Iceberg, R2RML or SQL record)
                {
                    if let Some(mapping) = &crate::graph_source::mapping_source_of(record) {
                        if let Ok(cid) = mapping.source.parse::<fluree_db_core::ContentId>() {
                            // Resolve CID to storage path and delete
                            let path = fluree_db_core::content_path(
                                fluree_db_core::ContentKind::GraphSourceMapping,
                                &record.storage_namespace(),
                                &cid.address_digest(),
                            );
                            if let Some(storage) = self.admin_storage() {
                                if let Err(e) = storage.delete(&path).await {
                                    report.warnings.push(format!(
                                        "Failed to delete mapping blob {}: {}",
                                        mapping.source, e
                                    ));
                                } else {
                                    report.files_deleted += 1;
                                }
                            }
                        }
                    }
                }
            }
        }

        // 2b. Delete BM25 snapshot blobs (Hard mode). Runs before the retract
        // below so the manifest is still resolvable. Without this a BM25 index
        // dropped through this path — the `POST /drop` route, and `fluree drop`
        // — leaves every snapshot behind; `drop_full_text_index` is the only
        // other entrypoint that sweeps them.
        if matches!(mode, DropMode::Hard) {
            if let Some(ref record) = record {
                if matches!(record.source_type, GraphSourceType::Bm25) {
                    match self.load_or_create_bm25_manifest(&graph_source_id).await {
                        Ok(manifest) => {
                            let (deleted, warnings) = self
                                .delete_bm25_snapshots(&graph_source_id, &manifest)
                                .await;
                            report.files_deleted += deleted;
                            report.warnings.extend(warnings);
                        }
                        // An unreadable manifest costs the sweep, not the drop.
                        // The snapshots leak, which `delete_bm25_snapshots`
                        // already treats as no reason to leave the record
                        // published — and drop is the recovery action for a
                        // graph source wedged in exactly this way, so failing it
                        // closed would strand the caller with no way out.
                        Err(e) => {
                            warn!(
                                graph_source = %graph_source_id,
                                error = %e,
                                "BM25 snapshot sweep skipped; manifest unreadable"
                            );
                            report.warnings.push(format!(
                                "BM25 snapshot sweep skipped, manifest unreadable: {e}"
                            ));
                        }
                    }
                }
            }
        }

        // 3. Retract from nameservice (always attempt, idempotent)
        if let Err(e) = self.publisher()?.retract_graph_source(name, branch).await {
            warn!(name = %name, branch = %branch, error = %e, "Nameservice graph source retract warning");
            report.warnings.push(format!("Nameservice retract: {e}"));
        }

        info!(name = %name, branch = %branch, status = ?report.status, "Graph source dropped");
        Ok(report)
    }
}

// =============================================================================
// Index Status and Trigger (minimal bounds - not native-only)
// =============================================================================

impl crate::Fluree {
    /// Get current indexing status for a ledger
    ///
    /// Returns status from both nameservice (index_t, commit_t) and
    /// the background indexer (phase, pending work).
    pub async fn index_status(&self, ledger_id: &str) -> Result<IndexStatusResult> {
        use fluree_db_indexer::IndexPhase;

        let ledger_id = LedgerId::parse(ledger_id)?;

        // Get nameservice record
        let record = self
            .nameservice()
            .lookup(&ledger_id)
            .await?
            .ok_or_else(|| ApiError::NotFound(format!("Ledger not found: {ledger_id}")))?;

        // Get indexer status if available
        let (indexing_enabled, phase, pending_min_t, last_error, halted) = match &self.indexing_mode
        {
            IndexingMode::Background(handle) => {
                if let Some(status) = handle.status(&ledger_id).await {
                    (
                        true,
                        status.phase,
                        status.pending_min_t,
                        status.last_error,
                        status.halted,
                    )
                } else {
                    (true, IndexPhase::Idle, None, None, false)
                }
            }
            IndexingMode::Disabled => (false, IndexPhase::Idle, None, None, false),
        };

        Ok(IndexStatusResult {
            ledger_id: ledger_id.to_string(),
            index_t: record.index_t,
            commit_t: record.commit_t,
            indexing_enabled,
            phase,
            pending_min_t,
            last_error,
            halted,
        })
    }

    /// Trigger background indexing and wait for completion
    ///
    /// Enqueues an index request for the ledger and waits for the index to
    /// reach the current commit_t.
    ///
    /// If `opts.timeout_ms` is set, waiting stops with `IndexTimeout` once the
    /// deadline expires. If `opts.timeout_ms` is `None`, this waits until the
    /// indexing work completes or fails.
    ///
    /// # No-commit ledgers
    /// If the ledger has no commits yet, returns successfully with index_t=0.
    ///
    /// # Concurrent commits
    /// This targets `commit_t` at call time. Commits after the call aren't waited for.
    ///
    /// # Errors
    /// - `IndexingDisabled` if no background indexer configured
    /// - `IndexTimeout` if timeout expires before completion
    /// - `NotFound` if ledger doesn't exist
    pub async fn trigger_index(
        &self,
        ledger_id: &str,
        opts: TriggerIndexOptions,
    ) -> Result<TriggerIndexResult> {
        use fluree_db_indexer::IndexOutcome;

        let ledger_id = LedgerId::parse(ledger_id)?;
        info!(ledger_id = %ledger_id, "Triggering index");

        // Check indexing mode
        let handle = match &self.indexing_mode {
            IndexingMode::Background(h) => h,
            IndexingMode::Disabled => return Err(ApiError::IndexingDisabled),
        };

        // Look up current state
        let record = self
            .nameservice()
            .lookup(&ledger_id)
            .await?
            .ok_or_else(|| ApiError::NotFound(format!("Ledger not found: {ledger_id}")))?;

        if record.retracted {
            return Err(ApiError::NotFound(format!(
                "Ledger is retracted: {ledger_id}"
            )));
        }

        // Handle no-commit ledgers (nothing to index)
        if record.commit_head_id.is_none() {
            info!(ledger_id = %ledger_id, "No commits to index");
            return Ok(TriggerIndexResult {
                ledger_id: ledger_id.to_string(),
                index_t: 0,
                root_id: None,
                fuel: Some(0.0),
            });
        }

        // Trigger with min_t = commit_t
        let min_t = record.commit_t;
        let timeout_ms = opts.timeout_ms;
        info!(
            ledger_id = %ledger_id,
            index_t = record.index_t,
            commit_t = record.commit_t,
            timeout_ms = ?timeout_ms,
            "Queueing index request"
        );
        // An explicit request: it also retries a halted ledger.
        let completion = handle.trigger_explicit(&ledger_id, min_t).await;

        if let Some(status) = handle.status(&ledger_id).await {
            info!(
                ledger_id = %ledger_id,
                target_t = min_t,
                phase = ?status.phase,
                pending_min_t = ?status.pending_min_t,
                last_index_t = status.last_index_t,
                waiter_count = status.waiter_count,
                "Index request queued"
            );
        } else {
            info!(
                ledger_id = %ledger_id,
                target_t = min_t,
                "Index request queued"
            );
        }

        // Wait for completion, emitting periodic status so long-running or
        // stuck indexing work shows up clearly in INFO/DEBUG logs. Apply a
        // deadline only when the caller requested one.
        info!(
            ledger_id = %ledger_id,
            target_t = min_t,
            timeout_ms = ?timeout_ms,
            "Waiting for index completion"
        );
        let wait_started = std::time::Instant::now();
        let mut wait_fut = Box::pin(completion.wait());
        let mut info_interval = tokio::time::interval(Duration::from_secs(60));
        info_interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        let _ = info_interval.tick().await;
        let mut debug_interval = tokio::time::interval(Duration::from_secs(15));
        debug_interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        let _ = debug_interval.tick().await;

        macro_rules! finish_wait {
            ($outcome:expr) => {
                match $outcome {
                    IndexOutcome::Completed {
                        index_t,
                        root_id,
                        fuel,
                    } => {
                        info!(
                            ledger_id = %ledger_id,
                            index_t = index_t,
                            fuel = ?fuel,
                            elapsed_ms = wait_started.elapsed().as_millis() as u64,
                            "Indexing completed"
                        );
                        return Ok(TriggerIndexResult {
                            ledger_id: ledger_id.to_string(),
                            index_t,
                            root_id,
                            fuel,
                        });
                    }
                    IndexOutcome::Failed(msg) => {
                        warn!(
                            ledger_id = %ledger_id,
                            elapsed_ms = wait_started.elapsed().as_millis() as u64,
                            error = %msg,
                            "Indexing failed while waiting"
                        );
                        return Err(ApiError::internal(format!("Indexing failed: {}", msg)));
                    }
                    IndexOutcome::Cancelled => {
                        warn!(
                            ledger_id = %ledger_id,
                            elapsed_ms = wait_started.elapsed().as_millis() as u64,
                            "Indexing was cancelled while waiting"
                        );
                        return Err(ApiError::internal("Indexing was cancelled"));
                    }
                }
            };
        }

        macro_rules! log_wait_status {
            ($level:ident, $message:literal) => {{
                let elapsed_ms = wait_started.elapsed().as_millis() as u64;
                if let Some(status) = handle.status(&ledger_id).await {
                    $level!(
                        ledger_id = %ledger_id,
                        elapsed_ms,
                        target_t = min_t,
                        phase = ?status.phase,
                        pending_min_t = ?status.pending_min_t,
                        last_index_t = status.last_index_t,
                        last_error = ?status.last_error,
                        waiter_count = status.waiter_count,
                        $message
                    );
                } else {
                    $level!(
                        ledger_id = %ledger_id,
                        elapsed_ms,
                        target_t = min_t,
                        $message
                    );
                }
            }};
        }

        if let Some(timeout_ms) = timeout_ms {
            let mut timeout_fut = Box::pin(tokio::time::sleep(Duration::from_millis(timeout_ms)));
            loop {
                tokio::select! {
                    outcome = &mut wait_fut => finish_wait!(outcome),
                    () = &mut timeout_fut => {
                        let elapsed_ms = wait_started.elapsed().as_millis() as u64;
                        if let Some(status) = handle.status(&ledger_id).await {
                            warn!(
                                ledger_id = %ledger_id,
                                timeout_ms,
                                elapsed_ms,
                                target_t = min_t,
                                phase = ?status.phase,
                                pending_min_t = ?status.pending_min_t,
                                last_index_t = status.last_index_t,
                                last_error = ?status.last_error,
                                waiter_count = status.waiter_count,
                                "Index trigger timed out"
                            );
                        } else {
                            warn!(
                                ledger_id = %ledger_id,
                                timeout_ms,
                                elapsed_ms,
                                target_t = min_t,
                                "Index trigger timed out"
                            );
                        }
                        return Err(ApiError::IndexTimeout(timeout_ms));
                    }
                    _ = info_interval.tick() => {
                        log_wait_status!(info, "Still waiting for index completion");
                    }
                    _ = debug_interval.tick() => {
                        log_wait_status!(debug, "Waiting for index completion");
                    }
                }
            }
        } else {
            loop {
                tokio::select! {
                    outcome = &mut wait_fut => finish_wait!(outcome),
                    _ = info_interval.tick() => {
                        log_wait_status!(info, "Still waiting for index completion");
                    }
                    _ = debug_interval.tick() => {
                        log_wait_status!(debug, "Waiting for index completion");
                    }
                }
            }
        }
    }
}

impl crate::Fluree {
    /// Index a ledger's pending commits, then fold the pooled tree's delta
    /// runs into their bases. For deployments with no long-running indexer
    /// to tidy an idle ledger, such as a function run on a schedule. With
    /// nothing to do it costs a nameservice lookup and one root read.
    pub async fn maintain_index(
        &self,
        ledger_id: &str,
        opts: MaintainIndexOptions,
    ) -> Result<MaintainIndexResult> {
        let id = LedgerId::parse(ledger_id)?;
        let record = self
            .nameservice()
            .lookup(&id)
            .await?
            .ok_or_else(|| ApiError::NotFound(format!("Ledger not found: {id}")))?;
        let built = record.commit_t > record.index_t;
        if built {
            match &self.indexing_mode {
                IndexingMode::Background(_) => {
                    self.trigger_index(
                        id.as_str(),
                        TriggerIndexOptions {
                            timeout_ms: opts.timeout_ms,
                        },
                    )
                    .await?;
                }
                IndexingMode::Disabled => {
                    let result = self.build_index(id.as_str()).await?;
                    self.publisher()?
                        .publish_index_allow_equal_fenced(
                            &id,
                            result.basis,
                            result.index_t,
                            &result.root_id,
                        )
                        .await?;
                }
            }
        }
        let compacted =
            opts.compact && self.compact_pool_deltas(&id).await? == PoolCompaction::Compacted;
        let record = self
            .nameservice()
            .lookup(&id)
            .await?
            .ok_or_else(|| ApiError::NotFound(format!("Ledger not found: {id}")))?;
        Ok(MaintainIndexResult {
            ledger_id: id.to_string(),
            index_t: record.index_t,
            root_id: record.index_head_id,
            built,
            compacted,
        })
    }

    /// Fold the pooled delta into its base at the current index `t`, with
    /// the background indexer's builds held off. Deferred while a build is
    /// queued or running, or another maintenance operation holds the ledger:
    /// that build, or a later call, sees the delta.
    pub(crate) async fn compact_pool_deltas(&self, id: &LedgerId) -> Result<PoolCompaction> {
        let _hold = match &self.indexing_mode {
            IndexingMode::Background(handle) => {
                let Some(guard) = handle.acquire_maintenance(id) else {
                    debug!(ledger_id = %id, "pool compaction deferred: ledger held for maintenance");
                    return Ok(PoolCompaction::Deferred);
                };
                let busy = handle
                    .status(id)
                    .await
                    .is_some_and(|s| s.phase != fluree_db_indexer::IndexPhase::Idle);
                if busy {
                    debug!(ledger_id = %id, "pool compaction deferred: a build is queued or running");
                    return Ok(PoolCompaction::Deferred);
                }
                Some(guard)
            }
            IndexingMode::Disabled => None,
        };
        let Some(record) = self.nameservice().lookup(id).await? else {
            return Ok(PoolCompaction::NoDelta);
        };
        if record.index_head_id.is_none() || record.commit_t > record.index_t {
            return Ok(PoolCompaction::Deferred);
        }
        let content_store = self.branched_content_store(id.as_str()).await?;
        let mut config = fluree_db_indexer::IndexerConfig::default()
            .with_ledger_config_provider(self.ledger_config_provider());
        config.history_suppression = self.suppressed_history_for_index(id.as_str()).await?;
        let Some(result) = fluree_db_indexer::compact_pool_deltas_for_record(
            content_store.clone(),
            &record,
            config,
        )
        .await?
        else {
            return Ok(PoolCompaction::NoDelta);
        };
        content_store
            .sync()
            .await
            .map_err(|e| ApiError::internal(format!("flush index artifacts: {e}")))?;
        self.publisher()?
            .publish_index_allow_equal_fenced(
                id,
                record.write_basis(),
                result.index_t,
                &result.root_id,
            )
            .await?;
        // Same `t`, new root: the cached state adopts it, keeping its novelty.
        // One left on the old root would read runs the next sweep deletes.
        if let Some(ref lm) = self.ledger_manager {
            let notify = crate::ledger_manager::NsNotify {
                ledger_id: id.clone(),
                record: None,
            };
            if let Err(e) = lm.notify(notify).await {
                warn!(ledger_id = %id, error = %e, "compacted root not adopted; dropping the cached ledger");
                lm.disconnect(id).await;
            }
        }
        info!(ledger_id = %id, index_t = result.index_t, root_id = %result.root_id, "pooled delta compacted and published");
        Ok(PoolCompaction::Compacted)
    }
}

/// What [`Fluree::compact_pool_deltas`](crate::Fluree::compact_pool_deltas) did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PoolCompaction {
    Compacted,
    /// The current index holds no delta.
    NoDelta,
    /// A build, or another maintenance operation, comes first.
    Deferred,
}

// =============================================================================
// Reindex (requires AdminPublisher for allow-equal publish)
// =============================================================================

impl crate::Fluree {
    /// `config` for a full rebuild of `ledger_id` from its commits: with the
    /// full-text properties and graph placement its ledger config names, read
    /// from `state`, the history retention suppresses, which a rebuild would
    /// otherwise bring back, and the instance's staging directory unless
    /// `config` names one.
    pub(crate) async fn rebuild_config(
        &self,
        ledger_id: &LedgerId,
        state: Option<&crate::LedgerState>,
        mut config: fluree_db_indexer::IndexerConfig,
    ) -> Result<fluree_db_indexer::IndexerConfig> {
        // Read the current ledger's `f:fullTextDefaults` so the reindex routes
        // configured plain-string values into BM25 arena building. Best-effort: if the existing
        // index can't be loaded (e.g. first-ever reindex of a commits-only
        // ledger) we fall back to empty — only the `@fulltext` datatype path
        // will contribute entries, which matches pre-config behavior.
        //
        // An index from before config graphs were read across ledgers can
        // hold one as an ordinary graph, where no config is read. The rebuild
        // reads it as the config graph, so its full-text settings are read
        // from the commits as well.
        let from_commits = match state {
            Some(state) if state.snapshot.graph_registry.has_config_in_user_slot() => {
                let loaded = async {
                    let mut unindexed =
                        self.nameservice().lookup(ledger_id).await?.ok_or_else(|| {
                            ApiError::NotFound(format!("Ledger not found: {ledger_id}"))
                        })?;
                    unindexed.index_head_id = None;
                    let store = self.branched_content_store(ledger_id).await?;
                    fluree_db_ledger::LedgerState::load_with_store(store, unindexed)
                        .await
                        .map_err(ApiError::from)
                }
                .await;
                match loaded {
                    Ok(state) => Some(state),
                    Err(e) => {
                        tracing::warn!(
                            error = %e,
                            "reindex: failed to load the commits for the config read; configured fulltext properties will be skipped"
                        );
                        None
                    }
                }
            }
            _ => None,
        };
        if let Some(state) = from_commits.as_ref().or(state) {
            // Use `state.t()` (= max(novelty.t, snapshot.t)) so that on a
            // first-ever reindex (no prior index, all config in novelty)
            // the config query isn't filtered out by
            // `Novelty::for_each_overlay_flake`'s `flake.t <= to_t` guard.
            let to_t = state.t();
            let snapshot = &state.snapshot;
            let overlay: &dyn fluree_db_core::OverlayProvider = &*state.novelty;
            match crate::config_resolver::resolve_ledger_config(snapshot, overlay, to_t).await {
                Ok(Some(cfg)) => {
                    let fluree_db_indexer::LedgerIndexingConfig {
                        fulltext_properties,
                        graph_placement,
                    } = crate::config_resolver::indexing_config_for_indexer(&cfg);
                    config.fulltext_configured_properties = fulltext_properties;
                    config.graph_placement = graph_placement;
                }
                Ok(None) => {
                    // No LedgerConfig — nothing to seed.
                }
                Err(e) => {
                    tracing::warn!(
                        error = %e,
                        "reindex: failed to read LedgerConfig; configured fulltext properties will be skipped and graphs placed automatically"
                    );
                }
            }
        }

        // A rebuild re-derives history from the commit log: it must leave out
        // what retention suppresses, or reindexing would bring it back.
        config.history_suppression = self
            .suppressed_history_for_index(ledger_id.as_str())
            .await?;
        Ok(self.fill_index_staging_dir(config))
    }

    /// Full offline reindex from commit history
    ///
    /// Rebuilds the binary index by replaying all commits. This operation:
    /// 1. Cancels any background indexing
    /// 2. Builds a fresh binary columnar index from the commit chain
    /// 3. Validates ledger hasn't advanced (conflict detection)
    /// 4. Publishes new index (allows same t via AdminPublisher)
    /// 5. Evicts the cached ledger so subsequent loads use the rebuilt index
    ///
    /// # Errors
    /// - `NotFound` if ledger doesn't exist or has no commits
    /// - `ReindexConflict` (409) if ledger advanced during rebuild
    pub async fn reindex(&self, ledger_id: &str, opts: ReindexOptions) -> Result<ReindexResult> {
        let ledger_id = LedgerId::parse(ledger_id)?;
        info!(ledger_id = %ledger_id, "Starting reindex");

        // 1. Look up current state and capture commit_t for conflict detection
        let record = self
            .nameservice()
            .lookup(&ledger_id)
            .await?
            .ok_or_else(|| ApiError::NotFound(format!("Ledger not found: {ledger_id}")))?;

        if record.retracted {
            return Err(ApiError::NotFound(format!(
                "Ledger is retracted: {ledger_id}"
            )));
        }

        let initial_commit_t = record.commit_t;
        if record.commit_head_id.is_none() {
            return Err(ApiError::NotFound("No commits to reindex".to_string()));
        }

        // 2. Hold the ledger against indexing for the whole rebuild.
        //
        // A reindex writes index artifacts before publishing the root that
        // references them, so anything enumerating unreferenced artifacts
        // meanwhile — a storage sweep — would see them as orphans and delete
        // them. Cancelling and waiting for idle is not enough on its own: a
        // build can start again the moment the wait returns. The guard is
        // held until this function exits.
        info!(ledger_id = %ledger_id, "Holding ledger for reindex");
        let _maintenance = self.hold_indexers(&ledger_id).await?;

        // Re-fetch the record after the background indexer has quiesced: a
        // background build racing this reindex may have published between
        // the lookup above and the cancel. The stale record's
        // `index_head_id` (None, or an older root) would make the rebuild
        // lose sight of the just-published root.
        let record = self
            .nameservice()
            .lookup(&ledger_id)
            .await?
            .ok_or_else(|| ApiError::NotFound(format!("Ledger not found: {ledger_id}")))?;

        // 3. Build binary index from commit chain
        let indexer_config = opts.indexer_config.clone().unwrap_or_default();
        let gc_max_old_indexes = indexer_config.gc_max_old_indexes;
        let gc_min_time_mins = indexer_config.gc_min_time_mins;
        let gc_hard_max_old_indexes = indexer_config.gc_hard_max_old_indexes;

        let ledger_state = match self.ledger(&ledger_id).await {
            Ok(state) => Some(state),
            Err(e) => {
                tracing::debug!(
                    error = %e,
                    "reindex: no loadable ledger state for config read; proceeding without fulltext config"
                );
                None
            }
        };

        let indexer_config = self
            .rebuild_config(&ledger_id, ledger_state.as_ref(), indexer_config)
            .await?;

        // Reindex is a user-triggered API call; create a fuel-enabled,
        // no-limit tracker per request so the response can report total fuel.
        // Indexing never enforces a fuel limit (measurement only) — a partial
        // index is worse than a slow one.
        let reindex_tracker = Tracker::new(TrackingOptions {
            track_fuel: true,
            ..Default::default()
        });
        // Branch-aware: a branch's history runs through its source's commits.
        let store = self
            .content_store_for_record_or_id(Some(&record), &record.storage_namespace())
            .await?;
        let index_result = rebuild_index_from_commits_with_tracker(
            store,
            reindex_tracker,
            &ledger_id,
            &record,
            indexer_config,
        )
        .await?;

        info!(
            ledger_id = %ledger_id,
            index_t = index_result.index_t,
            "Binary index build complete"
        );

        // 4. Conflict detection: check if ledger advanced during rebuild
        let final_record = self
            .nameservice()
            .lookup(&ledger_id)
            .await?
            .ok_or_else(|| {
                ApiError::NotFound(format!("Ledger disappeared during reindex: {ledger_id}"))
            })?;

        if final_record.commit_t != initial_commit_t {
            return Err(ApiError::ReindexConflict {
                expected: initial_commit_t,
                found: final_record.commit_t,
            });
        }

        // 5. Publish new index (allows same t for reindex via AdminPublisher)
        self.register_built_retention(&index_result).await?;
        self.publisher()?
            .publish_index_allow_equal_fenced(
                &ledger_id,
                record.write_basis(),
                index_result.index_t,
                &index_result.root_id,
            )
            .await?;
        // The committed data indexed, so a halt the background indexer
        // recorded for this ledger no longer holds.
        if let IndexingMode::Background(handle) = &self.indexing_mode {
            handle.clear_halt(&ledger_id).await;
        }

        // Reindex can replace a damaged root at the same index t. A cached
        // handle may otherwise keep its old graph registry indefinitely.
        if let Some(ref lm) = self.ledger_manager {
            lm.disconnect(&ledger_id).await;
        }

        info!(
            ledger_id = %ledger_id,
            index_t = index_result.index_t,
            root_id = %index_result.root_id,
            "Reindex completed"
        );

        // 6. Spawn async garbage collection (non-blocking) only after enough
        // published index versions can exist to exceed retention.
        let gc_keep_count = 1_i64 + i64::from(gc_max_old_indexes);
        if index_result.index_t <= gc_keep_count {
            tracing::debug!(
                root_id = %index_result.root_id,
                index_t = index_result.index_t,
                gc_keep_count,
                "Skipping background garbage collection; index chain cannot exceed retention yet"
            );
        } else {
            let gc_store = self.content_store(&record.storage_namespace());
            let gc_root_id = index_result.root_id.clone();
            let gc_backend = self.backend().clone();
            let gc_ledger_id = ledger_id.clone();
            let gc_nameservice = self.nameservice_mode.as_arc_reader();
            let gc_handle = match &self.indexing_mode {
                IndexingMode::Background(handle) => Some(handle.clone()),
                _ => None,
            };
            let gc_reasoning = std::sync::Arc::clone(&self.reasoning_index_state);
            tokio::spawn(async move {
                let gc_config = CleanGarbageConfig {
                    max_old_indexes: Some(gc_max_old_indexes),
                    min_time_garbage_mins: Some(gc_min_time_mins),
                    hard_max_old_indexes: gc_hard_max_old_indexes,
                    ..Default::default()
                };
                let pass = async {
                    // Serialised with the worker's own passes on this ledger's
                    // branches where a worker exists, and released with its
                    // builds held off; see `IndexerHandle::open_release_window`.
                    let gc_guard = match &gc_handle {
                        Some(handle) => Some(handle.hold_gc(&gc_ledger_id.ledger_name()).await),
                        None => None,
                    };
                    let plan = plan_garbage(gc_store.as_ref(), &gc_root_id, &gc_config).await?;
                    if plan.is_empty() {
                        return Ok(());
                    }
                    // Reasoning-index builds write outside the indexer: held
                    // off like its own builds.
                    let _reasoning = gc_reasoning
                        .hold_for_reclaim(gc_ledger_id.ledger_name().as_str())
                        .await;
                    let _window = match (&gc_handle, &gc_guard) {
                        (Some(handle), Some(guard)) => {
                            match handle.open_release_window(guard).await {
                                Some(window) => Some(window),
                                // Held for maintenance; the periodic pass retries.
                                None => return Ok(()),
                            }
                        }
                        _ => None,
                    };
                    // Listed inside the release window, so only this
                    // ledger's branches. A failed listing defers every
                    // shared blob.
                    let siblings = match gc_nameservice.branch_records(gc_ledger_id.name()).await {
                        Ok(records) => {
                            let mut ids: Vec<LedgerId> = siblings_of(&records, &gc_ledger_id)
                                .into_iter()
                                .map(|b| b.ledger_id)
                                .collect();
                            if let Some(handle) = &gc_handle {
                                ids.extend(handle.built_branches(&gc_ledger_id.ledger_name()));
                            }
                            Some(ids)
                        }
                        Err(e) => {
                            tracing::warn!(
                                error = %e,
                                "could not list branches for the collector's sibling check; deferring shared blobs"
                            );
                            None
                        }
                    };
                    release_garbage_plan(
                        plan,
                        &gc_backend,
                        gc_nameservice.as_ref(),
                        &gc_ledger_id,
                        siblings.as_deref(),
                        _window.as_ref().and_then(|w| w.fence_window()),
                    )
                    .await
                    .map(|_| ())
                };
                let result: fluree_db_indexer::Result<()> = pass.await;
                if let Err(e) = result {
                    tracing::warn!(
                        error = %e,
                        root_id = %gc_root_id,
                        "Background garbage collection failed (non-fatal)"
                    );
                } else {
                    tracing::debug!(root_id = %gc_root_id, "Background garbage collection completed");
                }
            });
        }

        Ok(ReindexResult {
            ledger_id: ledger_id.to_string(),
            index_t: index_result.index_t,
            root_id: index_result.root_id,
            stats: index_result.stats,
            fuel: index_result.fuel,
        })
    }
}

// =============================================================================
// Ledger Config
// =============================================================================

impl crate::Fluree {
    /// Store a `LedgerConfig` blob in CAS and update the config_id on the
    /// NsRecord via ConfigPublisher.
    ///
    /// Returns the `ContentId` of the stored config blob.
    pub async fn set_ledger_config(
        &self,
        ledger_id: &str,
        config: &fluree_db_nameservice::LedgerConfig,
    ) -> Result<fluree_db_core::ContentId> {
        use fluree_db_core::ContentKind;
        use fluree_db_core::ContentStore;
        use fluree_db_nameservice::{ConfigCasResult, ConfigPayload, ConfigValue};

        let ledger_id = LedgerId::parse(ledger_id)?;
        let record = self
            .nameservice()
            .lookup(&ledger_id)
            .await?
            .ok_or_else(|| ApiError::NotFound(format!("Ledger not found: {ledger_id}")))?;
        let canonical_bytes = config.to_bytes();

        // Store blob in CAS.
        let content_store = self.content_store(&record.storage_namespace());
        let cid = content_store
            .put(ContentKind::LedgerConfig, &canonical_bytes)
            .await?;

        // Update config_id via ConfigPublisher (preserving existing payload fields).
        let publisher = self.publisher()?;
        let current = publisher.get_config(&ledger_id).await?;
        let existing_payload = current
            .as_ref()
            .and_then(|c| c.payload.clone())
            .unwrap_or_default();
        let new_config = ConfigValue::new(
            current.as_ref().map_or(1, |c| c.v + 1),
            Some(ConfigPayload {
                config_id: Some(cid.clone()),
                default_context: existing_payload.default_context,
                extra: existing_payload.extra,
            }),
        );
        match publisher
            .push_config_fenced(&ledger_id, record.fence, current.as_ref(), &new_config)
            .await?
        {
            ConfigCasResult::Updated => {}
            ConfigCasResult::Conflict { .. } => {
                return Err(ApiError::Http {
                    status: 409,
                    message: format!("config for '{ledger_id}' was modified concurrently; retry"),
                });
            }
        }

        info!(ledger_id = %ledger_id, %cid, "LedgerConfig set");
        Ok(cid)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_drop_mode_default() {
        assert_eq!(DropMode::default(), DropMode::Soft);
    }

    #[test]
    fn test_drop_status_default() {
        assert_eq!(DropStatus::default(), DropStatus::NotFound);
    }

    /// A maintenance hold reaches the indexer a cluster's leader builds
    /// with while its task lives, and leaves it once the task is gone.
    #[tokio::test]
    async fn a_maintenance_hold_reaches_the_leaders_indexer_while_it_lives() {
        use std::sync::Arc;
        let fluree = crate::FlureeBuilder::memory().build_client().await.unwrap();
        let ns: Arc<dyn fluree_db_nameservice::IndexingNameService> =
            Arc::new(fluree_db_nameservice::memory::MemoryNameService::new());
        let (_worker, leader) = fluree_db_indexer::BackgroundIndexerWorker::new(
            fluree.backend().clone(),
            ns,
            fluree_db_indexer::IndexerConfig::default(),
        );
        let alive = Arc::new(());
        fluree.set_leader_indexer(leader.clone(), Arc::downgrade(&alive));
        let id = LedgerId::parse("held:main").unwrap();
        let guards = fluree.hold_indexers(&id).await.unwrap();
        assert!(leader.hold_quiesced(&id).await.is_none(), "held");
        drop(guards);

        drop(alive);
        let _guards = fluree.hold_indexers(&id).await.unwrap();
        assert!(leader.hold_quiesced(&id).await.is_some(), "not held");
    }
}

// =============================================================================
// Storage sweep (reclaims index artifacts no index chain references)
// =============================================================================

/// Take an exclusive maintenance hold on one branch, reporting a conflict
/// rather than blocking when another operation already holds it.
pub(crate) async fn hold_branch_quiesced<'a>(
    handle: &'a fluree_db_indexer::IndexerHandle,
    ledger_id: &'a LedgerId,
) -> Result<MaintenanceGuard> {
    handle.hold_quiesced(ledger_id).await.ok_or_else(|| {
        ApiError::BranchConflict(format!(
            "another maintenance operation or index build holds {ledger_id}; retry when it \
             completes"
        ))
    })
}

/// The indexer a cluster's leader builds with, while its task lives.
#[derive(Default)]
pub(crate) struct LeaderIndexer(
    parking_lot::Mutex<Option<(fluree_db_indexer::IndexerHandle, std::sync::Weak<()>)>>,
);

impl crate::Fluree {
    /// Build with `handle` as this cluster member's leader, while `alive`
    /// lives: a maintenance hold on a branch waits for its builds too.
    pub fn set_leader_indexer(
        &self,
        handle: fluree_db_indexer::IndexerHandle,
        alive: std::sync::Weak<()>,
    ) {
        *self.leader_indexer.0.lock() = Some((handle, alive));
    }

    /// The leader role's indexer, while its task lives.
    pub(crate) fn leader_indexer(
        &self,
    ) -> Option<(fluree_db_indexer::IndexerHandle, std::sync::Weak<()>)> {
        self.leader_indexer
            .0
            .lock()
            .as_ref()
            .filter(|(_, alive)| alive.strong_count() > 0)
            .cloned()
    }

    /// Hold `ledger_id`'s indexing, quiesced, on this instance's indexer and
    /// on the leader's while it lives.
    pub(crate) async fn hold_indexers(
        &self,
        ledger_id: &LedgerId,
    ) -> Result<Vec<MaintenanceGuard>> {
        let mut guards = Vec::new();
        if let IndexingMode::Background(handle) = &self.indexing_mode {
            guards.push(hold_branch_quiesced(handle, ledger_id).await?);
        }
        if let Some((handle, alive)) = self.leader_indexer() {
            if let Some(guard) = while_alive(&alive, hold_branch_quiesced(&handle, ledger_id)).await
            {
                guards.push(guard?);
            }
        }
        Ok(guards)
    }
}

/// `work`, unless the task `alive` tracks ends first: what `work` waits for
/// on its indexer, a build or a collection, then never reports done.
pub(crate) async fn while_alive<T>(
    alive: &std::sync::Weak<()>,
    work: impl std::future::Future<Output = T>,
) -> Option<T> {
    let ended = async {
        while alive.strong_count() > 0 {
            tokio::time::sleep(std::time::Duration::from_millis(250)).await;
        }
    };
    tokio::select! {
        out = work => Some(out),
        () = ended => None,
    }
}

impl crate::Fluree {
    /// Hold every branch of `ledger_name` excluded from indexing and collect
    /// their index heads.
    ///
    /// Enumerates every record under the name, so that **retracted** branches
    /// participate, through `all_records`, which the nested-ledger check needs
    /// too. A soft drop is reversible until the name is purged, so a
    /// soft-dropped branch's index must survive a sweep.
    /// Its own artifacts are safe either way — an unlisted branch contributes
    /// no prefix to scan — but dict blobs are shared across a ledger's
    /// branches, so omitting one would reclaim dicts it still reads.
    ///
    /// Also returns the ledger's storage root, and the branches of the other
    /// ledgers whose storage nests under it (see [`nested_namespaces`]), in
    /// any state, including dropped ones kept in the registry.
    async fn hold_ledger_for_maintenance(
        &self,
        ledger_name: &LedgerName,
    ) -> Result<(
        Vec<MaintenanceGuard>,
        crate::reasoning_index::SweepHold<'_>,
        Vec<BranchIndexHead>,
        Vec<fluree_db_indexer::ExtraSweepFiles>,
        StorageRoot,
        Vec<StorageNamespace>,
    )> {
        // Reasoning-index builds write outside the indexer, so they are held
        // off here: one with files written and not yet published would see
        // them reclaimed under it.
        let indexes_hold = self
            .reasoning_index_state
            .hold_for_reclaim(ledger_name.as_str())
            .await;
        let all = self.nameservice().all_records().await?;
        let records: Vec<_> = all
            .iter()
            .filter(|r| r.ledger_id.name() == ledger_name.as_str())
            .cloned()
            .collect();

        let Some(root) = records.first().map(NsRecord::storage_root) else {
            return Err(ApiError::NotFound(format!(
                "Ledger not found: {ledger_name}"
            )));
        };
        let nested = nested_namespaces(&self.storage_namespaces().await?, &root);

        // Holds are per-branch, so a ledger-wide sweep must hold them all.
        // Guards release on drop, so an early return frees whatever was taken.
        // `Disabled` leaves `guards` empty and the sweep runs unexcluded. That
        // is safe only because no in-process indexer exists to race it; an
        // external one is not covered here either way, which is the
        // single-process caveat documented on `MaintenanceGuard`.
        let mut guards = Vec::with_capacity(records.len());
        for record in &records {
            guards.extend(self.hold_indexers(&record.ledger_id).await?);
        }

        // Re-read after quiescing: a build that published between the
        // enumeration above and the drain would have advanced the index head,
        // and planning against the stale one would treat the new root's
        // artifacts as orphaned.
        let mut branches = Vec::with_capacity(records.len());
        for record in &records {
            let current = self.nameservice().lookup(&record.ledger_id).await?;
            branches.push(BranchIndexHead {
                ledger_id: record.ledger_id.clone(),
                namespace: record.storage_namespace(),
                index_head_id: current.and_then(|r| r.index_head_id),
            });
        }
        // Every registered reasoning index's folders are listed, with what
        // its retained generations reach live, so what a lost or unfinished
        // publication left, and the base roots a rebuild copied, is
        // reclaimed.
        let indexes = fluree_db_indexer::gc::reasoning_indexes::index_sweep_files(
            self.backend(),
            self.nameservice(),
            &branches,
        )
        .await
        .map_err(|e| ApiError::internal(format!("read reasoning indexes for the sweep: {e}")))?;
        branches.extend(indexes.participants);

        Ok((guards, indexes_hold, branches, indexes.extra, root, nested))
    }

    /// The storage a sweep enumerates and deletes through.
    ///
    /// `None` only for permanent (append-only) backends, which cannot list a
    /// prefix or delete.
    fn sweepable_storage(&self) -> Result<std::sync::Arc<dyn fluree_db_core::Storage>> {
        self.backend.admin_storage_cloned().ok_or_else(|| {
            ApiError::Internal(
                "storage sweep requires a backend that supports listing and deletion".to_string(),
            )
        })
    }

    /// Report which index artifacts under `ledger_name` no live index chain
    /// references, without deleting anything.
    ///
    /// Takes the same exclusive hold as [`sweep_index_storage`](Self::sweep_index_storage)
    /// so the report reflects a quiesced ledger, and releases it on return.
    pub async fn plan_index_sweep(&self, ledger_name: &str) -> Result<SweepPlan> {
        // Reject a branch-qualified alias rather than silently sweeping the
        // whole ledger: a sweep is ledger-wide because dict blobs are shared.
        let ledger_name = parse_whole_ledger_input(ledger_name, WholeLedgerOperation::Sweep)?;
        let storage = self.sweepable_storage()?;
        let (_guards, _indexes_hold, branches, extra, root, nested) =
            self.hold_ledger_for_maintenance(&ledger_name).await?;
        Ok(plan_sweep_with(&storage, &self.backend, &root, &branches, &extra, &nested).await?)
    }

    /// Reclaim index artifacts that no live index chain references.
    ///
    /// Plans and deletes under one hold: a plan describes storage as it stood
    /// when planned, so releasing between the two would let a build publish
    /// artifacts the plan had already classified as orphaned.
    pub async fn sweep_index_storage(&self, ledger_name: &str) -> Result<SweepResult> {
        // Reject a branch-qualified alias rather than silently sweeping the
        // whole ledger: a sweep is ledger-wide because dict blobs are shared.
        let ledger_name = parse_whole_ledger_input(ledger_name, WholeLedgerOperation::Sweep)?;
        let storage = self.sweepable_storage()?;
        let (guards, _indexes_hold, branches, extra, root, nested) =
            self.hold_ledger_for_maintenance(&ledger_name).await?;

        let plan =
            plan_sweep_with(&storage, &self.backend, &root, &branches, &extra, &nested).await?;
        info!(
            ledger_name = %ledger_name,
            orphans = plan.orphans.len(),
            scanned = plan.scanned,
            live = plan.live,
            "Reclaiming orphaned index artifacts"
        );
        // Under a fence, a hold can lapse; deletes stop with it.
        let held = || guards.iter().all(MaintenanceGuard::held);
        Ok(execute_sweep_while(&storage, &plan, &held).await)
    }
}

/// Whether a request can name `record`'s branch. A record kept from before
/// the id grammar is listed, dropped and restored with its ledger, and
/// serves nothing: retention, which works by id, has nothing to hold for it.
fn addressable(record: &fluree_db_nameservice::NsRecord) -> bool {
    fluree_db_core::LedgerId::parse(record.ledger_id.as_str()).is_ok()
}
