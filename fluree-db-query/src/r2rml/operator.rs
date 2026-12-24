//! R2RML Scan Operator
//!
//! This operator executes R2RML scans against Iceberg tables and emits
//! RDF term bindings according to the mapping specification.
//!
//! # Design
//!
//! The operator is correlated: it consumes a child stream (often an EmptyOperator seed)
//! and for each input row, scans the appropriate Iceberg table(s) and materializes
//! RDF terms according to the TriplesMap definition.
//!
//! # Execution Flow
//!
//! 1. `open()`: Load the compiled R2RML mapping from the provider
//! 2. `next_batch()`: For each input row:
//!    - Scan the logical table from the TriplesMap
//!    - For RefObjectMap joins, scan parent tables and build lookup indexes
//!    - Materialize subject/predicate/object terms
//!    - Emit bindings for query variables
//! 3. `close()`: Release resources
//!
//! # RefObjectMap Join Execution
//!
//! When a PredicateObjectMap contains a RefObjectMap (referencing a parent TriplesMap),
//! the operator:
//!
//! 1. Scans the parent TriplesMap's table
//! 2. Builds a hash lookup: parent join key → parent subject IRI
//! 3. For each child row, extracts child join key values
//! 4. Looks up the parent subject IRI from the hash map
//! 5. Emits the parent IRI as the object binding

use crate::binding::{Batch, Binding};
use crate::context::ExecutionContext;
use crate::error::{QueryError, Result};
use crate::eval::PreparedBoolExpression;
use crate::filter::filter_batch;
use crate::group_aggregate::TryCollectVec;
use crate::group_aggregate::{binding_to_group_key_normalized, GroupKeyOwned};
use crate::ir::R2rmlPattern;
use crate::operator::flush::{pull_window, FlushSchedule};
use crate::operator::{BoxedOperator, Operator, OperatorState};
use crate::r2rml::policy::R2rmlPolicyGate;
use crate::r2rml::set_semantics::{
    emits_distinct_for, SeenSolutions, TableKeyEvidence, PROVEN_DISTINCT_SITE,
};
use crate::r2rml::{ColumnBatchStream, ScanOrder};
use crate::var_registry::VarId;
use async_trait::async_trait;
use fluree_db_r2rml::mapping::{
    extract_template_columns, CompiledR2rmlMapping, IriEscape, ObjectMap, PredicateObjectMap,
    RefObjectMap, TermType, TriplesMap,
};
use fluree_db_r2rml::materialize::{
    canonical_join, expand_template_as, fill_join_key_from_batch, get_join_key_from_batch,
    materialize_object_from_batch, materialize_predicate_from_batch,
    materialize_subject_from_batch, parent_key_insert, ParentKeyInsert, ParentSubjects, RdfTerm,
    TemplateReverser,
};
use fluree_db_tabular::{Column, ColumnBatch};
use fluree_vocab::xsd;
use futures::StreamExt;
use rustc_hash::FxHashSet;
use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::Arc;

/// Lookup table for RefObjectMap joins.
///
/// Maps a parent join key (as `Vec<String>`, a composite of all parent columns
/// in the join conditions) to the distinct subjects its parent rows mint: a
/// referencing row joins each of them (#1583).
pub type ParentLookup = HashMap<Vec<String>, ParentSubjects>;

/// A parent lookup holding every parent row's key. Only a full read of the
/// parent table ([`build_parent_lookup`]) makes one, and the caches that share
/// a lookup across windows, child batches and operators (the operator's
/// `parent_lookup_cache`, the query's `r2rml_parent_memo`) hold only this
/// type, so a lookup built from a key-filtered read is never served as whole.
#[derive(Debug)]
pub struct CompleteParentLookup {
    lookup: ParentLookup,
    /// The subjects the lookup holds, over all its keys.
    subjects: usize,
}

impl CompleteParentLookup {
    fn lookup(&self) -> &ParentLookup {
        &self.lookup
    }

    /// The subjects held: the lookup's resident size, which the caches bound.
    fn subjects(&self) -> usize {
        self.subjects
    }

    /// Whether some key's rows mint more than one subject (#1583).
    fn fans_out(&self) -> bool {
        self.subjects > self.lookup.len()
    }
}

/// How one RefObjectMap's parent is resolved for the rows of a scan.
#[derive(Debug)]
enum ParentIndex {
    /// Every parent row's key.
    Complete(Arc<CompleteParentLookup>),
    /// Only the keys the scan's windows have asked for so far (#2239).
    Partial(Box<PartialParentIndex>),
}

impl ParentIndex {
    fn lookup(&self) -> &ParentLookup {
        match self {
            Self::Complete(complete) => complete.lookup(),
            Self::Partial(partial) => &partial.lookup,
        }
    }

    /// Whether a referencing row can join more than one subject through this
    /// index, so a window's produced rows can outnumber its child rows.
    fn fans_out(&self) -> bool {
        match self {
            Self::Complete(complete) => complete.fans_out(),
            Self::Partial(partial) => partial.subjects > partial.lookup.len(),
        }
    }
}

/// A parent index built by semi-join probes (#2239): for a window of
/// referencing rows, the parent is read with the window's unresolved join
/// keys pushed as filters, and the rows of those keys are folded in. A
/// provider may apply the filters exactly, only partly, or not at all (it may
/// prune files by their bounds alone), but never drops a row the filters
/// keep: every row of a probed key comes back, so the key holds every subject
/// its rows mint (#1583), and a probed key nothing came back for is absent
/// from the parent (a dangling FK, never probed again). A row of another key
/// may come back too, but not necessarily with every other row of its key, so
/// it is not folded.
///
/// Like a [`CompleteParentLookup`], it is a fact about the parent alone,
/// keyed like it by [`LookupCacheKey`]: it holds no referencing columns, so
/// every RefObjectMap and TriplesMap resolving through one parent shares it.
/// Which keys a window needs is the caller's to say, from the join columns of
/// every RefObjectMap that will read the window's rows through it
/// ([`ParentJoins`]).
#[derive(Debug)]
struct PartialParentIndex {
    /// The resolved keys present in the parent.
    lookup: ParentLookup,
    /// The subjects `lookup` holds, over all its keys.
    subjects: usize,
    /// Every resolved key: in `lookup`, or absent from the parent.
    resolved: HashSet<Vec<String>>,
    /// The key-filtered reads each referencing map's windows have made, by
    /// the map's IRI. The index is shared, but each map's probes are bounded
    /// on their own ([`Self::worth_probing`]): a probe that is cheap for one
    /// map stays cheap however much another map has probed.
    spent: HashMap<String, ProbeSpend>,
    /// Bytes charged to the query's memory budget for `lookup` and
    /// `resolved`, released when the index is given up for a whole read.
    charged: usize,
    source: ParentSource,
}

/// The key-filtered reads of a parent one referencing map has made.
#[derive(Debug, Default, Clone, Copy)]
struct ProbeSpend {
    probes: usize,
    /// Data files those reads were planned to read (when the provider says).
    files: u64,
}

/// What reading a parent by its join columns takes: everything a
/// [`LookupCacheKey`] fixes, and nothing about the map that references it.
#[derive(Debug, Clone)]
struct ParentSource {
    parent_tm_iri: String,
    parent_table: String,
    /// The parent's join columns and subject columns.
    projection: Vec<String>,
    /// The parent's join columns, in the canonical order the lookup is keyed in.
    parent_cols: Vec<String>,
}

impl ParentSource {
    fn new(parent_tm: &TriplesMap, parent_cols: Vec<String>) -> Option<Self> {
        let parent_table = parent_tm.table_name()?.to_string();
        // Columns needed from the parent: join columns + subject template
        // columns (+ rr:column if the subject uses one).
        let mut projection: Vec<String> = parent_cols.clone();
        projection.extend(parent_tm.subject_map.template_columns.iter().cloned());
        if let Some(ref col) = parent_tm.subject_map.column {
            projection.push(col.clone());
        }
        projection.sort();
        projection.dedup();
        Some(Self {
            parent_tm_iri: parent_tm.iri.clone(),
            parent_table,
            projection,
            parent_cols,
        })
    }
}

impl PartialParentIndex {
    fn new(source: ParentSource) -> Self {
        Self {
            lookup: ParentLookup::new(),
            subjects: 0,
            resolved: HashSet::new(),
            spent: HashMap::new(),
            charged: 0,
            source,
        }
    }

    /// Charge `bytes` this index retains to the query's memory budget.
    fn charge(&mut self, ctx: &ExecutionContext<'_>, bytes: usize) -> Result<()> {
        if scan_mem_accounting_enabled() {
            ctx.record_alloc(bytes);
            self.charged = self.charged.saturating_add(bytes);
            ctx.checkpoint()?;
        }
        Ok(())
    }

    /// Drop what the probes built, and release its charge: the index is
    /// replaced by a whole read, which is charged on its own.
    fn forget(&mut self, ctx: &ExecutionContext<'_>) {
        self.lookup = ParentLookup::new();
        self.subjects = 0;
        self.resolved = HashSet::new();
        ctx.release(std::mem::take(&mut self.charged));
    }

    /// The join keys `window`'s rows hold that are not resolved yet, read
    /// through each of `child_joins` (the referencing table's join columns of
    /// every RefObjectMap that reads the window through this parent, each
    /// aligned with the parent's join columns), or `None` once there are more
    /// than `cap`. The set lives for one window and holds at most `cap` + 1
    /// keys, so it is not charged to the query's memory budget.
    fn missing_keys(
        &self,
        window: &[ColumnBatch],
        child_joins: &[Vec<String>],
        cap: usize,
    ) -> Option<HashSet<Vec<String>>> {
        let mut missing: HashSet<Vec<String>> = HashSet::new();
        let mut key = Vec::with_capacity(self.source.parent_cols.len());
        for child_cols in child_joins {
            for batch in window {
                for row in 0..batch.num_rows {
                    // A null join column joins nothing.
                    if fill_join_key_from_batch(child_cols, batch, row, &mut key)
                        && !self.resolved.contains(key.as_slice())
                        && !missing.contains(key.as_slice())
                    {
                        missing.insert(key.clone());
                        if missing.len() > cap {
                            return None;
                        }
                    }
                }
            }
        }
        Some(missing)
    }

    /// The parent filters reading the rows of `keys`: one per parent join
    /// column, keeping the values that column takes in `keys` (exact for a
    /// one-column key, a superset for several).
    fn key_filters(&self, keys: &HashSet<Vec<String>>) -> Vec<crate::r2rml::ScanFilter> {
        self.source
            .parent_cols
            .iter()
            .enumerate()
            .map(|(i, column)| {
                let values: std::collections::BTreeSet<&str> =
                    keys.iter().map(|key| key[i].as_str()).collect();
                key_set_filter(column, values.into_iter().map(str::to_string).collect())
            })
            .collect()
    }

    /// Whether reading the parent by these keys, for a window of `map`'s
    /// rows, can cost less than reading it whole. With the keyed read's
    /// planned file counts: when it skips files, and every keyed read `map`
    /// has made so far plus this one reads fewer files than the whole table,
    /// so the reads a map's windows make before (perhaps) reading the parent
    /// whole never add up to more than one whole read. Without them: once per
    /// map, so a map whose later window needs more keys reads the parent whole
    /// after at most one read that did not suffice.
    ///
    /// Counted per map: what another map's probes read is sunk cost, not a
    /// reason to refuse this one. The choice for this window is between this
    /// probe and a whole read now, and a probe that skips files is the cheaper
    /// of the two whatever was read before. The budget only caps how much one
    /// map's sequence of windows can read before giving up; the worst case is
    /// one whole read's worth of probes per referencing map, plus one whole
    /// read, which then serves every map.
    fn worth_probing(&self, map: &str, counts: Option<crate::r2rml::ScanFileCounts>) -> bool {
        let spent = self.spent.get(map).copied().unwrap_or_default();
        match counts {
            Some(counts) => {
                counts.pruned > 0 && spent.files + counts.selected < counts.selected + counts.pruned
            }
            None => spent.probes == 0,
        }
    }

    /// Record a keyed read for `map` planned to read `files` data files.
    fn spend(&mut self, map: &str, files: u64) {
        let spent = self.spent.entry(map.to_string()).or_default();
        spent.probes += 1;
        spent.files += files;
    }

    /// Read the parent rows of `keys` through `filters` (from
    /// [`Self::key_filters`]) and fold them in.
    async fn probe(
        &mut self,
        ctx: &ExecutionContext<'_>,
        provider: &dyn super::R2rmlTableProvider,
        graph_source_id: &str,
        parent_tm: &TriplesMap,
        keys: HashSet<Vec<String>>,
        filters: Vec<crate::r2rml::ScanFilter>,
    ) -> Result<()> {
        tracing::debug!(
            parent = %self.source.parent_tm_iri,
            keys = keys.len(),
            "R2RML parent: reading the rows of a window's join keys"
        );
        let mut stream = scan_for_lookup(
            ctx,
            provider,
            graph_source_id,
            &self.source.parent_table,
            &self.source.projection,
            &filters,
            parent_as_of_t(ctx),
        )
        .await?;
        loop {
            ctx.check_cancelled()?;
            let Some(batch) = stream.next().await else {
                break;
            };
            let batch = batch?;
            // Charged like a full build's batch: a provider that applies no
            // filter returns the whole parent here.
            self.charge(ctx, batch.num_rows.saturating_mul(PARENT_ENTRY_EST_BYTES))?;
            self.subjects += fold_parent_batch(
                &mut self.lookup,
                parent_tm,
                &self.source.parent_cols,
                &batch,
                Some(&keys),
            );
        }
        // Each resolved key is held too, present or not (at most the push
        // cap per probe).
        self.charge(ctx, keys.len().saturating_mul(PARENT_ENTRY_EST_BYTES))?;
        self.resolved.extend(keys);
        Ok(())
    }
}

/// An `Eq` (one value) or `In` (several) filter keeping `column`'s rows whose
/// raw value is one of `values`, each read against the column's own type the
/// way a subject template's key is ([`crate::r2rml::ScanValue::TemplateKey`]).
fn key_set_filter(column: &str, mut values: Vec<String>) -> crate::r2rml::ScanFilter {
    if values.len() == 1 {
        crate::r2rml::ScanFilter {
            column: column.to_string(),
            op: crate::r2rml::ScanCmpOp::Eq,
            value: crate::r2rml::ScanValue::TemplateKey(values.remove(0)),
            datatype: None,
        }
    } else {
        crate::r2rml::ScanFilter {
            column: column.to_string(),
            op: crate::r2rml::ScanCmpOp::In,
            value: crate::r2rml::ScanValue::Set(
                values
                    .into_iter()
                    .map(crate::r2rml::ScanValue::TemplateKey)
                    .collect(),
            ),
            datatype: None,
        }
    }
}

/// Read a table whose rows are folded into a structure that holds the same
/// contents whatever order the rows arrive in: a parent lookup (keep-min on a
/// duplicate key), a dimension map, a semi-join key set. Such a read owes no
/// row order, so it asks for [`ScanOrder::Any`] and each data file is folded
/// as its read finishes, even inside a sliced query. The query's own row order
/// comes from its main scan, never from these reads.
pub(crate) async fn scan_for_lookup(
    ctx: &ExecutionContext<'_>,
    provider: &dyn super::R2rmlTableProvider,
    graph_source_id: &str,
    table_name: &str,
    projection: &[String],
    filters: &[crate::r2rml::ScanFilter],
    as_of_t: Option<i64>,
) -> Result<ColumnBatchStream> {
    provider
        .scan_table_ordered(
            graph_source_id,
            table_name,
            projection,
            filters,
            None,
            as_of_t,
            ScanOrder::Any,
            &scan_memory(ctx),
        )
        .await
}

/// The `as_of_t` a parent table is read at.
fn parent_as_of_t(ctx: &ExecutionContext<'_>) -> Option<i64> {
    if ctx.explicit_dataset().is_some() {
        None
    } else {
        Some(ctx.to_t)
    }
}

/// Composite key for caching a parent lookup: `(parent_tm_iri, sorted_parent_join_cols)`.
type LookupCacheKey = (String, Vec<String>);

/// Query-scoped key for the cross-operator-rebuild parent-lookup memo (PR-8b):
/// `(graph_source_id, parent_tm_iri, sorted_parent_join_cols, as_of_t)`. Unlike
/// the per-operator [`LookupCacheKey`], this memo is shared across ALL R2RML
/// operators in a query, so the key MUST carry `graph_source_id` (two sources can
/// hold a same-named table — no cross-source pollution) and `as_of_t` (cheap
/// insurance: the per-query snapshot pin should keep it constant, but a
/// query-wide share must not alias two snapshots). This is also what makes the F19
/// `with_graph_ref` memo-share sound: a referenced graph shares the one memo Arc,
/// but its parent lookups stay keyed under its own `graph_source_id` — so removing
/// that component would silently merge two stores' lookups (see `context.rs`).
pub type R2rmlParentMemoKey = (String, String, Vec<String>, Option<i64>);

/// The query-scoped parent-lookup memo (PR-8b). Extends PR-4's per-operator
/// [`LookupCacheKey`] cache to a lifetime that survives the operator REBUILD an
/// inner join with an interposed non-pushable FILTER + LIMIT performs per driving
/// batch — which resets the per-operator cache (the q031 seam). Sharing is valid:
/// a lookup's content is fixed by its key at a stable `as_of_t`.
///
/// `total_rows` bounds accumulation query-wide: a query-scoped cache can hold many
/// parents where a single operator's cache held at most its own, so an insert that
/// would exceed the total cap is refused — the caller falls through to a per-batch
/// rebuild for that key — keeping memory bounded (per-entry is already ≤ one
/// window via the q015 fact-as-parent guard).
#[derive(Default)]
pub struct R2rmlParentMemoInner {
    map: HashMap<R2rmlParentMemoKey, Arc<CompleteParentLookup>>,
    total_rows: usize,
}

impl R2rmlParentMemoInner {
    fn get(&self, key: &R2rmlParentMemoKey) -> Option<Arc<CompleteParentLookup>> {
        self.map.get(key).cloned()
    }

    /// Cache `lookup` under `key` unless it would push the memo past `total_cap`
    /// rows. Returns whether the entry is now cached. A key already present is
    /// treated as cached (idempotent).
    fn try_insert(
        &mut self,
        key: R2rmlParentMemoKey,
        lookup: &Arc<CompleteParentLookup>,
        total_cap: usize,
    ) -> bool {
        if self.map.contains_key(&key) {
            return true;
        }
        let rows = lookup.subjects();
        if self.total_rows.saturating_add(rows) > total_cap {
            return false;
        }
        self.total_rows += rows;
        self.map.insert(key, Arc::clone(lookup));
        true
    }
}

/// Shared, query-scoped parent-lookup memo — see [`R2rmlParentMemoInner`].
pub type R2rmlParentMemo = std::sync::Arc<std::sync::Mutex<R2rmlParentMemoInner>>;

/// Query-scoped parent-memo total-rows cap, as a multiple of the materialize
/// window. Per-entry is already ≤ one window (the q015 fact-as-parent guard); this
/// bounds the SUM across a query's parents. Default 2×; env
/// `FLUREE_R2RML_PARENT_MEMO_TOTAL_WINDOWS`.
fn parent_memo_total_cap_rows() -> usize {
    let mult = std::env::var("FLUREE_R2RML_PARENT_MEMO_TOTAL_WINDOWS")
        .ok()
        .and_then(|v| v.trim().parse::<usize>().ok())
        .filter(|&n| n > 0)
        .unwrap_or(2);
    mult.saturating_mul(materialize_window_rows())
}

/// A child-templated `RefObjectMap` shortcut: render the parent subject IRI
/// directly from the child row's own FK columns via the parent's subject
/// template, with NO scan of the parent table.
///
/// Valid only when the parent subject is a pure IRI template whose placeholder
/// columns are all FK join columns (so every placeholder is resolvable from the
/// child's own FK value) and the FK is single-column. Used ONLY on the trusted
/// browse-crawl path ([`ExecutionContext::trust_fk_refs`]) for the injected
/// true-wildcard scan: it skips the parent-table existence check, so a
/// present-but-dangling FK renders a templated IRI instead of yielding no triple.
/// A matched (non-dangling) FK renders a byte-identical IRI to the parent-scan
/// path — same template, same escape, and the join guarantees the child FK
/// value equals the parent key. Child-agnostic (holds only the parent template),
/// so two FKs from one child to the SAME parent share a [`LookupCacheKey`]
/// without colliding: each resolves its own FK value at materialize time.
struct RefShortcut {
    subject_template: String,
    iri_escape: IriEscape,
}

/// Build a [`RefShortcut`] for a `RefObjectMap`, or `None` (keep the parent scan)
/// when the parent subject is not provably child-templatable:
/// - not a pure IRI template (uses `rr:column` / `rr:constant`, or a non-IRI
///   term type such as a blank node), or
/// - a template placeholder is not one of the FK join columns (the child row does
///   not carry its value — e.g. a subject keyed on a non-FK column), or
/// - the FK is composite (`join_conditions.len() != 1`): the parent lookup keys
///   on SORTED parent columns while the child key is built in declared order, so
///   a composite render could transpose columns. Refused for the MVP (auto-
///   generated Iceberg mappings are single-column FK → PK); composite falls back
///   to the scan, which stays authoritative.
/// - the parent's logical table is an `rr:sqlQuery`, which may keep only some of
///   its table's rows: a FK to a row the query excludes is not "dangling" (the
///   relaxation above), it names a subject the mapping does not emit, and only
///   the parent scan knows which rows those are.
fn build_ref_shortcut(parent_tm: &TriplesMap, rom: &RefObjectMap) -> Option<RefShortcut> {
    if parent_tm.sql_query().is_some() {
        return None;
    }
    let sm = &parent_tm.subject_map;
    if sm.column.is_some() || sm.constant.is_some() || !sm.generates_iri() {
        return None;
    }
    let template = sm.template.as_ref()?;
    if rom.join_conditions.len() != 1 {
        return None;
    }
    // Extract the template's placeholder columns from the template string itself
    // rather than trusting `subject_map.template_columns` to be populated (some
    // builders set the template without extracting its columns). Every placeholder
    // must be an FK join column so it is resolvable from the child's own FK value;
    // a placeholder-less (constant) template can't vary per FK, so fall back to the
    // scan.
    let template_cols = extract_template_columns(template);
    if template_cols.is_empty() {
        return None;
    }
    let parent_cols = rom.parent_columns();
    if !template_cols
        .iter()
        .all(|c| parent_cols.contains(&c.as_str()))
    {
        return None;
    }
    Some(RefShortcut {
        subject_template: template.clone(),
        iri_escape: sm.iri_escape,
    })
}

/// Target number of table rows to materialize into bindings per parallel window.
///
/// Materialization explodes the compact columnar form into fat `Binding` rows
/// (the memory wall: a full-table materialize of a 6M-row scan is ~14 GB). By
/// materializing one bounded window at a time — still in parallel on rayon —
/// the resident binding footprint is capped at roughly this many rows while the
/// scan streams to the downstream operator. Override with
/// `FLUREE_R2RML_MATERIALIZE_WINDOW_ROWS`.
const DEFAULT_MATERIALIZE_WINDOW_ROWS: usize = 512 * 1024;

fn materialize_window_rows() -> usize {
    std::env::var("FLUREE_R2RML_MATERIALIZE_WINDOW_ROWS")
        .ok()
        .and_then(|v| v.parse::<usize>().ok())
        .filter(|&n| n > 0)
        .unwrap_or(DEFAULT_MATERIALIZE_WINDOW_ROWS)
}

/// Whether LIMIT early-termination (row-budget) pushdown into the scan is
/// enabled. Read once from `FLUREE_R2RML_LIMIT_PUSHDOWN` (family falsy
/// spellings, [`super::env_switch_enabled`]); disabling restores full-window
/// materialization under a LIMIT.
fn limit_pushdown_enabled() -> bool {
    static ENABLED: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *ENABLED.get_or_init(|| super::env_switch_enabled("FLUREE_R2RML_LIMIT_PUSHDOWN"))
}

/// Whether a correlated scan joins a window of child rows per table pass
/// rather than one child batch. Read once from `FLUREE_R2RML_CHILD_WINDOW`
/// (family falsy spellings, [`super::env_switch_enabled`]); off restores one
/// pass per child batch.
fn child_window_enabled() -> bool {
    static ENABLED: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *ENABLED.get_or_init(|| super::env_switch_enabled("FLUREE_R2RML_CHILD_WINDOW"))
}

/// Whether a single-column DESC `ORDER BY … LIMIT` may push a scan-side top-k
/// directive into the R2RML scan (PR-5), so it reads only the files that can hold
/// the top-k. Read once from `FLUREE_R2RML_TOPK_PUSHDOWN` (family falsy
/// spellings); off restores the full-materialize top-k (scan streams every row,
/// the `SortOperator` keeps k). Gating in `set_topk` means off ⇒ no directive ⇒
/// the scan takes its normal path (a full revert).
fn topk_pushdown_enabled() -> bool {
    static ENABLED: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *ENABLED.get_or_init(|| super::env_switch_enabled("FLUREE_R2RML_TOPK_PUSHDOWN"))
}

/// Whether a scan is narrowed by keys its input already holds (#2239): the
/// subject IRIs a child window binds, reversed through a map's subject
/// template into key-column filters, and the rows no child row can join dropped
/// as they are read ([`JoinFilter`]). Read once from `FLUREE_R2RML_KEY_PUSHDOWN`
/// (family falsy spellings); off scans every map's table unfiltered by them.
fn key_pushdown_enabled() -> bool {
    static ENABLED: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *ENABLED.get_or_init(|| super::env_switch_enabled("FLUREE_R2RML_KEY_PUSHDOWN"))
}

/// F-AUD-3 kill switch: whether the non-aggregate scan/crawl path records its
/// materialized windows and fact-parent lookup builds against the query memory
/// budget. Default ON (`FLUREE_SCAN_MEM_ACCOUNTING`, family falsy spellings via
/// [`super::env_switch_enabled`]). ON makes a wide crawl trip a typed
/// `MemoryBudgetExceeded` (507) instead of OOMing — closing the blind spot the
/// audit's specimen 071cd59f (a point-lookup crawl that hard-OOM'd at 10 GB) fell
/// into, which the hash-join / group-aggregate `record_alloc`s never covered.
/// OFF is a clean revert to the prior behavior (scan path invisible to the budget;
/// the `checkpoint()` polls degrade to pure cancellation checks because the scan
/// records nothing). Each materialized window is charged then RELEASED once emitted
/// (it has a provable drop point), so a long streaming scan accounts only its
/// resident window rather than the all-time sum of every freed window — that sum
/// otherwise false-aborts a bounded-memory long scan (q038). The retained parent-map
/// build (A2) is the remaining non-released allocation; it genuinely persists, so its
/// cumulative charge is correct. The provider's read-ahead file decodes (V2 site B)
/// are charged by the provider on the handle [`scan_memory`] passes it, and released
/// as its stream hands each batch on.
fn scan_mem_accounting_enabled() -> bool {
    static ENABLED: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *ENABLED.get_or_init(|| super::env_switch_enabled("FLUREE_SCAN_MEM_ACCOUNTING"))
}

/// The handle a scan's table reads charge their read-ahead to (see
/// [`R2rmlTableProvider::scan_table_ordered`](super::R2rmlTableProvider::scan_table_ordered)):
/// the query's own, or a disabled one with scan accounting off.
pub(crate) fn scan_memory(ctx: &ExecutionContext<'_>) -> fluree_db_core::QueryCancellation {
    if scan_mem_accounting_enabled() {
        ctx.cancellation.clone()
    } else {
        fluree_db_core::QueryCancellation::disabled()
    }
}

/// F-AUD-3: conservative per-entry byte estimate for a `build_parent_lookup`
/// entry (a join key vec + a materialized subject `RdfTerm`, typically an IRI
/// string) used to account the fact-as-parent build against the budget. ~200 B is
/// the V2 estimate; like [`crate::context::BINDING_EST_BYTES`] it is a floor
/// (ignores per-entry heap beyond the term), safe because over-counting only trips
/// a build already near OOM.
const PARENT_ENTRY_EST_BYTES: usize = 200;

/// How a window of produced rows is combined with the buffered child rows.
///
/// The join is *flipped* relative to a naive per-child probe: the (small,
/// already-buffered) child side is indexed once, and the (large) produced side
/// is streamed window-by-window and probed against it. This is what lets the
/// scan avoid materializing the whole table's bindings at once.
enum JoinPlan {
    /// No shared variables: every produced row pairs with every child row
    /// (typically the single seed row).
    Cross,
    /// Shared join variables: child rows indexed by their join-key values.
    Hash {
        join_vars: Vec<VarId>,
        /// Fully-bound child rows: join key → child row indices.
        full_index: HashMap<Vec<GroupKeyOwned>, Vec<usize>>,
        /// Child rows with an unbound join var (a wildcard position, matched
        /// linearly): `(child_row_idx, key with None for the unbound vars)`.
        partial_rows: Vec<(usize, Vec<Option<GroupKeyOwned>>)>,
    },
}

/// What one map's rows yield in a scan pass, decided before its scan opens
/// ([`R2rmlScanOperator::dedupe_plan`]).
#[derive(Debug, Clone, Copy)]
struct MapSolutions {
    /// No two of the map's rows yield the same solution of the pattern and no
    /// row yields one twice: the map's rows are its solutions.
    ///
    /// This, and not the absence of deduplication, is what a scan-side top-k
    /// needs. Its bound rests on k rows the map has read; when those are k
    /// distinct solutions, each is in the pass's deduplicated answer whichever
    /// map's copy is kept, so a row the bound prunes ranks below k solutions
    /// of the answer and cannot be in its top k. A map whose rows can repeat
    /// a solution has no such k, and declines.
    rows_distinct: bool,
    /// The map's solutions go through the pass's [`ScanProgress::seen`] set:
    /// its rows are not its solutions, or another map in the pass can yield
    /// one of them.
    dedupe: bool,
}

/// For each parent a TriplesMap's RefObjectMaps resolve through, the distinct
/// join columns of the map's table those RefObjectMaps read it by, each
/// aligned with the parent's join columns. Two RefObjectMaps of one map can
/// share a parent and its join columns through different columns of their own
/// (a ship-to and a bill-to address), so a key is resolved for all of them.
type ParentJoins = HashMap<LookupCacheKey, Vec<Vec<String>>>;

/// Record that a RefObjectMap reads `key`'s parent through `child_cols`.
fn add_parent_join(joins: &mut ParentJoins, key: LookupCacheKey, child_cols: Vec<String>) {
    let cols = joins.entry(key).or_default();
    if !cols.contains(&child_cols) {
        cols.push(child_cols);
    }
}

/// One TriplesMap's streaming scan state: the live batch stream from the table
/// scan, the parents its RefObjectMap joins read, and the precomputed join
/// plan against the buffered child. Batches are pulled in bounded windows and
/// dropped after materializing, so the whole table is never resident.
struct TmStream {
    tm_iri: String,
    stream: ColumnBatchStream,
    exhausted: bool,
    /// The parents this TriplesMap's RefObjectMap POMs resolve through
    /// ([`ScanProgress::parents`]), with the columns of this map's table each
    /// is read by: a probe-built parent resolves, per window of this map's
    /// rows, the keys every one of them holds.
    parent_joins: ParentJoins,
    /// Rows pulled past a window's size, in scan order, read first by the next
    /// window (a window is cut to its size while a parent is resolved by
    /// probes, so the keys it probes are its own, and to the rows it may
    /// produce when a parent fans out).
    pending: VecDeque<ColumnBatch>,
    /// Produced rows per child row in the last window that fanned out (at
    /// least 1): a window pulls `window_rows / fan_out` child rows, so its cut
    /// by produced rows leaves little behind.
    fan_out: usize,
    /// Child-templated ref shortcuts for RefObjectMap POMs whose parent scan was
    /// skipped (trusted browse crawl only). Keyed identically to `parent_joins`;
    /// a given `LookupCacheKey` populates exactly one of the two maps.
    ref_shortcuts: HashMap<LookupCacheKey, RefShortcut>,
    join: JoinPlan,
    /// Whether this map's solutions go through the pass's
    /// [`ScanProgress::seen`] set: it can yield a solution twice itself, or
    /// another map in the pass can yield one of its solutions.
    dedupe: bool,
}

/// In-flight streaming scan for one buffered child batch. The child is held
/// resident (it is the small side and is indexed by the join plans); each
/// TriplesMap's produced batches are materialized in bounded windows and emitted
/// incrementally, so the operator never holds the whole table's bindings.
struct ScanProgress {
    child_batch: Batch,
    child_schema: Vec<VarId>,
    /// Parent (dimension) lookups for the RefObjectMap POMs of every
    /// TriplesMap in `tms`, keyed by `(parent TriplesMap IRI, join_cols)`
    /// ([`LookupCacheKey`]): one per key, whichever maps and columns reference
    /// it. A complete lookup is `Arc`-shared so one memoized on the operator's
    /// `parent_lookup_cache` (PR-4) is reused across child batches without a
    /// re-scan or a clone.
    parents: HashMap<LookupCacheKey, ParentIndex>,
    tms: Vec<TmStream>,
    tm_idx: usize,
    window_rows: usize,
    /// The solutions this pass has emitted, when some map's must be checked
    /// against them ([`TmStream::dedupe`]). One set per pass: a pass joins the
    /// whole produced side to one child window, so a solution seen in an
    /// earlier pass met other child rows and is not a repeat here.
    seen: Option<SeenSolutions>,
    /// Which produced rows the child rows can join.
    join_filter: JoinFilter,
    /// Rows the filter has dropped in this pass.
    filtered: usize,
    /// The materialized window whose join with the child rows is partly
    /// emitted, resumed by the next pull before another window is read.
    emitting: Option<EmitWindow>,
}

impl ScanProgress {
    /// Return the pass's deduplication charge to the query budget.
    fn release_seen(&mut self, ctx: &ExecutionContext<'_>) {
        if let Some(seen) = self.seen.take() {
            seen.release(ctx);
        }
    }
}

/// A materialized window whose join with the pass's child rows is emitted one
/// output batch at a time.
///
/// What a window emits is not bounded by the window: each produced row joins
/// every child row that shares its key, so on a key with few distinct values
/// one window joins to about `produced × child rows / distinct keys` output
/// rows, both sides up to a materialize window. Emitting it all at once ran
/// with no cancellation check and no memory charge until the window was
/// through (#2462). The window instead stops when the output batch is full
/// and resumes on the next pull, so every output batch passes the operator's
/// checkpoint. It stays resident, and charged, until its last row is out.
struct EmitWindow {
    /// The map ([`ScanProgress::tms`] index) whose rows these are: its join
    /// plan and its deduplication apply.
    tm: usize,
    produced: Vec<Vec<(VarId, Binding)>>,
    cursor: JoinCursor,
    /// The window's charge on the query's memory budget, returned when the
    /// window drops: through, or with the scan when it stops early.
    _charge: fluree_db_core::MemoryCharge,
}

/// Where a window's join emission stopped.
#[derive(Default)]
struct JoinCursor {
    /// The next produced row not yet started.
    next: usize,
    /// The produced row the output batch filled in the middle of.
    row: Option<RowCursor>,
}

/// A produced row part of whose matches are emitted. It was checked against
/// the pass's [`SeenSolutions`] when it started, and is not checked again.
struct RowCursor {
    /// The row's index in its window.
    prod: usize,
    /// Its join key (empty for [`JoinPlan::Cross`]).
    key: Vec<GroupKeyOwned>,
    /// The matches emitted: for [`JoinPlan::Hash`] its `full_index` rows,
    /// then positions in `partial_rows`; for [`JoinPlan::Cross`] child rows.
    done: usize,
}

/// Routing stamp for a scan-side top-k directive: `proceed` when a map's scan
/// takes it, `fallback:gate_declined` when it is declined (a row the scan
/// emits may not be output, or several rows can yield one solution), and
/// `fallback:kill_switch` with fast paths disabled, where every map
/// deduplicates.
pub(crate) const TOPK_SITE: &str = "r2rml_scan_topk";

/// Whether PR-3 star TriplesMap-set pruning is enabled. Read once from
/// `FLUREE_R2RML_STAR_TM_PRUNE` (family falsy spellings,
/// [`super::env_switch_enabled`]). When on, a same-subject star resolves only
/// TriplesMaps that supply EVERY star predicate — a provably-empty prune of the
/// shared-base-predicate fan-out (a map missing a member produces no complete
/// star row). Off ⇒ today's base-predicate-only resolution.
fn star_tm_prune_enabled() -> bool {
    static ENABLED: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *ENABLED.get_or_init(|| super::env_switch_enabled("FLUREE_R2RML_STAR_TM_PRUNE"))
}

/// PR-3 star resolution prune: whether a TriplesMap can contribute to a star,
/// combining fix (a) and fix (b'). Both are provably-empty prunes.
///
/// - **(a)** every predicate in `star_required_preds` must have a PredicateObjectMap
///   here — a same-subject star needs every member bound, and a map missing one
///   produces no complete star row (materialization is per-map, no cross-map join
///   for members). This prune preserves the pre-existing star-*formation* gap
///   (F10 in `04-findings-register.md`): required members split across
///   template-sharing maps already produce zero star rows, so pruning every map
///   is result-identical; the future fix lives in the rewrite (refuse to fuse
///   when no single map covers all members).
/// - **(b')** when `prune_class` is set (only when template-disjoint; see
///   [`R2rmlPattern::class_prune_hint`]), the map must declare that class.
///
/// Empty `star_required_preds` + `None` `prune_class` (switch off / not a star) ⇒
/// always `true`, i.e. today's behavior.
fn tm_passes_star_prune(
    tm: &TriplesMap,
    star_required_preds: &[String],
    prune_class: Option<&str>,
) -> bool {
    let has_all_preds = star_required_preds
        .iter()
        .all(|p| tm.predicate_object_maps_for(p).next().is_some());
    if !has_all_preds {
        return false;
    }
    if let Some(class) = prune_class {
        if !tm.classes().iter().any(|c| c.as_str() == class) {
            return false;
        }
    }
    true
}

/// What a child window's subject IRIs say about one map's table scan (#2239).
#[derive(Debug)]
enum SubjectKeys {
    /// Nothing: the window's subjects are unknown, or the map's subject is not
    /// a reversible IRI template.
    Unknown,
    /// No subject the window binds is one the map's template can produce, so
    /// the map yields no row the join keeps.
    NoneProducible,
    /// Filters on the template's key columns keeping every row whose subject
    /// the window binds: one per column, exact for a one-column key and a
    /// superset for several (the join stays the exact check).
    Filters(Vec<crate::r2rml::ScanFilter>),
}

impl SubjectKeys {
    /// Derive `triples_map`'s keys from `iris`, the distinct subjects a child
    /// window binds.
    fn of(triples_map: &TriplesMap, iris: &[Arc<str>]) -> Self {
        let subject = &triples_map.subject_map;
        // Only a template subject that mints IRIs: a constant or column subject
        // takes precedence over a template, and a blank node never equals an IRI
        // the child binds but is not what the template text reverses either.
        if subject.constant.is_some()
            || subject.column.is_some()
            || subject.term_type != TermType::Iri
        {
            return Self::Unknown;
        }
        let Some(reverser) = subject
            .template
            .as_deref()
            .and_then(|template| TemplateReverser::new(template, subject.iri_escape))
        else {
            return Self::Unknown;
        };
        let mut columns: std::collections::BTreeMap<String, std::collections::BTreeSet<String>> =
            std::collections::BTreeMap::new();
        let mut producible = false;
        for iri in iris {
            // An IRI that does not reverse is one this template cannot produce
            // (see `TemplateReverser`): it narrows nothing and adds no key.
            let Some(values) = reverser.reverse(iri) else {
                continue;
            };
            producible = true;
            for (column, raw) in values {
                columns.entry(column).or_default().insert(raw);
            }
        }
        if !producible {
            return Self::NoneProducible;
        }
        Self::Filters(
            columns
                .into_iter()
                .map(|(column, raws)| {
                    let mut raws: Vec<crate::r2rml::ScanValue> = raws
                        .into_iter()
                        .map(crate::r2rml::ScanValue::TemplateKey)
                        .collect();
                    if raws.len() == 1 {
                        crate::r2rml::ScanFilter {
                            column,
                            op: crate::r2rml::ScanCmpOp::Eq,
                            value: raws.remove(0),
                            datatype: None,
                        }
                    } else {
                        crate::r2rml::ScanFilter {
                            column,
                            op: crate::r2rml::ScanCmpOp::In,
                            value: crate::r2rml::ScanValue::Set(raws),
                            datatype: None,
                        }
                    }
                })
                .collect(),
        )
    }
}

/// Which of a pass's rows can join its child window: the IRIs the window binds
/// the pattern's subject and object to, where it binds that variable on every
/// row and to IRIs only ([`R2rmlScanOperator::child_iris`]).
///
/// The join ([`JoinPlan`]) matches a produced IRI only to a child binding of
/// the same IRI, so a row whose subject or object is missing from its set joins
/// no child row. The parallel materialize step drops it before it builds the rest
/// of it; the join would drop it later, on the one thread that emits rows. A
/// pass reads the whole table for one window of child rows, so over a large
/// table that is nearly every row.
#[derive(Debug, Default)]
struct JoinFilter {
    subject: Option<FxHashSet<Arc<str>>>,
    object: Option<FxHashSet<Arc<str>>>,
}

impl JoinFilter {
    /// The IRIs held, over both sets.
    fn len(&self) -> usize {
        self.subject.as_ref().map_or(0, HashSet::len) + self.object.as_ref().map_or(0, HashSet::len)
    }

    /// Whether `term` is in none of the child rows `set` was collected from.
    fn rules_out(set: Option<&FxHashSet<Arc<str>>>, term: &RdfTerm) -> bool {
        set.is_some_and(|set| match term {
            RdfTerm::Iri(iri) => !set.contains(iri.as_str()),
            RdfTerm::BlankNode(id) => !set.contains(blank_node_iri(id).as_str()),
            // The child binds the variable to IRIs only.
            RdfTerm::Literal { .. } => true,
        })
    }
}

/// What a scan of one `(table, projection)` has taught this operator about
/// pushing child keys into it (the perf guard of #2239). A pushed scan is
/// filtered, so it bypasses the scan cache that replays a small table across
/// child windows; pushing every window would re-read a small table each time.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum KeyPushSeen {
    /// A window's keys were pushed; the table's size is unknown.
    Pushed,
    /// Too large to cache (its known row count says so, or an unfiltered scan
    /// overflowed the cache window): the table is re-read every window
    /// anyway, so pushing never costs a read.
    Large,
    /// Its known row count fits the cache window: read it unfiltered once,
    /// and every later window replays it.
    Small,
}

/// R2RML scan operator for `Pattern::R2rml`.
///
/// Scans an Iceberg table through an R2RML mapping and produces RDF term bindings.
pub struct R2rmlScanOperator {
    /// Child operator providing input solutions (may be EmptyOperator seed)
    child: BoxedOperator,
    /// R2RML pattern from the query IR
    pattern: R2rmlPattern,
    /// Output schema (child schema + new vars from R2RML scan)
    schema: Arc<[VarId]>,
    /// Mapping from variables to output column positions
    out_pos: HashMap<VarId, usize>,
    /// Cached compiled mapping (loaded once in open)
    mapping: Option<Arc<CompiledR2rmlMapping>>,
    /// In-flight streaming scan for the current buffered child batch, advanced
    /// at most one output batch per `next_batch` so the whole table is never
    /// materialized and no window's join is emitted ahead of its consumer.
    progress: Option<ScanProgress>,
    /// How many child rows the next table pass joins. Each pass streams the
    /// whole produced side, so a correlated scan under a large child (the rows
    /// of a full class scan, say) made one pass per child batch: a table's
    /// worth of work per thousand child rows. Capped at one materialize window,
    /// the resident footprint a pass already accepts; under a LIMIT the first
    /// window is budget-sized and later ones grow (see [`FlushSchedule`]).
    child_window: FlushSchedule,
    /// Child rows a window pulled past its size, read first by the next one.
    child_pending: Option<(Batch, usize)>,
    /// Inner-table scans cached across child batches, keyed by
    /// `(table_name, projection)`. A correlated join re-invokes `build_progress`
    /// once per child batch; without this the (dimension-sized) inner table is
    /// re-scanned every batch. Only inners up to one materialize window are
    /// cached, so a cached inner never exceeds the resident footprint a single
    /// scan window already holds; larger inners fall back to per-batch streaming.
    /// Only UNFILTERED scans are cached — a filtered scan may return a pruned
    /// subset, which the filter-agnostic key must never replay for another scan.
    scan_cache: HashMap<(String, Vec<String>), Arc<Vec<ColumnBatch>>>,
    /// PR-4: cross-child-batch parent-lookup memoization. A correlated join
    /// (OPTIONAL / ref) re-enters `build_progress` per child batch; without this
    /// the (dimension) parent tables are re-scanned every batch (q008: 123+
    /// parent scans, DNF → 8 scans with the memo). Keyed like `ScanProgress::parents`:
    /// `(parent TriplesMap IRI, join_cols)` — the TM IRI, NOT the parent table
    /// name. Two parent TMs over one table can render different subject IRIs
    /// from the same join key (different subject templates), so a table-name
    /// key would replay the wrong lookup; don't "simplify" the key. The key
    /// deterministically fixes the parent projection at a stable `as_of_t`, so
    /// a memoized lookup is valid for every later batch. Bounded: a lookup
    /// larger than one materialize window is NOT retained (a fact-as-parent
    /// falls through to today's per-batch build) so the cache can't OOM. Gated
    /// by `FLUREE_R2RML_PARENT_MEMO`. (q050 is NOT fixed by this: its
    /// correlated OPTIONAL rebuilds the whole operator per row, resetting any
    /// operator-scoped cache — that's PR-4b.)
    parent_lookup_cache: HashMap<LookupCacheKey, Arc<CompleteParentLookup>>,
    /// Parent indexes resolved by probes, kept from one child window's scan to
    /// the next so a resolved key is not probed again. Keyed like the
    /// complete lookups: an index holds only what the parent holds for the
    /// keys resolved, so the next scan serves it to every map that reads that
    /// parent, by whatever columns.
    partial_parents: HashMap<LookupCacheKey, Box<PartialParentIndex>>,
    /// The most rows one window has produced (tests read it).
    #[cfg(test)]
    max_window_produced: usize,
    /// Per `(table, projection)`: what pushing child keys into its scan has
    /// taught this operator (see [`KeyPushSeen`]).
    key_push_seen: HashMap<(String, Vec<String>), KeyPushSeen>,
    /// Whether this operator narrows its scans by keys its input holds (#2239).
    /// Read once from [`key_pushdown_enabled`] at construction, per operator
    /// like `parent_memo`, so a test can drive both regimes in one process.
    key_pushdown: bool,
    /// Whether a child window of more IRIs than a key push carries is worth
    /// collecting into a [`JoinFilter`]. Cleared once a pass over such a window
    /// drops fewer rows than half the IRIs it collected (a join that keeps its
    /// rows), so the windows after it do not pay to collect theirs.
    join_filter_pays: bool,
    /// Whether cross-batch parent memoization is on for this operator. Read once
    /// from `parent_memo_enabled()` at construction (per-operator, not a global
    /// `OnceLock`), so a test can drive both regimes deterministically in one
    /// process and production still honors `FLUREE_R2RML_PARENT_MEMO`.
    parent_memo: bool,
    /// LIMIT early-termination budget: the max output rows a downstream `LIMIT`
    /// needs from this operator. `None` = unbounded. Set only when this is the
    /// topmost row-preserving scan (a scan feeding a join/FILTER never receives
    /// one), so once `emitted` reaches it the scan can stop without changing
    /// results. Also caps the materialize window so a `LIMIT n` does not
    /// materialize a full window before the first row.
    row_budget: Option<usize>,
    /// Output rows emitted so far, counted against `row_budget`.
    emitted: usize,
    /// Scan-side top-k directive (PR-5; ASC added in item 8): `(primary sort var,
    /// LIMIT+OFFSET, ascending)`, set by a `SortOperator` for an `ORDER BY
    /// <scan col> LIMIT k` directly above this scan. Resolved to the sort column
    /// against the mapping at scan time ([`Self::resolve_topk_directive`]); `None`
    /// = no pushdown (full scan + the authoritative sort above). Only ever
    /// consulted for the main table scan, never a parent/dimension lookup.
    topk: Option<(VarId, usize, bool)>,
    /// A scan-local FILTER the planner folded into this scan (see
    /// [`R2rmlPattern::consumed_filter`]). Applied to each output batch with the
    /// same evaluator the dropped `FilterOperator` would use, so results are
    /// unchanged — but now the LIMIT budget and the filter live in one operator,
    /// so a `FILTER + LIMIT` scan can stop after enough *matching* rows.
    consumed_filter: Option<PreparedBoolExpression>,
    /// View-policy gate, built at open when a non-root policy is active. `None`
    /// = unfiltered scan (see `r2rml::policy`).
    policy_gate: Option<R2rmlPolicyGate>,
    /// The keys known for the tables this scan reads, deciding which maps'
    /// solutions skip deduplication (see [`Self::dedupe_plan`]).
    key_evidence: TableKeyEvidence,
    /// Whether [`PROVEN_DISTINCT_SITE`] has been stamped for this operator.
    proven_stamped: bool,
    /// The row order the main table scan owes the query (see [`ScanOrder`]):
    /// deterministic unless the planner set `Any` for a query with no slice.
    /// Parent lookups always scan deterministically. Overridden to
    /// deterministic at run time when the execution context requires it (see
    /// [`ExecutionContext::deterministic_scans`]).
    scan_order: ScanOrder,
    /// State
    state: OperatorState,
}

impl R2rmlScanOperator {
    /// Create a new R2RML scan operator.
    pub fn new(child: BoxedOperator, pattern: R2rmlPattern) -> Self {
        let child_schema = child.schema();

        // Build output schema: start with child vars, then add R2RML pattern vars
        let mut schema_vars: Vec<VarId> = child_schema.to_vec();
        let mut seen: HashSet<VarId> = schema_vars.iter().copied().collect();

        // Add subject variable if new (constant subjects bind no variable)
        if let Some(subject_var) = pattern.subject_var {
            if seen.insert(subject_var) {
                schema_vars.push(subject_var);
            }
        }

        // Add object variable if present and new
        if let Some(obj_var) = pattern.object_var {
            if seen.insert(obj_var) {
                schema_vars.push(obj_var);
            }
        }

        // Add predicate variable (`?s ?p ?o` / `<iri> ?p ?o`) if present and new
        if let Some(pred_var) = pattern.predicate_var {
            if seen.insert(pred_var) {
                schema_vars.push(pred_var);
            }
        }

        // Add type variable (`?s rdf:type ?type`) if present and new
        if let Some(type_var) = pattern.type_var {
            if seen.insert(type_var) {
                schema_vars.push(type_var);
            }
        }

        // Add same-subject star object variables if new
        for (_, var) in &pattern.star_bindings {
            if seen.insert(*var) {
                schema_vars.push(*var);
            }
        }

        // Build output position map
        let out_pos: HashMap<VarId, usize> = schema_vars
            .iter()
            .enumerate()
            .map(|(i, &v)| (v, i))
            .collect();

        let schema = Arc::from(schema_vars);

        let consumed_filter = pattern
            .consumed_filter
            .clone()
            .map(PreparedBoolExpression::new);

        Self {
            child,
            pattern,
            schema,
            out_pos,
            mapping: None,
            progress: None,
            child_window: FlushSchedule::fixed(materialize_window_rows()),
            child_pending: None,
            scan_cache: HashMap::new(),
            parent_lookup_cache: HashMap::new(),
            key_push_seen: HashMap::new(),
            partial_parents: HashMap::new(),
            #[cfg(test)]
            max_window_produced: 0,
            key_pushdown: key_pushdown_enabled(),
            join_filter_pays: true,
            parent_memo: parent_memo_enabled(),
            row_budget: None,
            emitted: 0,
            topk: None,
            consumed_filter,
            policy_gate: None,
            key_evidence: TableKeyEvidence::default(),
            proven_stamped: false,
            scan_order: ScanOrder::Deterministic,
            state: OperatorState::Created,
        }
    }

    /// Set the row order the main table scan owes the query (the planner's
    /// [`PlanningContext::scan_order`](crate::temporal_mode::PlanningContext)).
    pub fn with_scan_order(mut self, order: ScanOrder) -> Self {
        self.scan_order = order;
        self
    }

    /// The order the main table scan runs in under `ctx`.
    fn main_scan_order(&self, ctx: &ExecutionContext<'_>) -> ScanOrder {
        if ctx.deterministic_scans {
            ScanOrder::Deterministic
        } else {
            self.scan_order
        }
    }

    /// Build the output batch from accumulated `columns`, applying the consumed
    /// scan-local filter when present. Returns `None` when nothing survives (an
    /// empty window, or every row filtered out), so the caller keeps pulling.
    fn finalize_batch(
        &self,
        columns: Vec<Vec<Binding>>,
        ctx: &ExecutionContext<'_>,
    ) -> Result<Option<Batch>> {
        let batch = Batch::new(Arc::clone(&self.schema), columns)?;
        if batch.is_empty() {
            return Ok(None);
        }
        match &self.consumed_filter {
            Some(prepared) => filter_batch(batch, prepared, ctx),
            None => Ok(Some(batch)),
        }
    }

    /// All predicate IRIs this pattern materializes: the base `predicate_filter`,
    /// same-subject star members (`star_bindings`), and fused constant-object
    /// constraints (`star_constraints`). Used for projection and parent-lookup
    /// building so a star scan reads every needed column in one pass — omitting
    /// the constraint predicates would leave the real (column-pruning) reader
    /// without the constraint's column, dropping every row.
    fn pattern_predicates(&self) -> Vec<&str> {
        let mut preds: Vec<&str> = Vec::new();
        if let Some(p) = self.pattern.predicate_filter.as_deref() {
            preds.push(p);
        }
        for (pred, _) in &self.pattern.star_bindings {
            preds.push(pred.as_str());
        }
        for (pred, _) in &self.pattern.star_constraints {
            preds.push(pred.as_str());
        }
        preds
    }

    /// Whether this pattern fuses multiple same-subject predicates into one scan
    /// (extra var members or constant-object constraints beyond the base). Such a
    /// scan must project/parent-lookup the union of all star predicates, not just
    /// the base `predicate_filter`.
    fn has_star_members(&self) -> bool {
        !self.pattern.star_bindings.is_empty() || !self.pattern.star_constraints.is_empty()
    }

    /// F-16: whether a pattern is a FOLDED crawl wildcard (W4-1b: `?s ?p ?o`
    /// plus same-subject const-object constraints) whose every constraint is a
    /// scalar. Only such a pattern may keep the `trust_fk_refs` FK-template ref
    /// shortcut: a scalar constraint checks a scalar column and never relaxes a
    /// ref, while an IRI (or any non-scalar) constraint on a ref predicate would
    /// be satisfied by the templated render of a DANGLING FK — the shortcut
    /// skips exactly the parent scan that would have dropped that subject, so
    /// re-enabling it there would over-match (catch #11). Var star members
    /// (`star_bindings`) also disqualify: they are fixed-predicate star shapes,
    /// not the crawl fold.
    fn folded_wildcard_all_scalar(pattern: &R2rmlPattern) -> bool {
        pattern.predicate_var.is_some()
            && pattern.star_bindings.is_empty()
            && !pattern.star_constraints.is_empty()
            && pattern
                .star_constraints
                .iter()
                .all(|(_, c)| matches!(c, crate::r2rml::ObjectConstant::Scalar(_)))
    }

    /// The `trust_fk_refs` FK-template ref-shortcut admission (the seam the
    /// parent-lookup build consults; see the comment at the call site). A
    /// pattern qualifies when trust is on, it is a plain OR scalar-folded true
    /// wildcard, and no predicate filter narrows it. Extracted so the composed
    /// predicate is pinned by `f16_ref_template_shortcut_fires_for_scalar_folded`
    /// — the production build calls THIS fn, so the test exercises the real
    /// admission, not a copy.
    fn ref_template_shortcut_enabled(trust_fk_refs: bool, pattern: &R2rmlPattern) -> bool {
        let star_free = pattern.star_bindings.is_empty() && pattern.star_constraints.is_empty();
        trust_fk_refs
            && (star_free || Self::folded_wildcard_all_scalar(pattern))
            && pattern.predicate_filter.is_none()
            && pattern.object_var.is_some()
    }

    /// True for a pure `rdf:type`/subject-only pattern: no object var, no
    /// predicate filter, no star members. Such a pattern derives only the subject
    /// (its `rr:class` constraint is enforced by TriplesMap selection), so it
    /// needs only the subject columns and scans no RefObjectMap parents. A true
    /// wildcard `?s ?p ?o` is excluded — it has `object_var = Some` and must
    /// still materialize every POM/parent.
    fn is_subject_only_pattern(&self) -> bool {
        self.pattern.object_var.is_none()
            && self.pattern.predicate_filter.is_none()
            && self.pattern.star_bindings.is_empty()
    }

    /// Resolve this pattern's pushdown predicates (keyed by query variable) to
    /// table columns for the given TriplesMap, producing scan filters. A
    /// variable maps to a column via its predicate IRI; only plain `rr:column`
    /// scalar object maps are pushable (see [`value_pushdown_column`]).
    /// Resolve the stored top-k directive (`(sort_var, k)`) to a [`crate::r2rml::ScanTopK`]
    /// for THIS table scan, or `None` (→ full scan) when the sort var doesn't map
    /// to exactly one scalar pushdown column of `triples_map` — the same soundness
    /// gate `build_scan_filters` uses. The scan-side prune uses only this primary
    /// column; the `SortOperator` above still applies the exact compound order +
    /// LIMIT, so a `None` here is only a missed optimization, never wrong.
    ///
    /// `rows_distinct` says whether the map's rows are its solutions
    /// ([`MapSolutions::rows_distinct`]). The heap counts rows, so where
    /// several rows yield one solution the k-th bound counts that solution
    /// more than once and rides above the true k-th solution, skipping files
    /// that hold the rest of the top k. A map that only overlaps another stays
    /// sound: the k rows its bound rests on are k distinct solutions of the
    /// answer, whichever map emits them.
    ///
    /// Stamps [`TOPK_SITE`] whenever a directive is resolved: `proceed` when
    /// the scan takes it.
    fn resolve_topk_directive(
        &self,
        triples_map: &TriplesMap,
        scan_filters: &[crate::r2rml::ScanFilter],
        rows_distinct: bool,
    ) -> Option<crate::r2rml::ScanTopK> {
        use crate::fast_path_outcome::{stamp_fast_path, FastPathFallback, FastPathOutcome};
        self.topk?;
        let topk = self.topk_for_map(triples_map, scan_filters, rows_distinct);
        let outcome = if topk.is_some() {
            FastPathOutcome::Proceed
        } else if crate::execute::operator_tree::fast_paths_disabled() {
            FastPathOutcome::Fallback(FastPathFallback::KillSwitch)
        } else {
            FastPathOutcome::Fallback(FastPathFallback::GateDeclined)
        };
        stamp_fast_path(TOPK_SITE, outcome);
        topk
    }

    /// [`Self::resolve_topk_directive`] without the stamp.
    fn topk_for_map(
        &self,
        triples_map: &TriplesMap,
        scan_filters: &[crate::r2rml::ScanFilter],
        rows_distinct: bool,
    ) -> Option<crate::r2rml::ScanTopK> {
        let (sort_var, k, ascending) = self.topk?;
        // SOUNDNESS (heap feed): decline when a row the scan emits may still be
        // dropped before this operator's output — the heap would see rows that
        // are not in the result. (A join with a child that binds a produced
        // variable drops rows too; `set_topk` records no directive for that.)
        if topk_feed_may_drop_rows(&self.pattern, scan_filters) {
            return None;
        }
        // SOUNDNESS (heap count): decline when several rows can yield one
        // solution, which deduplication then emits once.
        if !rows_distinct {
            tracing::debug!(
                triples_map = %triples_map.iri,
                "r2rml topk declined: the map's rows can repeat a solution"
            );
            return None;
        }
        // The view-policy gate is a residual filter too: it drops rows AFTER the
        // scan emits, so a denied row can set the k-th bound and prune files whose
        // VISIBLE rows belong in the true top-k.
        if self.policy_gate.is_some() {
            return None;
        }
        let pred_iri = if Some(sort_var) == self.pattern.object_var {
            self.pattern.predicate_filter.as_deref()
        } else {
            self.pattern
                .star_bindings
                .iter()
                .find(|(_, v)| *v == sort_var)
                .map(|(p, _)| p.as_str())
        }?;
        let Some(pom) = triples_map.sole_predicate_object_map(pred_iri) else {
            // Decline observably (PR-7's decline-breadcrumb convention, #1495
            // review): a mapping with duplicate predicates silently loses the
            // scan-side top-k otherwise, with nothing in the logs.
            tracing::debug!(
                predicate = %pred_iri,
                "r2rml topk declined: sort predicate does not map to exactly one POM"
            );
            return None;
        };
        let col = value_pushdown_column(&pom.object_map)?;
        let Some(required_columns) = topk_required_columns(&self.pattern, triples_map) else {
            tracing::debug!(
                triples_map = %triples_map.iri,
                "r2rml topk declined: a star member's value may be missing from a non-null row"
            );
            return None;
        };
        Some(crate::r2rml::ScanTopK {
            sort_column: col.to_string(),
            k,
            ascending,
            order: term_order(&pom.object_map)?,
            datatype: match &pom.object_map {
                ObjectMap::Column { datatype, .. } => datatype.clone(),
                _ => None,
            },
            required_columns,
        })
    }

    fn build_scan_filters(&self, triples_map: &TriplesMap) -> Vec<crate::r2rml::ScanFilter> {
        pattern_scan_filters(&self.pattern, triples_map)
    }

    /// The distinct IRIs a child window binds `var` to, or `None` when they do
    /// not say which of the scan's rows can join: the child does not bind
    /// `var`, a row leaves it unbound (that row joins every produced row), a
    /// binding cannot be read as an IRI, or there are more than `cap`. A
    /// poisoned row joins nothing. Nor does a row binding a literal, where
    /// `var` is this pattern's subject; where it is an object, it can join a
    /// produced literal, so the IRIs do not say.
    fn child_iris(
        &self,
        var: VarId,
        child_schema: &[VarId],
        child_batch: &Batch,
        cap: usize,
        ctx: &ExecutionContext<'_>,
    ) -> Option<FxHashSet<Arc<str>>> {
        let pos = child_schema.iter().position(|v| *v == var)?;
        let is_subject = self.pattern.subject_var == Some(var);
        let mut iris: FxHashSet<Arc<str>> = FxHashSet::default();
        for binding in child_batch.column_by_idx(pos)? {
            let iri: Arc<str> = match binding {
                Binding::Iri(iri) | Binding::IriMatch { iri, .. } => Arc::clone(iri),
                Binding::Sid { sid, .. } => Arc::from(ctx.decode_sid(sid)?),
                Binding::Lit { .. } | Binding::EncodedLit { .. } if is_subject => continue,
                Binding::Poisoned => continue,
                _ => return None,
            };
            iris.insert(iri);
            if iris.len() > cap {
                return None;
            }
        }
        Some(iris)
    }

    /// Which rows of a pass's scans the child window can join, by the IRIs it
    /// binds the pattern's subject and object to. Empty when key pushdown is
    /// off.
    fn join_filter(
        &self,
        child_schema: &[VarId],
        child_batch: &Batch,
        ctx: &ExecutionContext<'_>,
    ) -> JoinFilter {
        if !self.key_pushdown {
            return JoinFilter::default();
        }
        // A window of few IRIs is always worth collecting: its subject keys
        // are pushed into the scan.
        let cap = if self.join_filter_pays {
            usize::MAX
        } else {
            super::in_pushdown_max()
        };
        let iris = |var: Option<VarId>| {
            var.and_then(|v| self.child_iris(v, child_schema, child_batch, cap, ctx))
        };
        // A star's members are materialized together, so only a single-object
        // pattern's object is checked on its own.
        let object = self.pattern.object_var.filter(|_| !self.has_star_members());
        JoinFilter {
            subject: iris(self.pattern.subject_var),
            object: iris(object),
        }
    }

    /// Whether to push child keys into a scan of `cache_key` that would
    /// otherwise be cached (the perf guard of #2239): not when the table is
    /// already cached (the replay reads nothing). Otherwise by its size, when
    /// the provider already knows its row count: a table too large to cache
    /// takes the keys every window, one that fits is read unfiltered once and
    /// replayed. With no known count: the first window pushes, and a later one
    /// pushes only once the table is known to be too large to cache; until
    /// then it reads the table unfiltered, which caches a small one for every
    /// window after it or shows that it is large. Either way at most one read
    /// more than the best choice, and never more than an unpushed scan, which
    /// reads the table every window it is not cached.
    async fn key_push_wanted(
        &mut self,
        ctx: &ExecutionContext<'_>,
        provider: &dyn super::R2rmlTableProvider,
        cache_key: &(String, Vec<String>),
    ) -> Result<bool> {
        if self.scan_cache.contains_key(cache_key) {
            return Ok(false);
        }
        if !self.key_push_seen.contains_key(cache_key) {
            let known = provider
                .known_row_count(
                    &self.pattern.graph_source_id,
                    &cache_key.0,
                    parent_as_of_t(ctx),
                )
                .await?;
            if let Some(rows) = known {
                let seen = if rows > materialize_window_rows() as u64 {
                    KeyPushSeen::Large
                } else {
                    KeyPushSeen::Small
                };
                self.key_push_seen.insert(cache_key.clone(), seen);
            }
        }
        Ok(match self.key_push_seen.get(cache_key) {
            None | Some(KeyPushSeen::Large) => true,
            Some(KeyPushSeen::Pushed | KeyPushSeen::Small) => false,
        })
    }

    /// Materialize one window of a TriplesMap's produced column batches into
    /// variable assignments. Datatype Sids are resolved once into a
    /// `LiteralEncoder` (not per cell) and the window's batches are materialized
    /// in parallel on the rayon pool. The window (not the whole table) bounds the
    /// resident binding footprint.
    fn materialize_window(
        &self,
        triples_map: &TriplesMap,
        batches: &[ColumnBatch],
        parent_lookups: &HashMap<LookupCacheKey, ParentIndex>,
        ref_shortcuts: &HashMap<LookupCacheKey, RefShortcut>,
        join_filter: &JoinFilter,
        ctx: &ExecutionContext<'_>,
    ) -> Result<MaterializedRows> {
        use rayon::prelude::*;
        let encoder = LiteralEncoder::build(triples_map, ctx.active_snapshot);
        let pattern = &self.pattern;
        let derive_row_classes = self
            .policy_gate
            .as_ref()
            .is_some_and(|g| g.needs_row_classes(triples_map));
        let per_batch: Vec<MaterializedRows> = batches
            .par_iter()
            .map(|batch| {
                materialize_batch_rows(
                    pattern,
                    triples_map,
                    batch,
                    parent_lookups,
                    ref_shortcuts,
                    join_filter,
                    &encoder,
                    derive_row_classes,
                )
            })
            .collect::<Result<Vec<_>>>()?;
        let mut rows = Vec::new();
        let mut classes = derive_row_classes.then(Vec::new);
        let mut filtered = 0;
        for m in per_batch {
            rows.extend(m.rows);
            filtered += m.filtered;
            if let (Some(all), Some(part)) = (classes.as_mut(), m.classes) {
                all.extend(part);
            }
        }
        Ok(MaterializedRows {
            rows,
            classes,
            filtered,
        })
    }

    /// Index the buffered child rows by their join-key values, so the streamed
    /// produced side can be probed against them. Mirrors the per-child key logic
    /// of the previous probe (poisoned → drop, unbound → wildcard) with the roles
    /// flipped (child indexed, produced streamed).
    fn build_join_plan(
        &self,
        join_vars: &[VarId],
        child_schema: &[VarId],
        child_batch: &Batch,
        ctx: &ExecutionContext<'_>,
    ) -> Result<JoinPlan> {
        if join_vars.is_empty() {
            return Ok(JoinPlan::Cross);
        }
        let dicts = crate::object_binding::TermDicts::of(ctx);
        let gv = ctx.term_view();
        let gv = gv.as_ref();

        let mut full_index: HashMap<Vec<GroupKeyOwned>, Vec<usize>> = HashMap::new();
        let mut partial_rows: Vec<(usize, Vec<Option<GroupKeyOwned>>)> = Vec::new();
        for row_idx in 0..child_batch.len() {
            let mut key: Vec<Option<GroupKeyOwned>> = Vec::with_capacity(join_vars.len());
            let mut all_bound = true;
            let mut poisoned = false;
            for &jv in join_vars {
                let pos = child_schema.iter().position(|&v| v == jv).unwrap();
                let b = &child_batch.column_by_idx(pos).unwrap()[row_idx];
                if b.is_poisoned() {
                    poisoned = true;
                    break;
                }
                if b.is_bound() {
                    key.push(Some(binding_to_group_key_normalized(b, dicts, gv)?));
                } else {
                    all_bound = false;
                    key.push(None);
                }
            }
            if poisoned {
                // A poisoned binding can never match — drop the row.
                continue;
            }
            if all_bound {
                let full: Vec<GroupKeyOwned> = key.into_iter().map(Option::unwrap).collect();
                full_index.entry(full).or_default().push(row_idx);
            } else {
                partial_rows.push((row_idx, key));
            }
        }
        Ok(JoinPlan::Hash {
            join_vars: join_vars.to_vec(),
            full_index,
            partial_rows,
        })
    }

    /// Buffer one child batch and set up its streaming scan: resolve the matching
    /// TriplesMap(s), scan each table (and any RefObjectMap parent tables), and
    /// build the per-TriplesMap join plan against the child. Returns `None` when
    /// no TriplesMap matches this pattern (the caller pulls the next child).
    async fn build_progress(
        &mut self,
        ctx: &ExecutionContext<'_>,
        child_batch: Batch,
    ) -> Result<Option<ScanProgress>> {
        let mapping = self
            .mapping
            .as_ref()
            .ok_or_else(|| QueryError::Internal("R2RML mapping not loaded".to_string()))?
            .clone();
        let child_schema = self.child.schema().to_vec();

        // PR-3 fix (a): a same-subject star requires every member predicate bound,
        // so only TriplesMaps supplying ALL star predicates can contribute — prune
        // the shared-base-predicate fan-out (a map missing a member produces no
        // complete star row, so this is a provably-empty prune, result-preserving).
        // Computed before the resolution closure, which borrows `self.pattern`.
        let star_prune_on = star_tm_prune_enabled();
        // F-16/catch-#10: the all-preds prune argument holds only for FIXED-predicate
        // stars (a map missing a member yields no complete star row). A folded crawl
        // WILDCARD emits per-(p,o) across co-subject maps, so a map lacking the
        // folded constraint predicate can still contribute rows — pruning it would
        // drop those rows for vertically-partitioned subjects (F10-class mappings).
        let star_required_preds: Vec<String> =
            if star_prune_on && self.pattern.predicate_var.is_none() && self.has_star_members() {
                self.pattern_predicates()
                    .iter()
                    .map(|s| (*s).to_string())
                    .collect()
            } else {
                Vec::new()
            };
        // PR-3 fix (b'): resolution-only class prune (template-disjoint; see
        // `R2rmlPattern::class_prune_hint`). Gated by the same switch as fix (a).
        let prune_class: Option<String> = if star_prune_on {
            self.pattern.class_prune_hint.clone()
        } else {
            None
        };

        // Resolve the TriplesMap(s) for this pattern (same for every child row).
        let triples_maps: Vec<&TriplesMap> = if let Some(ref tm_iri) = self.pattern.triples_map_iri
        {
            let tm = mapping.get(tm_iri).ok_or_else(|| {
                QueryError::InvalidQuery(format!(
                    "TriplesMap '{tm_iri}' not found in R2RML mapping"
                ))
            })?;
            vec![tm]
        } else {
            mapping
                .triples_maps
                .values()
                .filter(|tm| {
                    // class_filter: only maps that produce this class.
                    if let Some(ref class_filter) = self.pattern.class_filter {
                        if !tm.classes().contains(class_filter) {
                            return false;
                        }
                    }
                    // predicate_filter: only maps that have this predicate.
                    if let Some(ref pred_filter) = self.pattern.predicate_filter {
                        let has_pred = tm.predicate_object_maps_for(pred_filter).next().is_some();
                        if !has_pred {
                            return false;
                        }
                    }
                    // PR-3 fix (a) all-members-intersection + fix (b') class prune
                    // (both provably-empty; see `tm_passes_star_prune`). Inputs are
                    // empty/None when the switch is off or this is not a star.
                    if !tm_passes_star_prune(tm, &star_required_preds, prune_class.as_deref()) {
                        return false;
                    }
                    // subject_constant prune: a bound subject IRI can only come
                    // from a TriplesMap whose template subject can PRODUCE it, and
                    // every IRI a template yields starts with the template's
                    // constant prefix (the text before its first brace or
                    // backslash, emitted verbatim by `expand_template`). So a
                    // subject IRI that does not start with this TM's constant
                    // prefix provably cannot be produced here — skip it. This turns a bound-subject inspect
                    // (`<iri> ?p ?o`) from a fan-out over every table into a scan
                    // of just the subject's own table (the per-row match at
                    // `subject_term_matches_iri` already enforces equality, so
                    // this is a necessary-condition prune: it can only over-keep,
                    // never drop a real match). Only a template subject is
                    // prunable; a column/constant subject (no template) is kept.
                    if let Some(ref subject_iri) = self.pattern.subject_constant {
                        if let Some(template) = tm.subject_map.template.as_deref() {
                            if !subject_iri.starts_with(super::rewrite::constant_prefix(template)) {
                                return false;
                            }
                        }
                    }
                    true
                })
                .collect()
        };

        // View policy: a map whose required predicates are all hidden from the
        // identity can produce no row — skip its table scan entirely.
        let triples_maps: Vec<&TriplesMap> = match self.policy_gate.as_mut() {
            Some(gate) => {
                let mut kept = Vec::with_capacity(triples_maps.len());
                for tm in triples_maps {
                    if gate.tm_can_yield(ctx, &self.pattern, tm).await? {
                        kept.push(tm);
                    } else {
                        tracing::debug!(
                            graph_source = %self.pattern.graph_source_id,
                            triples_map = %tm.iri,
                            "R2RML scan: TriplesMap skipped, its required predicates are hidden by view policy"
                        );
                    }
                }
                kept
            }
            None => triples_maps,
        };

        // Two maps minting this pattern's triples alike — the same rows,
        // subject and object maps, and the same classes where the pattern
        // projects the type — yield the same triples, which the graph holds
        // once: keep one of them. A variable predicate reads every map's
        // own predicates, so it never dedups.
        let triples_maps: Vec<&TriplesMap> = if self.pattern.predicate_var.is_some() {
            triples_maps
        } else {
            let preds = self.pattern_predicates();
            let class = self.pattern.class_filter.as_deref();
            let type_var = self.pattern.type_var.is_some();
            if preds.is_empty() && class.is_none() {
                triples_maps
            } else {
                let mut kept: Vec<&TriplesMap> = Vec::with_capacity(triples_maps.len());
                for tm in triples_maps {
                    let alike = kept.iter().any(|k| {
                        k.same_source_row(tm)
                            && preds.iter().all(|p| k.mints_alike(tm, p))
                            && class.is_none_or(|c| {
                                k.classes().iter().any(|x| x == c)
                                    && tm.classes().iter().any(|x| x == c)
                            })
                            && (!type_var || k.classes() == tm.classes())
                    });
                    if !alike {
                        kept.push(tm);
                    }
                }
                kept
            }
        };
        if triples_maps.is_empty() {
            return Ok(None);
        }

        let table_provider = ctx.r2rml_table_provider.ok_or_else(|| {
            QueryError::InvalidQuery("R2RML table provider not configured".to_string())
        })?;

        // PR-8 slice 1: warm every TriplesMap table's catalog context CONCURRENTLY
        // before the serial per-map scan loop below, so a multi-table pattern's
        // per-table `loadTable` GETs overlap instead of summing. Best-effort (see
        // `prefetch_tables`); a single-table pattern is a no-op inside it.
        if super::parallel_catalog_resolution_enabled() {
            let mut tm_tables: Vec<String> = Vec::with_capacity(triples_maps.len());
            for tm in &triples_maps {
                if let Some(t) = tm.table_name() {
                    tm_tables.push(t.to_string());
                }
            }
            table_provider
                .prefetch_tables(&self.pattern.graph_source_id, &tm_tables)
                .await;
        }

        // Join vars (pattern-produced vars the child already binds) are the same
        // for every TriplesMap of this pattern.
        let join_vars: Vec<VarId> = self
            .pattern
            .produced_vars()
            .into_iter()
            .filter(|v| child_schema.contains(v))
            .collect();

        // The subjects and objects this child window binds: the rows that can
        // join it, and (#2239), where the subjects are few enough to push, the
        // template keys each map's scan is narrowed to.
        let join_filter = self.join_filter(&child_schema, &child_batch, ctx);
        let child_subjects: Option<Vec<Arc<str>>> = join_filter
            .subject
            .as_ref()
            .filter(|iris| iris.len() <= super::in_pushdown_max())
            .map(|iris| iris.iter().cloned().collect());

        // The maps this pass reads, each with the subject keys the child
        // window narrows its scan to.
        let mut scanned: Vec<(&TriplesMap, SubjectKeys)> = Vec::with_capacity(triples_maps.len());
        // One index per parent key, shared by every map below that references it.
        let mut parents: HashMap<LookupCacheKey, ParentIndex> = HashMap::new();
        let mut seen: HashSet<String> = HashSet::new();
        for triples_map in &triples_maps {
            if !seen.insert(triples_map.iri.clone()) {
                continue;
            }
            let subject_keys = child_subjects
                .as_deref()
                .map_or(SubjectKeys::Unknown, |iris| {
                    SubjectKeys::of(triples_map, iris)
                });
            // Not scanning the map also skips what a provider records on a
            // scan, such as the snapshot a table was read at (the build
            // watermark of a materialize session). A query reads no row of
            // the table and needs no record of it; a materialize build scans
            // every map's table through its own driver, never through this
            // skip.
            if matches!(subject_keys, SubjectKeys::NoneProducible) {
                tracing::debug!(
                    triples_map = %triples_map.iri,
                    "R2RML scan: TriplesMap skipped, its subject template produces none of the subjects the child binds"
                );
                continue;
            }
            scanned.push((triples_map, subject_keys));
        }

        // Which maps' solutions are deduplicated is decided before any scan
        // opens: a scan-side top-k is sound only over a map whose rows are its
        // solutions (see `resolve_topk_directive`).
        let maps: Vec<&TriplesMap> = scanned.iter().map(|(tm, _)| *tm).collect();
        let (solutions, strip) = self.dedupe_plan(ctx, table_provider, &maps).await?;
        let seen = strip.map(SeenSolutions::new);

        let mut tms: Vec<TmStream> = Vec::with_capacity(scanned.len());
        for ((triples_map, subject_keys), solutions) in scanned.into_iter().zip(solutions) {
            // Cancellation checkpoint before each TriplesMap's table scan: a
            // multi-TriplesMap pattern issues one `scan_table` (catalog loadTable
            // + plan) per map here without returning to `next_batch`.
            ctx.check_cancelled()?;

            let table_name = triples_map.table_name().ok_or_else(|| {
                QueryError::InvalidQuery("TriplesMap has no logical table".to_string())
            })?;

            // Determine projection columns. For a same-subject star, project the
            // union of columns needed for every star predicate so the whole star
            // is satisfied by one scan.
            let projection: Vec<String> = if self.pattern.predicate_var.is_some() {
                // Variable-predicate wildcard (`?s ?p ?o`): materialize EVERY POM, so
                // project ALL columns. A W4-1b-folded crawl wildcard ALSO carries
                // star_constraints, but those are a subject-level existence filter,
                // not a projection restriction — `columns_for_predicate(None)` already
                // covers the constraint predicates' columns too. (Without this branch a
                // folded wildcard fell into the `has_star_members` else below and
                // projected ONLY the constraint column, dropping every other POM's
                // value so `?p`/`?o` never materialized.)
                triples_map
                    .columns_for_predicate(None)
                    .into_iter()
                    .map(std::string::ToString::to_string)
                    .collect()
            } else if !self.has_star_members() {
                if self.is_subject_only_pattern() {
                    // rdf:type / subject-only pattern: only the subject columns are
                    // load-bearing. Projecting every POM column (the
                    // `columns_for_predicate(None)` fallback) reads FK/value columns
                    // that subject-only materialization never consults.
                    triples_map
                        .subject_columns()
                        .into_iter()
                        .map(std::string::ToString::to_string)
                        .collect()
                } else {
                    triples_map
                        .columns_for_predicate(self.pattern.predicate_filter.as_deref())
                        .into_iter()
                        .map(std::string::ToString::to_string)
                        .collect()
                }
            } else {
                let mut cols: Vec<String> = Vec::new();
                for pred in self.pattern_predicates() {
                    cols.extend(
                        triples_map
                            .columns_for_predicate(Some(pred))
                            .into_iter()
                            .map(std::string::ToString::to_string),
                    );
                }
                cols.sort();
                cols.dedup();
                cols
            };

            // View policy with column-derived rdf:type: project the type columns
            // too so each row's classes can be materialized for class policies.
            let projection: Vec<String> = match self.policy_gate.as_ref() {
                Some(gate) if gate.needs_row_classes(triples_map) => {
                    let mut cols = projection;
                    cols.extend(R2rmlPolicyGate::row_class_columns(triples_map));
                    cols.sort();
                    cols.dedup();
                    cols
                }
                _ => projection,
            };

            // Scan the table, pushing resolved FILTER predicates for file pruning
            // (column resolution needs the mapping, so it happens here).
            let mut scan_filters = self.build_scan_filters(triples_map);
            let cache_key = (table_name.to_string(), projection.clone());
            if let SubjectKeys::Filters(keys) = subject_keys {
                // A scan the cache would hold (unfiltered, unbudgeted, no top-k)
                // takes the keys only when the perf guard says so; any other
                // scan bypasses the cache already, so the keys cost nothing.
                let would_cache = scan_cache_enabled()
                    && scan_filters.is_empty()
                    && self.row_budget.is_none()
                    && self.topk.is_none();
                if !would_cache
                    || self
                        .key_push_wanted(ctx, table_provider, &cache_key)
                        .await?
                {
                    tracing::debug!(
                        triples_map = %triples_map.iri,
                        key_columns = keys.len(),
                        "R2RML scan: pushing the child window's subject keys"
                    );
                    self.key_push_seen
                        .entry(cache_key.clone())
                        .or_insert(KeyPushSeen::Pushed);
                    scan_filters.extend(keys);
                }
            }
            let as_of_t = if ctx.explicit_dataset().is_some() {
                None
            } else {
                Some(ctx.to_t)
            };
            // Reuse an already-materialized inner scan across child batches: a
            // correlated join calls `build_progress` once per child batch, so
            // without this the (dimension-sized) inner table is re-scanned every
            // batch. The first scan of a `(table, projection)` is collected (up to
            // one window) and replayed for later batches; a larger inner streams
            // fresh each batch as before.
            //
            // Only unfiltered scans are cached. A pushdown `scan_filter` can prune
            // files, so a filtered scan may yield a row SUBSET; the cache key is
            // `(table, projection)` and does not carry the filter, so replaying a
            // pruned subset for a differently-filtered (or unfiltered) scan of the
            // same table/projection would drop rows. Filtered scans therefore
            // bypass the cache entirely (both read and write).
            //
            // A budgeted scan (under a LIMIT) also bypasses the cache: caching
            // collects a full window before the operator can stop early, which
            // would defeat the LIMIT. A budgeted scan is the topmost
            // row-preserving scan, so it stops after ~a batch and gains little
            // from cross-batch reuse anyway.
            //
            // A top-k scan (PR-5) ALSO bypasses the cache: it returns a pruned
            // file SUBSET, and the cache key `(table, projection)` does not carry
            // the directive — replaying that subset for a later FULL scan of the
            // same table+projection would silently drop rows (the exact silent-
            // wrong class the differential's second-scan case guards).
            //
            // The bypass keys on the STORED directive (`self.topk`), NOT the
            // resolved one: when `resolve_topk_directive` DECLINES (a residual
            // filter, below), `self.topk` is still `Some` so `cacheable` is false,
            // but `main_scan_topk` is `None` so the scan runs FULL. That full scan
            // then merely skips the cache — a missed optimization, never wrong. The
            // load-bearing invariant is one-directional: NO path that could return
            // a pruned subset (`self.topk.is_some()`) is ever cacheable, so a
            // pruned result can never poison the `(table, projection)` cache.
            let main_scan_topk =
                self.resolve_topk_directive(triples_map, &scan_filters, solutions.rows_distinct);
            let cacheable = scan_cache_enabled()
                && scan_filters.is_empty()
                && self.row_budget.is_none()
                && self.topk.is_none();
            let scan_order = self.main_scan_order(ctx);
            let stream: ColumnBatchStream = if !cacheable {
                table_provider
                    .scan_table_ordered(
                        &self.pattern.graph_source_id,
                        table_name,
                        &projection,
                        &scan_filters,
                        main_scan_topk.as_ref(),
                        as_of_t,
                        scan_order,
                        &scan_memory(ctx),
                    )
                    .await?
            } else if let Some(cached) = self.scan_cache.get(&cache_key) {
                replay_stream(Arc::clone(cached))
            } else {
                let fresh = table_provider
                    .scan_table_ordered(
                        &self.pattern.graph_source_id,
                        table_name,
                        &projection,
                        &scan_filters,
                        main_scan_topk.as_ref(),
                        as_of_t,
                        scan_order,
                        &scan_memory(ctx),
                    )
                    .await?;
                match collect_scan_capped(fresh, materialize_window_rows(), ctx).await? {
                    CollectedScan::Complete(batches) => {
                        let arc = Arc::new(batches);
                        self.scan_cache.insert(cache_key, Arc::clone(&arc));
                        replay_stream(arc)
                    }
                    CollectedScan::Overflow(prefix, remainder) => {
                        self.key_push_seen
                            .insert(cache_key.clone(), KeyPushSeen::Large);
                        Box::pin(futures::stream::iter(prefix.into_iter().map(Ok)).chain(remainder))
                    }
                }
            };

            // Build parent lookup tables for RefObjectMap POMs that pass the
            // predicate filter. Parent (dimension) tables are small and consumed
            // whole into the lookup, so they are not streamed.
            let parent_memo = self.parent_memo;
            let mut parent_joins = ParentJoins::new();
            let mut ref_shortcuts: HashMap<LookupCacheKey, RefShortcut> = HashMap::new();
            // Trusted browse crawl (`trust_fk_refs`) over the injected TRUE-wildcard
            // scan (`?s ?p ?o`): render RefObjectMap objects by templating the
            // parent IRI from the child's own FK columns and SKIP the parent-table
            // scan. Gated on the exact true-wildcard shape (the `else => true`
            // branch of `filtered_poms` below) so a predicate-filtered ref (a WHERE
            // `?s <ref> ?o` join) or a star/predicate-list crawl keeps the scan +
            // dangling-FK semantics and its subject set — a ref used as a subject
            // filter must not be relaxed to a match.
            //
            // F-16/catch-#10+#11 carve-out: a FOLDED crawl wildcard (W4-1b — the
            // same true-wildcard shape plus same-subject const-object constraints)
            // keeps the shortcut ONLY when every folded constraint is a scalar: a
            // scalar constraint checks a scalar column and never touches a ref,
            // while an IRI constraint on a ref predicate would be satisfied by the
            // templated render of a DANGLING FK (the shortcut skips the parent
            // scan that would have dropped it) — an over-match. Non-scalar
            // constraints keep the shortcut off and take the sound parent-scan
            // path.
            // A view policy deciding by the classes a row derives reads them
            // from its `rdf:type` object maps, a reference's included, so those
            // maps' parents are resolved whatever the pattern reads; and a
            // reference's class is its parent's subject, never one rendered
            // from the child's key (a dangling key mints no class).
            let row_classes = self
                .policy_gate
                .as_ref()
                .is_some_and(|gate| gate.needs_row_classes(triples_map));
            let is_derived_type = |pom: &PredicateObjectMap| {
                pom.predicate_map.as_constant() == Some(fluree_vocab::rdf::TYPE)
                    && !matches!(pom.object_map, ObjectMap::Constant { .. })
            };
            let ref_template_shortcut = !row_classes
                && Self::ref_template_shortcut_enabled(ctx.trust_fk_refs, &self.pattern);
            // Scoped so `star_preds` (which borrows `self`) is released before the
            // parent-lookup loop mutates `self.parent_lookup_cache` (PR-4).
            let filtered_poms: Vec<_> = {
                let star_preds = self.pattern_predicates();
                triples_map
                    .predicate_object_maps
                    .iter()
                    .filter(|pom| {
                        if row_classes && is_derived_type(pom) {
                            true
                        } else if self.pattern.predicate_var.is_none() && self.has_star_members() {
                            pom.predicate_map
                                .as_constant()
                                .is_some_and(|p| star_preds.contains(&p))
                        } else if let Some(ref pred_filter) = self.pattern.predicate_filter {
                            pom.predicate_map.as_constant() == Some(pred_filter.as_str())
                        } else if self.pattern.object_var.is_none() {
                            // rdf:type / subject-only pattern: no POM is load-bearing
                            // (the parent scans it would trigger are pure dead work,
                            // as subject-only materialization never reads
                            // object/parent values). The all-POMs branch below is for
                            // a TRUE wildcard `?s ?p ?o`, where `?p`/`?o` range over
                            // every predicate.
                            false
                        } else {
                            true
                        }
                    })
                    .collect()
            };

            for pom in &filtered_poms {
                // Cancellation checkpoint before each FK-parent scan: a subject
                // with many RefObjectMap POMs scans one parent dimension per POM
                // here. (Known residual: `collect_stream` then drains one parent
                // fully before the next poll — acceptable, parents are small dims.)
                ctx.check_cancelled()?;
                if let ObjectMap::RefObjectMap(ref rom) = pom.object_map {
                    // MAJOR-1 (#1529 review): key the parent lookup through the SHARED
                    // `canonical_join` (parent columns ordered deterministically, child
                    // columns positionally aligned) so the index built here and the
                    // child-side probe in `materialize_pom_object` agree on column
                    // order. The old independent `parent_columns().sort()` matched the
                    // probe only when the child-declared order happened to agree with
                    // the parent-sorted order — a multi-column FK where they disagree
                    // transposed the probe key and silently dropped every edge.
                    let (parent_join_cols, child_join_cols) = canonical_join(rom)?;
                    let lookup_key: LookupCacheKey =
                        (rom.parent_triples_map.clone(), parent_join_cols.clone());

                    // A shortcut renders from the row's own columns, whichever
                    // RefObjectMap reads it.
                    if ref_shortcuts.contains_key(&lookup_key) {
                        continue;
                    }
                    // A parent already opened (by an earlier POM of this map, or
                    // another map of this scan) is shared, not re-read; this POM
                    // adds its own join columns, so a parent resolved by probes
                    // resolves the keys this POM's rows hold too (#2239).
                    if parents.contains_key(&lookup_key) {
                        add_parent_join(&mut parent_joins, lookup_key, child_join_cols);
                        continue;
                    }

                    // PR-4: reuse a parent lookup memoized in an earlier child batch
                    // (skips the parent-table re-scan — the q008 fix). The key
                    // `(parent_tm, join_cols)` fixes the projection and the lookup
                    // content at a stable `as_of_t`, so a prior batch's lookup is
                    // valid here. The ref-shortcut path below never populates the
                    // cache, and the shortcut-vs-scan choice is query-stable, so a
                    // cached scan-lookup is never mixed with a shortcut key.
                    if parent_memo {
                        if let Some(cached) = self.parent_lookup_cache.get(&lookup_key) {
                            parents.insert(
                                lookup_key.clone(),
                                ParentIndex::Complete(Arc::clone(cached)),
                            );
                            add_parent_join(&mut parent_joins, lookup_key, child_join_cols);
                            continue;
                        }
                    }

                    // PR-8b: reuse a parent lookup memoized by an EARLIER OPERATOR
                    // INSTANCE this query. An inner join with an interposed
                    // non-pushable FILTER + LIMIT rebuilds this R2RML operator per
                    // driving batch, resetting `self.parent_lookup_cache` above (the
                    // q031 seam); this query-scoped memo — keyed with
                    // `graph_source_id` + `as_of_t`, so a cross-operator/cross-source
                    // share can't alias — survives the rebuild. On a hit, seed the
                    // per-operator cache too so later batches of THIS instance take
                    // the fast local path.
                    if parent_memo {
                        let as_of_t = if ctx.explicit_dataset().is_some() {
                            None
                        } else {
                            Some(ctx.to_t)
                        };
                        let ctx_key: R2rmlParentMemoKey = (
                            self.pattern.graph_source_id.clone(),
                            rom.parent_triples_map.clone(),
                            parent_join_cols.clone(),
                            as_of_t,
                        );
                        let hit = ctx.r2rml_parent_memo.lock().unwrap().get(&ctx_key);
                        if let Some(cached) = hit {
                            self.parent_lookup_cache
                                .insert(lookup_key.clone(), Arc::clone(&cached));
                            parents.insert(lookup_key.clone(), ParentIndex::Complete(cached));
                            add_parent_join(&mut parent_joins, lookup_key, child_join_cols);
                            continue;
                        }
                    }

                    let parent_tm = match mapping.get(&rom.parent_triples_map) {
                        Some(tm) => tm,
                        None => {
                            if row_classes && is_derived_type(pom) {
                                return Err(unresolved_class_error(
                                    &self.pattern.graph_source_id,
                                    &triples_map.iri,
                                ));
                            }
                            tracing::warn!(
                                parent = %rom.parent_triples_map,
                                "Parent TriplesMap not found for RefObjectMap, skipping"
                            );
                            continue;
                        }
                    };

                    // Trusted browse crawl: if the parent subject is provably
                    // templatable from the child's FK columns, store a shortcut and
                    // skip the parent scan (the ref IRI is rendered from the child
                    // at materialize time; dangling-FK relaxed). Falls through to
                    // the scan when not provably safe (composite FK, non-template /
                    // column / constant / blank-node parent subject, non-FK
                    // template column) — the scan then stays authoritative.
                    if ref_template_shortcut {
                        if let Some(shortcut) = build_ref_shortcut(parent_tm, rom) {
                            ref_shortcuts.insert(lookup_key, shortcut);
                            continue;
                        }
                    }

                    let Some(source) = ParentSource::new(parent_tm, parent_join_cols) else {
                        if row_classes && is_derived_type(pom) {
                            return Err(unresolved_class_error(
                                &self.pattern.graph_source_id,
                                &triples_map.iri,
                            ));
                        }
                        tracing::warn!(
                            parent = %rom.parent_triples_map,
                            "Parent TriplesMap has no logical table, skipping"
                        );
                        continue;
                    };
                    // #2239: with key pushdown on, the parent is read by the keys
                    // each window of this scan needs (see `resolve_parent_keys`),
                    // not whole up front: a `LIMIT` or a key-filtered scan needs
                    // a handful of its rows. The keys an earlier child window
                    // resolved are kept: the index holds nothing of the map or
                    // the columns that read it, so it serves every one.
                    let index = if self.key_pushdown {
                        ParentIndex::Partial(
                            self.partial_parents
                                .remove(&lookup_key)
                                .unwrap_or_else(|| Box::new(PartialParentIndex::new(source))),
                        )
                    } else {
                        ParentIndex::Complete(
                            self.build_complete_parent(
                                ctx,
                                table_provider,
                                parent_tm,
                                &source,
                                &lookup_key,
                            )
                            .await?,
                        )
                    };
                    parents.insert(lookup_key.clone(), index);
                    add_parent_join(&mut parent_joins, lookup_key, child_join_cols);
                }
            }

            let join = self.build_join_plan(&join_vars, &child_schema, &child_batch, ctx)?;

            tms.push(TmStream {
                tm_iri: triples_map.iri.clone(),
                stream,
                exhausted: false,
                parent_joins,
                pending: VecDeque::new(),
                fan_out: 1,
                ref_shortcuts,
                join,
                dedupe: solutions.dedupe,
            });
        }

        // Under a LIMIT, cap the materialize window at the remaining budget so a
        // `LIMIT n` does not explode a full 512K-row window into bindings before
        // the first output row.
        // Cap the window to the remaining LIMIT budget. This holds for a
        // consumed filter too: the budget counts *matching* rows while a window
        // materializes unfiltered rows, but the `next_batch` loop re-checks the
        // post-filter `emitted` and keeps pulling more windows until the budget
        // is met, so a bounded window can never under-return — it only avoids
        // materializing a full window before the filter runs.
        let window_rows = match self.row_budget {
            Some(b) => materialize_window_rows().min(b.saturating_sub(self.emitted).max(1)),
            None => materialize_window_rows(),
        };

        Ok(Some(ScanProgress {
            child_batch,
            child_schema,
            parents,
            tms,
            tm_idx: 0,
            window_rows,
            seen,
            join_filter,
            filtered: 0,
            emitting: None,
        }))
    }

    /// Decide, for each of a pass's maps, whether its solutions must be checked
    /// against the pass's set of emitted solutions, and whether its rows are
    /// its solutions ([`MapSolutions`]).
    ///
    /// The graph holds each triple once, while a table can hold rows minting
    /// the same one. A map's own rows never repeat a solution of this pattern
    /// when no two of its rows mint the same subject
    /// ([`TableKeyEvidence::subject_unique`]) and one row never yields a
    /// solution twice ([`emits_distinct_for`]). Two maps in the pass can yield
    /// the same solution unless their subjects are provably disjoint
    /// ([`TriplesMap::subjects_provably_disjoint`]), so a map overlapping
    /// another is checked too, and so is that other one, which may see the
    /// shared solution first. A map proven on both counts is not checked, so
    /// its rows cost exactly what they did before.
    ///
    /// With fast paths disabled every map is checked: the differential oracle
    /// then never relies on a key.
    ///
    /// Also returns, when some map is checked, the prefix every subject a
    /// checked map mints starts with (the longest common constant prefix of
    /// their subject templates), which the set leaves out of what it remembers.
    async fn dedupe_plan(
        &mut self,
        ctx: &ExecutionContext<'_>,
        provider: &dyn super::R2rmlTableProvider,
        maps: &[&TriplesMap],
    ) -> Result<(Vec<MapSolutions>, Option<String>)> {
        use crate::fast_path_outcome::{stamp_fast_path, FastPathFallback, FastPathOutcome};
        let fast_paths = !crate::execute::operator_tree::fast_paths_disabled();
        let mapping = self
            .mapping
            .as_ref()
            .ok_or_else(|| QueryError::Internal("R2RML mapping not loaded".to_string()))?
            .clone();
        let as_of_t = if ctx.explicit_dataset().is_some() {
            None
        } else {
            Some(ctx.to_t)
        };
        let mut plan: Vec<MapSolutions> = Vec::with_capacity(maps.len());
        for (i, tm) in maps.iter().enumerate() {
            // Fetched for every map, whatever the pattern or the switch: the
            // source checks the mapping's declared keys against the table
            // there, and a query over a table whose declared key it cannot
            // hold is refused, not answered.
            let unique = self
                .key_evidence
                .subject_unique_fetching(
                    provider,
                    &mapping,
                    &self.pattern.graph_source_id,
                    as_of_t,
                    tm,
                )
                .await?;
            let overlaps = maps
                .iter()
                .enumerate()
                .any(|(j, other)| j != i && !tm.subjects_provably_disjoint(other));
            let rows_distinct = fast_paths && unique && emits_distinct_for(&self.pattern, tm);
            plan.push(MapSolutions {
                rows_distinct,
                dedupe: !rows_distinct || overlaps,
            });
        }
        let any = plan.iter().any(|m| m.dedupe);
        if !self.proven_stamped && !plan.is_empty() {
            self.proven_stamped = true;
            let outcome = if !fast_paths {
                FastPathOutcome::Fallback(FastPathFallback::KillSwitch)
            } else if any {
                FastPathOutcome::Fallback(FastPathFallback::GateDeclined)
            } else {
                FastPathOutcome::Proceed
            };
            stamp_fast_path(PROVEN_DISTINCT_SITE, outcome);
        }
        if !any {
            return Ok((plan, None));
        }
        let mut strip: Option<&str> = None;
        for (tm, m) in maps.iter().zip(plan.iter()) {
            if !m.dedupe {
                continue;
            }
            let sm = &tm.subject_map;
            let prefix = match (&sm.constant, &sm.column, sm.template.as_deref()) {
                (None, None, Some(t)) if sm.term_type == TermType::Iri => {
                    super::rewrite::constant_prefix(t)
                }
                _ => "",
            };
            strip = Some(match strip {
                None => prefix,
                Some(s) => {
                    let common = s
                        .char_indices()
                        .zip(prefix.chars())
                        .take_while(|((_, a), b)| a == b)
                        .last()
                        .map_or(0, |((i, c), _)| i + c.len_utf8());
                    &s[..common]
                }
            });
        }
        let strip = strip.unwrap_or("").to_string();
        Ok((plan, Some(strip)))
    }

    /// Read `source`'s parent whole into a [`CompleteParentLookup`], and keep
    /// it for later child batches and operators unless it exceeds one
    /// materialize window — a fact-as-parent (q015) is used here but NOT
    /// retained, falling through to a per-batch rebuild so the caches can't
    /// grow unbounded. The window is env-tunable
    /// (`FLUREE_R2RML_MATERIALIZE_WINDOW_ROWS`), so raising it also raises what
    /// each memo key may retain — intentional (both bound the same working-set
    /// notion), but a window bump knowingly buys a bigger cache.
    async fn build_complete_parent(
        &mut self,
        ctx: &ExecutionContext<'_>,
        provider: &dyn super::R2rmlTableProvider,
        parent_tm: &TriplesMap,
        source: &ParentSource,
        lookup_key: &LookupCacheKey,
    ) -> Result<Arc<CompleteParentLookup>> {
        let stream = scan_for_lookup(
            ctx,
            provider,
            &self.pattern.graph_source_id,
            &source.parent_table,
            &source.projection,
            &[],
            parent_as_of_t(ctx),
        )
        .await?;
        let lookup =
            Arc::new(build_parent_lookup(ctx, parent_tm, &source.parent_cols, stream).await?);
        if self.parent_memo && lookup.subjects() <= materialize_window_rows() {
            self.parent_lookup_cache
                .insert(lookup_key.clone(), Arc::clone(&lookup));
            // PR-8b: also publish to the query-scoped memo so a later operator
            // rebuild reuses it. Refused (silently falling through to a
            // per-batch rebuild) if it would push the memo past its total-rows
            // cap — bounding cross-parent accumulation the per-operator cache
            // never had.
            let ctx_key: R2rmlParentMemoKey = (
                self.pattern.graph_source_id.clone(),
                source.parent_tm_iri.clone(),
                source.parent_cols.clone(),
                parent_as_of_t(ctx),
            );
            ctx.r2rml_parent_memo.lock().unwrap().try_insert(
                ctx_key,
                &lookup,
                parent_memo_total_cap_rows(),
            );
        }
        Ok(lookup)
    }

    /// Resolve every join key `window`'s rows hold in each partial parent
    /// index (#2239), before the window materializes against them: through
    /// each parent `joins` names (the window's map's), by each of the columns
    /// it names. The keys not yet resolved are probed when there are few
    /// enough to push and a keyed read is worth it
    /// ([`PartialParentIndex::worth_probing`], counted for `map`, the
    /// window's); otherwise the parent is read whole once and the index
    /// becomes complete for every map, so a scan never reads a parent whole
    /// more than once.
    async fn resolve_parent_keys(
        &mut self,
        ctx: &ExecutionContext<'_>,
        parents: &mut HashMap<LookupCacheKey, ParentIndex>,
        map: &str,
        joins: &ParentJoins,
        window: &[ColumnBatch],
    ) -> Result<()> {
        let mapping = self
            .mapping
            .as_ref()
            .ok_or_else(|| QueryError::Internal("R2RML mapping not loaded".to_string()))?
            .clone();
        let provider = ctx.r2rml_table_provider.ok_or_else(|| {
            QueryError::InvalidQuery("R2RML table provider not configured".to_string())
        })?;
        for (lookup_key, child_joins) in joins {
            let Some(index) = parents.get_mut(lookup_key) else {
                continue;
            };
            let ParentIndex::Partial(partial) = index else {
                continue;
            };
            let parent_tm = mapping.get(&partial.source.parent_tm_iri).ok_or_else(|| {
                QueryError::Internal(format!(
                    "Parent TriplesMap '{}' missing from mapping mid-scan",
                    partial.source.parent_tm_iri
                ))
            })?;
            let mut probe = None;
            if let Some(keys) = partial.missing_keys(window, child_joins, super::in_pushdown_max())
            {
                if keys.is_empty() {
                    continue;
                }
                let filters = partial.key_filters(&keys);
                let counts = provider
                    .scan_file_counts(
                        &self.pattern.graph_source_id,
                        &partial.source.parent_table,
                        &filters,
                        parent_as_of_t(ctx),
                    )
                    .await?;
                if partial.worth_probing(map, counts) {
                    partial.spend(map, counts.map_or(0, |c| c.selected));
                    probe = Some((keys, filters));
                }
            }
            match probe {
                Some((keys, filters)) => {
                    partial
                        .probe(
                            ctx,
                            provider,
                            &self.pattern.graph_source_id,
                            parent_tm,
                            keys,
                            filters,
                        )
                        .await?;
                }
                None => {
                    tracing::debug!(
                        parent = %partial.source.parent_tm_iri,
                        map,
                        "R2RML parent: reading the parent whole"
                    );
                    let source = partial.source.clone();
                    // The whole read replaces what the probes built: free that
                    // first, and its charge, so the parent is never held (or
                    // charged) twice.
                    partial.forget(ctx);
                    let complete = self
                        .build_complete_parent(ctx, provider, parent_tm, &source, lookup_key)
                        .await?;
                    *index = ParentIndex::Complete(complete);
                }
            }
        }
        Ok(())
    }

    /// The `LIMIT` budget is met: no more rows, so the in-flight pass is
    /// dropped now rather than at `close()`: its deduplication set, any
    /// part-emitted window, and each map's file stream, whose reads still in
    /// flight would otherwise finish decoding and stay charged to the query.
    fn exhaust_on_budget(&mut self, ctx: &ExecutionContext<'_>) {
        self.state = OperatorState::Exhausted;
        if let Some(mut progress) = self.progress.take() {
            progress.release_seen(ctx);
        }
    }

    /// Keep a finished scan's probe-built parent indexes for the next child
    /// window's scan: one per key, whichever maps read it.
    fn retire_progress(&mut self, ctx: &ExecutionContext<'_>, mut progress: ScanProgress) {
        progress.release_seen(ctx);
        let collected = progress.join_filter.len();
        if collected > super::in_pushdown_max() && progress.filtered < collected / 2 {
            self.join_filter_pays = false;
        }
        for (key, index) in progress.parents {
            if let ParentIndex::Partial(partial) = index {
                self.partial_parents.insert(key, partial);
            }
        }
    }

    /// Advance the in-flight scan by one step. A window whose join is not yet
    /// all emitted ([`ScanProgress::emitting`]) emits its next rows into
    /// `columns`, up to one output batch; otherwise one bounded window of
    /// batches is pulled from the current TriplesMap's stream (so only
    /// O(window + in-flight files) is resident) and materialized in parallel,
    /// to emit from the next step. Returns `true` while rows remain, `false`
    /// once the scan for this child batch is fully consumed.
    async fn advance_one_window(
        &mut self,
        ctx: &ExecutionContext<'_>,
        progress: &mut ScanProgress,
        num_cols: usize,
        columns: &mut [Vec<Binding>],
    ) -> Result<bool> {
        if columns[0].len() >= ctx.batch_size {
            // The caller hands this batch on before anything more is emitted.
            return Ok(true);
        }
        if let Some(mut window) = progress.emitting.take() {
            let tm = &progress.tms[window.tm];
            let seen = if tm.dedupe {
                progress.seen.as_mut()
            } else {
                None
            };
            let through = emit_produced_window(
                &self.out_pos,
                &progress.child_schema,
                &progress.child_batch,
                &tm.join,
                &window.produced,
                &mut window.cursor,
                ctx.batch_size,
                columns,
                seen,
                ctx,
            )?;
            if !through {
                progress.emitting = Some(window);
            }
            // A window that is through drops here, returning its charge.
            return Ok(true);
        }

        let mapping = self
            .mapping
            .as_ref()
            .ok_or_else(|| QueryError::Internal("R2RML mapping not loaded".to_string()))?
            .clone();

        while progress.tm_idx < progress.tms.len() {
            let i = progress.tm_idx;
            if progress.tms[i].exhausted && progress.tms[i].pending.is_empty() {
                progress.tm_idx += 1;
                continue;
            }

            // Pull a window of batches from the stream: at least one, then up to
            // the row budget. The stream itself bounds in-flight file decodes.
            // `window_rows` bounds the rows a window PRODUCES; where a parent
            // fans out, each child row produces about `fan_out` of them.
            let child_rows = (progress.window_rows / progress.tms[i].fan_out).max(1);
            let mut window: Vec<ColumnBatch> = Vec::new();
            let mut rows = 0usize;
            while rows < child_rows {
                // Cancellation checkpoint at row-group granularity: stop before
                // pulling (and decoding) the next Parquet batch. This is the
                // load-bearing poll for a runaway streaming scan of a large fact
                // table — a pure relaxed-atomic flag read, unmeasurable here.
                ctx.check_cancelled()?;
                if let Some(batch) = progress.tms[i].pending.pop_front() {
                    rows += batch.num_rows;
                    window.push(batch);
                    continue;
                }
                if progress.tms[i].exhausted {
                    break;
                }
                match progress.tms[i].stream.next().await {
                    Some(batch) => {
                        let batch = batch?;
                        rows += batch.num_rows;
                        window.push(batch);
                    }
                    None => {
                        progress.tms[i].exhausted = true;
                        break;
                    }
                }
            }

            // #2239: a parent resolved by probes reads the keys of this window's
            // rows, so cut the window to its size: under a `LIMIT 5` it is five
            // rows, not the whole Parquet batch the first pull returned.
            let probing = progress.tms[i]
                .parent_joins
                .keys()
                .any(|key| matches!(progress.parents.get(key), Some(ParentIndex::Partial(_))));
            if probing && rows > child_rows {
                if let Some(last) = window.pop() {
                    let keep = last.num_rows - (rows - child_rows);
                    let head: Vec<usize> = (0..keep).collect();
                    let tail: Vec<usize> = (keep..last.num_rows).collect();
                    progress.tms[i]
                        .pending
                        .push_front(last.filter_by_indices(&tail));
                    if keep > 0 {
                        window.push(last.filter_by_indices(&head));
                    }
                }
            }
            if probing && !window.is_empty() {
                self.resolve_parent_keys(
                    ctx,
                    &mut progress.parents,
                    &progress.tms[i].tm_iri,
                    &progress.tms[i].parent_joins,
                    &window,
                )
                .await?;
            }

            if window.is_empty() {
                // Stream ended with nothing left for this TriplesMap.
                progress.tm_idx += 1;
                continue;
            }

            let triples_map = mapping.get(&progress.tms[i].tm_iri).ok_or_else(|| {
                QueryError::Internal(format!(
                    "TriplesMap '{}' missing from mapping mid-scan",
                    progress.tms[i].tm_iri
                ))
            })?;

            // #1583: where a parent key matches several subjects, a child row
            // produces one row per subject, so a window of `window_rows` child
            // rows could produce many times that. Cut the window by an upper
            // bound on what each row produces (the rest goes back to `pending`)
            // and charge that bound BEFORE materializing, so a window whose rows
            // the budget cannot hold (a single row's fan-out included) fails
            // typed without allocating them. A scan whose parents all map a key
            // to one subject skips this and stays as it was.
            let mut charge = ctx.memory_charge();
            let mut window_bound = None;
            if progress.tms[i]
                .parent_joins
                .keys()
                .any(|key| progress.parents.get(key).is_some_and(ParentIndex::fans_out))
            {
                use rayon::prelude::*;
                let tm = &progress.tms[i];
                let parents = &progress.parents;
                let bounds: Vec<Vec<usize>> = window
                    .par_iter()
                    .map(|batch| {
                        (0..batch.num_rows)
                            .map(|row| {
                                row_output_bound(
                                    &self.pattern,
                                    triples_map,
                                    batch,
                                    row,
                                    parents,
                                    &tm.ref_shortcuts,
                                )
                            })
                            .collect()
                    })
                    .collect();
                let bound = cut_window_by_output(
                    &mut window,
                    &bounds,
                    progress.window_rows,
                    &mut progress.tms[i].pending,
                );
                let kept_rows: usize = window.iter().map(|b| b.num_rows).sum();
                progress.tms[i].fan_out = bound.div_ceil(kept_rows.max(1)).max(1);
                if scan_mem_accounting_enabled() {
                    ctx.charge(
                        &mut charge,
                        bound
                            .saturating_mul(num_cols)
                            .saturating_mul(crate::context::BINDING_EST_BYTES),
                    )?;
                }
                window_bound = Some(bound);
            }

            let MaterializedRows {
                rows: produced,
                classes: row_classes,
                filtered,
            } = self.materialize_window(
                triples_map,
                &window,
                &progress.parents,
                &progress.tms[i].ref_shortcuts,
                &progress.join_filter,
                ctx,
            )?;
            progress.filtered += filtered;
            // View policy: drop rows whose read triples the identity cannot see.
            let produced = match self.policy_gate.as_mut() {
                Some(gate) => {
                    gate.filter_rows(ctx, &self.pattern, triples_map, produced, row_classes)
                        .await?
                }
                None => produced,
            };

            debug_assert!(
                window_bound.is_none_or(|bound| produced.len() <= bound),
                "a window produced more rows than its bound"
            );
            #[cfg(test)]
            {
                self.max_window_produced = self.max_window_produced.max(produced.len());
            }

            // F-AUD-3 site A1: account the materialized window against the query
            // memory budget so a wide non-aggregate crawl (the previously-blind scan
            // path) trips a typed `MemoryBudgetExceeded` instead of OOMing. Charge the
            // resident window and `checkpoint()` BEFORE doing more work, so an oversized
            // window (or this window on top of a retained A2 fact-parent build / an
            // upstream fold) aborts typed. The window is then RELEASED once its last
            // joined row is emitted (its charge drops with it) — it has a provable
            // drop point, so a streaming scan of N sequentially-freed windows
            // accounts only the resident one instead of their all-time sum. Without
            // the release, ~70 freed 512K-row windows of a long un-fused-COUNT scan
            // (q038) SUM past the budget and false-abort a query whose per-window
            // resident memory is bounded and fine.
            if window_bound.is_none() && scan_mem_accounting_enabled() {
                ctx.charge(
                    &mut charge,
                    produced
                        .len()
                        .saturating_mul(num_cols)
                        .saturating_mul(crate::context::BINDING_EST_BYTES),
                )?;
            }

            // The window's join is emitted by the resume path above, from the next
            // advance on, one output batch at a time: the window stays in
            // `progress.emitting`, with its charge, until its last row is out. One
            // window can join to far more rows than it holds (see `EmitWindow`), so
            // the output is never staged ahead of its consumer, and each batch of
            // it passes `next_batch`'s checkpoint. The A2 fact-parent build charge
            // is NOT released — that map genuinely persists.
            if !produced.is_empty() {
                progress.emitting = Some(EmitWindow {
                    tm: i,
                    produced,
                    cursor: JoinCursor::default(),
                    _charge: charge,
                });
            }
            // Geometric window growth. A budgeted (LIMIT) scan starts with a small
            // window (~the remaining budget) so a selective query does not explode
            // a full window into bindings before the first output row. But when the
            // produced rows feed an internal join that filters most of them out,
            // the output budget is never met, and a fixed tiny window would re-scan
            // the whole table in many small passes (slower than the un-budgeted
            // full-window path — fluree/db#1406 review). Growing the window each
            // pass ramps it up to the full materialize size after a handful of
            // low-yield passes, so the pathological case self-corrects while a
            // genuinely selective LIMIT still stops after its cheap first window.
            // The un-budgeted window already starts at the full size, so `.min`
            // makes this a no-op there.
            progress.window_rows = progress
                .window_rows
                .saturating_mul(4)
                .min(materialize_window_rows());
            // `window` is dropped here, freeing the batches before the next pull.
            return Ok(true);
        }
        Ok(false)
    }
}

/// The refusal for a map whose rows take a class from a reference the scan
/// cannot resolve, while a view policy decides by class: reading the rows as
/// classless would decide them on fewer classes than their subjects hold.
fn unresolved_class_error(graph_source_id: &str, triples_map: &str) -> QueryError {
    QueryError::InvalidQuery(format!(
        "Graph source '{graph_source_id}': triples map <{triples_map}> takes its rdf:type \
         from a reference whose parent cannot be read, so a class-targeted view policy \
         cannot be decided on its rows"
    ))
}

/// Whether the correlated inner-scan cache is enabled. Read once from
/// `FLUREE_R2RML_SCAN_CACHE` (family falsy spellings,
/// [`super::env_switch_enabled`]); disabling restores the per-child-batch
/// re-scan behavior.
fn scan_cache_enabled() -> bool {
    static ENABLED: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *ENABLED.get_or_init(|| super::env_switch_enabled("FLUREE_R2RML_SCAN_CACHE"))
}

/// Whether PR-4 cross-batch parent-lookup memoization is enabled. Read once from
/// `FLUREE_R2RML_PARENT_MEMO` (family falsy spellings,
/// [`super::env_switch_enabled`]). Off ⇒ today's per-child-batch parent-lookup
/// rebuild.
fn parent_memo_enabled() -> bool {
    static ENABLED: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *ENABLED.get_or_init(|| super::env_switch_enabled("FLUREE_R2RML_PARENT_MEMO"))
}

/// Outcome of trying to fully collect an inner scan for caching.
enum CollectedScan {
    /// The whole inner fit within the cap — safe to cache and replay.
    Complete(Vec<ColumnBatch>),
    /// The inner exceeded the cap — too large to cache. The prefix already
    /// pulled plus the still-open remainder serve this one batch.
    Overflow(Vec<ColumnBatch>, ColumnBatchStream),
}

/// Collect `stream` until it ends (→ `Complete`, cacheable) or its row count
/// reaches `cap` with more remaining (→ `Overflow`, too large to cache). The cap
/// equals one materialize window, so a cached inner never exceeds the resident
/// footprint a single scan window already materializes.
async fn collect_scan_capped(
    mut stream: ColumnBatchStream,
    cap: usize,
    ctx: &ExecutionContext<'_>,
) -> Result<CollectedScan> {
    let mut collected = Vec::new();
    let mut rows = 0usize;
    while rows < cap {
        // T3.1a: cancellation checkpoint before decoding the next cached-inner
        // batch (bounded by the materialize window, but still a large drain).
        ctx.check_cancelled()?;
        match stream.next().await {
            Some(batch) => {
                let batch = batch?;
                rows += batch.num_rows;
                collected.push(batch);
            }
            None => return Ok(CollectedScan::Complete(collected)),
        }
    }
    Ok(CollectedScan::Overflow(collected, stream))
}

/// A [`ColumnBatchStream`] that replays cached batches. `ColumnBatch` clones are
/// cheap (its columns are `Arc`-backed), so replay does not re-copy the data.
fn replay_stream(batches: Arc<Vec<ColumnBatch>>) -> ColumnBatchStream {
    Box::pin(futures::stream::iter(
        (0..batches.len()).map(move |i| Ok(batches[i].clone())),
    ))
}

/// Emit one combined output row: the child row's bindings overlaid with a
/// produced assignment, into `columns`.
///
/// Writes straight into the columnar buffers instead of allocating a per-row
/// `Vec<Binding>` — that per-row allocation was the single largest
/// heap-allocation site for analytical R2RML scans.
fn emit_combined_row(
    out_pos: &HashMap<VarId, usize>,
    child_schema: &[VarId],
    child_batch: &Batch,
    child_row_idx: usize,
    prod: &[(VarId, Binding)],
    columns: &mut [Vec<Binding>],
) {
    // Push an `Unbound` placeholder to every column, then overwrite the
    // bound positions in place — no per-row temporary vector.
    for col in columns.iter_mut() {
        col.push(Binding::Unbound);
    }
    for (col_idx, &var) in child_schema.iter().enumerate() {
        let out_idx = *out_pos.get(&var).unwrap();
        *columns[out_idx].last_mut().unwrap() =
            child_batch.column_by_idx(col_idx).unwrap()[child_row_idx].clone();
    }
    for (var, binding) in prod {
        *columns[*out_pos.get(var).unwrap()].last_mut().unwrap() = binding.clone();
    }
}

/// Whether a child row's partial join key (`None` where its join var is
/// unbound) agrees with a produced row's complete key.
fn partial_key_agrees(partial: &[Option<GroupKeyOwned>], key: &[GroupKeyOwned]) -> bool {
    partial
        .iter()
        .zip(key.iter())
        .all(|(c, p)| c.as_ref().is_none_or(|c| c == p))
}

/// Combine a window of produced rows with the buffered child rows per the join
/// plan, emitting into `columns` from where `cursor` stopped until `columns`
/// holds `batch_size` rows. Returns whether the window is through; if not,
/// `cursor` records where to resume (see [`EmitWindow`]). The produced side is
/// the streamed (large) side; the child index was built once in
/// `build_progress`.
///
/// A produced row is checked against `seen` once, when it starts; a row
/// resumed partway through its matches was admitted then.
#[allow(clippy::too_many_arguments)]
fn emit_produced_window(
    out_pos: &HashMap<VarId, usize>,
    child_schema: &[VarId],
    child_batch: &Batch,
    join: &JoinPlan,
    produced: &[Vec<(VarId, Binding)>],
    cursor: &mut JoinCursor,
    batch_size: usize,
    columns: &mut [Vec<Binding>],
    mut seen: Option<&mut SeenSolutions>,
    ctx: &ExecutionContext<'_>,
) -> Result<bool> {
    // Emit one row, or report the output batch full.
    let mut emit = |child_row_idx: usize, prod: &[(VarId, Binding)]| -> Result<bool> {
        if columns[0].len() >= batch_size {
            return Ok(false);
        }
        ctx.tracker.consume_fuel(1)?;
        emit_combined_row(
            out_pos,
            child_schema,
            child_batch,
            child_row_idx,
            prod,
            columns,
        );
        Ok(true)
    };
    let mut next = cursor.next;
    let mut resume = cursor.row.take();

    match join {
        JoinPlan::Cross => loop {
            // No shared vars: every produced row pairs with every child row
            // (child is usually the single seed row).
            let (p, mut done) = match resume.take() {
                Some(row) => (row.prod, row.done),
                None => {
                    let Some(prod) = produced.get(next) else {
                        break;
                    };
                    let p = next;
                    next += 1;
                    // A solution is remembered only once it reaches the output,
                    // so the set holds what the join keeps, not the whole table.
                    if let Some(seen) = seen.as_deref_mut() {
                        if child_batch.is_empty() || !seen.first_sight(prod, ctx)? {
                            continue;
                        }
                    }
                    (p, 0)
                }
            };
            let prod = &produced[p];
            while done < child_batch.len() {
                if !emit(done, prod)? {
                    cursor.next = next;
                    cursor.row = Some(RowCursor {
                        prod: p,
                        key: Vec::new(),
                        done,
                    });
                    return Ok(false);
                }
                done += 1;
            }
        },
        JoinPlan::Hash {
            join_vars,
            full_index,
            partial_rows,
        } => {
            let dicts = crate::object_binding::TermDicts::of(ctx);
            let gv = ctx.term_view();
            let gv = gv.as_ref();
            loop {
                let (p, key, mut done) = match resume.take() {
                    Some(row) => (row.prod, row.key, row.done),
                    None => {
                        let Some(prod) = produced.get(next) else {
                            break;
                        };
                        let p = next;
                        next += 1;
                        // A produced row always binds every pattern var, so its
                        // join key is complete.
                        let pkey: Vec<GroupKeyOwned> = join_vars
                            .iter()
                            .filter_map(|jv| {
                                prod.iter()
                                    .find(|(v, _)| v == jv)
                                    .map(|(_, b)| binding_to_group_key_normalized(b, dicts, gv))
                            })
                            .try_collect_vec()?;
                        if pkey.len() != join_vars.len() {
                            continue;
                        }
                        if let Some(seen) = seen.as_deref_mut() {
                            let joins = full_index.get(&pkey).is_some_and(|rows| !rows.is_empty())
                                || partial_rows
                                    .iter()
                                    .any(|(_, partial)| partial_key_agrees(partial, &pkey));
                            if !joins || !seen.first_sight(prod, ctx)? {
                                continue;
                            }
                        }
                        (p, pkey, 0)
                    }
                };
                let prod = &produced[p];
                // Fully-bound child rows: exact hash probe.
                let full: &[usize] = full_index.get(&key).map_or(&[], Vec::as_slice);
                while let Some(&child_row_idx) = full.get(done) {
                    if !emit(child_row_idx, prod)? {
                        cursor.next = next;
                        cursor.row = Some(RowCursor { prod: p, key, done });
                        return Ok(false);
                    }
                    done += 1;
                }
                // Child rows with an unbound (wildcard) join var: match those
                // that agree on every bound position.
                while let Some((child_row_idx, partial)) = partial_rows.get(done - full.len()) {
                    if partial_key_agrees(partial, &key) && !emit(*child_row_idx, prod)? {
                        cursor.next = next;
                        cursor.row = Some(RowCursor { prod: p, key, done });
                        return Ok(false);
                    }
                    done += 1;
                }
            }
        }
    }
    cursor.next = next;
    Ok(true)
}

/// The IRI a produced blank node `id` is bound as, `_:{id}`. The one spelling:
/// [`LiteralEncoder::encode`] binds a blank node by it, and [`JoinFilter`] looks
/// a produced blank node up among a child window's bindings by it, so the two
/// cannot drift (a filter that spelled it differently would drop every
/// blank-node row).
fn blank_node_iri(id: &str) -> String {
    format!("_:{id}")
}

/// Datatype Sids resolved once per scan instead of per literal cell — the
/// per-cell `encode_iri` was a large share of materialization cost. Shared with
/// the fused-aggregate operator so its filter/expression eval-var bindings are
/// encoded identically to the normal materialization path.
pub(crate) struct LiteralEncoder {
    dt_sids: HashMap<String, fluree_db_core::Sid>,
    xsd_string: fluree_db_core::Sid,
}

impl LiteralEncoder {
    pub(crate) fn build(
        triples_map: &TriplesMap,
        snapshot: &fluree_db_core::LedgerSnapshot,
    ) -> Self {
        let fallback = fluree_db_core::Sid::new(2, "string");
        let mut dt_sids: HashMap<String, fluree_db_core::Sid> = HashMap::new();
        for pom in &triples_map.predicate_object_maps {
            if let Some(dt) = object_map_datatype(&pom.object_map) {
                dt_sids
                    .entry(dt.to_string())
                    .or_insert_with(|| snapshot.encode_iri(dt).unwrap_or_else(|| fallback.clone()));
            }
        }
        let xsd_string = snapshot.encode_iri(xsd::STRING).unwrap_or(fallback);
        Self {
            dt_sids,
            xsd_string,
        }
    }

    /// Convert an RdfTerm to a Binding without touching the snapshot (datatype
    /// Sids are pre-resolved). IRIs are kept as raw strings — graph source IRIs
    /// are independent of any Fluree namespace table.
    pub(crate) fn encode(&self, term: &RdfTerm) -> Binding {
        use fluree_db_core::FlakeValue;
        use fluree_vocab::UnresolvedDatatypeConstraint as Udc;
        match term {
            RdfTerm::Iri(iri) => Binding::iri(iri.as_str()),
            RdfTerm::BlankNode(id) => Binding::iri(blank_node_iri(id)),
            RdfTerm::Literal { value, dtc } => match dtc {
                Some(Udc::LangTag(lang)) => {
                    Binding::lit_lang(FlakeValue::String(value.clone()), lang.as_ref())
                }
                Some(Udc::Explicit(dt_iri)) => {
                    let dt_sid = self
                        .dt_sids
                        .get(dt_iri.as_ref())
                        .cloned()
                        .unwrap_or_else(|| self.xsd_string.clone());
                    // Coerce numeric, temporal and boolean XSD literals from
                    // string to the typed FlakeValue: arithmetic reads the
                    // value, and `=` does not match a string-backed literal
                    // against a dateTime or a boolean (ordering coerces,
                    // equality does not). Other datatypes keep their string form.
                    let val = table_number(value, dt_iri.as_ref()).unwrap_or_else(|| {
                        match fluree_db_core::coerce_value(
                            FlakeValue::String(value.clone()),
                            dt_iri.as_ref(),
                        ) {
                            Ok(
                                c @ (FlakeValue::Long(_)
                                | FlakeValue::Double(_)
                                | FlakeValue::BigInt(_)
                                | FlakeValue::Decimal(_)
                                | FlakeValue::DateTime(_)
                                | FlakeValue::Date(_)
                                | FlakeValue::Time(_)
                                | FlakeValue::Boolean(_)),
                            ) => c,
                            _ => FlakeValue::String(value.clone()),
                        }
                    });
                    Binding::lit(val, dt_sid)
                }
                _ => Binding::lit(FlakeValue::String(value.clone()), self.xsd_string.clone()),
            },
        }
    }
}

/// A decimal or double cell as the table holds it: a decimal at its column's
/// scale, and `-0.0` kept. A ledger stores both normalized, but a database's
/// `SUM` or `MIN` returns the table's form, so the scan lane must read that
/// form too for the two lanes to build the same terms. An `xsd:float` cell is
/// read at single precision and held as a ledger holds a float, so a cell
/// with more digits than a float keeps (a double column mapped as
/// `xsd:float`) prints and joins as the float it names.
fn table_number(text: &str, datatype: &str) -> Option<fluree_db_core::FlakeValue> {
    use fluree_db_core::FlakeValue;
    match datatype {
        xsd::DECIMAL => text
            .parse::<bigdecimal::BigDecimal>()
            .ok()
            .map(|d| FlakeValue::Decimal(Box::new(d))),
        xsd::DOUBLE => fluree_graph_ir::parse_xsd_double(text).map(FlakeValue::Double),
        xsd::FLOAT => fluree_graph_ir::parse_xsd_float(text)
            .map(|f| FlakeValue::Double(fluree_graph_ir::float_as_stored_double(f))),
        _ => None,
    }
}

/// The [`TermOrder`](crate::r2rml::TermOrder) a FILTER literal's own kind
/// compares in; `None` for a value that is not a scalar literal.
fn literal_order(value: &crate::r2rml::ScanValue) -> Option<crate::r2rml::TermOrder> {
    use crate::r2rml::{ScanValue, TermOrder};
    match value {
        ScanValue::Str(_) => Some(TermOrder::Lexical),
        ScanValue::Int(_) | ScanValue::Double(_) | ScanValue::Decimal { .. } => {
            Some(TermOrder::Numeric)
        }
        ScanValue::Date(_) => Some(TermOrder::Date),
        ScanValue::Timestamp { .. } => Some(TermOrder::Instant),
        ScanValue::Bool(_) => Some(TermOrder::Boolean),
        ScanValue::TemplateKey(_) | ScanValue::Set(_) => None,
    }
}

/// The order the engine sorts a plain `rr:column` object map's terms in, from
/// its term type and datatype; `None` for another kind of map or a datatype
/// with no order a column's bounds could match.
pub(crate) fn term_order(om: &ObjectMap) -> Option<crate::r2rml::TermOrder> {
    use crate::r2rml::TermOrder;
    let ObjectMap::Column {
        datatype,
        language,
        term_type,
        ..
    } = om
    else {
        return None;
    };
    if *term_type != TermType::Literal || language.is_some() {
        return Some(TermOrder::Lexical);
    }
    match datatype.as_deref() {
        None | Some(xsd::STRING) => Some(TermOrder::Lexical),
        Some(dt) if is_xsd_integer_datatype(dt) => Some(TermOrder::Numeric),
        Some(
            xsd::NON_POSITIVE_INTEGER
            | xsd::NEGATIVE_INTEGER
            | xsd::DECIMAL
            | xsd::DOUBLE
            | xsd::FLOAT,
        ) => Some(TermOrder::Numeric),
        Some(xsd::DATE) => Some(TermOrder::Date),
        Some(xsd::DATE_TIME) => Some(TermOrder::Instant),
        Some(xsd::BOOLEAN) => Some(TermOrder::Boolean),
        Some(_) => None,
    }
}

/// The backing column of an object map whose materialized literal value is the
/// raw column value *verbatim*, so a column-level scan filter comparing that
/// value cannot drop a row the operator would keep. Only plain `rr:column`
/// qualifies: `Template` transforms the value (`"PREFIX-{code}"` ≠ `code`),
/// `Constant` ignores the row, and `RefObjectMap` is an IRI join. Pushing a
/// filter for those compares the raw column against a transformed constant and
/// silently prunes matching rows, violating the pushdown-is-only-an-optimization
/// invariant.
fn value_pushdown_column(om: &ObjectMap) -> Option<&str> {
    match om {
        ObjectMap::Column { column, .. } => Some(column.as_str()),
        _ => None,
    }
}

/// Whether a pattern carries a RESIDUAL filter — one the operator enforces per
/// row AFTER the scan emits (a folded `consumed_filter`, a constant object or
/// subject, or a same-subject star existence constraint). The scan-side top-k
/// heap is fed the scan's EMITTED rows; a residual filter means those include
/// rows that don't survive to the result, so the k-th bound would ride too high
/// and prune files whose qualifying rows belong in the true top-k. When true, the
/// top-k pushdown MUST be declined (→ full sort).
fn topk_residual_filter_present(pattern: &R2rmlPattern) -> bool {
    pattern.consumed_filter.is_some()
        || pattern.object_constant.is_some()
        || pattern.subject_constant.is_some()
        || !pattern.star_constraints.is_empty()
}

/// Whether a row a scan EMITS may fail to reach this operator's output, which
/// makes the scan-side top-k unsound: its heap is fed the emitted rows, so a
/// row dropped later can hold the k-th bound above the true top-k and prune
/// files holding the rows that belong there.
///
/// Three ways a row is dropped after the scan:
/// - a residual filter the operator enforces per row
///   ([`topk_residual_filter_present`]);
/// - the join with the child, when the child binds a variable this scan
///   produces: a produced row that matches no child row is dropped. A
///   `VALUES` block, an earlier pattern, or the seed of a sub-select or GRAPH
///   scope arrives as the child. That is known when the plan is built, so
///   `set_topk` records no directive for such a scan (it then stays eligible
///   for the scan cache); with no shared variable the join is a cross product
///   and drops nothing;
/// - any pushed scan filter. Each restates a condition enforced elsewhere
///   ([`pattern_scan_filters`]), and the provider may apply it exactly,
///   partly, or not at all: the Parquet reader skips a comparison on an
///   unprojected column or one whose literal does not compare exactly with
///   the column, row filtering can be switched off
///   (`FLUREE_ICEBERG_PREDICATE_PUSHDOWN`), and other providers apply only
///   what they can state exactly. No provider promises the emitted rows are
///   exactly the filtered rows, so a pushed filter counts as residual here.
///   This arm is defence in depth: no plan reaches it today. Every source of
///   a scan filter is a condition the first two arms already decline on or
///   that keeps the directive from being recorded: a FILTER comparison or a
///   single-variable `VALUES` set pushed to the scan stays in the plan as a
///   `FilterOperator` or a join, neither of which passes a top-k down (a
///   FILTER the scan consumed is a residual filter); a constant object, star
///   constraint or constant subject is a residual filter; and the subject keys
///   a child window binds come from a child that binds a produced variable.
///
/// Two more are handled elsewhere: a row whose subject or star member is
/// NULL mints no solution (the directive names those columns,
/// [`topk_required_columns`], and the heap skips such a row); and where a
/// map's rows can repeat a solution, which deduplication emits once while the
/// heap counts every row, the scan declines ([`MapSolutions::rows_distinct`]).
fn topk_feed_may_drop_rows(
    pattern: &R2rmlPattern,
    scan_filters: &[crate::r2rml::ScanFilter],
) -> bool {
    topk_residual_filter_present(pattern) || !scan_filters.is_empty()
}

/// The columns a row of `triples_map` must hold non-null to yield a solution
/// of `pattern`, for [`crate::r2rml::ScanTopK::required_columns`]; `None` when
/// no set of columns says so.
///
/// A row yields a solution when it mints a subject and, for a same-subject
/// star, a value for every member. A subject is minted from non-null columns
/// (every placeholder of a template, or its one column; a constant needs
/// none). A member yields a value when its one object map does: a column or a
/// template from non-null columns, a constant always. A member with several
/// object maps yields one when any of them does, which no single set of
/// columns states, and a reference yields one only when its key matches a
/// parent row, which no column of this table states: both are `None`.
fn topk_required_columns(pattern: &R2rmlPattern, triples_map: &TriplesMap) -> Option<Vec<String>> {
    let mut columns: Vec<String> = Vec::new();
    let sm = &triples_map.subject_map;
    if sm.constant.is_none() {
        if let Some(column) = &sm.column {
            columns.push(column.clone());
        } else if let Some(template) = &sm.template {
            columns.extend(extract_template_columns(template));
        }
    }
    let members = pattern
        .predicate_filter
        .iter()
        .filter(|_| pattern.object_var.is_some())
        .map(String::as_str)
        .chain(pattern.star_bindings.iter().map(|(p, _)| p.as_str()));
    for pred in members {
        let pom = triples_map.sole_predicate_object_map(pred)?;
        match &pom.object_map {
            ObjectMap::Column { column, .. } => columns.push(column.clone()),
            ObjectMap::Template { template, .. } => {
                columns.extend(extract_template_columns(template));
            }
            ObjectMap::Constant { .. } => {}
            ObjectMap::RefObjectMap(_) => return None,
        }
    }
    columns.sort();
    columns.dedup();
    Some(columns)
}

/// Datatype IRI declared by an ObjectMap, if any (column/template/constant).
fn object_map_datatype(om: &ObjectMap) -> Option<&str> {
    use fluree_db_r2rml::mapping::ConstantValue;
    match om {
        ObjectMap::Column { datatype, .. } | ObjectMap::Template { datatype, .. } => {
            datatype.as_deref()
        }
        ObjectMap::Constant {
            value: ConstantValue::Literal { datatype, .. },
        } => datatype.as_deref(),
        _ => None,
    }
}

/// The xsd integer-family datatypes: types whose canonical lexical form of an
/// integer value carries no decimal point, so a decimal-free integer string is the
/// column's exact rendering. Only these admit the string→`Int` scan-filter coercion
/// (`coerce_scalar_for_pushdown`); `xsd:decimal`/`double` render with a fractional
/// part, so their lexical↔numeric relationship is scale-dependent and not coerced.
fn is_xsd_integer_datatype(iri: &str) -> bool {
    use fluree_vocab::xsd;
    matches!(
        iri,
        xsd::INTEGER
            | xsd::LONG
            | xsd::INT
            | xsd::SHORT
            | xsd::BYTE
            | xsd::UNSIGNED_LONG
            | xsd::UNSIGNED_INT
            | xsd::UNSIGNED_SHORT
            | xsd::UNSIGNED_BYTE
            | xsd::NON_NEGATIVE_INTEGER
            | xsd::POSITIVE_INTEGER
    )
}

/// Coerce a scalar constant to the [`ScanValue`] that soundly prunes `om`'s column,
/// or `None` to DECLINE the push (leaving the operator's residual check the sole
/// authority — a declined push is never wrong, only unpruned).
///
/// SOUNDNESS (the W4-1 hard requirement): the residual
/// [`rdf_term_eq_object_constant`] compares a `Scalar(Str)` constant LEXICALLY
/// against the column's materialized rendering, so a pushed file-prune filter is
/// admissible only when its match-set PROVABLY covers that residual match-set. The
/// one coercion performed — a string literal against a declared xsd-integer column —
/// fires ONLY when the string round-trips canonically (`n.to_string() == s`): then
/// lexical-eq ⟺ integer-eq and an `Int(n)` equality prunes exactly the residual's
/// rows. Non-canonical forms (`"01"`, `"1.0"`, a non-numeric string) are ambiguous
/// and DECLINED. A value already carrying a pushable, residual-matched type
/// (`Int`/`Bool`/`Date`) pushes as-is; a string against any non-integer column
/// pushes as-is too — the provider applies a string only to a string column, or
/// by equality to a cell that renders as exactly that string.
pub(crate) fn coerce_scalar_for_pushdown(
    value: &crate::r2rml::ScanValue,
    om: &ObjectMap,
) -> Option<crate::r2rml::ScanValue> {
    use crate::r2rml::ScanValue;
    match value {
        ScanValue::Str(s) => {
            if object_map_datatype(om).is_some_and(is_xsd_integer_datatype) {
                match s.parse::<i64>() {
                    // Canonical round-trip ⇒ lexical-eq ⟺ integer-eq; otherwise the
                    // coercion is ambiguous and could over-prune vs the residual.
                    Ok(n) if n.to_string() == *s => Some(ScanValue::Int(n)),
                    _ => None,
                }
            } else {
                Some(ScanValue::Str(s.clone()))
            }
        }
        // Already a pushable, type-matched value; the residual uses the same
        // semantics for these variants.
        ScanValue::Int(_) | ScanValue::Bool(_) | ScanValue::Date(_) => Some(value.clone()),
        // Double/Decimal/TemplateKey/Timestamp never wrap a Scalar object constant
        // (a numeric/temporal object routes elsewhere, operator-enforced only), so
        // these are unreachable here; push as-is defensively — never wrong.
        ScanValue::Double(_)
        | ScanValue::Decimal { .. }
        | ScanValue::TemplateKey(_)
        | ScanValue::Timestamp { .. } => Some(value.clone()),
        // A `Set` only ever arrives via the FILTER-IN / VALUES set-pushdown path,
        // never wrapped in a `Scalar` object constant — decline to coerce it.
        ScanValue::Set(_) => None,
    }
}

/// A plain string ordered against `om`'s `xsd:date` or `xsd:dateTime` terms, as
/// the typed literal it compares as, or `None` to push the value unchanged.
///
/// The engine orders a plain string against a temporal term by parsing it as
/// that term's type (`cmp_with_lexical`), so `?d > "2024-01-01"` over an
/// `xsd:date` map compares dates. Parsing with that parser, then converting the
/// result as a typed FILTER literal is converted (`to_scan_value`), gives the
/// provider the value the engine compares; the typed gates (a date only
/// against a date column, a dateTime only in its column's frame) decide
/// whether it pushes. A string
/// that does not parse stays a string: the engine finds it incomparable and
/// keeps no row. Only the ordering operators coerce; a plain string never
/// equals a temporal (eq-dateTime), so `=` keeps no row and `!=` every row,
/// and `IN` is a set of equalities.
fn temporal_range_literal(
    value: &crate::r2rml::ScanValue,
    op: crate::r2rml::ScanCmpOp,
    om: &ObjectMap,
) -> Option<crate::r2rml::ScanValue> {
    use crate::r2rml::{ScanCmpOp, ScanValue, TermOrder};
    use fluree_db_core::FlakeValue;
    let ScanValue::Str(s) = value else {
        return None;
    };
    if !matches!(
        op,
        ScanCmpOp::Lt | ScanCmpOp::LtEq | ScanCmpOp::Gt | ScanCmpOp::GtEq
    ) {
        return None;
    }
    let typed = match term_order(om)? {
        TermOrder::Date => FlakeValue::Date(Box::new(fluree_db_core::Date::parse(s).ok()?)),
        TermOrder::Instant => {
            FlakeValue::DateTime(Box::new(fluree_db_core::DateTime::parse(s).ok()?))
        }
        _ => return None,
    };
    super::rewrite::to_scan_value(&typed)
}

/// The scan filter a FILTER comparison on one of `pattern`'s variables
/// pushes to a scan of `triples_map`'s table, or `None` where the variable is
/// not the verbatim value of one column.
pub(crate) fn comparison_scan_filter(
    pattern: &R2rmlPattern,
    triples_map: &TriplesMap,
    pd: &crate::ir::adapters::ScanPushdown,
) -> Option<crate::r2rml::ScanFilter> {
    let pred_iri = if Some(pd.var) == pattern.object_var {
        pattern.predicate_filter.as_deref()
    } else {
        pattern
            .star_bindings
            .iter()
            .find(|(_, v)| *v == pd.var)
            .map(|(p, _)| p.as_str())
    };
    let pred_iri = pred_iri?;

    // The predicate's values come from EVERY matching object map, so a
    // file-level prune is only sound when the predicate maps to exactly
    // one scalar object map backed by exactly one column. Otherwise a row
    // could match via a column we didn't prune on — skip the pushdown and
    // let the in-engine FILTER handle it.
    let pom = triples_map.sole_predicate_object_map(pred_iri)?;
    let col = value_pushdown_column(&pom.object_map)?;
    // Defensive, unreachable today: `rewrite::cmp_op` pushes no `!=`. A term
    // never equals a literal of another kind (equality does not coerce: an
    // un-annotated column's "10" is not 10, an `xsd:integer` term is not
    // "10"), so `!=` holds on every row, and the physical comparison
    // (`i32 != 10`, or `text != '10'` under an `xsd:integer` map) would
    // prune rows the FILTER keeps.
    if pd.op == crate::r2rml::ScanCmpOp::NotEq
        && literal_order(&pd.value) != term_order(&pom.object_map)
    {
        return None;
    }
    Some(crate::r2rml::ScanFilter {
        column: col.to_string(),
        op: pd.op,
        value: temporal_range_literal(&pd.value, pd.op, &pom.object_map)
            .unwrap_or_else(|| pd.value.clone()),
        datatype: object_map_datatype(&pom.object_map).map(str::to_string),
    })
}

/// The scan filters `pattern` pushes to a scan of `triples_map`'s table: its
/// FILTER comparisons, scalar constant objects, and the template keys of a
/// constant IRI object and of a bound subject. Every one restates a condition
/// the pattern's consumer enforces, so a provider may apply them exactly,
/// partly, or not at all.
pub(crate) fn pattern_scan_filters(
    pattern: &R2rmlPattern,
    triples_map: &TriplesMap,
) -> Vec<crate::r2rml::ScanFilter> {
    let mut out: Vec<crate::r2rml::ScanFilter> = pattern
        .scan_filters
        .iter()
        .filter_map(|pd| comparison_scan_filter(pattern, triples_map, pd))
        .collect();

    // A constant object pushes as a scan filter too (optimization; the operator
    // enforces correctness): a scalar as its column's equality, an IRI through
    // a reversible template.
    if let (Some(constant), Some(pred_iri)) = (
        &pattern.object_constant,
        pattern.predicate_filter.as_deref(),
    ) {
        push_constant_filter(&mut out, triples_map, pred_iri, constant);
    }

    // W4-1 PRIMARY: a constant-object member of a same-subject star
    // (`?ol ex:orderLineKey "1"; ?ol ex:order ?ord`) lands in `star_constraints`,
    // not the base `object_constant`, so without this it was enforced ONLY
    // residually — the whole FACT was read and filtered post-scan (the round-3b
    // point-lookup fanned into a full 120 M-row scan). Push each star constraint
    // under the same soundness gates, so a constant key equality prunes the scan
    // even alongside other predicates. Decimal/double constraints stay
    // operator-enforced only (not pushable here).
    for (pred_iri, constant) in &pattern.star_constraints {
        push_constant_filter(&mut out, triples_map, pred_iri, constant);
    }

    // Bound-subject key pushdown: reverse the subject template against the
    // constant IRI to recover each key column's raw value, and push it as an
    // equality so Iceberg can prune to the matching rows. Emitted
    // unconditionally, like the object-constant filters above; whether it is
    // *applied* is governed by the same reader-level pushdown kill-switch
    // (`FLUREE_ICEBERG_PREDICATE_PUSHDOWN`). Only unambiguously-reversible
    // template shapes yield filters (see `TemplateReverser`); the
    // physical type is resolved later against the Iceberg schema, and
    // unsupported types are skipped. The operator still enforces the subject
    // equality, so a skipped or partial push is a perf choice, never a
    // correctness one.
    if let (Some(subject_iri), Some(template)) = (
        pattern.subject_constant.as_deref(),
        triples_map.subject_map.template.as_deref(),
    ) {
        let escape = triples_map.subject_map.iri_escape;
        let reverser = TemplateReverser::new(template, escape);
        if let Some(keys) = reverser.and_then(|r| r.reverse(subject_iri)) {
            for (column, raw) in keys {
                out.push(crate::r2rml::ScanFilter {
                    column,
                    op: crate::r2rml::ScanCmpOp::Eq,
                    value: crate::r2rml::ScanValue::TemplateKey(raw),
                    datatype: None,
                });
            }
        }
    }
    out
}

/// Push the scan filters a constant-object equality on `pred_iri` implies: none
/// for a constant with no exact column form.
fn push_constant_filter(
    out: &mut Vec<crate::r2rml::ScanFilter>,
    triples_map: &TriplesMap,
    pred_iri: &str,
    constant: &crate::r2rml::ObjectConstant,
) {
    use crate::r2rml::ObjectConstant;
    match constant {
        ObjectConstant::Scalar(value) => push_scalar_eq_filter(out, triples_map, pred_iri, value),
        ObjectConstant::Iri(iri) => push_iri_template_filter(out, triples_map, pred_iri, iri),
        ObjectConstant::Decimal(_) | ObjectConstant::Double(_) => {}
    }
}

/// Push an `Eq` scan filter for a scalar constant-object equality on `pred_iri`,
/// applying the [`coerce_scalar_for_pushdown`] soundness gate. Shared by the base
/// `object_constant` (single-predicate `?s pred const`) and the `star_constraints`
/// (a constant-object member of a same-subject star, e.g. `?ol …key "1"; ?ol ?p ?o`)
/// so both classes of constant key-equality prune the scan identically. A file-level
/// prune is only sound when the predicate maps to EXACTLY ONE scalar object map
/// backed by one column (else a row could match via an unpruned column); otherwise
/// no filter is pushed and the operator's residual check remains the authority.
fn push_scalar_eq_filter(
    out: &mut Vec<crate::r2rml::ScanFilter>,
    triples_map: &TriplesMap,
    pred_iri: &str,
    value: &crate::r2rml::ScanValue,
) {
    let Some(pom) = triples_map.sole_predicate_object_map(pred_iri) else {
        return;
    };
    let Some(col) = value_pushdown_column(&pom.object_map) else {
        return;
    };
    if let Some(v) = coerce_scalar_for_pushdown(value, &pom.object_map) {
        out.push(crate::r2rml::ScanFilter {
            column: col.to_string(),
            op: crate::r2rml::ScanCmpOp::Eq,
            value: v,
            // A constant object is matched by its term's text
            // (`rdf_term_eq_object_constant_cached`), not as a value of the
            // datatype.
            datatype: None,
        });
    }
}

/// Push the `Eq` scan filters an IRI constant-object equality (`?s <pred> <iri>`)
/// implies where `pred`'s one object map mints IRIs from a template: the
/// constant reversed through it ([`TemplateReverser`]) gives the raw
/// text each column the template names must hold, and a row holding another
/// value mints another IRI.
///
/// Sound for a constant the template does not mint, too. `.../042` reverses
/// to `042` and an integer column reads it as 42; the rows of 42 come back,
/// and the operator, which compares the minted IRI on every row, drops them.
/// The scan types each `ScanValue::TemplateKey` against the table's schema, and
/// a template that does not reverse unambiguously, or a column type with no
/// exact reading of the text, pushes nothing, as for a bound subject's key.
///
/// Like [`push_scalar_eq_filter`], it pushes only for a predicate that maps to
/// exactly one object map (a row could otherwise match through another), and not
/// for `rdf:type`, whose objects also come from `rr:class`.
fn push_iri_template_filter(
    out: &mut Vec<crate::r2rml::ScanFilter>,
    triples_map: &TriplesMap,
    pred_iri: &str,
    iri: &str,
) {
    if pred_iri == fluree_vocab::rdf::TYPE {
        return;
    }
    let Some(pom) = triples_map.sole_predicate_object_map(pred_iri) else {
        return;
    };
    let ObjectMap::Template {
        template,
        term_type: TermType::Iri,
        iri_escape,
        ..
    } = &pom.object_map
    else {
        return;
    };
    let reverser = TemplateReverser::new(template, *iri_escape);
    let Some(keys) = reverser.and_then(|r| r.reverse(iri)) else {
        return;
    };
    out.extend(
        keys.into_iter()
            .map(|(column, raw)| crate::r2rml::ScanFilter {
                column,
                op: crate::r2rml::ScanCmpOp::Eq,
                value: crate::r2rml::ScanValue::TemplateKey(raw),
                datatype: None,
            }),
    );
}

/// The objects one predicate-object map gives a table row: none or one, or for a
/// RefObjectMap, each parent subject its join key matches (borrowed from the
/// parent lookup).
enum PomObjects<'a> {
    Owned(Option<RdfTerm>),
    Parents(&'a [RdfTerm]),
}

impl PomObjects<'_> {
    fn as_slice(&self) -> &[RdfTerm] {
        match self {
            Self::Owned(term) => term.as_slice(),
            Self::Parents(subjects) => subjects,
        }
    }
}

/// Materialize the object terms for one POM at a table row, resolving a
/// RefObjectMap through the pre-built parent lookup. Free fn so it runs off the
/// operator inside a rayon worker.
fn materialize_pom_object<'a>(
    pom: &PredicateObjectMap,
    iceberg_batch: &ColumnBatch,
    table_row_idx: usize,
    parent_lookups: &'a HashMap<LookupCacheKey, ParentIndex>,
    ref_shortcuts: &HashMap<LookupCacheKey, RefShortcut>,
) -> Result<PomObjects<'a>> {
    if let ObjectMap::RefObjectMap(ref rom) = pom.object_map {
        // MAJOR-1 (#1529 review): resolve the join through the SHARED `canonical_join`
        // so the child probe key is built in the SAME column order the parent index
        // was keyed on (parent columns ordered deterministically, child columns
        // positionally aligned). Reading `child_columns()` in declared order
        // transposed the key whenever it disagreed with the parent-sorted order,
        // silently dropping the FK edge as if it were dangling.
        let (parent_join_cols, child_columns) = canonical_join(rom)?;
        // A null value in any join column means no FK reference at all → no triple
        // (both the scan and the shortcut agree; the shortcut relaxes only a
        // present-but-dangling FK, never a null one).
        let child_key = match get_join_key_from_batch(&child_columns, iceberg_batch, table_row_idx)
        {
            Some(k) => k,
            None => return Ok(PomObjects::Owned(None)),
        };
        let lookup_key = (rom.parent_triples_map.clone(), parent_join_cols.clone());
        // Trusted browse crawl: render the parent IRI from the child's own FK
        // columns via the parent subject template — no parent scan. `child_key` is in
        // canonical (parent-aligned) order, so zip it with the SAME canonical parent
        // columns; `build_ref_shortcut` only fires for a single-column FK, so this is
        // one pair. Byte-identical to the scan path for a matched row (same template
        // + escape; the join guarantees the child FK value equals the parent
        // key), differing only for a dangling FK (a templated IRI instead of no
        // triple — the intended browse relaxation). Every placeholder is a join
        // column, so all the parent rows of a key mint this one subject.
        if let Some(sc) = ref_shortcuts.get(&lookup_key) {
            let values: HashMap<String, Option<String>> = parent_join_cols
                .iter()
                .zip(&child_key)
                .map(|(pc, cv)| (pc.clone(), Some(cv.clone())))
                .collect();
            return Ok(PomObjects::Owned(
                expand_template_as(&sc.subject_template, sc.iri_escape, &values)
                    .ok()
                    .map(RdfTerm::iri),
            ));
        }
        Ok(parent_lookups
            .get(&lookup_key)
            .and_then(|index| index.lookup().get(&child_key))
            .map_or(PomObjects::Owned(None), |subjects| {
                PomObjects::Parents(subjects.as_slice())
            }))
    } else {
        Ok(PomObjects::Owned(materialize_object_from_batch(
            &pom.object_map,
            iceberg_batch,
            table_row_idx,
        )?))
    }
}

/// Whether a materialized object term equals a constant-object constraint.
/// IRI constants match exactly; literal (scalar) constants are loose-matched
/// (gated in `convert_triple_to_r2rml`), comparing the value and ignoring the
/// materialized term's datatype/language.
///
/// Integer comparison never uses `f64` (which would admit false positives across
/// adjacent large integers). It matches an exact integer lexical form always,
/// and a decimal lexical form (`"100.00"`) only when `numeric_column` — i.e. the
/// object's backing column is Decimal/Float. The Arrow scan filter casts the
/// pushed integer literal into the column's own type, so it keeps `100.00` for a
/// numeric column but drops a text `"100.00"` cell; mirroring that here keeps the
/// operator match a superset of the scan filter (pushdown never drops a kept row)
/// while still answering `?s :amount 100` against a `DECIMAL(10,2)` column.
///
/// For a `Decimal` object, `decimal_canonical` may carry the constant's
/// precomputed canonical string (see [`decimal_canonical_of`]); an exact lexical
/// match (the common same-scale case) then skips the per-row `BigDecimal` parse,
/// while a scale variant (`"9.990"` vs `"9.99"`) falls back to the numeric compare.
pub(crate) fn rdf_term_eq_object_constant_cached(
    term: &RdfTerm,
    constant: &crate::r2rml::ObjectConstant,
    numeric_column: bool,
    decimal_canonical: Option<&str>,
) -> bool {
    use crate::r2rml::{ObjectConstant, ScanValue};
    match constant {
        // Bound IRI / ref object: exact IRI match.
        ObjectConstant::Iri(iri) => matches!(term, RdfTerm::Iri(v) if v == iri),
        // Decimal / big-integer object: numeric (scale-insensitive) match, so a
        // query `9.99` matches a column materialized as `9.990`.
        ObjectConstant::Decimal(d) => {
            let RdfTerm::Literal { value: v, .. } = term else {
                return false;
            };
            if decimal_canonical == Some(v.as_str()) {
                return true;
            }
            v.parse::<bigdecimal::BigDecimal>().is_ok_and(|x| &x == d)
        }
        // Double object: exact f64 value match.
        ObjectConstant::Double(f) => {
            let RdfTerm::Literal { value: v, .. } = term else {
                return false;
            };
            v.parse::<f64>().is_ok_and(|x| x == *f)
        }
        // Literal object: loose value match, ignoring datatype/language.
        ObjectConstant::Scalar(value) => {
            let RdfTerm::Literal { value: v, .. } = term else {
                return false;
            };
            match value {
                ScanValue::Str(s) => v == s,
                ScanValue::Int(n) => {
                    v.parse::<i64>().is_ok_and(|x| x == *n)
                        || (numeric_column && decimal_lexical_eq_int(v, *n))
                }
                ScanValue::Bool(b) => match v.as_str() {
                    "true" | "1" => *b,
                    "false" | "0" => !*b,
                    _ => false,
                },
                // The subject/object date column materializes as ISO 8601; parse
                // it back to days-since-epoch and compare to the constant.
                ScanValue::Date(days) => {
                    fluree_db_core::Date::parse(v).is_ok_and(|d| d.days_since_epoch() == *days)
                }
                // Double / Decimal `ScanValue`s only ever reach the scan as
                // FILTER pushdowns, never wrapped in a `Scalar` object constant
                // (a numeric object routes to `ObjectConstant::Double`/`Decimal`
                // above). These arms exist for match exhaustiveness; should one be
                // reached, match loosely by value so it can never be WRONG.
                ScanValue::Double(f) => v.parse::<f64>().is_ok_and(|x| x == *f),
                ScanValue::Decimal { unscaled, scale } => {
                    let d = bigdecimal::BigDecimal::new(
                        num_bigint::BigInt::from(*unscaled),
                        i64::from(*scale),
                    );
                    v.parse::<bigdecimal::BigDecimal>().is_ok_and(|x| x == d)
                }
                // A TemplateKey is only ever a reversed subject-key filter, never
                // an object constant, so it never matches an object term.
                ScanValue::TemplateKey(_) => false,
                // A Set is only ever a FILTER-IN / VALUES scan filter, never an
                // object constant, so it never matches an object term.
                ScanValue::Set(_) => false,
                // A Timestamp is only ever a FILTER pushdown value (dateTime object
                // constants are not lowered), never an object constant here.
                ScanValue::Timestamp { .. } => false,
            }
        }
    }
}

/// Whether a materialized subject term equals a constant (bound) subject IRI.
/// Subject maps always produce IRIs, so a non-IRI term never matches.
fn subject_term_matches_iri(term: &RdfTerm, want: &str) -> bool {
    matches!(term, RdfTerm::Iri(v) if v == want)
}

/// The constant's precomputed `BigDecimal::to_string()`, for an
/// `ObjectConstant::Decimal` — computed once per scan so the hot per-row match
/// can skip re-parsing. `None` for any other constant.
pub(crate) fn decimal_canonical_of(constant: &crate::r2rml::ObjectConstant) -> Option<String> {
    match constant {
        crate::r2rml::ObjectConstant::Decimal(d) => Some(d.to_string()),
        _ => None,
    }
}

/// Uncached convenience wrapper — used only by tests; the hot per-row paths call
/// [`rdf_term_eq_object_constant_cached`] directly with a precomputed canonical
/// string.
#[cfg(test)]
fn rdf_term_eq_object_constant(
    term: &RdfTerm,
    constant: &crate::r2rml::ObjectConstant,
    numeric_column: bool,
) -> bool {
    rdf_term_eq_object_constant_cached(term, constant, numeric_column, None)
}

/// Whether a decimal lexical form (`"100.00"`, `"-100.0"`) equals integer `n`
/// exactly: the fractional digits are all zero and the integer part parses to
/// `n`. Uses no `f64`, so it stays exact for integers beyond `2^53`.
fn decimal_lexical_eq_int(v: &str, n: i64) -> bool {
    let (int_part, frac_part) = v.split_once('.').unwrap_or((v, ""));
    frac_part.bytes().all(|b| b == b'0') && int_part.parse::<i64>().is_ok_and(|x| x == n)
}

/// Whether the object's backing column is a numeric (Decimal/Float) physical
/// type, so an integer constant may match a decimal lexical form. Only a plain
/// `rr:column` object qualifies — anything else does not push a scan filter (see
/// [`value_pushdown_column`]), so the strict lexical match already suffices.
pub(crate) fn object_column_is_numeric(pom: &PredicateObjectMap, batch: &ColumnBatch) -> bool {
    let ObjectMap::Column { column, .. } = &pom.object_map else {
        return false;
    };
    matches!(
        batch.column_by_name(column),
        Some(Column::Decimal { .. } | Column::Float32(_) | Column::Float64(_))
    )
}

/// Whether the current row's subject satisfies EVERY folded `star_constraint` — each
/// constraint predicate must yield at least one object equal to its constant. The
/// E2 / W4-1b constant-object existence filter, shared by the fixed-predicate star
/// branch and the folded-wildcard subject pre-check. `star_constraint_canon` is the
/// per-constraint precomputed decimal canonical (parallel to `star_constraints`).
#[allow(clippy::too_many_arguments)]
fn row_passes_star_constraints(
    pattern: &R2rmlPattern,
    triples_map: &TriplesMap,
    iceberg_batch: &ColumnBatch,
    table_row_idx: usize,
    parent_lookups: &HashMap<LookupCacheKey, ParentIndex>,
    ref_shortcuts: &HashMap<LookupCacheKey, RefShortcut>,
    star_constraint_canon: &[Option<String>],
) -> Result<bool> {
    for ((pred, required), canon) in pattern.star_constraints.iter().zip(star_constraint_canon) {
        let mut matched = false;
        for pom in triples_map.predicate_object_maps_for(pred) {
            let objects = materialize_pom_object(
                pom,
                iceberg_batch,
                table_row_idx,
                parent_lookups,
                ref_shortcuts,
            )?;
            let numeric = object_column_is_numeric(pom, iceberg_batch);
            if objects
                .as_slice()
                .iter()
                .any(|t| rdf_term_eq_object_constant_cached(t, required, numeric, canon.as_deref()))
            {
                matched = true;
                break;
            }
        }
        if !matched {
            return Ok(false);
        }
    }
    Ok(true)
}

/// Materialize one column batch into produced variable assignments (subject +
/// object vars) — the per-batch unit of the parallel scan. Mirrors the previous
/// per-row logic (star cross product, subject-only, single-object).
/// Produced rows of one column batch, optionally paired with each row's
/// column-derived classes (see [`R2rmlPolicyGate::needs_row_classes`]).
struct MaterializedRows {
    rows: Vec<Vec<(VarId, Binding)>>,
    /// Parallel to `rows` when requested.
    classes: Option<Vec<Vec<String>>>,
    /// Rows the [`JoinFilter`] dropped.
    filtered: usize,
}

/// Test/convenience form of [`materialize_batch_rows`] without row classes.
#[cfg(test)]
fn materialize_batch(
    pattern: &R2rmlPattern,
    triples_map: &TriplesMap,
    iceberg_batch: &ColumnBatch,
    parent_lookups: &HashMap<LookupCacheKey, ParentIndex>,
    ref_shortcuts: &HashMap<LookupCacheKey, RefShortcut>,
    encoder: &LiteralEncoder,
) -> Result<Vec<Vec<(VarId, Binding)>>> {
    materialize_batch_rows(
        pattern,
        triples_map,
        iceberg_batch,
        parent_lookups,
        ref_shortcuts,
        &JoinFilter::default(),
        encoder,
        false,
    )
    .map(|m| m.rows)
}

#[allow(clippy::too_many_arguments)]
fn materialize_batch_rows(
    pattern: &R2rmlPattern,
    triples_map: &TriplesMap,
    iceberg_batch: &ColumnBatch,
    parent_lookups: &HashMap<LookupCacheKey, ParentIndex>,
    ref_shortcuts: &HashMap<LookupCacheKey, RefShortcut>,
    join_filter: &JoinFilter,
    encoder: &LiteralEncoder,
    derive_row_classes: bool,
) -> Result<MaterializedRows> {
    // Precompute each decimal constant's canonical string once (not per row), so
    // the per-row match can skip the `BigDecimal` parse on an exact lexical hit.
    let object_constant_canon: Option<String> = pattern
        .object_constant
        .as_ref()
        .and_then(decimal_canonical_of);
    let star_constraint_canon: Vec<Option<String>> = pattern
        .star_constraints
        .iter()
        .map(|(_, c)| decimal_canonical_of(c))
        .collect();

    let mut produced: Vec<Vec<(VarId, Binding)>> = Vec::new();
    let mut row_classes: Option<Vec<Vec<String>>> = derive_row_classes.then(Vec::new);
    let mut filtered = 0;
    for table_row_idx in 0..iceberg_batch.num_rows {
        let before = produced.len();
        filtered += materialize_row(
            pattern,
            triples_map,
            iceberg_batch,
            table_row_idx,
            parent_lookups,
            ref_shortcuts,
            join_filter,
            encoder,
            object_constant_canon.as_deref(),
            &star_constraint_canon,
            &mut produced,
        )?;
        if let Some(rc) = row_classes.as_mut() {
            if produced.len() > before {
                let classes = derived_row_classes(
                    triples_map,
                    iceberg_batch,
                    table_row_idx,
                    parent_lookups,
                    ref_shortcuts,
                )?;
                rc.extend(std::iter::repeat_n(classes, produced.len() - before));
            }
        }
    }
    Ok(MaterializedRows {
        rows: produced,
        classes: row_classes,
        filtered,
    })
}

/// A row's column-derived classes: every IRI a non-constant `rdf:type` object
/// map materializes for it (constant classes are static per map and handled by
/// the policy gate directly).
fn derived_row_classes(
    triples_map: &TriplesMap,
    iceberg_batch: &ColumnBatch,
    table_row_idx: usize,
    parent_lookups: &HashMap<LookupCacheKey, ParentIndex>,
    ref_shortcuts: &HashMap<LookupCacheKey, RefShortcut>,
) -> Result<Vec<String>> {
    let mut classes = Vec::new();
    for pom in &triples_map.predicate_object_maps {
        if pom.predicate_map.as_constant() != Some(fluree_vocab::rdf::TYPE)
            || matches!(pom.object_map, ObjectMap::Constant { .. })
        {
            continue;
        }
        let objects = materialize_pom_object(
            pom,
            iceberg_batch,
            table_row_idx,
            parent_lookups,
            ref_shortcuts,
        )?;
        for object in objects.as_slice() {
            if let RdfTerm::Iri(iri) = object {
                classes.push(iri.clone());
            }
        }
    }
    Ok(classes)
}

/// An upper bound on the rows [`materialize_row`] produces for one table row: a
/// referencing object map counts each parent subject its key matches, any other
/// object map one, multiplied out as `materialize_row` multiplies them (a star's
/// members, a projected type's classes). Above the real count where a null cell,
/// a constant or a constraint drops a row, never below it. A scan whose parent
/// lookup fans out cuts its windows by this bound (#1583), so a window never
/// produces more rows than its size allows.
fn row_output_bound(
    pattern: &R2rmlPattern,
    triples_map: &TriplesMap,
    batch: &ColumnBatch,
    row: usize,
    parent_lookups: &HashMap<LookupCacheKey, ParentIndex>,
    ref_shortcuts: &HashMap<LookupCacheKey, RefShortcut>,
) -> usize {
    let objects = |pom: &PredicateObjectMap| -> usize {
        match pom.object_map {
            ObjectMap::RefObjectMap(_) => {
                materialize_pom_object(pom, batch, row, parent_lookups, ref_shortcuts)
                    .map_or(1, |objects| objects.as_slice().len())
            }
            _ => 1,
        }
    };
    let objects_of = |pred: &str| -> usize {
        triples_map
            .predicate_object_maps_for(pred)
            .map(objects)
            .sum()
    };
    // A projected `?type` (`type_var`) is bound only to the map's declared
    // classes (`rr:class`): `materialize_row` emits one row per class of
    // `classes()` and never reads an `rdf:type` object map for it. The classes
    // an `rdf:type` column, template or reference derives
    // ([`derived_row_classes`], which fans out over parent subjects) label the
    // rows already produced for the view-policy gate, one list per row, and
    // add none; where such a map is read as a predicate (`rdf:type` as the
    // filter, or a wildcard), it is a predicate-object map counted by
    // `objects` above, a reference by its parent subjects.
    let classes = triples_map.classes().len();
    if pattern.predicate_var.is_none()
        && (!pattern.star_bindings.is_empty() || !pattern.star_constraints.is_empty())
    {
        let base = match (pattern.object_var, pattern.predicate_filter.as_deref()) {
            (Some(_), Some(pred)) => objects_of(pred),
            _ => 1,
        };
        return pattern
            .star_bindings
            .iter()
            .fold(base, |n, (pred, _)| n.saturating_mul(objects_of(pred)));
    }
    if pattern.object_var.is_none() {
        // A constant object, a bare subject, or one row per projected class.
        return classes.max(1);
    }
    let per_object = if pattern.type_var.is_some() {
        classes.max(1)
    } else {
        1
    };
    let mut n = triples_map
        .predicate_object_maps
        .iter()
        .filter(|pom| {
            pattern
                .predicate_filter
                .as_deref()
                .is_none_or(|pf| pom.predicate_map.as_constant() == Some(pf))
        })
        .map(objects)
        .sum::<usize>()
        .saturating_mul(per_object);
    if pattern.predicate_filter.is_none()
        && pattern.type_var.is_none()
        && pattern.predicate_var.is_some()
    {
        n = n.saturating_add(classes);
    }
    n
}

/// Cut `window` after the last row whose running bound (`bounds`, one per row
/// in scan order) stays within `limit`, keeping at least one row, and put the
/// rows cut off back at the front of `pending`, in order. Returns the kept
/// rows' bound.
fn cut_window_by_output(
    window: &mut Vec<ColumnBatch>,
    bounds: &[Vec<usize>],
    limit: usize,
    pending: &mut VecDeque<ColumnBatch>,
) -> usize {
    let mut kept = 0usize;
    for (b, batch_bounds) in bounds.iter().enumerate() {
        for (row, &bound) in batch_bounds.iter().enumerate() {
            if kept > 0 && kept.saturating_add(bound) > limit {
                let mut rest = window.split_off(b);
                let batch = rest.remove(0);
                for later in rest.into_iter().rev() {
                    pending.push_front(later);
                }
                pending.push_front(
                    batch.filter_by_indices(&(row..batch.num_rows).collect::<Vec<_>>()),
                );
                if row > 0 {
                    window.push(batch.filter_by_indices(&(0..row).collect::<Vec<_>>()));
                }
                return kept;
            }
            kept = kept.saturating_add(bound);
        }
    }
    kept
}

/// Materialize one table row of `triples_map` into produced assignments,
/// appending to `produced`. Split out of the batch loop so callers can attribute
/// the rows a table row produced (e.g. to pair them with that row's classes).
/// Returns how many rows `join_filter` dropped: the table row itself, or single
/// objects of it.
#[allow(clippy::too_many_arguments)]
fn materialize_row(
    pattern: &R2rmlPattern,
    triples_map: &TriplesMap,
    iceberg_batch: &ColumnBatch,
    table_row_idx: usize,
    parent_lookups: &HashMap<LookupCacheKey, ParentIndex>,
    ref_shortcuts: &HashMap<LookupCacheKey, RefShortcut>,
    join_filter: &JoinFilter,
    encoder: &LiteralEncoder,
    object_constant_canon: Option<&str>,
    star_constraint_canon: &[Option<String>],
    produced: &mut Vec<Vec<(VarId, Binding)>>,
) -> Result<usize> {
    let subject_term = match materialize_subject_from_batch(
        &triples_map.subject_map,
        iceberg_batch,
        table_row_idx,
    )? {
        Some(t) => t,
        None => return Ok(0),
    };

    // Bound-subject filter (`<store/5> <pred> ?o`): keep only rows whose
    // subject IRI equals the constant. This is the pattern's semantics,
    // enforced regardless of any scan pushdown.
    if let Some(want) = pattern.subject_constant.as_deref() {
        if !subject_term_matches_iri(&subject_term, want) {
            return Ok(0);
        }
    }
    if JoinFilter::rules_out(join_filter.subject.as_ref(), &subject_term) {
        return Ok(1);
    }
    let subject_binding = encoder.encode(&subject_term);

    // A fixed-predicate same-subject star (extra star_bindings and/or folded
    // const-object star_constraints). A variable-predicate WILDCARD is excluded
    // here even when it carries folded star_constraints (W4-1b): it must reach
    // the wildcard POM loop below to bind ?p/?o, so its star_constraints are
    // applied as a subject-level existence pre-check there — this fixed-predicate
    // path never binds a predicate var and would emit a subject-only row.
    if pattern.predicate_var.is_none()
        && (!pattern.star_bindings.is_empty() || !pattern.star_constraints.is_empty())
    {
        let mut members: Vec<(VarId, &str)> = Vec::new();
        if let (Some(ov), Some(pf)) = (pattern.object_var, pattern.predicate_filter.as_deref()) {
            members.push((ov, pf));
        }
        for (pred, var) in &pattern.star_bindings {
            members.push((*var, pred.as_str()));
        }

        let mut binding_lists: Vec<(VarId, Vec<Binding>)> = Vec::with_capacity(members.len());
        let mut row_ok = true;
        for (var, pred) in &members {
            let mut vals: Vec<Binding> = Vec::new();
            for pom in triples_map.predicate_object_maps_for(pred) {
                // A RefObjectMap whose key matches several parent subjects gives
                // one value each; the cross product below pairs them with the
                // other members' values, as the graph's per-subject join does.
                let objects = materialize_pom_object(
                    pom,
                    iceberg_batch,
                    table_row_idx,
                    parent_lookups,
                    ref_shortcuts,
                )?;
                vals.extend(objects.as_slice().iter().map(|t| encoder.encode(t)));
            }
            if vals.is_empty() {
                row_ok = false;
                break;
            }
            binding_lists.push((*var, vals));
        }

        // Fused constant-object constraints: the row survives only when each
        // predicate produces at least one object equal to its constant. This
        // is an existence filter (produces no var), enforced by the operator.
        if row_ok
            && !row_passes_star_constraints(
                pattern,
                triples_map,
                iceberg_batch,
                table_row_idx,
                parent_lookups,
                ref_shortcuts,
                star_constraint_canon,
            )?
        {
            row_ok = false;
        }
        if !row_ok {
            return Ok(0);
        }

        // Seed row: the subject binding, or empty for a constant subject.
        // The cross-product below clones this row per extra object, so a clone
        // (not a move) of the subject binding is required here.
        let seed = match pattern.subject_var {
            Some(sv) => vec![(sv, subject_binding.clone())],
            None => Vec::new(),
        };
        let mut rows: Vec<Vec<(VarId, Binding)>> = vec![seed];
        for (var, vals) in &binding_lists {
            if vals.len() == 1 {
                for r in &mut rows {
                    r.push((*var, vals[0].clone()));
                }
            } else {
                let mut next = Vec::with_capacity(rows.len() * vals.len());
                for r in &rows {
                    for v in vals {
                        let mut nr = r.clone();
                        nr.push((*var, v.clone()));
                        next.push(nr);
                    }
                }
                rows = next;
            }
        }
        produced.extend(rows);
        return Ok(0);
    }

    let Some(obj_var) = pattern.object_var else {
        // Constant-object (`?s <pred> "value"`): keep the subject only when
        // this predicate has an object equal to the required constant. The
        // equality is the pattern's semantics, enforced here regardless of
        // scan pushdown; the pushed ScanFilter is only an optimization. Exactly
        // one row per surviving subject, so the subject binding is moved (not
        // cloned) into it.
        if let Some(required) = &pattern.object_constant {
            let mut matched = false;
            for pom in triples_map.predicate_object_maps.iter().filter(|pom| {
                pattern
                    .predicate_filter
                    .as_deref()
                    .is_some_and(|pf| pom.predicate_map.as_constant() == Some(pf))
            }) {
                let objects = materialize_pom_object(
                    pom,
                    iceberg_batch,
                    table_row_idx,
                    parent_lookups,
                    ref_shortcuts,
                )?;
                let numeric = object_column_is_numeric(pom, iceberg_batch);
                if objects.as_slice().iter().any(|t| {
                    rdf_term_eq_object_constant_cached(t, required, numeric, object_constant_canon)
                }) {
                    matched = true;
                    break;
                }
            }
            if matched {
                produced.push(match pattern.subject_var {
                    Some(sv) => vec![(sv, subject_binding)],
                    None => Vec::new(),
                });
            }
            return Ok(0);
        }
        // Pure subject-only pattern. A plain `?s a ex:Class` scan (constrained
        // by `class_filter`) emits the subject alone. A projected `?s a ?type`
        // scan (`type_var`) instead emits one row per class the map declares,
        // binding `?type` to that class IRI — the same subjects a bound-class
        // scan visits, with the class projected rather than filtered. A map
        // that declares no class produces no row for a `type_var` pattern (its
        // subjects have no rdf:type triple).
        match pattern.type_var {
            Some(tv) => {
                for class_iri in triples_map.classes() {
                    let mut row = Vec::with_capacity(2);
                    if let Some(sv) = pattern.subject_var {
                        row.push((sv, subject_binding.clone()));
                    }
                    row.push((tv, Binding::iri(class_iri.as_str())));
                    produced.push(row);
                }
            }
            None => {
                produced.push(match pattern.subject_var {
                    Some(sv) => vec![(sv, subject_binding)],
                    None => Vec::new(),
                });
            }
        }
        return Ok(0);
    };

    // W4-1b: a folded crawl wildcard carries const-object members as
    // `star_constraints`. Apply them as a SUBJECT existence pre-check before
    // emitting any (p,o) row: keep this subject's wildcard rows only when every
    // constraint predicate yields its constant — the same existence filter the
    // standalone joined key scan enforced. Empty (a no-op) for a plain wildcard;
    // a fixed-predicate star with constraints took the star branch above, so only
    // a folded wildcard reaches here with a non-empty set.
    if !pattern.star_constraints.is_empty()
        && !row_passes_star_constraints(
            pattern,
            triples_map,
            iceberg_batch,
            table_row_idx,
            parent_lookups,
            ref_shortcuts,
            star_constraint_canon,
        )?
    {
        return Ok(0);
    }

    let mut filtered = 0;
    for pom in triples_map.predicate_object_maps.iter().filter(|pom| {
        pattern
            .predicate_filter
            .as_deref()
            .is_none_or(|pf| pom.predicate_map.as_constant() == Some(pf))
    }) {
        let objects = materialize_pom_object(
            pom,
            iceberg_batch,
            table_row_idx,
            parent_lookups,
            ref_shortcuts,
        )?;
        let objects = objects.as_slice();
        if objects.is_empty() {
            continue;
        }
        // Variable-predicate wildcard (`?s ?p ?o` / `<iri> ?p ?o`): bind
        // `?p` to this POM's predicate IRI. A templated/column (non-
        // constant) predicate — rare but representable — is materialized
        // from the row; when it expands to nothing (NULL column) the
        // triple does not exist for this row, so the POM is SKIPPED
        // rather than emitting a solution with a bound object and an
        // unbound predicate.
        let mut predicate = match pattern.predicate_var {
            None => None,
            Some(pv) => match pom.predicate_map.as_constant() {
                Some(pred_iri) => Some((pv, Binding::iri(pred_iri))),
                None => match materialize_predicate_from_batch(
                    &pom.predicate_map,
                    iceberg_batch,
                    table_row_idx,
                )? {
                    Some(pred_iri) => Some((pv, Binding::iri(pred_iri))),
                    None => continue,
                },
            },
        };
        // One row per object: a RefObjectMap whose key matches several parent
        // subjects joins each (#1583). The last row takes the predicate binding,
        // so a single object costs no clone.
        for (i, t) in objects.iter().enumerate() {
            if JoinFilter::rules_out(join_filter.object.as_ref(), t) {
                filtered += 1;
                continue;
            }
            let object_binding = encoder.encode(t);
            // Build the (subject?, predicate?, object) prefix once. Capacity
            // accounts for the extra type slot (a fused browse crawl also
            // projects `?type`) so no push reallocates on this hottest scan
            // path.
            let cap = if pattern.type_var.is_some() { 4 } else { 3 };
            let mut base = Vec::with_capacity(cap);
            if let Some(sv) = pattern.subject_var {
                base.push((sv, subject_binding.clone()));
            }
            let predicate = if i + 1 == objects.len() {
                predicate.take()
            } else {
                predicate.clone()
            };
            if let Some(predicate) = predicate {
                base.push(predicate);
            }
            base.push((obj_var, object_binding));
            // When the pattern ALSO projects a type-var (a browse crawl fused
            // its `?s a ?type` into this wildcard), emit each `(predicate,
            // object)` row once per declared class — the per-`(p,o)` × class
            // cartesian, identical to the two-scan `wildcard ⋈ type-var` inner
            // join. Without a type-var the behavior is byte-identical to before.
            match pattern.type_var {
                None => produced.push(base),
                Some(tv) => {
                    let classes = triples_map.classes();
                    match classes.len() {
                        // A classless scanned map keeps its `(p,o)` triple with
                        // `?type` unbound — never drop the wildcard binding.
                        // (Unreachable while fused, since `class_filter` prunes
                        // to classed maps; kept for two-scan parity and the
                        // future non-`["*"]` crawl shapes.)
                        0 => produced.push(base),
                        // Common case: exactly one class — bind it, no clone.
                        1 => {
                            base.push((tv, Binding::iri(classes[0].as_str())));
                            produced.push(base);
                        }
                        // Multi-class: clone the `(p,o)` prefix once per class.
                        _ => {
                            for class_iri in classes {
                                let mut row = base.clone();
                                row.push((tv, Binding::iri(class_iri.as_str())));
                                produced.push(row);
                            }
                        }
                    }
                }
            }
        }
    }

    // A TRUE-wildcard scan (`?s ?p ?o` / `<iri> ?p ?o`: variable predicate,
    // no predicate filter) must ALSO emit each subject's `rr:class`-derived
    // `rdf:type` triple — the POM loop above materializes only the data
    // predicates, while a native wildcard returns the type triple too
    // (without this, the subject inspector shows no `@type` on a virtual
    // dataset). Excluded when a type-var is projected (a fused browse crawl
    // already carries the class on every row — no double emission) and when
    // a predicate filter pins `?p` to one data predicate.
    if pattern.predicate_filter.is_none() && pattern.type_var.is_none() {
        if let Some(pv) = pattern.predicate_var {
            for class_iri in triples_map.classes() {
                let mut row = Vec::with_capacity(3);
                if let Some(sv) = pattern.subject_var {
                    row.push((sv, subject_binding.clone()));
                }
                row.push((pv, Binding::iri(fluree_vocab::rdf::TYPE)));
                row.push((obj_var, Binding::iri(class_iri.as_str())));
                produced.push(row);
            }
        }
    }
    Ok(filtered)
}

/// Read a parent table's whole `stream` into a lookup, folding each batch in as
/// it arrives (so only the lookup and one batch are resident, never the
/// parent's raw batches alongside the lookup built from them).
async fn build_parent_lookup(
    ctx: &ExecutionContext<'_>,
    parent_tm: &TriplesMap,
    parent_columns: &[String],
    mut stream: ColumnBatchStream,
) -> Result<CompleteParentLookup> {
    let mut lookup = ParentLookup::new();
    let mut subjects = 0usize;
    loop {
        // T3.1a: cancellation checkpoint before decoding the next batch, so a
        // deadline/abort stops a parent read mid-sweep instead of folding the
        // whole table into the lookup first.
        ctx.check_cancelled()?;
        let Some(batch) = stream.next().await else {
            break;
        };
        let batch = batch?;
        // F-AUD-3 site A2: the fact-as-parent hazard (V2) — a RefObjectMap whose
        // parent is a FACT table builds a full parent-sized map (tens of
        // millions of entries) here, unbounded by the memo cap, which only
        // refuses to RETAIN an over-window lookup AFTER it is fully built.
        // Account each batch's worst-case contribution and checkpoint inside the
        // build loop so a budget-exceeding build aborts typed
        // (`MemoryBudgetExceeded`) BEFORE the whole map is resident, instead of
        // OOMing. `num_rows` over-counts skipped (null-subject / null-key) rows —
        // deliberately conservative. Unlike the A1 scan window (released on
        // hand-off), this charge is NOT released: the lookup is genuinely
        // retained for the whole join, so the cumulative charge correctly equals
        // its resident footprint.
        if scan_mem_accounting_enabled() {
            ctx.record_alloc(batch.num_rows.saturating_mul(PARENT_ENTRY_EST_BYTES));
            ctx.checkpoint()?;
        }
        subjects += fold_parent_batch(&mut lookup, parent_tm, parent_columns, &batch, None);
    }

    // A key's subject list grows ahead of its rows, which leaves free slots
    // in it; the lookup is read-only from here on, so release them.
    if subjects > lookup.len() {
        for subjects in lookup.values_mut() {
            subjects.shrink_to_fit();
        }
    }

    tracing::debug!(
        parent_tm = %parent_tm.iri,
        keys = lookup.len(),
        subjects,
        "Built parent lookup table for RefObjectMap join"
    );

    Ok(CompleteParentLookup { lookup, subjects })
}

/// Fold one batch of a parent table into `lookup`: each row's join key gains
/// the subject the row mints (a key's rows may mint several, #1583). With
/// `only`, a row whose key is not in it is skipped. The one site that inserts
/// into a [`ParentLookup`]. Returns the number of subjects added.
fn fold_parent_batch(
    lookup: &mut ParentLookup,
    parent_tm: &TriplesMap,
    parent_columns: &[String],
    batch: &ColumnBatch,
    only: Option<&HashSet<Vec<String>>>,
) -> usize {
    let mut added = 0usize;
    for row_idx in 0..batch.num_rows {
        // Extract join key from parent row
        let key = match get_join_key_from_batch(parent_columns, batch, row_idx) {
            Some(k) => k,
            None => continue, // Null in join key - skip
        };
        if only.is_some_and(|only| !only.contains(&key)) {
            continue;
        }

        // Materialize parent subject
        let subject_term =
            match materialize_subject_from_batch(&parent_tm.subject_map, batch, row_idx) {
                Ok(Some(term)) => term,
                Ok(None) => continue, // Null subject - skip
                Err(e) => {
                    tracing::warn!(
                        parent_tm = %parent_tm.iri,
                        row_idx,
                        error = %e,
                        "Failed to materialize parent subject, skipping row"
                    );
                    continue;
                }
            };

        // Shared with the materialize twin builder, so the virtual path and the
        // twin join a referencing row to the same parent subjects, whatever
        // order the parent's files arrive in.
        match parent_key_insert(lookup, key, subject_term) {
            ParentKeyInsert::NewKey | ParentKeyInsert::AnotherSubject => added += 1,
            ParentKeyInsert::SameSubject => {}
        }
    }
    added
}

#[async_trait]
impl Operator for R2rmlScanOperator {
    fn schema(&self) -> &[VarId] {
        &self.schema
    }

    fn set_row_budget(&mut self, budget: usize) {
        // Record the budget but do NOT forward it to the child: the child feeds
        // this operator's correlated scan/join, which is not row-preserving, so
        // an inner scan must still produce every row the join needs. Only the
        // topmost row-preserving scan is budgeted — `LimitOperator` forwards a
        // budget solely through row-preserving operators, so if this operator
        // received one, its output flows 1:1 to the LIMIT.
        if limit_pushdown_enabled() {
            self.row_budget = Some(budget);
            self.child_window = FlushSchedule::budgeted(budget, materialize_window_rows());
        }
    }

    fn set_topk(&mut self, ordering: &[crate::sort::SortSpec], k: usize) {
        // Record the top-k directive; it is resolved to a scan column against the
        // mapping at scan time and honored only for the main table scan. Like
        // `row_budget`, do NOT forward to the child — an inner correlated scan must
        // still produce every row the join needs; only a topmost scan is eligible.
        // Only the primary key matters here: the scan skips files that cannot
        // hold the top-k by that key, a superset under ties, so a compound
        // ORDER BY is the sort's business.
        // An ASC directive is admitted only when the sort column is REQUIRED (the
        // provider re-checks nullability at scan time), and only under
        // `FLUREE_R2RML_TOPK_ASC` (default on): off is byte-identical to the
        // pre-item-8 DESC-only scan. The planner offers ASC unconditionally so
        // the SQL pushdown lane, whose ORDER BY columns are required by
        // construction, is not tied to this scan's switch.
        //
        // Not recorded when the child binds a variable this scan produces: the
        // scan joins each produced row to the child rows that agree with it, so
        // the join drops rows the top-k heap has already seen (see
        // `topk_feed_may_drop_rows`), and the child's own top-k may sit in
        // files the table-wide bound skipped. Left unrecorded rather than
        // declined at scan time, so the scan stays eligible for the scan cache.
        if self
            .pattern
            .produced_vars()
            .iter()
            .any(|v| self.child.schema().contains(v))
        {
            return;
        }
        let Some(primary) = ordering.first() else {
            return;
        };
        let sort_var = primary.var;
        let ascending = matches!(primary.direction, crate::sort::SortDirection::Ascending);
        if ascending && !crate::r2rml::topk_asc_enabled() {
            return;
        }
        if topk_pushdown_enabled() {
            self.topk = Some((sort_var, k, ascending));
        }
    }

    async fn open(&mut self, ctx: &ExecutionContext<'_>) -> Result<()> {
        // Open child first
        self.child.open(ctx).await?;
        self.emitted = 0;

        // Load the compiled mapping from the provider
        let provider = ctx
            .r2rml_provider
            .ok_or_else(|| QueryError::InvalidQuery("R2RML provider not configured".to_string()))?;

        // IMPORTANT: In dataset mode, there is no meaningful dataset-level `to_t`.
        // Passing `None` avoids inventing a cross-ledger time and lets the provider
        // select the latest snapshot (or apply its own semantics).
        let as_of_t = if ctx.explicit_dataset().is_some() {
            None
        } else {
            Some(ctx.to_t)
        };
        let mapping = provider
            .compiled_mapping(&self.pattern.graph_source_id, as_of_t)
            .await?;

        self.policy_gate =
            R2rmlPolicyGate::build(ctx, &mapping, &self.pattern.graph_source_id).await?;
        self.mapping = Some(mapping);
        self.state = OperatorState::Open;

        Ok(())
    }

    async fn next_batch(&mut self, ctx: &ExecutionContext<'_>) -> Result<Option<Batch>> {
        if self.state == OperatorState::Exhausted {
            return Ok(None);
        }

        let num_cols = self.schema.len();
        let mut columns: Vec<Vec<Binding>> = (0..num_cols)
            .map(|_| Vec::with_capacity(ctx.batch_size))
            .collect();

        loop {
            // Cancellation + memory checkpoint at the top of the internal loop: this
            // loop can pull many windows / files / child batches before returning a
            // full output batch, so the runner's between-`next_batch` check would
            // otherwise never run for a whole-table scan. A window's join emits at
            // most one output batch per advance (#2462), so this also runs between
            // every two batches of one window's output, however many rows the
            // window joins to. Covers the loop's non-advancing branch (child pull)
            // too. Upgraded from `check_cancelled()` to `checkpoint()` (F-AUD-3): it
            // also enforces the query memory budget against the window bytes recorded
            // by site A1 (a no-op for the budget when scan accounting is off, since
            // nothing on this path records then).
            ctx.checkpoint()?;
            // Emit once a full batch is accumulated, or once the LIMIT budget is
            // (optimistically) met. With a consumed filter the pre-filter count
            // over-estimates matches, so this only triggers an emit *attempt* —
            // `finalize_batch` filters and `emitted` counts the survivors; if
            // that leaves the budget unmet the loop keeps pulling. Enabling it
            // for the consumed case is what stops the scan after ~one window
            // instead of accumulating a full `batch_size` before filtering.
            let budget_met = self
                .row_budget
                .is_some_and(|b| self.emitted + columns[0].len() >= b);
            if columns[0].len() >= ctx.batch_size || (budget_met && !columns[0].is_empty()) {
                // Fast path (no consumed filter): emit the accumulated columns
                // directly, exactly as before — no extra allocation.
                if self.consumed_filter.is_none() {
                    self.emitted += columns[0].len();
                    if self.row_budget.is_some_and(|b| self.emitted >= b) {
                        self.exhaust_on_budget(ctx);
                    }
                    return Ok(Some(Batch::new(Arc::clone(&self.schema), columns)?));
                }
                // Consumed-filter path: filter this window, count matching rows,
                // and keep pulling if the whole window is filtered out.
                let taken = std::mem::replace(
                    &mut columns,
                    (0..num_cols)
                        .map(|_| Vec::with_capacity(ctx.batch_size))
                        .collect(),
                );
                if let Some(out) = self.finalize_batch(taken, ctx)? {
                    self.emitted += out.len();
                    if self.row_budget.is_some_and(|b| self.emitted >= b) {
                        self.exhaust_on_budget(ctx);
                    }
                    return Ok(Some(out));
                }
                continue;
            }

            // Advance an in-flight scan by at most one output batch: resume a
            // part-emitted window, or materialize the next one, so the whole
            // table is never materialized at once and no window's join runs
            // ahead of this loop's checkpoint.
            if let Some(mut progress) = self.progress.take() {
                let more = self
                    .advance_one_window(ctx, &mut progress, num_cols, &mut columns)
                    .await?;
                if more {
                    self.progress = Some(progress);
                } else {
                    self.retire_progress(ctx, progress);
                }
                continue;
            }

            // No scan in flight: pull the next child window and start one.
            let child_rows = if child_window_enabled() {
                let window = self.child_window.size();
                let exact = window < materialize_window_rows();
                self.child_window.advance();
                pull_window(&mut self.child, &mut self.child_pending, window, exact, ctx).await?
            } else {
                self.child.next_batch(ctx).await?
            };
            match child_rows {
                Some(child_batch) => {
                    if let Some(progress) = self.build_progress(ctx, child_batch).await? {
                        self.progress = Some(progress);
                    }
                    continue;
                }
                None => {
                    if columns[0].is_empty() {
                        self.state = OperatorState::Exhausted;
                        return Ok(None);
                    }
                    // Fast path (no consumed filter): emit directly, unchanged.
                    if self.consumed_filter.is_none() {
                        self.emitted += columns[0].len();
                        return Ok(Some(Batch::new(Arc::clone(&self.schema), columns)?));
                    }
                    // The child is exhausted, so this is the terminal batch
                    // whether or not any row survives the consumed filter.
                    self.state = OperatorState::Exhausted;
                    let taken = std::mem::take(&mut columns);
                    if let Some(out) = self.finalize_batch(taken, ctx)? {
                        self.emitted += out.len();
                        return Ok(Some(out));
                    }
                    return Ok(None);
                }
            }
        }
    }

    fn close(&mut self) {
        self.child.close();
        self.mapping = None;
        self.policy_gate = None;
        self.progress = None;
        self.child_pending = None;
        self.scan_cache.clear();
        self.parent_lookup_cache.clear();
        self.partial_parents.clear();
        self.state = OperatorState::Closed;
    }

    fn estimated_rows(&self) -> Option<usize> {
        // Could use Iceberg table statistics in the future
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::r2rml::{ObjectConstant, ScanValue};
    use fluree_db_r2rml::mapping::{ObjectMap, PredicateMap, PredicateObjectMap};
    use fluree_db_r2rml::materialize::RdfTerm;

    fn stream_of(batches: Vec<ColumnBatch>) -> ColumnBatchStream {
        Box::pin(futures::stream::iter(batches.into_iter().map(Ok)))
    }

    /// [`build_parent_lookup`] over `batches`, synchronously.
    fn build_lookup(
        ctx: &ExecutionContext<'_>,
        parent_tm: &TriplesMap,
        parent_columns: &[String],
        batches: Vec<ColumnBatch>,
    ) -> Result<CompleteParentLookup> {
        futures::executor::block_on(build_parent_lookup(
            ctx,
            parent_tm,
            parent_columns,
            stream_of(batches),
        ))
    }

    /// T3.1a: a cancelled query must stop a parent-dimension drain up front
    /// (return `Cancelled`) instead of materializing the whole table into the
    /// lookup. Without the checkpoint the empty stream would drain to `Ok`.
    #[tokio::test]
    async fn a_parent_build_bails_on_cancelled_query() {
        use crate::var_registry::VarRegistry;
        use fluree_db_core::{LedgerSnapshot, QueryCancellation};
        let snapshot = LedgerSnapshot::genesis("test:main");
        let vars = VarRegistry::new();
        let cancellation = QueryCancellation::new();
        cancellation.cancel();
        let ctx = ExecutionContext::new(&snapshot, &vars).with_cancellation(cancellation);
        let stream: ColumnBatchStream = Box::pin(futures::stream::empty());
        let parent_tm = TriplesMap::new("#P", "p").with_subject_template("http://ex/p/{K}");
        assert!(matches!(
            build_parent_lookup(&ctx, &parent_tm, &["K".to_string()], stream).await,
            Err(QueryError::Cancelled { .. })
        ));
    }

    /// T3.1a: same checkpoint on the capped cached-inner drain.
    #[tokio::test]
    async fn collect_scan_capped_bails_on_cancelled_query() {
        use crate::var_registry::VarRegistry;
        use fluree_db_core::{LedgerSnapshot, QueryCancellation};
        let snapshot = LedgerSnapshot::genesis("test:main");
        let vars = VarRegistry::new();
        let cancellation = QueryCancellation::new();
        cancellation.cancel();
        let ctx = ExecutionContext::new(&snapshot, &vars).with_cancellation(cancellation);
        let stream: ColumnBatchStream = Box::pin(futures::stream::empty());
        assert!(matches!(
            collect_scan_capped(stream, 1000, &ctx).await,
            Err(QueryError::Cancelled { .. })
        ));
    }

    /// C3 (F-AUD-20): the drain loop must actually STOP MID-SWEEP — not merely bail
    /// up front on an already-cancelled empty stream (the two tests above). Here a
    /// 5-batch stream cancels the query *while producing its first batch*; the loop
    /// must consume exactly that one batch and then return `Cancelled` at the next
    /// checkpoint, leaving the remaining four unread. Without the per-iteration
    /// `check_cancelled()` the loop would drain all five (poll count 5).
    #[tokio::test]
    async fn a_parent_build_stops_mid_sweep() {
        use crate::var_registry::VarRegistry;
        use fluree_db_core::{LedgerSnapshot, QueryCancellation};
        use fluree_db_tabular::{BatchSchema, FieldInfo, FieldType};
        use std::sync::atomic::{AtomicUsize, Ordering};

        let snapshot = LedgerSnapshot::genesis("test:main");
        let vars = VarRegistry::new();
        let cancellation = QueryCancellation::new();
        let polls = Arc::new(AtomicUsize::new(0));

        let cancel_from_stream = cancellation.clone();
        let polls_in = Arc::clone(&polls);
        let stream: ColumnBatchStream = Box::pin(futures::stream::unfold(0usize, move |i| {
            let cancel_from_stream = cancel_from_stream.clone();
            let polls_in = Arc::clone(&polls_in);
            async move {
                if i >= 5 {
                    return None;
                }
                polls_in.fetch_add(1, Ordering::SeqCst);
                // Cancel as the FIRST batch is produced; the loop's next-iteration
                // checkpoint must catch it before pulling batch 2.
                if i == 0 {
                    cancel_from_stream.cancel();
                }
                let schema = Arc::new(BatchSchema::new(vec![FieldInfo {
                    name: "K".to_string(),
                    field_type: FieldType::Int64,
                    nullable: true,
                    field_id: 1,
                }]));
                let batch = ColumnBatch::new(schema, vec![Column::Int64(vec![Some(1)])]).unwrap();
                Some((Ok(batch), i + 1))
            }
        }));

        let ctx = ExecutionContext::new(&snapshot, &vars).with_cancellation(cancellation);
        let parent_tm = TriplesMap::new("#P", "p").with_subject_template("http://ex/p/{K}");
        let result = build_parent_lookup(&ctx, &parent_tm, &["K".to_string()], stream).await;
        assert!(
            matches!(result, Err(QueryError::Cancelled { .. })),
            "a mid-sweep cancel must stop the drain, got {result:?}"
        );
        assert_eq!(
            polls.load(Ordering::SeqCst),
            1,
            "the loop consumed only the first batch, not the whole 5-batch stream"
        );
    }

    /// F-AUD-3 site A1 — specimen 071cd59f regression. A wide non-aggregate crawl
    /// (`?s ?p ?o`) materializes a window of bindings that the pre-fix scan path
    /// never recorded against the memory budget, so a runaway crawl OOM'd instead of
    /// aborting typed. With scan accounting on (the default), the materialized
    /// window is recorded and a tiny 1-byte ceiling makes the window checkpoint
    /// abort TYPED (`MemoryBudgetExceeded`, a 507) rather than completing/OOMing.
    #[tokio::test]
    async fn r3b_scan_window_budget_aborts_typed() {
        use crate::r2rml::R2rmlTableProvider;
        use crate::seed::EmptyOperator;
        use crate::var_registry::VarRegistry;
        use fluree_db_core::QueryCancellation;
        use fluree_db_r2rml::mapping::{
            CompiledR2rmlMapping, ObjectMap, PredicateMap, PredicateObjectMap, TriplesMap,
        };
        use fluree_db_tabular::{BatchSchema, FieldInfo, FieldType};

        #[derive(Debug)]
        struct StoreProvider;
        #[async_trait::async_trait]
        impl R2rmlTableProvider for StoreProvider {
            async fn scan_table(
                &self,
                _graph_source_id: &str,
                _table_name: &str,
                _projection: &[String],
                _filters: &[crate::r2rml::ScanFilter],
                _topk: Option<&crate::r2rml::ScanTopK>,
                _as_of_t: Option<i64>,
            ) -> Result<ColumnBatchStream> {
                let schema = Arc::new(BatchSchema::new(vec![FieldInfo {
                    name: "STORE_KEY".to_string(),
                    field_type: FieldType::Int64,
                    nullable: true,
                    field_id: 1,
                }]));
                let batch =
                    ColumnBatch::new(schema, vec![Column::Int64(vec![Some(1), Some(2), Some(3)])])
                        .unwrap();
                Ok(Box::pin(futures::stream::once(async move { Ok(batch) })))
            }
        }

        let tm = TriplesMap::new("#Store", "DIM_STORE")
            .with_subject_template("http://ex/store/{STORE_KEY}")
            .with_class("http://ex/Store")
            .with_predicate_object(PredicateObjectMap {
                predicate_map: PredicateMap::constant("http://ex/storeKey"),
                object_map: ObjectMap::column("STORE_KEY"),
            });
        let mapping = Arc::new(CompiledR2rmlMapping::new(vec![tm]));
        let snapshot = fluree_db_core::LedgerSnapshot::genesis("test:main");
        let vars = VarRegistry::new();
        let provider = StoreProvider;

        let cancel = QueryCancellation::new();
        cancel.set_memory_limit(1); // 1-byte ceiling → the first window's record crosses it.
        let mut ctx = ExecutionContext::new(&snapshot, &vars).with_cancellation(cancel);
        ctx.r2rml_table_provider = Some(&provider);

        // `?s ?p ?o` — the true-wildcard crawl the blind spot lived on.
        let pattern =
            R2rmlPattern::new("gs:main", VarId(0), Some(VarId(2))).with_predicate_var(VarId(1));
        let mut op = R2rmlScanOperator::new(Box::new(EmptyOperator::new()), pattern);
        op.mapping = Some(Arc::clone(&mapping));

        let mut progress = op
            .build_progress(&ctx, Batch::single_empty())
            .await
            .expect("build_progress")
            .expect("wildcard crawl resolves the one TriplesMap");
        let num_cols = op.schema().len();
        let mut columns: Vec<Vec<Binding>> = (0..num_cols).map(|_| Vec::new()).collect();
        let err = op
            .advance_one_window(&ctx, &mut progress, num_cols, &mut columns)
            .await
            .expect_err("the materialized window must trip the 1-byte budget");
        assert!(
            matches!(err, QueryError::MemoryBudgetExceeded { .. }),
            "wide crawl window must abort typed, got {err:?}"
        );
    }

    /// F-AUD-3 site A1 — q038 regression (the false-abort the live re-bless caught).
    /// A long non-aggregate scan streams many windows that are each materialized then
    /// FREED; the per-window budget charge is released on hand-off, so the windows do
    /// not SUM to a false over-budget. Here 64 one-row windows (charge ~528 B each)
    /// run under an 8000 B ceiling: each resident window fits and the scan COMPLETES —
    /// whereas the pre-fix cumulative counter crossed the ceiling within ~16 windows
    /// and false-aborted a bounded-memory scan. The single-window abort test above
    /// (an oversized window on a 1-byte ceiling) still passes: the checkpoint fires
    /// while the window is charged, before it is released.
    #[tokio::test]
    async fn r3b_scan_windows_release_no_false_abort() {
        use crate::r2rml::R2rmlTableProvider;
        use crate::seed::EmptyOperator;
        use crate::var_registry::VarRegistry;
        use fluree_db_core::QueryCancellation;
        use fluree_db_r2rml::mapping::{
            CompiledR2rmlMapping, ObjectMap, PredicateMap, PredicateObjectMap, TriplesMap,
        };
        use fluree_db_tabular::{BatchSchema, FieldInfo, FieldType};

        const N_WINDOWS: usize = 64;

        #[derive(Debug)]
        struct ManyRowsProvider;
        #[async_trait::async_trait]
        impl R2rmlTableProvider for ManyRowsProvider {
            async fn scan_table(
                &self,
                _graph_source_id: &str,
                _table_name: &str,
                _projection: &[String],
                _filters: &[crate::r2rml::ScanFilter],
                _topk: Option<&crate::r2rml::ScanTopK>,
                _as_of_t: Option<i64>,
            ) -> Result<ColumnBatchStream> {
                let schema = Arc::new(BatchSchema::new(vec![FieldInfo {
                    name: "STORE_KEY".to_string(),
                    field_type: FieldType::Int64,
                    nullable: true,
                    field_id: 1,
                }]));
                // N single-row batches → with window_rows pinned to 1, one window each.
                let batches: Vec<Result<ColumnBatch>> = (0..N_WINDOWS as i64)
                    .map(|k| {
                        Ok(ColumnBatch::new(
                            Arc::clone(&schema),
                            vec![Column::Int64(vec![Some(k + 1)])],
                        )
                        .unwrap())
                    })
                    .collect();
                Ok(Box::pin(futures::stream::iter(batches)))
            }
        }

        // The key makes each subject one row's, so the scan keeps no set of
        // seen solutions: what is charged and released is the windows alone.
        let tm = TriplesMap::new("#Store", "DIM_STORE")
            .with_declared_key(["STORE_KEY"])
            .with_subject_template("http://ex/store/{STORE_KEY}")
            .with_class("http://ex/Store")
            .with_predicate_object(PredicateObjectMap {
                predicate_map: PredicateMap::constant("http://ex/storeKey"),
                object_map: ObjectMap::column("STORE_KEY"),
            });
        let mapping = Arc::new(CompiledR2rmlMapping::new(vec![tm]));
        let snapshot = fluree_db_core::LedgerSnapshot::genesis("test:main");
        let vars = VarRegistry::new();
        let provider = ManyRowsProvider;

        let cancel = QueryCancellation::new();
        // Between one window (~528 B) and the naive cumulative (64×528 ≈ 34 KB): the
        // pre-fix counter crosses this within ~16 windows; released windows never do.
        cancel.set_memory_limit(8000);
        let mut ctx = ExecutionContext::new(&snapshot, &vars).with_cancellation(cancel);
        ctx.r2rml_table_provider = Some(&provider);

        let pattern =
            R2rmlPattern::new("gs:main", VarId(0), Some(VarId(2))).with_predicate_var(VarId(1));
        let mut op = R2rmlScanOperator::new(Box::new(EmptyOperator::new()), pattern);
        op.mapping = Some(Arc::clone(&mapping));

        let mut progress = op
            .build_progress(&ctx, Batch::single_empty())
            .await
            .expect("build_progress")
            .expect("wildcard crawl resolves the one TriplesMap");
        let num_cols = op.schema().len();
        let mut columns: Vec<Vec<Binding>> = (0..num_cols).map(|_| Vec::new()).collect();

        let mut windows = 0usize;
        loop {
            progress.window_rows = 1; // pin one row per window (bypass geometric growth) — env-free.
            let more = op
                .advance_one_window(&ctx, &mut progress, num_cols, &mut columns)
                .await
                .expect("a bounded-resident streaming scan must NOT false-abort on the budget");
            // Simulate the consumer draining the emitted batch so nothing accumulates
            // outside the released window charge.
            for c in &mut columns {
                c.clear();
            }
            // The window charge is released on hand-off, so live accounted memory
            // never approaches the naive cumulative — it stays within one window.
            assert!(
                ctx.mem_used() < 8000,
                "released window charge must keep live memory under budget, got {}",
                ctx.mem_used()
            );
            if !more {
                break;
            }
            // A step that builds a window leaves it to emit from the next one.
            if progress.emitting.is_some() {
                windows += 1;
            }
            assert!(windows < 1000, "safety bound");
        }
        assert!(
            windows >= N_WINDOWS,
            "the whole streaming scan must complete; got {windows} windows"
        );
    }

    /// The scan above without its key: the windows are released as before, but
    /// a keyless map's solutions are remembered for the pass, and that set is
    /// charged to the budget it lives under. Past it the scan aborts typed,
    /// before the table is through, rather than growing until the process runs
    /// out of memory.
    #[tokio::test]
    async fn a_dedupe_set_past_the_budget_aborts_typed() {
        use crate::r2rml::R2rmlTableProvider;
        use crate::seed::EmptyOperator;
        use crate::var_registry::VarRegistry;
        use fluree_db_core::QueryCancellation;
        use fluree_db_r2rml::mapping::{
            CompiledR2rmlMapping, ObjectMap, PredicateMap, PredicateObjectMap, TriplesMap,
        };
        use fluree_db_tabular::{BatchSchema, FieldInfo, FieldType};

        const N_WINDOWS: usize = 64;

        #[derive(Debug)]
        struct ManyRowsProvider;
        #[async_trait::async_trait]
        impl R2rmlTableProvider for ManyRowsProvider {
            async fn scan_table(
                &self,
                _graph_source_id: &str,
                _table_name: &str,
                _projection: &[String],
                _filters: &[crate::r2rml::ScanFilter],
                _topk: Option<&crate::r2rml::ScanTopK>,
                _as_of_t: Option<i64>,
            ) -> Result<ColumnBatchStream> {
                let schema = Arc::new(BatchSchema::new(vec![FieldInfo {
                    name: "STORE_KEY".to_string(),
                    field_type: FieldType::Int64,
                    nullable: true,
                    field_id: 1,
                }]));
                let batches: Vec<Result<ColumnBatch>> = (0..N_WINDOWS as i64)
                    .map(|k| {
                        Ok(ColumnBatch::new(
                            Arc::clone(&schema),
                            vec![Column::Int64(vec![Some(k + 1)])],
                        )
                        .unwrap())
                    })
                    .collect();
                Ok(Box::pin(futures::stream::iter(batches)))
            }
        }

        let tm = TriplesMap::new("#Store", "DIM_STORE")
            .with_subject_template("http://ex/store/{STORE_KEY}")
            .with_class("http://ex/Store")
            .with_predicate_object(PredicateObjectMap {
                predicate_map: PredicateMap::constant("http://ex/storeKey"),
                object_map: ObjectMap::column("STORE_KEY"),
            });
        let mapping = Arc::new(CompiledR2rmlMapping::new(vec![tm]));
        let snapshot = fluree_db_core::LedgerSnapshot::genesis("test:main");
        let vars = VarRegistry::new();
        let provider = ManyRowsProvider;
        let cancel = QueryCancellation::new();
        cancel.set_memory_limit(8000);
        let mut ctx = ExecutionContext::new(&snapshot, &vars).with_cancellation(cancel);
        ctx.r2rml_table_provider = Some(&provider);

        let pattern =
            R2rmlPattern::new("gs:main", VarId(0), Some(VarId(2))).with_predicate_var(VarId(1));
        let mut op = R2rmlScanOperator::new(Box::new(EmptyOperator::new()), pattern);
        op.mapping = Some(Arc::clone(&mapping));
        let mut progress = op
            .build_progress(&ctx, Batch::single_empty())
            .await
            .expect("build_progress")
            .expect("the wildcard resolves the one TriplesMap");
        assert!(progress.seen.is_some(), "a keyless map deduplicates");
        let num_cols = op.schema().len();
        let mut columns: Vec<Vec<Binding>> = (0..num_cols).map(|_| Vec::new()).collect();
        let mut windows = 0usize;
        let err = loop {
            progress.window_rows = 1;
            match op
                .advance_one_window(&ctx, &mut progress, num_cols, &mut columns)
                .await
            {
                Ok(more) => {
                    assert!(more, "the scan finished inside the budget");
                    for c in &mut columns {
                        c.clear();
                    }
                    // A step that builds a window leaves it to emit from the
                    // next one.
                    if progress.emitting.is_some() {
                        windows += 1;
                    }
                }
                Err(e) => break e,
            }
        };
        assert!(
            matches!(err, QueryError::MemoryBudgetExceeded { .. }),
            "the set past the budget must abort typed, got {err:?}"
        );
        assert!(windows < N_WINDOWS, "aborted after {windows} windows");
        // Releasing the pass returns the set's charge.
        op.retire_progress(&ctx, progress);
        assert!(ctx.mem_used() < 8000, "left charged: {}", ctx.mem_used());
    }

    /// #2462: a join inside one R2RML scan whose key has few distinct values.
    /// `?a ex:bucket ?k . ?b ex:bucket ?k` over one table whose `BUCKET`
    /// column takes `keys` values joins each produced row to every child row
    /// of its bucket, so one window of `rows` produced rows joins to
    /// `rows² / keys` output rows.
    mod many_to_many_join {
        use super::*;
        use crate::r2rml::R2rmlTableProvider;
        use crate::seed::{BatchReplayOperator, EmptyOperator};
        use crate::var_registry::VarRegistry;
        use fluree_db_core::{LedgerSnapshot, QueryCancellation, Tracker, TrackingOptions};
        use fluree_db_r2rml::mapping::{CompiledR2rmlMapping, PredicateMap};
        use fluree_db_tabular::{BatchSchema, FieldInfo, FieldType};

        const A: VarId = VarId(0);
        const K: VarId = VarId(1);
        const B: VarId = VarId(2);

        /// One table, `EVENTS`: `ID` 1..=rows and `BUCKET` = `ID % keys`.
        #[derive(Debug)]
        struct Events {
            rows: i64,
            keys: i64,
        }

        #[async_trait::async_trait]
        impl R2rmlTableProvider for Events {
            async fn scan_table(
                &self,
                _graph_source_id: &str,
                _table_name: &str,
                _projection: &[String],
                _filters: &[crate::r2rml::ScanFilter],
                _topk: Option<&crate::r2rml::ScanTopK>,
                _as_of_t: Option<i64>,
            ) -> Result<ColumnBatchStream> {
                let field = |name: &str, field_id| FieldInfo {
                    name: name.to_string(),
                    field_type: FieldType::Int64,
                    nullable: true,
                    field_id,
                };
                let schema = Arc::new(BatchSchema::new(vec![field("ID", 1), field("BUCKET", 2)]));
                let ids = 1..=self.rows;
                let batch = ColumnBatch::new(
                    schema,
                    vec![
                        Column::Int64(ids.clone().map(Some).collect()),
                        Column::Int64(ids.map(|id| Some(id % self.keys)).collect()),
                    ],
                )
                .unwrap();
                Ok(Box::pin(futures::stream::once(async move { Ok(batch) })))
            }
        }

        fn mapping() -> Arc<CompiledR2rmlMapping> {
            Arc::new(CompiledR2rmlMapping::new(vec![TriplesMap::new(
                "#Event", "EVENTS",
            )
            .with_subject_template("http://ex/event/{ID}")
            .with_predicate_object(PredicateObjectMap {
                predicate_map: PredicateMap::constant("http://ex/bucket"),
                object_map: ObjectMap::column("BUCKET"),
            })]))
        }

        /// `?subject ex:bucket ?object` over `child`, opened.
        fn scan(child: BoxedOperator, subject: VarId, object: VarId) -> R2rmlScanOperator {
            let pattern = R2rmlPattern::new("gs:main", subject, Some(object))
                .with_predicate("http://ex/bucket");
            let mut op = R2rmlScanOperator::new(child, pattern);
            op.mapping = Some(mapping());
            op.state = OperatorState::Open;
            op
        }

        /// The rows of `?a ex:bucket ?k`: the child the join's second scan
        /// reads, computed without the tracker and budget under test.
        async fn first_scan(provider: &Events) -> Vec<Batch> {
            let snapshot = LedgerSnapshot::genesis("test:main");
            let vars = VarRegistry::new();
            let mut ctx = ExecutionContext::new(&snapshot, &vars);
            ctx.r2rml_table_provider = Some(provider);
            let mut seed = EmptyOperator::new();
            seed.open(&ctx).await.unwrap();
            let mut op = scan(Box::new(seed), A, K);
            let mut batches = Vec::new();
            while let Some(batch) = op.next_batch(&ctx).await.unwrap() {
                batches.push(batch);
            }
            batches
        }

        /// `?b ex:bucket ?k` joined to `child` (the rows of `?a ex:bucket ?k`).
        async fn second_scan(child: Vec<Batch>, ctx: &ExecutionContext<'_>) -> R2rmlScanOperator {
            let schema: Arc<[VarId]> = Arc::from(vec![A, K].into_boxed_slice());
            let mut child = BatchReplayOperator::new(schema, child);
            child.open(ctx).await.unwrap();
            scan(Box::new(child), B, K)
        }

        /// The joined rows emitted so far: the scan charges one unit of fuel
        /// (a thousandth of one fuel) per row it emits, and nothing else here
        /// consumes any.
        fn emitted(tracker: &Tracker) -> usize {
            let fuel = tracker.tally().and_then(|t| t.fuel).unwrap_or(0.0);
            (fuel * 1000.0).round() as usize
        }

        fn fuel_tracker() -> Tracker {
            Tracker::new(TrackingOptions {
                track_fuel: true,
                ..TrackingOptions::default()
            })
        }

        /// A query cancelled after the join's first output batch stops there.
        /// The window's 64 rows join to 4,096; emitting them all before the
        /// next checkpoint (staging what did not fit in the batch) is what
        /// let a timeout run on to an out-of-memory kill.
        #[tokio::test]
        async fn a_cancel_between_output_batches_stops_the_join() {
            let provider = Events { rows: 64, keys: 1 };
            let child = first_scan(&provider).await;
            let snapshot = LedgerSnapshot::genesis("test:main");
            let vars = VarRegistry::new();
            let cancel = QueryCancellation::new();
            let tracker = fuel_tracker();
            let mut ctx = ExecutionContext::new(&snapshot, &vars)
                .with_cancellation(cancel.clone())
                .with_tracker(tracker.clone());
            ctx.r2rml_table_provider = Some(&provider);
            ctx.batch_size = 16;
            let mut op = second_scan(child, &ctx).await;

            let first = op.next_batch(&ctx).await.unwrap().expect("a first batch");
            assert_eq!(first.len(), 16);
            assert_eq!(
                emitted(&tracker),
                16,
                "one output batch of the window's 4,096-row join is emitted, not all of it"
            );

            cancel.cancel();
            let err = op
                .next_batch(&ctx)
                .await
                .expect_err("the cancel stops the join");
            assert!(matches!(err, QueryError::Cancelled { .. }), "got {err:?}");
            assert_eq!(emitted(&tracker), 16, "nothing is emitted after the cancel");
        }

        /// The memory budget is checked between the join's output batches too:
        /// once the query is past it (a consumer has retained what the scan
        /// handed it, say) the scan stops typed, with the rest of the window's
        /// join unemitted. The window is charged until its last row is out,
        /// and closing the scan returns that charge.
        #[tokio::test]
        async fn the_memory_budget_between_output_batches_stops_the_join() {
            let provider = Events { rows: 64, keys: 1 };
            let child = first_scan(&provider).await;
            let snapshot = LedgerSnapshot::genesis("test:main");
            let vars = VarRegistry::new();
            let cancel = QueryCancellation::new();
            const BUDGET: usize = 1 << 20;
            cancel.set_memory_limit(BUDGET);
            let tracker = fuel_tracker();
            let mut ctx = ExecutionContext::new(&snapshot, &vars)
                .with_cancellation(cancel.clone())
                .with_tracker(tracker.clone());
            ctx.r2rml_table_provider = Some(&provider);
            ctx.batch_size = 16;
            let mut op = second_scan(child, &ctx).await;
            let num_cols = op.schema().len();

            let first = op.next_batch(&ctx).await.unwrap().expect("a first batch");
            assert_eq!(first.len(), 16);
            assert_eq!(emitted(&tracker), 16);
            let window = 64 * num_cols * crate::context::BINDING_EST_BYTES;
            let held = cancel.allocated_bytes();
            assert!(
                held >= window,
                "the part-emitted window stays charged: {held} < {window}"
            );

            cancel.record_alloc(BUDGET);
            let err = op
                .next_batch(&ctx)
                .await
                .expect_err("the budget stops the join");
            assert!(
                matches!(err, QueryError::MemoryBudgetExceeded { .. }),
                "got {err:?}"
            );
            assert_eq!(emitted(&tracker), 16, "nothing is emitted past the budget");

            op.close();
            assert!(
                cancel.allocated_bytes() <= held - window + BUDGET,
                "closing the scan returns the window's charge: {} left",
                cancel.allocated_bytes()
            );
        }

        /// `EVENTS` again, read as batches of `batch_rows`, by a stream that
        /// holds a charge of `READ_AHEAD` bytes on the query's memory budget
        /// until it drops, as the Iceberg reader's decoded files do.
        #[derive(Debug)]
        struct ReadAhead {
            rows: i64,
            batch_rows: usize,
        }

        const READ_AHEAD: usize = 1 << 16;

        #[async_trait::async_trait]
        impl R2rmlTableProvider for ReadAhead {
            async fn scan_table(
                &self,
                _graph_source_id: &str,
                _table_name: &str,
                _projection: &[String],
                _filters: &[crate::r2rml::ScanFilter],
                _topk: Option<&crate::r2rml::ScanTopK>,
                _as_of_t: Option<i64>,
            ) -> Result<ColumnBatchStream> {
                unreachable!("the scan reads through scan_table_ordered")
            }

            async fn scan_table_ordered(
                &self,
                _graph_source_id: &str,
                _table_name: &str,
                _projection: &[String],
                _filters: &[crate::r2rml::ScanFilter],
                _topk: Option<&crate::r2rml::ScanTopK>,
                _as_of_t: Option<i64>,
                _order: crate::r2rml::ScanOrder,
                memory: &QueryCancellation,
            ) -> Result<ColumnBatchStream> {
                let field = |name: &str, field_id| FieldInfo {
                    name: name.to_string(),
                    field_type: FieldType::Int64,
                    nullable: true,
                    field_id,
                };
                let schema = Arc::new(BatchSchema::new(vec![field("ID", 1), field("BUCKET", 2)]));
                let ids: Vec<i64> = (1..=self.rows).collect();
                let batches: Vec<Result<ColumnBatch>> = ids
                    .chunks(self.batch_rows)
                    .map(|chunk| {
                        Ok(ColumnBatch::new(
                            Arc::clone(&schema),
                            vec![
                                Column::Int64(chunk.iter().copied().map(Some).collect()),
                                Column::Int64(chunk.iter().map(|_| Some(0)).collect()),
                            ],
                        )
                        .unwrap())
                    })
                    .collect();
                let mut charge = fluree_db_core::MemoryCharge::new(memory);
                charge.record(READ_AHEAD);
                Ok(Box::pin(futures::stream::iter(batches).map(move |batch| {
                    let _held = &charge;
                    batch
                })))
            }
        }

        /// A scan that meets its `LIMIT` lets go of the rest of the table
        /// then, not at `close()`: the file stream it was reading, and the
        /// read-ahead charged to the query with it, drop with the LIMIT's last
        /// batch, so nothing the query does after that runs with them on its
        /// budget.
        #[tokio::test]
        async fn a_scan_that_meets_its_limit_returns_its_read_ahead() {
            let provider = ReadAhead {
                rows: 64,
                batch_rows: 16,
            };
            let snapshot = LedgerSnapshot::genesis("test:main");
            let vars = VarRegistry::new();
            let cancel = QueryCancellation::new();
            let mut ctx = ExecutionContext::new(&snapshot, &vars).with_cancellation(cancel.clone());
            ctx.r2rml_table_provider = Some(&provider);
            ctx.batch_size = 16;
            let mut seed = EmptyOperator::new();
            seed.open(&ctx).await.unwrap();
            let mut op = scan(Box::new(seed), A, K);
            op.set_row_budget(16);

            let batch = op
                .next_batch(&ctx)
                .await
                .unwrap()
                .expect("the LIMIT's rows");
            assert_eq!(batch.len(), 16);
            assert_eq!(
                cancel.allocated_bytes(),
                0,
                "the stream's read-ahead is returned with the LIMIT's last batch"
            );
            assert!(op.next_batch(&ctx).await.unwrap().is_none());
        }

        /// Every joined row once, however the output is cut: the join run one
        /// output batch at a time over small windows matches the join emitted
        /// in one go, for a hash join (with a child row whose join var is
        /// unbound, which joins every produced row) and for a cross product.
        /// The map has no key, so each produced row also passes the pass's
        /// set of emitted solutions, once, before its first match.
        #[tokio::test]
        async fn a_join_cut_into_batches_emits_every_row_once() {
            let provider = Events { rows: 12, keys: 3 };
            let batches = first_scan(&provider).await;
            let schema = batches[0].schema().to_vec();
            let mut columns: Vec<Vec<Binding>> = schema
                .iter()
                .map(|v| {
                    batches
                        .iter()
                        .flat_map(|b| b.column(*v).unwrap().iter().cloned())
                        .collect()
                })
                .collect();
            // A child row binding `?a` with `?k` unbound.
            columns[schema.iter().position(|v| *v == A).unwrap()]
                .push(Binding::iri("http://ex/event/unbucketed"));
            columns[schema.iter().position(|v| *v == K).unwrap()].push(Binding::Unbound);
            let child = Batch::new(Arc::from(schema.into_boxed_slice()), columns).unwrap();
            assert_eq!(child.len(), 13);

            for (object, expected) in [(K, 12 * 4 + 12), (VarId(3), 12 * 13)] {
                let once = drive(&provider, &child, object, 1_000_000, 1_000_000).await;
                assert_eq!(once.len(), expected, "the join in one go");
                for (batch_size, window_rows) in [(1, 1), (5, 3), (7, 1), (4, 100)] {
                    let cut = drive(&provider, &child, object, batch_size, window_rows).await;
                    assert_eq!(
                        cut, once,
                        "batch size {batch_size}, windows of {window_rows} rows"
                    );
                }
            }
        }

        /// `?b ex:bucket ?object` joined to `child`, driven a window at a time
        /// with each window at most `window_rows` rows and each output batch
        /// at most `batch_size`, taken from the scan as a consumer would: the
        /// rows emitted, sorted.
        async fn drive(
            provider: &Events,
            child: &Batch,
            object: VarId,
            batch_size: usize,
            window_rows: usize,
        ) -> Vec<String> {
            let snapshot = LedgerSnapshot::genesis("test:main");
            let vars = VarRegistry::new();
            let mut ctx = ExecutionContext::new(&snapshot, &vars);
            ctx.r2rml_table_provider = Some(provider);
            ctx.batch_size = batch_size;
            let schema: Arc<[VarId]> = Arc::from(child.schema().to_vec().into_boxed_slice());
            let mut op = scan(
                Box::new(BatchReplayOperator::new(schema, Vec::new())),
                B,
                object,
            );
            let mut progress = op
                .build_progress(&ctx, child.clone())
                .await
                .unwrap()
                .expect("the events map answers the pattern");
            assert!(progress.seen.is_some(), "a keyless map deduplicates");
            let num_cols = op.schema().len();
            let mut columns: Vec<Vec<Binding>> = (0..num_cols).map(|_| Vec::new()).collect();
            let mut rows = Vec::new();
            loop {
                progress.window_rows = window_rows;
                let more = op
                    .advance_one_window(&ctx, &mut progress, num_cols, &mut columns)
                    .await
                    .unwrap();
                assert!(columns[0].len() <= batch_size, "one output batch at most");
                for r in 0..columns[0].len() {
                    rows.push(format!(
                        "{:?}",
                        columns.iter().map(|c| &c[r]).collect::<Vec<_>>()
                    ));
                }
                for c in &mut columns {
                    c.clear();
                }
                if !more {
                    break;
                }
            }
            rows.sort();
            rows
        }
    }

    /// F-AUD-3 site A2 — the fact-as-parent build. `build_parent_lookup` transiently
    /// materializes a full parent-sized map; with a RefObjectMap whose parent is a
    /// FACT table this is tens of millions of entries, unbounded by the memo cap.
    /// The per-batch accounting + checkpoint makes a budget-exceeding build abort
    /// TYPED before the whole map is resident (a 1-byte ceiling trips on the first
    /// batch here) instead of OOMing.
    #[test]
    fn r3b_parent_build_budget_aborts_typed() {
        use crate::var_registry::VarRegistry;
        use fluree_db_core::{LedgerSnapshot, QueryCancellation};
        use fluree_db_r2rml::mapping::TriplesMap;

        let snapshot = LedgerSnapshot::genesis("test:main");
        let vars = VarRegistry::new();
        let cancel = QueryCancellation::new();
        cancel.set_memory_limit(1); // 1-byte ceiling.
        let ctx = ExecutionContext::new(&snapshot, &vars).with_cancellation(cancel);

        let parent_tm = TriplesMap::new("#Customer", "customers")
            .with_subject_template("http://ex/customer/{ID}");
        // One batch of rows is enough — the per-batch record_alloc crosses the ceiling
        // before any row is inserted, so the build aborts on the first batch.
        let batch = single_col_batch("ID", vec![Some(1), Some(2), Some(3)]);
        let err = build_lookup(&ctx, &parent_tm, &["ID".to_string()], vec![batch])
            .expect_err("the fact-parent build must trip the 1-byte budget");
        assert!(
            matches!(err, QueryError::MemoryBudgetExceeded { .. }),
            "fact-parent build must abort typed, got {err:?}"
        );
    }

    /// A two-column Int64 batch, for composite-FK tests.
    fn two_col_i64_batch(
        (n0, v0): (&str, Vec<Option<i64>>),
        (n1, v1): (&str, Vec<Option<i64>>),
    ) -> ColumnBatch {
        let schema = Arc::new(BatchSchema::new(vec![
            FieldInfo {
                name: n0.to_string(),
                field_type: FieldType::Int64,
                nullable: false,
                field_id: 1,
            },
            FieldInfo {
                name: n1.to_string(),
                field_type: FieldType::Int64,
                nullable: false,
                field_id: 2,
            },
        ]));
        ColumnBatch::new(schema, vec![Column::Int64(v0), Column::Int64(v1)]).unwrap()
    }

    #[test]
    fn composite_fk_disagreeing_name_order_resolves_via_canonical_join() {
        // MAJOR-1 (#1529 review): a composite FK whose child-declared column order
        // disagrees with its parent-sorted order. Before the fix the operator keyed
        // the parent index in parent-sorted order but probed it with the child key in
        // DECLARED order — transposed, so the edge was silently dropped as dangling.
        // With both sides routed through `canonical_join`, the edge resolves.
        use fluree_db_r2rml::mapping::{
            JoinCondition, ObjectMap, PredicateMap, PredicateObjectMap, RefObjectMap,
        };

        // Conditions ordered so that sorting by PARENT column reorders the pairs:
        // (child c_hi -> parent z_zone), (child c_lo -> parent a_area).
        let rom = RefObjectMap::with_conditions(
            "#Zone",
            vec![
                JoinCondition::new("c_hi", "z_zone"),
                JoinCondition::new("c_lo", "a_area"),
            ],
        );
        // Canonical (pairs sorted by parent): parent [a_area, z_zone], child [c_lo, c_hi].
        let (parent_cols, child_cols) = canonical_join(&rom).unwrap();
        assert_eq!(
            parent_cols,
            vec!["a_area".to_string(), "z_zone".to_string()]
        );
        assert_eq!(child_cols, vec!["c_lo".to_string(), "c_hi".to_string()]);

        let parent_tm = TriplesMap::new("#Zone", "zones")
            .with_subject_template("http://ex/zone/{z_zone}_{a_area}");
        // Parent row a_area=10, z_zone=99 -> subject http://ex/zone/99_10.
        let parent_batch =
            two_col_i64_batch(("a_area", vec![Some(10)]), ("z_zone", vec![Some(99)]));

        let snapshot = fluree_db_core::LedgerSnapshot::genesis("test:main");
        let vars = crate::var_registry::VarRegistry::new();
        let ctx = ExecutionContext::new(&snapshot, &vars);
        let lookup =
            Arc::new(build_lookup(&ctx, &parent_tm, &parent_cols, vec![parent_batch]).unwrap());
        let mut lookups: HashMap<LookupCacheKey, ParentIndex> = HashMap::new();
        lookups.insert(
            ("#Zone".to_string(), parent_cols.clone()),
            ParentIndex::Complete(lookup),
        );
        let shortcuts: HashMap<LookupCacheKey, RefShortcut> = HashMap::new();

        // Child row c_hi=99 (-> z_zone), c_lo=10 (-> a_area); child-DECLARED order is
        // [c_hi, c_lo], the transposition the old probe fell into.
        let child_batch = two_col_i64_batch(("c_hi", vec![Some(99)]), ("c_lo", vec![Some(10)]));
        let pom = PredicateObjectMap {
            predicate_map: PredicateMap::constant("http://ex/inZone"),
            object_map: ObjectMap::RefObjectMap(rom),
        };
        let obj =
            materialize_pom_object(&pom, &child_batch, 0, &lookups, &shortcuts).expect("no error");
        assert_eq!(
            obj.as_slice(),
            [RdfTerm::iri("http://ex/zone/99_10")],
            "composite FK with disagreeing name order must resolve via canonical_join"
        );
    }

    #[test]
    fn a_parent_lookup_holds_every_subject_a_join_key_mints() {
        // #1583: parent rows sharing join key 1 mint subjects b, a and b again;
        // the key holds a and b, sorted and distinct, whatever order the rows
        // (here b-a-b) arrive in, and the lookup counts two resident subjects.
        let parent_tm = TriplesMap::new("#Customer", "customers")
            .with_subject_template("http://ex/customer/{SID}");
        let schema = Arc::new(BatchSchema::new(vec![
            FieldInfo {
                name: "JK".to_string(),
                field_type: FieldType::Int64,
                nullable: false,
                field_id: 1,
            },
            FieldInfo {
                name: "SID".to_string(),
                field_type: FieldType::String,
                nullable: false,
                field_id: 2,
            },
        ]));
        let batch = ColumnBatch::new(
            schema,
            vec![
                Column::Int64(vec![Some(1), Some(1), Some(1)]),
                Column::String(vec![
                    Some("b".to_string()),
                    Some("a".to_string()),
                    Some("b".to_string()),
                ]),
            ],
        )
        .unwrap();

        let snapshot = fluree_db_core::LedgerSnapshot::genesis("test:main");
        let vars = crate::var_registry::VarRegistry::new();
        let ctx = ExecutionContext::new(&snapshot, &vars);
        let lookup = build_lookup(&ctx, &parent_tm, &["JK".to_string()], vec![batch]).unwrap();
        assert_eq!(
            lookup
                .lookup()
                .get(&["1".to_string()][..])
                .map(ParentSubjects::as_slice),
            Some(
                &[
                    RdfTerm::iri("http://ex/customer/a"),
                    RdfTerm::iri("http://ex/customer/b")
                ][..]
            ),
        );
        assert_eq!(lookup.subjects(), 2);
    }

    /// PR-5 soundness: the top-k pushdown must be declined whenever the scan
    /// carries a residual filter the operator enforces after emitting rows —
    /// otherwise the heap is fed pre-filter values and could prune files whose
    /// qualifying rows belong in the true top-k (silently dropping rows). A pure
    /// value scan (q046 shape) is eligible; a folded FILTER, a constant
    /// object/subject, or a same-subject star existence constraint declines.
    #[test]
    fn topk_declines_on_residual_filter() {
        let base = R2rmlPattern::new("gs:main", VarId(1), Some(VarId(2)))
            .with_predicate("http://ex/orderTotal");
        assert!(
            !topk_residual_filter_present(&base),
            "pure value scan is eligible"
        );

        let mut folded_filter = base.clone();
        folded_filter.consumed_filter = Some(crate::ir::Expression::Var(VarId(7)));
        assert!(topk_residual_filter_present(&folded_filter));

        let mut const_object = base.clone();
        const_object.object_constant = Some(ObjectConstant::Iri("http://ex/x".to_string()));
        assert!(topk_residual_filter_present(&const_object));

        let mut bound_subject = base.clone();
        bound_subject.subject_constant = Some("http://ex/o/1".to_string());
        assert!(topk_residual_filter_present(&bound_subject));

        let mut star_constraint = base.clone();
        star_constraint.star_constraints = vec![(
            "http://ex/isCurrent".to_string(),
            ObjectConstant::Scalar(ScanValue::Bool(true)),
        )];
        assert!(topk_residual_filter_present(&star_constraint));
    }

    /// The columns a top-k's bound requires non-null: the subject's (every
    /// placeholder, read from the template itself) and each star member's;
    /// none for a constant. A member no column decides (a reference, or a
    /// predicate with two object maps) gives none at all, so the directive is
    /// declined.
    #[test]
    fn topk_required_columns_name_what_a_solution_needs() {
        use fluree_db_r2rml::mapping::{PredicateMap, RefObjectMap, SubjectMap};
        let pom = |p: &str, om: ObjectMap| PredicateObjectMap {
            predicate_map: PredicateMap::constant(p),
            object_map: om,
        };
        let mut tm = TriplesMap::new("#V", "versions")
            .with_subject_template("http://ex/v/{id}/{from}")
            .with_predicate_object(pom("http://ex/amount", ObjectMap::column("AMT")))
            .with_predicate_object(pom("http://ex/city", ObjectMap::column("CITY")))
            .with_predicate_object(pom(
                "http://ex/label",
                ObjectMap::template("L-{code}", vec!["code".to_string()]),
            ))
            .with_predicate_object(pom("http://ex/kind", ObjectMap::constant_literal("v")))
            .with_predicate_object(pom(
                "http://ex/owner",
                ObjectMap::RefObjectMap(RefObjectMap::new("#P", "OWNER", "ID")),
            ))
            .with_predicate_object(pom("http://ex/alias", ObjectMap::column("A1")))
            .with_predicate_object(pom("http://ex/alias", ObjectMap::column("A2")));
        // The subject's columns are read from the template itself, not from
        // the list the builder (or a loader) fills in.
        tm.subject_map.template_columns.clear();
        let base = R2rmlPattern::new("gs:main", VarId(0), Some(VarId(1)))
            .with_predicate("http://ex/amount");
        let cols = |pattern: &R2rmlPattern| topk_required_columns(pattern, &tm);
        assert_eq!(
            cols(&base),
            Some(vec![
                "AMT".to_string(),
                "from".to_string(),
                "id".to_string()
            ])
        );
        let star = |pred: &str| {
            base.clone()
                .with_star_bindings(vec![(pred.to_string(), VarId(2))])
        };
        assert_eq!(
            cols(&star("http://ex/city")),
            Some(vec![
                "AMT".to_string(),
                "CITY".to_string(),
                "from".to_string(),
                "id".to_string()
            ])
        );
        assert_eq!(
            cols(&star("http://ex/label")),
            Some(vec![
                "AMT".to_string(),
                "code".to_string(),
                "from".to_string(),
                "id".to_string()
            ])
        );
        assert_eq!(
            cols(&star("http://ex/kind")),
            Some(vec![
                "AMT".to_string(),
                "from".to_string(),
                "id".to_string()
            ])
        );
        assert_eq!(
            cols(&star("http://ex/owner")),
            None,
            "a reference may dangle"
        );
        assert_eq!(cols(&star("http://ex/alias")), None, "two object maps");

        let mut constant = tm.clone();
        constant.subject_map = SubjectMap::constant("http://ex/the");
        assert_eq!(
            topk_required_columns(&base, &constant),
            Some(vec!["AMT".to_string()])
        );
    }

    /// `set_topk` records no directive for a scan whose child binds a variable
    /// the scan produces: the join with the child drops the produced rows it
    /// does not match, after the heap saw them. Unrecorded (rather than
    /// declined at scan time), the scan stays eligible for the scan cache. A
    /// root scan and a child sharing no variable (a cross product, which every
    /// produced row survives) record it.
    #[test]
    fn topk_is_not_recorded_when_the_child_binds_a_produced_var() {
        use crate::seed::{BatchReplayOperator, EmptyOperator};
        use crate::sort::SortSpec;
        let (order, total) = (VarId(1), VarId(2));
        let pattern =
            R2rmlPattern::new("gs:main", order, Some(total)).with_predicate("http://ex/orderTotal");
        let child_binding = |var: VarId| -> BoxedOperator {
            Box::new(BatchReplayOperator::new(
                Arc::from(vec![var].into_boxed_slice()),
                Vec::new(),
            ))
        };
        let topk_of = |child: BoxedOperator| {
            let mut op = R2rmlScanOperator::new(child, pattern.clone());
            op.set_topk(&[SortSpec::desc(total)], 3);
            op.topk
        };
        assert_eq!(
            topk_of(Box::<EmptyOperator>::default()),
            Some((total, 3, false)),
            "a root scan records the directive"
        );
        assert_eq!(
            topk_of(child_binding(VarId(9))),
            Some((total, 3, false)),
            "a child sharing no variable records it"
        );
        assert_eq!(
            topk_of(child_binding(order)),
            None,
            "the child binds the subject"
        );
        assert_eq!(
            topk_of(child_binding(total)),
            None,
            "the child binds the sort variable"
        );
    }

    /// The scan-side top-k reaches `scan_table` only when every row the scan
    /// emits reaches this operator's output. A child that binds a variable the
    /// scan produces (a `VALUES` block, an earlier pattern) drops the produced
    /// rows it does not match, and a pushed filter may be applied only partly
    /// by the reader; either would feed the heap rows that are not in the
    /// result, so its k-th bound could prune files holding the true top-k.
    #[test]
    fn topk_reaches_the_scan_only_when_every_emitted_row_is_output() {
        use crate::ir::adapters::ScanPushdown;
        use crate::r2rml::{R2rmlTableProvider, ScanCmpOp, ScanValue};
        use crate::seed::{BatchReplayOperator, EmptyOperator};
        use crate::var_registry::VarRegistry;
        use fluree_db_r2rml::mapping::{
            CompiledR2rmlMapping, ObjectMap, PredicateMap, PredicateObjectMap, TriplesMap,
        };
        use fluree_db_tabular::{BatchSchema, FieldInfo, FieldType};
        use std::sync::Mutex;

        /// Records whether each scan received a top-k directive.
        #[derive(Debug, Default)]
        struct TopkRecorder {
            topk: Mutex<Vec<bool>>,
        }
        #[async_trait::async_trait]
        impl R2rmlTableProvider for TopkRecorder {
            async fn scan_table(
                &self,
                _graph_source_id: &str,
                _table_name: &str,
                _projection: &[String],
                _filters: &[crate::r2rml::ScanFilter],
                topk: Option<&crate::r2rml::ScanTopK>,
                _as_of_t: Option<i64>,
            ) -> Result<ColumnBatchStream> {
                self.topk.lock().unwrap().push(topk.is_some());
                let schema = Arc::new(BatchSchema::new(vec![FieldInfo {
                    name: "ID".to_string(),
                    field_type: FieldType::Int64,
                    nullable: false,
                    field_id: 1,
                }]));
                let batch = ColumnBatch::new(schema, vec![Column::Int64(vec![Some(1)])]).unwrap();
                Ok(Box::pin(futures::stream::once(async move { Ok(batch) })))
            }
        }

        let tm = TriplesMap::new("#Person", "people")
            .with_subject_template("http://ex/person/{ID}")
            .with_predicate_object(PredicateObjectMap {
                predicate_map: PredicateMap::constant("http://ex/id"),
                object_map: ObjectMap::column("ID"),
            });
        let mapping = Arc::new(CompiledR2rmlMapping::new(vec![tm]));
        let snapshot = fluree_db_core::LedgerSnapshot::genesis("test:main");
        let vars = VarRegistry::new();
        let base =
            R2rmlPattern::new("gs:main", VarId(0), Some(VarId(1))).with_predicate("http://ex/id");

        // Whether `scan_table` saw a top-k for `ORDER BY DESC(?id) LIMIT 2` over
        // `pattern`, under a child of `child_schema` passing `child_batch`,
        // where the table is keyed by the subject's column (`keyed`) or not.
        let scan_saw_topk_keyed = |pattern: R2rmlPattern,
                                   child: BoxedOperator,
                                   child_batch: Batch,
                                   keyed: bool|
         -> bool {
            let provider = TopkRecorder::default();
            {
                let mut ctx = ExecutionContext::new(&snapshot, &vars);
                ctx.r2rml_table_provider = Some(&provider);
                let mut op = R2rmlScanOperator::new(child, pattern);
                op.mapping = Some(Arc::clone(&mapping));
                if keyed {
                    op.key_evidence = TableKeyEvidence::assume_keyed_by_subjects(&mapping);
                }
                op.set_topk(&[crate::sort::SortSpec::desc(VarId(1))], 2);
                futures::executor::block_on(op.build_progress(&ctx, child_batch))
                    .expect("build_progress");
            }
            let seen = provider.topk.lock().unwrap();
            assert_eq!(seen.len(), 1, "one scan of the one table");
            seen[0]
        };
        let scan_saw_topk = |pattern: R2rmlPattern, child: BoxedOperator, child_batch: Batch| {
            scan_saw_topk_keyed(pattern, child, child_batch, true)
        };

        assert!(
            scan_saw_topk(
                base.clone(),
                Box::<EmptyOperator>::default(),
                Batch::single_empty()
            ),
            "under the seed every emitted row is output: the top-k is pushed"
        );
        assert!(
            !scan_saw_topk_keyed(
                base.clone(),
                Box::<EmptyOperator>::default(),
                Batch::single_empty(),
                false
            ),
            "with no key, rows of one subject can repeat a solution the scan \
             emits once: no top-k"
        );

        let schema: Arc<[VarId]> = Arc::from(vec![VarId(0)].into_boxed_slice());
        let child_batch = Batch::new(
            Arc::clone(&schema),
            vec![vec![Binding::iri("http://ex/person/1")]],
        )
        .unwrap();
        assert!(
            !scan_saw_topk(
                base.clone(),
                Box::new(BatchReplayOperator::new(schema, Vec::new())),
                child_batch
            ),
            "a child binding the subject drops unmatched rows: no top-k"
        );

        let mut pushed = base.clone();
        pushed.scan_filters.push(ScanPushdown {
            var: VarId(1),
            op: ScanCmpOp::In,
            value: ScanValue::Set(vec![ScanValue::Int(5), ScanValue::Int(2500)]),
        });
        assert!(
            !scan_saw_topk(
                pushed,
                Box::<EmptyOperator>::default(),
                Batch::single_empty()
            ),
            "a pushed filter the reader may apply only partly: no top-k"
        );
    }

    /// A provider for the key-pushdown tests: records each scan's table and
    /// filters, and returns one batch of `ID` (and `B`) values, unfiltered (the
    /// operator's join is the exact check).
    mod key_push {
        use super::*;
        use crate::r2rml::{R2rmlTableProvider, ScanCmpOp, ScanFilter};
        use crate::seed::BatchReplayOperator;
        use crate::var_registry::VarRegistry;
        use fluree_db_r2rml::mapping::{CompiledR2rmlMapping, TriplesMap};
        use fluree_db_tabular::{BatchSchema, FieldInfo, FieldType};
        use std::sync::Mutex;

        #[derive(Debug, Default)]
        pub(super) struct Recorder {
            pub scans: Mutex<Vec<(String, Vec<ScanFilter>)>>,
            /// The row count the provider reports knowing, if any.
            pub known_rows: Option<u64>,
        }
        #[async_trait::async_trait]
        impl R2rmlTableProvider for Recorder {
            async fn known_row_count(
                &self,
                _graph_source_id: &str,
                _table_name: &str,
                _as_of_t: Option<i64>,
            ) -> Result<Option<u64>> {
                Ok(self.known_rows)
            }

            async fn scan_table(
                &self,
                _graph_source_id: &str,
                table_name: &str,
                _projection: &[String],
                filters: &[ScanFilter],
                _topk: Option<&crate::r2rml::ScanTopK>,
                _as_of_t: Option<i64>,
            ) -> Result<ColumnBatchStream> {
                self.scans
                    .lock()
                    .unwrap()
                    .push((table_name.to_string(), filters.to_vec()));
                let field = |name: &str, id| FieldInfo {
                    name: name.to_string(),
                    field_type: FieldType::Int64,
                    nullable: false,
                    field_id: id,
                };
                let schema = Arc::new(BatchSchema::new(vec![field("ID", 1), field("B", 2)]));
                let ids: Vec<Option<i64>> = (1..=5).map(Some).collect();
                let bs: Vec<Option<i64>> = (1..=5).map(|i| Some(i * 10)).collect();
                let batch =
                    ColumnBatch::new(schema, vec![Column::Int64(ids), Column::Int64(bs)]).unwrap();
                Ok(Box::pin(futures::stream::once(async move { Ok(batch) })))
            }
        }

        fn people(template: &str) -> Arc<CompiledR2rmlMapping> {
            let tm = TriplesMap::new("#Person", "people")
                .with_subject_template(template)
                .with_predicate_object(PredicateObjectMap {
                    predicate_map: PredicateMap::constant("http://ex/id"),
                    object_map: ObjectMap::column("ID"),
                });
            Arc::new(CompiledR2rmlMapping::new(vec![tm]))
        }

        fn subjects(bindings: Vec<Binding>) -> Batch {
            let schema: Arc<[VarId]> = Arc::from(vec![VarId(0)].into_boxed_slice());
            Batch::new(schema, vec![bindings]).unwrap()
        }

        /// Scan `?s ex:id ?id` under one child batch binding `?s`; the scans
        /// the provider saw and the `(?s, ?id)` rows produced.
        type Scans = Vec<(String, Vec<ScanFilter>)>;

        pub(super) fn run(template: &str, child: Batch) -> (Scans, Vec<(String, i64)>) {
            let snapshot = fluree_db_core::LedgerSnapshot::genesis("test:main");
            let vars = VarRegistry::new();
            let provider = Recorder::default();
            let mut rows = Vec::new();
            {
                let mut ctx = ExecutionContext::new(&snapshot, &vars);
                ctx.r2rml_table_provider = Some(&provider);
                let schema = child.schema_arc();
                let mut replay = BatchReplayOperator::new(Arc::clone(&schema), vec![child]);
                futures::executor::block_on(replay.open(&ctx)).unwrap();
                let pattern = R2rmlPattern::new("gs:main", VarId(0), Some(VarId(1)))
                    .with_predicate("http://ex/id");
                let mut op = R2rmlScanOperator::new(Box::new(replay), pattern);
                op.mapping = Some(people(template));
                op.state = OperatorState::Open;
                while let Some(batch) = futures::executor::block_on(op.next_batch(&ctx)).unwrap() {
                    for row in 0..batch.len() {
                        let s = batch.column(VarId(0)).unwrap()[row].clone();
                        let id = batch.column(VarId(1)).unwrap()[row].clone();
                        let Binding::Iri(s) = s else { panic!("{s:?}") };
                        let Binding::Lit { val, .. } = id else {
                            panic!("{id:?}")
                        };
                        // An un-annotated column reads as its lexical text.
                        let fluree_db_core::FlakeValue::String(id) = val else {
                            panic!("{val:?}")
                        };
                        rows.push((s.to_string(), id.parse().unwrap()));
                    }
                }
            }
            rows.sort();
            let scans = provider.scans.into_inner().unwrap();
            (scans, rows)
        }

        fn keys(filter: &ScanFilter) -> (String, ScanCmpOp, Vec<String>) {
            let raw = |v: &ScanValue| match v {
                ScanValue::TemplateKey(k) => k.clone(),
                other => panic!("not a template key: {other:?}"),
            };
            let values = match &filter.value {
                ScanValue::Set(members) => members.iter().map(raw).collect(),
                other => vec![raw(other)],
            };
            (filter.column.clone(), filter.op, values)
        }

        /// The subjects a child window binds narrow the scan to their template
        /// keys: an IRI the template cannot produce and a literal add none,
        /// duplicates collapse, and the answers are the join's as before.
        #[test]
        fn a_bound_subject_set_pushes_its_keys() {
            let child = subjects(vec![
                Binding::iri("http://ex/person/2"),
                Binding::iri("http://ex/person/4"),
                Binding::iri("http://other/9"),
                Binding::lit(
                    fluree_db_core::FlakeValue::Long(3),
                    fluree_db_core::Sid::new(2, "long"),
                ),
                Binding::iri("http://ex/person/2"),
            ]);
            let (scans, rows) = run("http://ex/person/{ID}", child);
            assert_eq!(scans.len(), 1);
            let pushed: Vec<_> = scans[0].1.iter().map(keys).collect();
            assert_eq!(
                pushed,
                [(
                    "ID".to_string(),
                    ScanCmpOp::In,
                    vec!["2".to_string(), "4".to_string()]
                )]
            );
            assert_eq!(
                rows,
                [
                    ("http://ex/person/2".to_string(), 2),
                    ("http://ex/person/2".to_string(), 2),
                    ("http://ex/person/4".to_string(), 4),
                ]
            );
        }

        /// A table of `rows` rows, `ID` 1 up, for the [`JoinFilter`] tests; the
        /// filters a scan is given are not applied.
        #[derive(Debug)]
        struct Wide {
            rows: i64,
        }
        #[async_trait::async_trait]
        impl R2rmlTableProvider for Wide {
            async fn scan_table(
                &self,
                _graph_source_id: &str,
                _table_name: &str,
                _projection: &[String],
                _filters: &[ScanFilter],
                _topk: Option<&crate::r2rml::ScanTopK>,
                _as_of_t: Option<i64>,
            ) -> Result<ColumnBatchStream> {
                let field = FieldInfo {
                    name: "ID".to_string(),
                    field_type: FieldType::Int64,
                    nullable: false,
                    field_id: 1,
                };
                let schema = Arc::new(BatchSchema::new(vec![field]));
                let ids = Column::Int64((1..=self.rows).map(Some).collect());
                let batch = ColumnBatch::new(schema, vec![ids]).unwrap();
                Ok(Box::pin(futures::stream::once(async move { Ok(batch) })))
            }
        }

        /// What [`joined`] saw: the output rows, the most rows one window
        /// materialized, and whether later windows would still collect a
        /// filter.
        struct Joined {
            rows: Vec<String>,
            most_materialized: usize,
            still_pays: bool,
        }

        /// Scan `?s ex:ref ?o` (`http://ex/s/{ID}` to the IRI `http://ex/o/{ID}`)
        /// over `table_rows` rows, under one child window binding `var`.
        fn joined(var: VarId, child: Vec<Binding>, table_rows: i64, key_pushdown: bool) -> Joined {
            joined_as(TermType::Iri, var, child, table_rows, key_pushdown)
        }

        /// The binding a child row gives `kind` (`s` or `o`) of row `id` in a
        /// [`joined_as`] scan minting `term_type`: an IRI, or a blank node
        /// bound as the IRI `_:{id}`.
        fn bound(term_type: TermType, kind: &str, id: i64) -> Binding {
            match term_type {
                TermType::BlankNode => Binding::iri(format!("_:{kind}{id}")),
                _ => Binding::iri(format!("http://ex/{kind}/{id}")),
            }
        }

        /// [`joined`], minting the subject and the object as `term_type`: for
        /// a blank node, from the templates `s{ID}` and `o{ID}`.
        fn joined_as(
            term_type: TermType,
            var: VarId,
            child: Vec<Binding>,
            table_rows: i64,
            key_pushdown: bool,
        ) -> Joined {
            let snapshot = fluree_db_core::LedgerSnapshot::genesis("test:main");
            let vars = VarRegistry::new();
            let provider = Wide { rows: table_rows };
            let mut ctx = ExecutionContext::new(&snapshot, &vars);
            ctx.r2rml_table_provider = Some(&provider);
            let (subject, object) = match term_type {
                TermType::BlankNode => ("s{ID}", "o{ID}"),
                _ => ("http://ex/s/{ID}", "http://ex/o/{ID}"),
            };
            let mut tm = TriplesMap::new("#Wide", "wide")
                .with_subject_template(subject)
                .with_predicate_object(PredicateObjectMap {
                    predicate_map: PredicateMap::constant("http://ex/ref"),
                    object_map: ObjectMap::Template {
                        template: object.to_string(),
                        columns: vec!["ID".to_string()],
                        term_type,
                        datatype: None,
                        language: None,
                        iri_escape: IriEscape::default(),
                    },
                });
            tm.subject_map.term_type = term_type;
            let schema: Arc<[VarId]> = Arc::from(vec![var].into_boxed_slice());
            let child = Batch::new(Arc::clone(&schema), vec![child]).unwrap();
            let mut replay = BatchReplayOperator::new(schema, vec![child]);
            futures::executor::block_on(replay.open(&ctx)).unwrap();
            let pattern = R2rmlPattern::new("gs:main", VarId(0), Some(VarId(1)))
                .with_predicate("http://ex/ref");
            let mut op = R2rmlScanOperator::new(Box::new(replay), pattern);
            op.mapping = Some(Arc::new(CompiledR2rmlMapping::new(vec![tm])));
            op.key_pushdown = key_pushdown;
            op.state = OperatorState::Open;
            let mut rows = Vec::new();
            while let Some(batch) = futures::executor::block_on(op.next_batch(&ctx)).unwrap() {
                for row in 0..batch.len() {
                    let cell = |v| format!("{:?}", batch.column(v).unwrap()[row]);
                    rows.push(format!("{} {}", cell(VarId(0)), cell(VarId(1))));
                }
            }
            rows.sort();
            Joined {
                rows,
                most_materialized: op.max_window_produced,
                still_pays: op.join_filter_pays,
            }
        }

        /// A child window of more IRIs than a key push carries still drops the
        /// rows it cannot join before they are built, whichever of the subject
        /// and the object it binds, and whether the map mints IRIs or blank
        /// nodes (bound as the IRI `_:{id}`, which the filter looks up as the
        /// encoder binds it); the answer is the unfiltered scan's.
        #[test]
        fn rows_no_child_row_can_join_are_not_materialized() {
            let past_cap = crate::r2rml::in_pushdown_max() as i64 + 500;
            for term_type in [TermType::Iri, TermType::BlankNode] {
                for (var, kind) in [(VarId(0), "s"), (VarId(1), "o")] {
                    let case = format!("{term_type:?} {kind}");
                    // Every third IRI is one the table does not hold, and one
                    // repeats.
                    let child = || -> Vec<Binding> {
                        (1..=past_cap)
                            .map(|i| bound(term_type, kind, i * 3))
                            .chain([bound(term_type, kind, 3)])
                            .collect()
                    };
                    let on = joined_as(term_type, var, child(), past_cap * 2, true);
                    let off = joined_as(term_type, var, child(), past_cap * 2, false);
                    let held = (past_cap * 2 / 3) as usize;
                    assert_eq!(on.rows, off.rows, "{case}");
                    assert_eq!(on.rows.len(), held + 1, "{case}: one child row repeats");
                    assert_eq!(on.most_materialized, held, "{case}");
                    assert_eq!(off.most_materialized, past_cap as usize * 2, "{case}");
                    assert!(on.still_pays, "{case}: it dropped two rows in three");
                }
            }
        }

        /// The filter says nothing where a child row can join a row outside
        /// it: an unbound row joins every row, and a literal object can join a
        /// literal. A literal or poisoned subject joins none, and drops none.
        #[test]
        fn a_child_that_joins_beyond_its_iris_filters_nothing() {
            let iri = |kind: &str| Binding::iri(format!("http://ex/{kind}/2"));
            let lit = || {
                Binding::lit(
                    fluree_db_core::FlakeValue::Long(3),
                    fluree_db_core::Sid::new(2, "long"),
                )
            };
            for (var, kind, other, materialized, rows) in [
                (VarId(0), "s", Binding::Unbound, 10, 11),
                (VarId(1), "o", Binding::Unbound, 10, 11),
                (VarId(1), "o", lit(), 10, 1),
                (VarId(0), "s", lit(), 1, 1),
                (VarId(0), "s", Binding::Poisoned, 1, 1),
                (VarId(1), "o", Binding::Poisoned, 1, 1),
            ] {
                let child = vec![iri(kind), other.clone()];
                let on = joined(var, child.clone(), 10, true);
                let off = joined(var, child, 10, false);
                assert_eq!(on.rows, off.rows, "{kind} {other:?}");
                assert_eq!(on.rows.len(), rows, "{kind} {other:?}");
                assert_eq!(on.most_materialized, materialized, "{kind} {other:?}");
            }
        }

        /// A window whose join keeps its rows stops later windows from paying
        /// to collect a filter; one few enough to push never does.
        #[test]
        fn a_join_that_keeps_its_rows_stops_collecting_filters() {
            let past_cap = crate::r2rml::in_pushdown_max() as i64 + 1;
            let child = |n: i64| -> Vec<Binding> {
                (1..=n)
                    .map(|i| Binding::iri(format!("http://ex/s/{i}")))
                    .collect()
            };
            let all = joined(VarId(0), child(past_cap), past_cap, true);
            assert_eq!(all.rows.len(), past_cap as usize);
            assert!(!all.still_pays);
            let few = joined(VarId(0), child(5), 5, true);
            assert_eq!(few.rows.len(), 5);
            assert!(few.still_pays);
        }

        /// When no subject the child binds is one the map's template produces,
        /// the map yields nothing the join keeps: its table is not read.
        #[test]
        fn a_map_producing_none_of_the_subjects_is_not_scanned() {
            let child = subjects(vec![
                Binding::iri("http://other/2"),
                Binding::iri("http://ex/person/"),
            ]);
            let (scans, rows) = run("http://ex/person/{ID}/x", child);
            assert!(scans.is_empty(), "{scans:?}");
            assert!(rows.is_empty());
        }

        /// A row leaving the subject unbound joins every produced row, so
        /// nothing is pushed; nor through a template that cannot be reversed.
        #[test]
        fn an_unbound_subject_or_an_irreversible_template_pushes_nothing() {
            let child = subjects(vec![Binding::iri("http://ex/person/2"), Binding::Unbound]);
            let (scans, rows) = run("http://ex/person/{ID}", child);
            assert!(scans[0].1.is_empty(), "{scans:?}");
            assert_eq!(rows.len(), 5 + 1, "the unbound row joins all five");

            let child = subjects(vec![Binding::iri("http://ex/person/2;20")]);
            let (scans, rows) = run("http://ex/person/{ID};{B}", child);
            assert!(scans[0].1.is_empty(), "{scans:?}");
            assert_eq!(rows, [("http://ex/person/2;20".to_string(), 2)]);
        }

        /// A composite key pushes one filter per column: the per-column sets
        /// keep a superset of the bound pairs, and the join keeps the pairs.
        #[test]
        fn a_composite_key_pushes_one_filter_per_column() {
            let child = subjects(vec![
                Binding::iri("http://ex/p/1/10"),
                Binding::iri("http://ex/p/3/40"),
            ]);
            let (scans, rows) = run("http://ex/p/{ID}/{B}", child);
            let mut pushed: Vec<_> = scans[0].1.iter().map(keys).collect();
            pushed.sort_by(|a, b| a.0.cmp(&b.0));
            assert_eq!(
                pushed,
                [
                    (
                        "B".to_string(),
                        ScanCmpOp::In,
                        vec!["10".to_string(), "40".to_string()]
                    ),
                    (
                        "ID".to_string(),
                        ScanCmpOp::In,
                        vec!["1".to_string(), "3".to_string()]
                    ),
                ]
            );
            assert_eq!(rows, [("http://ex/p/1/10".to_string(), 1)]);
        }

        /// A row count the provider already knows decides the push without the
        /// learning detour: a table too large to cache takes the keys every
        /// window; one that fits is read unfiltered once and replayed.
        #[test]
        fn a_known_row_count_decides_the_push() {
            let pushes = |known_rows: u64| -> Vec<bool> {
                let snapshot = fluree_db_core::LedgerSnapshot::genesis("test:main");
                let vars = VarRegistry::new();
                let provider = Recorder {
                    known_rows: Some(known_rows),
                    ..Recorder::default()
                };
                {
                    let mut ctx = ExecutionContext::new(&snapshot, &vars);
                    ctx.r2rml_table_provider = Some(&provider);
                    let pattern = R2rmlPattern::new("gs:main", VarId(0), Some(VarId(1)))
                        .with_predicate("http://ex/id");
                    let schema: Arc<[VarId]> = Arc::from(vec![VarId(0)].into_boxed_slice());
                    let child = BatchReplayOperator::new(schema, Vec::new());
                    let mut op = R2rmlScanOperator::new(Box::new(child), pattern);
                    op.mapping = Some(people("http://ex/person/{ID}"));
                    for k in 1..=3 {
                        let child = subjects(vec![Binding::iri(format!("http://ex/person/{k}"))]);
                        futures::executor::block_on(op.build_progress(&ctx, child)).unwrap();
                    }
                }
                let scans = provider.scans.into_inner().unwrap();
                scans.iter().map(|(_, f)| !f.is_empty()).collect()
            };
            let large = materialize_window_rows() as u64 + 1;
            assert_eq!(
                pushes(large),
                [true, true, true],
                "too large to cache: every window"
            );
            assert_eq!(
                pushes(10),
                [false],
                "fits: read once unfiltered, then replayed"
            );
        }

        /// The perf guard: a table the scan cache would hold is pushed into on
        /// the first child window only. The second reads it unfiltered, which
        /// caches it (it is small), and the third replays the cache without a
        /// scan. Once the table is known to be too large to cache, every window
        /// pushes.
        #[test]
        fn a_cacheable_table_is_pushed_into_once_then_cached() {
            let snapshot = fluree_db_core::LedgerSnapshot::genesis("test:main");
            let vars = VarRegistry::new();
            let provider = Recorder::default();
            let large_scans = {
                let mut ctx = ExecutionContext::new(&snapshot, &vars);
                ctx.r2rml_table_provider = Some(&provider);
                let new_op = || {
                    let pattern = R2rmlPattern::new("gs:main", VarId(0), Some(VarId(1)))
                        .with_predicate("http://ex/id");
                    let schema: Arc<[VarId]> = Arc::from(vec![VarId(0)].into_boxed_slice());
                    let child = BatchReplayOperator::new(schema, Vec::new());
                    let mut op = R2rmlScanOperator::new(Box::new(child), pattern);
                    op.mapping = Some(people("http://ex/person/{ID}"));
                    op
                };
                let mut op = new_op();
                for k in 1..=3 {
                    let child = subjects(vec![Binding::iri(format!("http://ex/person/{k}"))]);
                    futures::executor::block_on(op.build_progress(&ctx, child)).unwrap();
                }
                let small = provider.scans.lock().unwrap().len();
                let mut op = new_op();
                let projection = vec!["ID".to_string()];
                op.key_push_seen
                    .insert(("people".to_string(), projection), KeyPushSeen::Large);
                for k in 1..=2 {
                    let child = subjects(vec![Binding::iri(format!("http://ex/person/{k}"))]);
                    futures::executor::block_on(op.build_progress(&ctx, child)).unwrap();
                }
                provider.scans.lock().unwrap().len() - small
            };
            let scans = provider.scans.into_inner().unwrap();
            let pushed: Vec<bool> = scans.iter().map(|(_, f)| !f.is_empty()).collect();
            assert_eq!(
                pushed,
                [true, false, true, true],
                "window 1 pushes, 2 reads to cache, 3 replays; a large table pushes every window"
            );
            assert_eq!(large_scans, 2);
        }
    }

    /// The parent of a RefObjectMap read by the keys each window needs (#2239).
    mod parent_probe {
        use super::*;
        use crate::r2rml::{R2rmlTableProvider, ScanCmpOp, ScanFilter};
        use crate::seed::EmptyOperator;
        use crate::var_registry::VarRegistry;
        use fluree_db_r2rml::mapping::{CompiledR2rmlMapping, RefObjectMap, TriplesMap};
        use fluree_db_tabular::{BatchSchema, FieldInfo, FieldType};
        use std::sync::Mutex;

        /// `orders` (OID, CUST_ID) referencing `customers` (ID, VID): every
        /// customer `ID` has three rows, `VID` = 10·ID+2, 10·ID+1 and 10·ID+2
        /// again, so a key matches two subjects (#1583), one of them minted
        /// twice. The provider applies `Eq`/`In` key filters exactly, as the
        /// reader does.
        #[derive(Debug)]
        struct Tables {
            cust_ids: Vec<i64>,
            /// A second reference from `orders` to `customers`, `BILL_ID`.
            bill_ids: Option<Vec<i64>>,
            /// `suppliers` (SID, SUPP_CUST) rows' references to `customers`.
            supp_cust: Vec<i64>,
            customers: Vec<i64>,
            /// Each `customers` data file's `ID` bounds (min, max), when the
            /// provider reports scan file counts: a file is read when a key
            /// falls within its bounds, as min/max pruning decides.
            files: Option<Vec<(i64, i64)>>,
            /// When set, every customer `ID` has this many rows with distinct
            /// `VID`s (1000·ID + 0, 1, …) instead of the two-plus-a-repeat above.
            fan: Option<i64>,
            /// `customers` as data files of `(ID, VID)` rows, read the way a
            /// provider that prunes by file bounds alone reads them: a keyed
            /// read returns every row of each file whose `ID` bounds admit a
            /// key, not only the keys' rows. Replaces `customers` and `files`.
            customer_files: Option<Vec<Vec<(i64, i64)>>>,
            scans: Mutex<Vec<(String, Vec<ScanFilter>)>>,
            /// The order each read through `scan_table_ordered` asked for; a
            /// read through plain `scan_table` records nothing here.
            orders: Mutex<Vec<(String, crate::r2rml::ScanOrder)>>,
        }
        impl Tables {
            fn new(cust_ids: Vec<i64>, customers: Vec<i64>) -> Self {
                Self {
                    cust_ids,
                    bill_ids: None,
                    supp_cust: Vec::new(),
                    customers,
                    files: None,
                    fan: None,
                    customer_files: None,
                    scans: Mutex::new(Vec::new()),
                    orders: Mutex::new(Vec::new()),
                }
            }
            fn with_fan(mut self, fan: i64) -> Self {
                self.fan = Some(fan);
                self
            }
            fn with_files(mut self, files: Vec<(i64, i64)>) -> Self {
                self.files = Some(files);
                self
            }
            fn with_bill_ids(mut self, bill_ids: Vec<i64>) -> Self {
                self.bill_ids = Some(bill_ids);
                self
            }
            fn with_suppliers(mut self, supp_cust: Vec<i64>) -> Self {
                self.supp_cust = supp_cust;
                self
            }
            fn with_customer_files(mut self, files: Vec<Vec<(i64, i64)>>) -> Self {
                self.customer_files = Some(files);
                self
            }
            /// The `customer_files` a read through `filters` selects, by
            /// their `ID` bounds.
            fn selected_customer_files(&self, filters: &[ScanFilter]) -> Vec<&Vec<(i64, i64)>> {
                let keys: Vec<i64> = filtered_keys(filters)
                    .iter()
                    .map(|k| k.parse().unwrap())
                    .collect();
                self.customer_files
                    .iter()
                    .flatten()
                    .filter(|file| {
                        let lo = file.iter().map(|r| r.0).min().unwrap();
                        let hi = file.iter().map(|r| r.0).max().unwrap();
                        filters.is_empty() || keys.iter().any(|k| lo <= *k && *k <= hi)
                    })
                    .collect()
            }
        }
        fn keeps(filters: &[ScanFilter], column: &str, value: i64) -> bool {
            filters.iter().filter(|f| f.column == column).all(|f| {
                let raw = |v: &ScanValue| match v {
                    ScanValue::TemplateKey(k) => k.clone(),
                    other => panic!("not a key: {other:?}"),
                };
                match (&f.op, &f.value) {
                    (ScanCmpOp::Eq, v) => raw(v) == value.to_string(),
                    (ScanCmpOp::In, ScanValue::Set(members)) => {
                        members.iter().any(|m| raw(m) == value.to_string())
                    }
                    other => panic!("unexpected filter {other:?}"),
                }
            })
        }
        fn i64_batch(columns: Vec<(&str, Vec<i64>)>) -> ColumnBatch {
            let fields = columns
                .iter()
                .enumerate()
                .map(|(i, (name, _))| FieldInfo {
                    name: (*name).to_string(),
                    field_type: FieldType::Int64,
                    nullable: false,
                    field_id: i as i32 + 1,
                })
                .collect();
            let cols = columns
                .into_iter()
                .map(|(_, v)| Column::Int64(v.into_iter().map(Some).collect()))
                .collect();
            ColumnBatch::new(Arc::new(BatchSchema::new(fields)), cols).unwrap()
        }
        #[async_trait::async_trait]
        impl R2rmlTableProvider for Tables {
            async fn scan_file_counts(
                &self,
                _graph_source_id: &str,
                _table_name: &str,
                filters: &[ScanFilter],
                _as_of_t: Option<i64>,
            ) -> Result<Option<crate::r2rml::ScanFileCounts>> {
                if let Some(files) = &self.customer_files {
                    let selected = self.selected_customer_files(filters).len() as u64;
                    return Ok(Some(crate::r2rml::ScanFileCounts {
                        selected,
                        pruned: files.len() as u64 - selected,
                    }));
                }
                let Some(files) = &self.files else {
                    return Ok(None);
                };
                let keys: Vec<i64> = filtered_keys(filters)
                    .iter()
                    .map(|k| k.parse().unwrap())
                    .collect();
                let selected = files
                    .iter()
                    .filter(|(lo, hi)| keys.iter().any(|k| lo <= k && k <= hi))
                    .count() as u64;
                Ok(Some(crate::r2rml::ScanFileCounts {
                    selected,
                    pruned: files.len() as u64 - selected,
                }))
            }

            async fn scan_table_ordered(
                &self,
                graph_source_id: &str,
                table_name: &str,
                projection: &[String],
                filters: &[ScanFilter],
                topk: Option<&crate::r2rml::ScanTopK>,
                as_of_t: Option<i64>,
                order: crate::r2rml::ScanOrder,
                _memory: &fluree_db_core::QueryCancellation,
            ) -> Result<ColumnBatchStream> {
                self.orders
                    .lock()
                    .unwrap()
                    .push((table_name.to_string(), order));
                self.scan_table(
                    graph_source_id,
                    table_name,
                    projection,
                    filters,
                    topk,
                    as_of_t,
                )
                .await
            }

            async fn scan_table(
                &self,
                _graph_source_id: &str,
                table_name: &str,
                _projection: &[String],
                filters: &[ScanFilter],
                _topk: Option<&crate::r2rml::ScanTopK>,
                _as_of_t: Option<i64>,
            ) -> Result<ColumnBatchStream> {
                self.scans
                    .lock()
                    .unwrap()
                    .push((table_name.to_string(), filters.to_vec()));
                let batch = if table_name == "orders" {
                    let n = self.cust_ids.len() as i64;
                    let mut columns = vec![
                        ("OID", (1..=n).collect()),
                        ("CUST_ID", self.cust_ids.clone()),
                    ];
                    if let Some(bill_ids) = &self.bill_ids {
                        columns.push(("BILL_ID", bill_ids.clone()));
                    }
                    i64_batch(columns)
                } else if table_name == "suppliers" {
                    let n = self.supp_cust.len() as i64;
                    i64_batch(vec![
                        ("SID", (1..=n).collect()),
                        ("SUPP_CUST", self.supp_cust.clone()),
                    ])
                } else if self.customer_files.is_some() {
                    let rows: Vec<(i64, i64)> = self
                        .selected_customer_files(filters)
                        .into_iter()
                        .flatten()
                        .copied()
                        .collect();
                    i64_batch(vec![
                        ("ID", rows.iter().map(|r| r.0).collect()),
                        ("VID", rows.iter().map(|r| r.1).collect()),
                    ])
                } else {
                    let mut ids = Vec::new();
                    let mut vids = Vec::new();
                    for &id in &self.customers {
                        let id_vids: Vec<i64> = match self.fan {
                            Some(fan) => (0..fan).map(|j| 1000 * id + j).collect(),
                            None => vec![10 * id + 2, 10 * id + 1, 10 * id + 2],
                        };
                        for vid in id_vids {
                            if keeps(filters, "ID", id) {
                                ids.push(id);
                                vids.push(vid);
                            }
                        }
                    }
                    i64_batch(vec![("ID", ids), ("VID", vids)])
                };
                Ok(Box::pin(futures::stream::once(async move { Ok(batch) })))
            }
        }

        fn mapping() -> Arc<CompiledR2rmlMapping> {
            let orders = TriplesMap::new("#Order", "orders")
                .with_subject_template("http://ex/order/{OID}")
                .with_predicate_object(PredicateObjectMap {
                    predicate_map: PredicateMap::constant("http://ex/customer"),
                    object_map: ObjectMap::RefObjectMap(RefObjectMap::new(
                        "#Customer",
                        "CUST_ID",
                        "ID",
                    )),
                });
            let customers = TriplesMap::new("#Customer", "customers")
                .with_subject_template("http://ex/customer/{VID}");
            Arc::new(CompiledR2rmlMapping::new(vec![orders, customers]))
        }

        type Scans = Vec<(String, Vec<ScanFilter>)>;

        /// `?o ex:customer ?c` (under `LIMIT budget`): the `customers` scans and
        /// the `(?o, ?c)` rows, in output order.
        fn run(
            tables: &Tables,
            budget: Option<usize>,
            key_pushdown: bool,
        ) -> Vec<(String, String)> {
            let snapshot = fluree_db_core::LedgerSnapshot::genesis("test:main");
            let vars = VarRegistry::new();
            let mut ctx = ExecutionContext::new(&snapshot, &vars);
            ctx.r2rml_table_provider = Some(tables);
            let pattern = R2rmlPattern::new("gs:main", VarId(0), Some(VarId(1)))
                .with_predicate("http://ex/customer");
            let mut seed = EmptyOperator::new();
            futures::executor::block_on(seed.open(&ctx)).unwrap();
            let mut op = R2rmlScanOperator::new(Box::new(seed), pattern);
            op.mapping = Some(mapping());
            op.key_pushdown = key_pushdown;
            op.state = OperatorState::Open;
            if let Some(budget) = budget {
                op.set_row_budget(budget);
            }
            let mut rows = Vec::new();
            while let Some(batch) = futures::executor::block_on(op.next_batch(&ctx)).unwrap() {
                for row in 0..batch.len() {
                    let term = |v| match &batch.column(VarId(v)).unwrap()[row] {
                        Binding::Iri(iri) => iri.to_string(),
                        other => panic!("{other:?}"),
                    };
                    rows.push((term(0), term(1)));
                }
            }
            if let Some(budget) = budget {
                rows.truncate(budget);
            }
            rows
        }

        fn customer_scans(tables: &Tables) -> Scans {
            tables
                .scans
                .lock()
                .unwrap()
                .iter()
                .filter(|(t, _)| t == "customers")
                .cloned()
                .collect()
        }

        fn filtered_keys(filters: &[ScanFilter]) -> Vec<String> {
            let mut keys: Vec<String> = filters
                .iter()
                .flat_map(|f| match &f.value {
                    ScanValue::Set(members) => members.clone(),
                    other => vec![other.clone()],
                })
                .map(|v| match v {
                    ScanValue::TemplateKey(k) => k,
                    other => panic!("{other:?}"),
                })
                .collect();
            keys.sort();
            keys
        }

        /// A probed parent answers exactly as a parent read whole, under every
        /// `LIMIT`: a key joins each distinct subject its rows mint (each probe
        /// returns every parent row of each key it keeps), and a dangling FK
        /// still joins nothing.
        #[test]
        fn a_probed_parent_answers_as_a_parent_read_whole() {
            // Keys 1..=7 exist; 90 and 91 dangle.
            let cust_ids = vec![90, 3, 3, 91, 7, 1, 2, 90, 5, 6, 4, 1];
            let customers: Vec<i64> = (1..=7).collect();
            for budget in [None, Some(1), Some(2), Some(5), Some(100)] {
                let whole = run(
                    &Tables::new(cust_ids.clone(), customers.clone()),
                    budget,
                    false,
                );
                let probed = run(
                    &Tables::new(cust_ids.clone(), customers.clone()),
                    budget,
                    true,
                );
                assert_eq!(probed, whole, "LIMIT {budget:?}");
            }
            let whole = run(&Tables::new(cust_ids, customers), None, false);
            assert_eq!(
                whole.len(),
                18,
                "nine orders reference an existing customer, each to two subjects"
            );
            for pair in whole.chunks(2) {
                let ids: Vec<&str> = pair.iter().map(|(_, c)| &c[c.len() - 1..]).collect();
                assert!(
                    pair[0].0 == pair[1].0 && ids == ["1", "2"],
                    "each order joins both of its key's subjects, in order: {whole:?}"
                );
            }
        }

        /// A parent read, by key or whole, folds into a lookup that holds the
        /// same contents in any read order, so it asks for no order, while the
        /// main scan of a sliced query keeps its fixed order. Every `customers`
        /// read goes through `scan_table_ordered` with `ScanOrder::Any`.
        #[test]
        fn parent_reads_ask_for_no_order() {
            use crate::r2rml::ScanOrder;
            let cust_ids = vec![90, 3, 3, 91, 7, 1, 2, 90, 5, 6, 4, 1];
            let mut probed = false;
            let mut whole = false;
            for (budget, key_pushdown) in [
                (Some(2), true),
                (None, true),
                (Some(2), false),
                (None, false),
            ] {
                let tables = Tables::new(cust_ids.clone(), (1..=7).collect());
                run(&tables, budget, key_pushdown);
                let scans = customer_scans(&tables);
                probed |= scans.iter().any(|(_, f)| !f.is_empty());
                whole |= scans.iter().any(|(_, f)| f.is_empty());
                let orders = tables.orders.lock().unwrap().clone();
                let parent: Vec<ScanOrder> = orders
                    .iter()
                    .filter(|(t, _)| t == "customers")
                    .map(|(_, o)| *o)
                    .collect();
                assert_eq!(
                    parent,
                    vec![ScanOrder::Any; scans.len()],
                    "LIMIT {budget:?}, key pushdown {key_pushdown}: every parent read asks \
                     for no order"
                );
                let main: Vec<ScanOrder> = orders
                    .iter()
                    .filter(|(t, _)| t == "orders")
                    .map(|(_, o)| *o)
                    .collect();
                assert!(
                    !main.is_empty() && main.iter().all(|o| *o == ScanOrder::Deterministic),
                    "LIMIT {budget:?}: the main scan keeps its fixed order: {orders:?}"
                );
            }
            assert!(probed && whole, "both a probe and a whole read were made");
        }

        /// Under `LIMIT 2` the parent is read for the keys of the first two
        /// referencing rows only, once; a window whose keys are all resolved
        /// reads nothing more. The first order's key alone fills the limit.
        #[test]
        fn a_limit_reads_only_its_window_keys_from_the_parent() {
            let tables = Tables::new(vec![3, 5, 3, 6, 7], (1..=7).collect());
            let rows = run(&tables, Some(2), true);
            assert_eq!(
                rows,
                [
                    (
                        "http://ex/order/1".to_string(),
                        "http://ex/customer/31".to_string()
                    ),
                    (
                        "http://ex/order/1".to_string(),
                        "http://ex/customer/32".to_string()
                    ),
                ]
            );
            let scans = customer_scans(&tables);
            assert_eq!(scans.len(), 1, "{scans:?}");
            assert_eq!(filtered_keys(&scans[0].1), ["3", "5"]);
        }

        /// A window with more unresolved keys than the push cap reads the
        /// parent whole, once, and the index is complete from then on.
        #[test]
        fn a_window_past_the_cap_reads_the_parent_whole() {
            let n = crate::r2rml::in_pushdown_max() as i64 + 1;
            let tables = Tables::new((1..=n).collect(), (1..=n).collect());
            let rows = run(&tables, None, true);
            assert_eq!(rows.len(), 2 * n as usize, "two subjects per key");
            let scans = customer_scans(&tables);
            assert_eq!(scans.len(), 1, "{scans:?}");
            assert!(scans[0].1.is_empty(), "read whole: {scans:?}");
        }

        /// Under `LIMIT 1` with dangling first rows the windows grow (1, 4, 16
        /// rows): orders 1..=20 reference customers 90..=94, which no parent row
        /// holds, and order 21 references customer 2.
        fn dangling_first() -> Vec<i64> {
            let mut cust_ids = vec![90, 91, 90, 92, 93];
            cust_ids.extend(std::iter::repeat_n(94, 15));
            cust_ids.push(2);
            cust_ids
        }

        fn found_order_21(rows: &[(String, String)]) {
            assert_eq!(
                rows,
                [(
                    "http://ex/order/21".to_string(),
                    "http://ex/customer/21".to_string()
                )]
            );
        }

        /// A provider that cannot say what a keyed read costs gets one probe: a
        /// later window that needs more keys reads the parent whole, so the
        /// scan reads the parent at most once more than a whole read.
        #[test]
        fn without_file_counts_a_parent_is_probed_once() {
            let tables = Tables::new(dangling_first(), (1..=7).collect());
            found_order_21(&run(&tables, Some(1), true));
            let scans = customer_scans(&tables);
            let keys: Vec<Vec<String>> = scans.iter().map(|(_, f)| filtered_keys(f)).collect();
            assert_eq!(
                keys,
                [vec!["90".to_string()], vec![]],
                "the first row's key, then the parent read whole"
            );
        }

        /// With file counts, a keyed read that skips files is made while all
        /// keyed reads together read fewer files than the whole table: here
        /// each customer sits in its own file, so every window probes, a
        /// dangling key (in no file) is resolved once and never probed again,
        /// and the parent is never read whole.
        #[test]
        fn a_clustered_parent_is_probed_while_probes_read_less_than_it() {
            let files = (1..=7).map(|id| (id, id)).collect();
            let tables = Tables::new(dangling_first(), (1..=7).collect()).with_files(files);
            found_order_21(&run(&tables, Some(1), true));
            let scans = customer_scans(&tables);
            let keys: Vec<Vec<String>> = scans.iter().map(|(_, f)| filtered_keys(f)).collect();
            assert_eq!(
                keys,
                [
                    vec!["90".to_string()],
                    vec!["91".into(), "92".into(), "93".into()],
                    vec!["2".into(), "94".into()],
                ],
                "each window probes only its unresolved keys"
            );
        }

        /// Keyed reads stop before they add up to a whole read: customers 2, 4,
        /// 6 and 8 sit in four files of two ids each, and the first windows
        /// reference ids those files' bounds admit but no row holds. The first
        /// probe reads one file, the second two; a third reading one more
        /// would make four of four, so the parent is read whole instead.
        #[test]
        fn probes_stop_before_they_read_as_much_as_the_whole_parent() {
            let mut cust_ids = vec![1, 3, 5, 3, 5];
            cust_ids.extend(std::iter::repeat_n(7, 15));
            cust_ids.push(8);
            let files = vec![(1, 2), (3, 4), (5, 6), (7, 8)];
            let tables = Tables::new(cust_ids, vec![2, 4, 6, 8]).with_files(files);
            let rows = run(&tables, Some(1), true);
            assert_eq!(
                rows,
                [(
                    "http://ex/order/21".to_string(),
                    "http://ex/customer/81".to_string()
                )]
            );
            let scans = customer_scans(&tables);
            let keys: Vec<Vec<String>> = scans.iter().map(|(_, f)| filtered_keys(f)).collect();
            assert_eq!(
                keys,
                [vec!["1".to_string()], vec!["3".into(), "5".into()], vec![]],
                "two probes (1 + 2 of 4 files), then the parent read whole"
            );
        }

        /// With file counts, a keyed read that skips no file (every file's
        /// bounds span the keys, as in an unclustered parent) is not made: the
        /// parent is read whole at once, as without key pushdown.
        #[test]
        fn an_unclustered_parent_is_read_whole_at_once() {
            let files = vec![(1, 100), (1, 100)];
            let tables = Tables::new(dangling_first(), (1..=7).collect()).with_files(files);
            found_order_21(&run(&tables, Some(1), true));
            let scans = customer_scans(&tables);
            assert_eq!(scans.len(), 1, "{scans:?}");
            assert!(scans[0].1.is_empty(), "read whole: {scans:?}");
        }

        /// `?o ex:customer ?c` driven one window at a time, each window allowed
        /// `window` produced rows: the `(?o, ?c)` rows in output order and the
        /// most rows a window produced.
        async fn run_windows(
            ctx: &ExecutionContext<'_>,
            window: usize,
            key_pushdown: bool,
        ) -> Result<(Vec<(String, String)>, usize)> {
            let pattern = R2rmlPattern::new("gs:main", VarId(0), Some(VarId(1)))
                .with_predicate("http://ex/customer");
            let mut op = R2rmlScanOperator::new(Box::new(EmptyOperator::new()), pattern);
            op.mapping = Some(mapping());
            op.key_pushdown = key_pushdown;
            let mut progress = op
                .build_progress(ctx, Batch::single_empty())
                .await?
                .expect("the orders map answers the pattern");
            let num_cols = op.schema().len();
            let mut columns: Vec<Vec<Binding>> = (0..num_cols).map(|_| Vec::new()).collect();
            // Every row emitted, moved out of `columns` after each advance as a
            // consumer would take the batch.
            let mut out: Vec<Vec<Binding>> = (0..num_cols).map(|_| Vec::new()).collect();
            loop {
                progress.window_rows = window;
                let more = op
                    .advance_one_window(ctx, &mut progress, num_cols, &mut columns)
                    .await?;
                for (all, batch) in out.iter_mut().zip(columns.iter_mut()) {
                    all.append(batch);
                }
                if !more {
                    break;
                }
            }
            let columns = out;
            let pos = |v: VarId| op.schema().iter().position(|&s| s == v).unwrap();
            let iri = |b: &Binding| match b {
                Binding::Iri(iri) => iri.to_string(),
                other => panic!("{other:?}"),
            };
            let rows = (0..columns[0].len())
                .map(|r| {
                    (
                        iri(&columns[pos(VarId(0))][r]),
                        iri(&columns[pos(VarId(1))][r]),
                    )
                })
                .collect();
            Ok((rows, op.max_window_produced))
        }

        fn test_ctx<'a>(
            tables: &'a Tables,
            snapshot: &'a fluree_db_core::LedgerSnapshot,
            vars: &'a VarRegistry,
            limit: Option<usize>,
        ) -> ExecutionContext<'a> {
            let cancel = fluree_db_core::QueryCancellation::new();
            if let Some(limit) = limit {
                cancel.set_memory_limit(limit);
            }
            let mut ctx = ExecutionContext::new(snapshot, vars).with_cancellation(cancel);
            ctx.r2rml_table_provider = Some(tables);
            ctx
        }

        /// A window is sized in the rows it PRODUCES (#1583): where each order's
        /// key matches two customers, a window allowed `w` rows takes as many
        /// orders as fit (one at least, whose own fan-out may exceed `w`), the
        /// rest wait in order for the next, and the answer is the unwindowed
        /// one, row for row, whether the parent is read whole or probed.
        #[tokio::test]
        async fn a_window_produces_no_more_rows_than_its_size_where_a_parent_fans_out() {
            let cust_ids = vec![90, 3, 3, 91, 7, 1, 2, 90, 5, 6, 4, 1];
            let whole = run(
                &Tables::new(cust_ids.clone(), (1..=7).collect()),
                None,
                false,
            );
            assert_eq!(whole.len(), 18);
            let snapshot = fluree_db_core::LedgerSnapshot::genesis("test:main");
            let vars = VarRegistry::new();
            for key_pushdown in [false, true] {
                for window in [1, 2, 3, 5, 7, 100] {
                    let tables = Tables::new(cust_ids.clone(), (1..=7).collect());
                    let ctx = test_ctx(&tables, &snapshot, &vars, None);
                    let (rows, most) = run_windows(&ctx, window, key_pushdown)
                        .await
                        .expect("no budget is set");
                    assert_eq!(rows, whole, "window {window}, key pushdown {key_pushdown}");
                    assert!(
                        most <= window.max(2),
                        "window {window}: a window produced {most} rows"
                    );
                }
            }
        }

        /// A window's produced rows are charged before they are materialized:
        /// one order whose key matches 1,000 customers, under a budget that
        /// holds the parent's charge but not that order's 1,000 rows, fails
        /// typed with nothing materialized. A larger budget answers.
        #[tokio::test]
        async fn a_fan_out_the_budget_cannot_hold_fails_typed_before_it_is_materialized() {
            let snapshot = fluree_db_core::LedgerSnapshot::genesis("test:main");
            let vars = VarRegistry::new();
            let parent_charge = 1000 * PARENT_ENTRY_EST_BYTES;
            let rows_charge = 1000 * 2 * crate::context::BINDING_EST_BYTES;
            let tables = Tables::new(vec![1], vec![1]).with_fan(1000);
            let ctx = test_ctx(
                &tables,
                &snapshot,
                &vars,
                Some(parent_charge + rows_charge / 2),
            );
            let pattern = R2rmlPattern::new("gs:main", VarId(0), Some(VarId(1)))
                .with_predicate("http://ex/customer");
            let mut op = R2rmlScanOperator::new(Box::new(EmptyOperator::new()), pattern);
            op.mapping = Some(mapping());
            op.key_pushdown = false;
            let mut progress = op
                .build_progress(&ctx, Batch::single_empty())
                .await
                .expect("the parent's charge fits")
                .expect("the orders map answers the pattern");
            let num_cols = op.schema().len();
            let mut columns: Vec<Vec<Binding>> = (0..num_cols).map(|_| Vec::new()).collect();
            progress.window_rows = 10;
            let err = op
                .advance_one_window(&ctx, &mut progress, num_cols, &mut columns)
                .await
                .expect_err("the order's 1,000 rows do not fit");
            assert!(
                matches!(err, QueryError::MemoryBudgetExceeded { .. }),
                "{err:?}"
            );
            assert_eq!(op.max_window_produced, 0, "nothing was materialized");

            let tables = Tables::new(vec![1], vec![1]).with_fan(1000);
            let ctx = test_ctx(
                &tables,
                &snapshot,
                &vars,
                Some(parent_charge + rows_charge * 2),
            );
            let (rows, most) = run_windows(&ctx, 10, false)
                .await
                .expect("a budget that holds them answers");
            assert_eq!(rows.len(), 1000);
            assert_eq!(most, 1000, "one order's fan-out is one window");
        }

        /// A provider that prunes by file bounds alone returns, for a probed
        /// key, rows of other keys from the files it reads, without the rows
        /// of those keys in files it skipped. Folded, such a key would be
        /// resolved from part of its rows: here customer 5's two subjects sit
        /// one in each file, and a probe for the dangling 4 reads only the
        /// first. Only the probed keys' rows are folded, so 5 is read with all
        /// its rows and joins both subjects, as a whole read does.
        ///
        /// What this pins is that a key is resolved only from all its rows:
        /// `resolved` holds only the keys a probe asked for, so 5 is probed
        /// later and its subjects completed. Folding only those keys' rows
        /// (`only`) keeps another key's partial rows out of the index, which
        /// bounds its memory; a key's subjects are a set, so a partial fold
        /// alone would be completed by that later probe and is not what fails
        /// here.
        #[test]
        fn a_probe_folds_only_the_keys_it_probed() {
            let tables = || {
                Tables::new(vec![4, 5], Vec::new())
                    .with_customer_files(vec![vec![(3, 31), (5, 52)], vec![(5, 51), (6, 61)]])
            };
            let pattern = || {
                R2rmlPattern::new("gs:main", VarId(0), Some(VarId(1)))
                    .with_predicate("http://ex/customer")
            };
            let both: Vec<Vec<String>> = ["51", "52"]
                .iter()
                .map(|vid| {
                    vec![
                        "http://ex/order/2".to_string(),
                        format!("http://ex/customer/{vid}"),
                    ]
                })
                .collect();
            for budget in [None, Some(1)] {
                // The reference is the whole read (no key pushdown); that it
                // is order 2 to both of 5's subjects is checked as well.
                let whole = run_pattern(&tables(), mapping(), pattern(), None, budget, false);
                assert_eq!(
                    whole,
                    both[..budget.unwrap_or(2)],
                    "both of 5's subjects, over both files"
                );
                let probed = run_pattern(&tables(), mapping(), pattern(), None, budget, true);
                assert_eq!(probed, whole, "LIMIT {budget:?}");
            }
        }

        /// When the probes stop paying off and the parent is read whole,
        /// what they built is dropped and its charge released: the query is
        /// left charged for the whole read alone, as without key pushdown,
        /// never for the probes on top of it. Here (no file counts, `LIMIT 3`)
        /// one window probes three keys, one of them present (two rows), and
        /// the next reads the parent whole.
        #[test]
        fn a_whole_read_after_probes_is_charged_alone() {
            let tables = || Tables::new(vec![3, 90, 91, 92, 2, 5], (1..=7).collect());
            let pattern = || {
                R2rmlPattern::new("gs:main", VarId(0), Some(VarId(1)))
                    .with_predicate("http://ex/customer")
            };
            let (whole, whole_charged) =
                run_pattern_charged(&tables(), mapping(), pattern(), None, Some(3), false);
            let probed_tables = tables();
            let (probed, probed_charged) =
                run_pattern_charged(&probed_tables, mapping(), pattern(), None, Some(3), true);
            assert_eq!(probed, whole);
            let keys: Vec<Vec<String>> = customer_scans(&probed_tables)
                .iter()
                .map(|(_, f)| filtered_keys(f))
                .collect();
            assert_eq!(
                keys,
                [
                    vec!["3".to_string(), "90".to_string(), "91".to_string()],
                    vec![]
                ],
                "a probe, then the parent read whole"
            );
            // Seven customers of three rows each (two subjects, one minted
            // twice): the whole read charges every row it folds.
            assert_eq!(
                whole_charged,
                21 * PARENT_ENTRY_EST_BYTES,
                "the whole read's 21 rows"
            );
            assert_eq!(probed_charged, whole_charged);
        }

        fn customer_ref(column: &str) -> ObjectMap {
            ObjectMap::RefObjectMap(RefObjectMap::new("#Customer", column, "ID"))
        }

        fn customers_map() -> TriplesMap {
            TriplesMap::new("#Customer", "customers")
                .with_subject_template("http://ex/customer/{VID}")
        }

        /// `orders` references `customers` twice by the same parent column,
        /// through two columns of its own: `ex:shipTo` by `CUST_ID`, `ex:billTo`
        /// by `BILL_ID`.
        fn ship_bill_mapping() -> Arc<CompiledR2rmlMapping> {
            let orders = TriplesMap::new("#Order", "orders")
                .with_subject_template("http://ex/order/{OID}")
                .with_predicate_object(PredicateObjectMap {
                    predicate_map: PredicateMap::constant("http://ex/shipTo"),
                    object_map: customer_ref("CUST_ID"),
                })
                .with_predicate_object(PredicateObjectMap {
                    predicate_map: PredicateMap::constant("http://ex/billTo"),
                    object_map: customer_ref("BILL_ID"),
                });
            Arc::new(CompiledR2rmlMapping::new(vec![orders, customers_map()]))
        }

        /// `orders` (by `CUST_ID`) and `suppliers` (by `SUPP_CUST`) both
        /// reference `customers` by `ex:address`.
        fn two_maps_mapping() -> Arc<CompiledR2rmlMapping> {
            let orders = TriplesMap::new("#Order", "orders")
                .with_subject_template("http://ex/order/{OID}")
                .with_predicate_object(PredicateObjectMap {
                    predicate_map: PredicateMap::constant("http://ex/address"),
                    object_map: customer_ref("CUST_ID"),
                });
            let suppliers = TriplesMap::new("#Supplier", "suppliers")
                .with_subject_template("http://ex/supplier/{SID}")
                .with_predicate_object(PredicateObjectMap {
                    predicate_map: PredicateMap::constant("http://ex/address"),
                    object_map: customer_ref("SUPP_CUST"),
                });
            Arc::new(CompiledR2rmlMapping::new(vec![
                orders,
                suppliers,
                customers_map(),
            ]))
        }

        /// Run `pattern` over `mapping` and `tables`: every output row's
        /// bindings in schema order, in output order. With `child_rows`, the
        /// scan's input is that many rows binding an unrelated variable, each
        /// its own child window (so its own scan, and the parents' indexes are
        /// carried from one to the next); without, a single seed row.
        fn run_pattern(
            tables: &Tables,
            mapping: Arc<CompiledR2rmlMapping>,
            pattern: R2rmlPattern,
            child_rows: Option<usize>,
            budget: Option<usize>,
            key_pushdown: bool,
        ) -> Vec<Vec<String>> {
            run_pattern_charged(tables, mapping, pattern, child_rows, budget, key_pushdown).0
        }

        /// [`run_pattern`], and the bytes still charged to the query's
        /// memory budget once the scan is done.
        fn run_pattern_charged(
            tables: &Tables,
            mapping: Arc<CompiledR2rmlMapping>,
            pattern: R2rmlPattern,
            child_rows: Option<usize>,
            budget: Option<usize>,
            key_pushdown: bool,
        ) -> (Vec<Vec<String>>, usize) {
            let snapshot = fluree_db_core::LedgerSnapshot::genesis("test:main");
            let vars = VarRegistry::new();
            let mut ctx = ExecutionContext::new(&snapshot, &vars)
                .with_cancellation(fluree_db_core::QueryCancellation::new());
            ctx.r2rml_table_provider = Some(tables);
            let child: BoxedOperator = match child_rows {
                None => Box::new(EmptyOperator::new()),
                Some(n) => {
                    let schema: Arc<[VarId]> = Arc::from(vec![VarId(9)].into_boxed_slice());
                    let rows = (1..=n)
                        .map(|w| Binding::iri(format!("http://ex/window/{w}")))
                        .collect();
                    let batch = Batch::new(Arc::clone(&schema), vec![rows]).unwrap();
                    Box::new(crate::seed::BatchReplayOperator::new(schema, vec![batch]))
                }
            };
            let mut op = R2rmlScanOperator::new(child, pattern);
            futures::executor::block_on(op.child.open(&ctx)).unwrap();
            op.mapping = Some(mapping);
            op.key_pushdown = key_pushdown;
            op.state = OperatorState::Open;
            if let Some(budget) = budget {
                op.set_row_budget(budget);
            }
            if child_rows.is_some() {
                op.child_window = FlushSchedule::fixed(1);
            }
            let schema = op.schema().to_vec();
            let mut rows = Vec::new();
            while let Some(batch) = futures::executor::block_on(op.next_batch(&ctx)).unwrap() {
                for row in 0..batch.len() {
                    rows.push(
                        schema
                            .iter()
                            .map(|&v| match &batch.column(v).unwrap()[row] {
                                Binding::Iri(iri) => iri.to_string(),
                                other => format!("{other:?}"),
                            })
                            .collect(),
                    );
                }
            }
            if let Some(budget) = budget {
                rows.truncate(budget);
            }
            let charged = ctx.mem_used();
            (rows, charged)
        }

        /// Each customer in its own data file, so a keyed read always skips
        /// files and probes are made while they read less than the whole.
        fn one_file_per_customer(tables: Tables) -> Tables {
            let files = tables.customers.iter().map(|&id| (id, id)).collect();
            tables.with_files(files)
        }

        /// Two RefObjectMaps of one map read one parent by the same parent
        /// column through different columns of their own. The probe-built
        /// index is shared, so it must resolve the keys of both: under a star
        /// and a variable predicate, which hold both, the answers are a whole
        /// read's under every `LIMIT`, with and without file counts.
        #[test]
        fn two_references_to_one_parent_resolve_both_columns_keys() {
            // Ship-to and bill-to keys differ; 90 and 91 dangle, and
            // customers 8 to 12 are referenced by neither (their files are
            // the ones a keyed read skips).
            let cust_ids = vec![1, 2, 3, 90, 4];
            let bill_ids = vec![5, 6, 7, 1, 91];
            let tables = |files: bool| {
                let tables = Tables::new(cust_ids.clone(), (1..=12).collect())
                    .with_bill_ids(bill_ids.clone());
                if files {
                    one_file_per_customer(tables)
                } else {
                    tables
                }
            };
            let star = || {
                R2rmlPattern::new("gs:main", VarId(0), Some(VarId(1)))
                    .with_predicate("http://ex/shipTo")
                    .with_star_bindings(vec![("http://ex/billTo".to_string(), VarId(2))])
            };
            let wildcard = || {
                R2rmlPattern::new("gs:main", VarId(0), Some(VarId(1))).with_predicate_var(VarId(2))
            };
            // The reference is the whole read below; the counts are a
            // second check. Each customer key matches two subjects. Star:
            // orders 1 to 3 have both references present, 2 x 2 each = 12.
            // Variable predicate: four ship-to and four bill-to references
            // are present (90 and 91 dangle), 8 x 2 = 16.
            for (label, pattern, answers) in [
                ("star", star as fn() -> R2rmlPattern, 12),
                ("variable predicate", wildcard, 16),
            ] {
                for files in [false, true] {
                    for budget in [None, Some(1), Some(2), Some(5)] {
                        let whole = run_pattern(
                            &tables(files),
                            ship_bill_mapping(),
                            pattern(),
                            None,
                            budget,
                            false,
                        );
                        let probed = run_pattern(
                            &tables(files),
                            ship_bill_mapping(),
                            pattern(),
                            None,
                            budget,
                            true,
                        );
                        assert_eq!(probed, whole, "{label}, files {files}, LIMIT {budget:?}");
                        if budget.is_none() {
                            assert_eq!(whole.len(), answers, "{label}: {whole:?}");
                        }
                    }
                }
            }
            // One keyed read of the parent serves both columns' keys.
            let tables = tables(true);
            run_pattern(&tables, ship_bill_mapping(), star(), None, None, true);
            let keys: Vec<Vec<String>> = customer_scans(&tables)
                .iter()
                .map(|(_, f)| filtered_keys(f))
                .collect();
            let want: Vec<String> = ["1", "2", "3", "4", "5", "6", "7", "90", "91"]
                .map(String::from)
                .to_vec();
            assert_eq!(keys, [want], "one probe for both columns");
        }

        /// Two maps reference one parent by the same parent column, each
        /// through a column of its own table, over several child windows: the
        /// probe-built index carried from one window's scan to the next serves
        /// both maps, by each map's own columns, and each window probes only
        /// what is new. Each map gets its own probe (the budget without file
        /// counts is one probe per map).
        #[test]
        fn two_maps_to_one_parent_resolve_their_own_keys_across_child_windows() {
            let tables = |files: bool| {
                let tables =
                    Tables::new(vec![1, 2, 3], (1..=7).collect()).with_suppliers(vec![4, 5, 90]);
                if files {
                    one_file_per_customer(tables)
                } else {
                    tables
                }
            };
            let pattern = || {
                R2rmlPattern::new("gs:main", VarId(0), Some(VarId(1)))
                    .with_predicate("http://ex/address")
            };
            let sorted = |mut rows: Vec<Vec<String>>| {
                rows.sort();
                rows
            };
            let whole = sorted(run_pattern(
                &tables(false),
                two_maps_mapping(),
                pattern(),
                Some(3),
                None,
                false,
            ));
            // The reference for every run below is this whole read; the
            // count is a second check: three child windows, each of three
            // orders and two suppliers whose key is present (90 dangles),
            // each matching two subjects.
            assert_eq!(
                whole.len(),
                3 * 5 * 2,
                "three windows of 3 + 2 references, each to two subjects: {whole:?}"
            );
            for files in [false, true] {
                for budget in [None, Some(2), Some(4), Some(9)] {
                    let probed = run_pattern(
                        &tables(files),
                        two_maps_mapping(),
                        pattern(),
                        Some(3),
                        budget,
                        true,
                    );
                    // The maps' scan order is the mapping's, which a `LIMIT`
                    // answer follows: compare as sets, all of them without it.
                    let label = format!("files {files}, LIMIT {budget:?}: {probed:?}");
                    match budget {
                        None => assert_eq!(sorted(probed), whole, "{label}"),
                        Some(k) => {
                            assert_eq!(probed.len(), k, "{label}");
                            assert!(probed.iter().all(|r| whole.contains(r)), "{label}");
                        }
                    }
                }
            }
            let probes = |files: bool| {
                let tables = tables(files);
                run_pattern(&tables, two_maps_mapping(), pattern(), Some(3), None, true);
                let mut keys: Vec<Vec<String>> = customer_scans(&tables)
                    .iter()
                    .map(|(_, f)| filtered_keys(f))
                    .collect();
                keys.sort();
                keys
            };
            let strings =
                |keys: &[&str]| keys.iter().copied().map(String::from).collect::<Vec<_>>();
            assert_eq!(
                probes(true),
                [strings(&["1", "2", "3"]), strings(&["4", "5", "90"])],
                "each map's keys are probed once, in the first window"
            );
            assert_eq!(
                probes(false),
                [strings(&["1", "2", "3"]), strings(&["4", "5", "90"])],
                "one probe per map"
            );
        }

        /// A map's probes are refused by its own budget, never by another
        /// map's: map B keeps probing while its own reads stay under the whole
        /// table (10 files) although A's and B's together do not, and is
        /// refused only once B's alone would reach it.
        #[test]
        fn a_map_is_refused_a_probe_by_its_own_budget_only() {
            let customers = customers_map();
            let mut index = PartialParentIndex::new(
                ParentSource::new(&customers, vec!["ID".to_string()]).unwrap(),
            );
            let counts = |selected| {
                Some(crate::r2rml::ScanFileCounts {
                    selected,
                    pruned: 10 - selected,
                })
            };
            assert!(index.worth_probing("A", counts(6)));
            index.spend("A", 6);
            assert!(
                index.worth_probing("B", counts(4)),
                "A's six files are not B's"
            );
            index.spend("B", 4);
            assert!(index.worth_probing("B", counts(5)), "B: 4 + 5 < 10");
            index.spend("B", 5);
            assert!(
                !index.worth_probing("B", counts(1)),
                "B: 9 + 1 reaches the whole"
            );
            assert!(index.worth_probing("A", counts(3)), "A: 6 + 3 < 10");
            assert!(
                !index.worth_probing("A", counts(4)),
                "A: 6 + 4 reaches the whole"
            );
            assert!(
                !index.worth_probing("C", counts(10)),
                "a read that skips no file"
            );
            // Without file counts: one probe per map.
            assert!(index.worth_probing("C", None));
            index.spend("C", 0);
            assert!(!index.worth_probing("C", None));
            assert!(index.worth_probing("D", None));
        }

        /// The probe budget is each map's own: here each map's keyed read
        /// skips files and reads fewer than the whole parent, but the two
        /// together read all of it. Each probes; neither is pushed into a
        /// whole read, which would cost far more than its own probe, by what
        /// the other map spent.
        #[test]
        fn each_map_referencing_a_parent_keeps_its_own_probe_budget() {
            let tables = one_file_per_customer(
                Tables::new(vec![1, 2, 3, 4, 5, 6], (1..=10).collect())
                    .with_suppliers(vec![7, 8, 9, 10]),
            );
            let pattern = || {
                R2rmlPattern::new("gs:main", VarId(0), Some(VarId(1)))
                    .with_predicate("http://ex/address")
            };
            let sorted_rows = |mut rows: Vec<Vec<String>>| {
                rows.sort();
                rows
            };
            let whole = sorted_rows(run_pattern(
                &one_file_per_customer(
                    Tables::new(vec![1, 2, 3, 4, 5, 6], (1..=10).collect())
                        .with_suppliers(vec![7, 8, 9, 10]),
                ),
                two_maps_mapping(),
                pattern(),
                None,
                None,
                false,
            ));
            let rows = sorted_rows(run_pattern(
                &tables,
                two_maps_mapping(),
                pattern(),
                None,
                None,
                true,
            ));
            assert_eq!(rows, whole, "the probes answer as a whole read");
            // A second check: ten references, each key matching two subjects.
            assert_eq!(rows.len(), 10 * 2, "ten references, each to two subjects");
            let mut keys: Vec<Vec<String>> = customer_scans(&tables)
                .iter()
                .map(|(_, f)| filtered_keys(f))
                .collect();
            keys.sort();
            let sorted = |ids: std::ops::RangeInclusive<i64>| {
                let mut keys: Vec<String> = ids.map(|id| id.to_string()).collect();
                keys.sort();
                keys
            };
            assert_eq!(
                keys,
                [sorted(1..=6), sorted(7..=10)],
                "both probe, no whole read"
            );
        }
    }

    fn pom(pred: &str, col: &str) -> PredicateObjectMap {
        PredicateObjectMap {
            predicate_map: PredicateMap::constant(pred),
            object_map: ObjectMap::column(col),
        }
    }

    // PR-3 fix (a): a star resolves only TriplesMaps that supply EVERY star
    // predicate. A map with a distinguishing member is kept; one missing it is
    // pruned (case a); a map legitimately supplying all members is kept (case c).
    #[test]
    fn star_prune_requires_all_member_predicates() {
        let store = TriplesMap::new("#Store", "dim_store")
            .with_subject_template("http://ex/store/{k}")
            .with_predicate_object(pom("http://ex/name", "store_name"))
            .with_predicate_object(pom("http://ex/channel", "channel"));
        let customer = TriplesMap::new("#Customer", "dim_customer")
            .with_subject_template("http://ex/customer/{k}")
            .with_predicate_object(pom("http://ex/name", "full_name"));
        let required = vec![
            "http://ex/name".to_string(),
            "http://ex/channel".to_string(),
        ];
        // case (c): DIM_STORE supplies name AND channel -> kept.
        assert!(tm_passes_star_prune(&store, &required, None));
        // case (a): DIM_CUSTOMER has name but not channel -> pruned (dead work).
        assert!(!tm_passes_star_prune(&customer, &required, None));
    }

    #[test]
    fn parent_memo_refuses_insert_past_total_cap() {
        // PR-8b review: the total-rows cap must REFUSE an insert that would exceed it
        // (the caller then falls back to a per-batch rebuild for that key), while an
        // already-present key stays idempotent. The cap is passed directly to keep
        // the test env-hermetic (no FLUREE_R2RML_PARENT_MEMO_TOTAL_WINDOWS).
        let mut memo = R2rmlParentMemoInner::default();
        let lookup = |n: usize| -> std::sync::Arc<CompleteParentLookup> {
            let mut m = ParentLookup::new();
            for i in 0..n {
                m.insert(
                    vec![i.to_string()],
                    ParentSubjects::new(RdfTerm::iri(format!("http://ex/{i}"))),
                );
            }
            std::sync::Arc::new(CompleteParentLookup {
                lookup: m,
                subjects: n,
            })
        };
        let key = |s: &str| -> R2rmlParentMemoKey {
            (
                "gs".to_string(),
                s.to_string(),
                vec!["id".to_string()],
                None,
            )
        };
        assert!(memo.try_insert(key("A"), &lookup(2), 3)); // 2 <= 3
        assert!(memo.try_insert(key("A"), &lookup(2), 3)); // same key, idempotent
        assert!(!memo.try_insert(key("B"), &lookup(2), 3)); // 2 + 2 = 4 > 3 -> refused
        assert!(memo.try_insert(key("C"), &lookup(1), 3)); // 2 + 1 = 3 fits exactly
        assert!(!memo.try_insert(key("D"), &lookup(1), 3)); // at cap -> refused
    }

    // PR-3 fix (b'): with a (template-disjoint) class prune, only class-declaring
    // maps survive resolution; the class's own scan enforces membership.
    #[test]
    fn star_prune_class_keeps_only_declaring_maps() {
        let store = TriplesMap::new("#Store", "dim_store")
            .with_subject_template("http://ex/store/{k}")
            .with_class("http://ex/Store")
            .with_predicate_object(pom("http://ex/name", "store_name"));
        let customer = TriplesMap::new("#Customer", "dim_customer")
            .with_subject_template("http://ex/customer/{k}")
            .with_predicate_object(pom("http://ex/name", "full_name"));
        let name = vec!["http://ex/name".to_string()];
        assert!(tm_passes_star_prune(&store, &name, Some("http://ex/Store")));
        assert!(!tm_passes_star_prune(
            &customer,
            &name,
            Some("http://ex/Store")
        ));
    }

    // PR-3 fix (d): switch off (empty inputs) reproduces today's fan-out — every
    // map passes the prune regardless of its predicates or class.
    #[test]
    fn star_prune_noop_when_inputs_empty() {
        let customer = TriplesMap::new("#Customer", "dim_customer")
            .with_subject_template("http://ex/customer/{k}")
            .with_predicate_object(pom("http://ex/name", "full_name"));
        assert!(tm_passes_star_prune(&customer, &[], None));
    }

    #[test]
    fn build_ref_shortcut_accepts_only_child_templatable_single_col() {
        use fluree_db_r2rml::mapping::SubjectMap;
        // Parent subject templated on its PK `id`; single-column FK account_id → id.
        let parent =
            TriplesMap::new("#Account", "accounts").with_subject_template("http://ex/account/{id}");
        let rom = RefObjectMap::new("#Account", "account_id", "id");
        let sc = build_ref_shortcut(&parent, &rom).expect("single-col PK-template is templatable");
        assert_eq!(sc.subject_template, "http://ex/account/{id}");

        // Reject: composite FK (the parent lookup keys on sorted cols vs the child's
        // declared order — refuse rather than risk a transposed IRI).
        let mut composite = RefObjectMap::new("#Account", "a", "x");
        composite.add_condition("b", "y");
        assert!(
            build_ref_shortcut(&parent, &composite).is_none(),
            "composite FK must be refused"
        );

        // Reject: template placeholder is not an FK join column (subject keyed on
        // `name`, FK joins on `id`) — the child row does not carry `name`.
        let parent_nonfk = TriplesMap::new("#Account", "accounts")
            .with_subject_template("http://ex/account/{name}");
        assert!(
            build_ref_shortcut(&parent_nonfk, &rom).is_none(),
            "non-FK template column must be refused"
        );

        // Reject: column-subject parent (rr:column) — not a template.
        let mut parent_col = TriplesMap::new("#Account", "accounts");
        parent_col.subject_map = SubjectMap::column("uri");
        assert!(
            build_ref_shortcut(&parent_col, &rom).is_none(),
            "column subject must be refused"
        );

        // Reject: constant-subject parent (rr:constant).
        let mut parent_const = TriplesMap::new("#Account", "accounts");
        parent_const.subject_map = SubjectMap::constant("http://ex/the-account");
        assert!(
            build_ref_shortcut(&parent_const, &rom).is_none(),
            "constant subject must be refused"
        );

        // Reject: blank-node parent subject (term type is not IRI).
        let mut parent_bnode = TriplesMap::new("#Account", "accounts");
        parent_bnode.subject_map = SubjectMap::template("http://ex/account/{id}").as_blank_node();
        assert!(
            build_ref_shortcut(&parent_bnode, &rom).is_none(),
            "blank-node subject must be refused"
        );

        // Reject: a parent over an `rr:sqlQuery`, whose WHERE may exclude the row
        // a child's FK names.
        let mut parent_query =
            TriplesMap::new("#Account", "accounts").with_subject_template("http://ex/account/{id}");
        parent_query.logical_table = fluree_db_r2rml::mapping::LogicalTable::sql_query(
            "SELECT * FROM accounts WHERE is_current = 1",
        );
        assert!(
            build_ref_shortcut(&parent_query, &rom).is_none(),
            "a query-backed parent must keep the parent scan"
        );
    }

    #[test]
    fn object_constant_matching() {
        // IRI constant: exact IRI match only.
        let iri = ObjectConstant::Iri("http://ex/geo/1".to_string());
        assert!(rdf_term_eq_object_constant(
            &RdfTerm::iri("http://ex/geo/1"),
            &iri,
            false
        ));
        assert!(!rdf_term_eq_object_constant(
            &RdfTerm::iri("http://ex/geo/2"),
            &iri,
            false
        ));
        assert!(!rdf_term_eq_object_constant(
            &RdfTerm::string("http://ex/geo/1"),
            &iri,
            false
        ));

        // String constant: loose lexical match, datatype/language-agnostic — a
        // plain-string query object matches a lang-tagged materialized literal.
        let s = ObjectConstant::Scalar(ScanValue::Str("chat".to_string()));
        assert!(rdf_term_eq_object_constant(
            &RdfTerm::string("chat"),
            &s,
            false
        ));
        assert!(rdf_term_eq_object_constant(
            &RdfTerm::lang_string("chat", "fr"),
            &s,
            false
        ));
        assert!(!rdf_term_eq_object_constant(
            &RdfTerm::string("dog"),
            &s,
            false
        ));
        assert!(!rdf_term_eq_object_constant(
            &RdfTerm::iri("chat"),
            &s,
            false
        ));

        // Integer constant against a NON-numeric (text) column: EXACT — "2024"
        // matches; a decimal lexical does not (the scan filter casts the int to
        // text and drops "2024.0", so the operator must too).
        let n = ObjectConstant::Scalar(ScanValue::Int(2024));
        assert!(rdf_term_eq_object_constant(
            &RdfTerm::string("2024"),
            &n,
            false
        ));
        assert!(!rdf_term_eq_object_constant(
            &RdfTerm::string("2024.0"),
            &n,
            false
        ));
        assert!(!rdf_term_eq_object_constant(
            &RdfTerm::string("2025"),
            &n,
            false
        ));

        // Integer constant against a numeric (Decimal/Float) column: a
        // zero-fraction decimal lexical matches (`?s :amount 100` vs 100.00),
        // a non-zero fraction does not.
        let amount = ObjectConstant::Scalar(ScanValue::Int(100));
        assert!(rdf_term_eq_object_constant(
            &RdfTerm::string("100.00"),
            &amount,
            true
        ));
        assert!(rdf_term_eq_object_constant(
            &RdfTerm::string("100"),
            &amount,
            true
        ));
        assert!(!rdf_term_eq_object_constant(
            &RdfTerm::string("100.50"),
            &amount,
            true
        ));
        // Exactness holds beyond 2^53 (no f64): trailing-zero decimal matches,
        // the adjacent integer does not.
        let big = ObjectConstant::Scalar(ScanValue::Int(9_007_199_254_740_993));
        assert!(rdf_term_eq_object_constant(
            &RdfTerm::string("9007199254740993"),
            &big,
            false
        ));
        assert!(rdf_term_eq_object_constant(
            &RdfTerm::string("9007199254740993.00"),
            &big,
            true
        ));
        assert!(!rdf_term_eq_object_constant(
            &RdfTerm::string("9007199254740992"),
            &big,
            false
        ));

        // Boolean constant: true/1 vs false/0.
        let b = ObjectConstant::Scalar(ScanValue::Bool(true));
        assert!(rdf_term_eq_object_constant(
            &RdfTerm::string("true"),
            &b,
            false
        ));
        assert!(rdf_term_eq_object_constant(
            &RdfTerm::string("1"),
            &b,
            false
        ));
        assert!(!rdf_term_eq_object_constant(
            &RdfTerm::string("false"),
            &b,
            false
        ));
    }

    #[test]
    fn only_plain_columns_are_value_pushable() {
        use fluree_db_r2rml::mapping::{ObjectMap, RefObjectMap};

        // Plain rr:column → materialized value is the raw column, so a
        // column-level scan filter is a sound optimization.
        assert_eq!(
            value_pushdown_column(&ObjectMap::column("code")),
            Some("code")
        );
        assert_eq!(
            value_pushdown_column(&ObjectMap::column_typed(
                "year",
                "http://www.w3.org/2001/XMLSchema#integer"
            )),
            Some("year")
        );

        // A single-column template transforms the value ("PREFIX-{code}" ≠ code):
        // pushing Eq(code, "PREFIX-A") would drop every row the operator keeps.
        assert_eq!(
            value_pushdown_column(&ObjectMap::template(
                "PREFIX-{code}",
                vec!["code".to_string()]
            )),
            None
        );
        // Constant ignores the row; RefObjectMap is an IRI join — neither pushable.
        assert_eq!(
            value_pushdown_column(&ObjectMap::constant_literal("x")),
            None
        );
        assert_eq!(
            value_pushdown_column(&ObjectMap::RefObjectMap(RefObjectMap::new(
                "gs:other", "fk", "id"
            ))),
            None
        );
    }

    // W4-1 SECONDARY (the hard requirement): a pushed filter's match-set must
    // PROVABLY cover the residual's. The residual (`rdf_term_eq_object_constant`,
    // `Scalar(Str)` arm) compares LEXICALLY, so a string literal coerces to `Int`
    // ONLY when it round-trips canonically (lexical-eq ⟺ integer-eq); every
    // ambiguous form declines the push so the residual — never wrong — stays sole
    // authority. These are the refutation cases (residual-matches-but-would-mismatch
    // and non-numeric-vs-numeric are never over-pruned).
    #[test]
    fn w4_1_coerce_string_to_int_only_when_canonical() {
        use crate::r2rml::ScanValue;
        use fluree_db_r2rml::mapping::ObjectMap;

        let int_col = ObjectMap::column_typed("K", fluree_vocab::xsd::INTEGER);
        let long_col = ObjectMap::column_typed("K", fluree_vocab::xsd::LONG);
        let str_untyped = ObjectMap::column("NAME"); // no rr:datatype → xsd:string
        let str_typed = ObjectMap::column_typed("NAME", fluree_vocab::xsd::STRING);
        let dec_col = ObjectMap::column_typed("AMT", fluree_vocab::xsd::DECIMAL);

        // Canonical integer string against an integer column → coerced (prunes).
        assert_eq!(
            coerce_scalar_for_pushdown(&ScanValue::Str("1".into()), &int_col),
            Some(ScanValue::Int(1))
        );
        assert_eq!(
            coerce_scalar_for_pushdown(&ScanValue::Str("-5".into()), &long_col),
            Some(ScanValue::Int(-5))
        );

        // REFUTATION — non-canonical / non-integer against an integer column DECLINE
        // (never over-prune vs the lexical residual): "01" (leading zero), "1.0"
        // (fraction), "+1" (sign form), " 1" (space), "abc" (non-numeric), "-0"
        // (parses to 0 whose canonical render "0" ≠ "-0", so the pushed Int would
        // prune rows the lexical residual keeps), and a >i64 value (parse overflow).
        for s in [
            "01",
            "1.0",
            "+1",
            " 1",
            "abc",
            "",
            "-0",
            "99999999999999999999",
        ] {
            assert_eq!(
                coerce_scalar_for_pushdown(&ScanValue::Str(s.into()), &int_col),
                None,
                "non-canonical {s:?} against an integer column must DECLINE the push"
            );
        }

        // A string against a string column pushes AS-IS (lexicographic prune matches
        // the residual's lexical compare) — no coercion, incl. non-canonical forms.
        assert_eq!(
            coerce_scalar_for_pushdown(&ScanValue::Str("1".into()), &str_untyped),
            Some(ScanValue::Str("1".into()))
        );
        assert_eq!(
            coerce_scalar_for_pushdown(&ScanValue::Str("01".into()), &str_typed),
            Some(ScanValue::Str("01".into()))
        );
        // A string against a DECIMAL column is not coerced (scale-dependent lexical
        // relationship) → pushed as-is; the reader safely ignores a string filter on
        // a numeric physical column (no prune, never wrong).
        assert_eq!(
            coerce_scalar_for_pushdown(&ScanValue::Str("1".into()), &dec_col),
            Some(ScanValue::Str("1".into()))
        );

        // Already-typed, residual-matched values push as-is.
        assert_eq!(
            coerce_scalar_for_pushdown(&ScanValue::Int(7), &int_col),
            Some(ScanValue::Int(7))
        );
        assert_eq!(
            coerce_scalar_for_pushdown(&ScanValue::Bool(true), &str_untyped),
            Some(ScanValue::Bool(true))
        );
    }

    // W4-1 PRIMARY dispatch: the shared push helper resolves a scalar key equality
    // to a single scalar pushdown column and applies the coercion gate, declining
    // on a duplicate-predicate (unsound file-prune) or a non-column object map.
    #[test]
    fn w4_1_push_scalar_eq_filter_resolution_and_gate() {
        use crate::r2rml::{ScanCmpOp, ScanValue};
        use fluree_db_r2rml::mapping::{ObjectMap, PredicateMap, PredicateObjectMap};

        let tm = TriplesMap::new("#OrderLine", "FACT_ORDER_LINE")
            .with_subject_template("http://ex/ol/{ORDER_LINE_KEY}")
            .with_predicate_object(PredicateObjectMap {
                predicate_map: PredicateMap::constant("http://ex/orderLineKey"),
                object_map: ObjectMap::column_typed("ORDER_LINE_KEY", fluree_vocab::xsd::INTEGER),
            });

        // Canonical key equality → one coerced Int filter on the mapped column.
        let mut out = Vec::new();
        push_scalar_eq_filter(
            &mut out,
            &tm,
            "http://ex/orderLineKey",
            &ScanValue::Str("1".into()),
        );
        assert_eq!(out.len(), 1);
        assert_eq!(out[0].column, "ORDER_LINE_KEY");
        assert!(matches!(out[0].op, ScanCmpOp::Eq));
        assert_eq!(out[0].value, ScanValue::Int(1));

        // Non-canonical → declined (coercion gate).
        let mut out = Vec::new();
        push_scalar_eq_filter(
            &mut out,
            &tm,
            "http://ex/orderLineKey",
            &ScanValue::Str("01".into()),
        );
        assert!(out.is_empty());

        // Duplicate predicate (two POMs) → not a sound single-column prune → declined.
        let tm_dup = tm.clone().with_predicate_object(PredicateObjectMap {
            predicate_map: PredicateMap::constant("http://ex/orderLineKey"),
            object_map: ObjectMap::column("ORDER_LINE_KEY_ALT"),
        });
        let mut out = Vec::new();
        push_scalar_eq_filter(
            &mut out,
            &tm_dup,
            "http://ex/orderLineKey",
            &ScanValue::Str("1".into()),
        );
        assert!(out.is_empty());

        // A value-transforming (template) object map is not pushable → declined.
        let tm_tmpl = TriplesMap::new("#X", "T").with_predicate_object(PredicateObjectMap {
            predicate_map: PredicateMap::constant("http://ex/p"),
            object_map: ObjectMap::template("PRE-{C}", vec!["C".to_string()]),
        });
        let mut out = Vec::new();
        push_scalar_eq_filter(
            &mut out,
            &tm_tmpl,
            "http://ex/p",
            &ScanValue::Str("1".into()),
        );
        assert!(out.is_empty());
    }

    /// A term never equals a literal of another kind, so `FILTER(?v != 10)` over
    /// an un-annotated column, or `!= "10"` over an `xsd:integer` one, keeps every
    /// row and its physical `!=` must not push. (Defensive: the rewrite pushes no
    /// `!=` today, so only this test reaches the gate.)
    #[test]
    fn not_equal_pushes_only_between_terms_and_literals_of_one_kind() {
        use crate::r2rml::{ScanCmpOp, ScanValue};
        use crate::seed::EmptyOperator;

        let tm = TriplesMap::new("#Cell", "CELLS")
            .with_subject_template("http://ex/cell/{ID}")
            .with_predicate_object(pom("http://ex/plain", "PLAIN"))
            .with_predicate_object(PredicateObjectMap {
                predicate_map: PredicateMap::constant("http://ex/typed"),
                object_map: ObjectMap::column_typed("TYPED", fluree_vocab::xsd::INTEGER),
            })
            .with_predicate_object(PredicateObjectMap {
                predicate_map: PredicateMap::constant("http://ex/time"),
                object_map: ObjectMap::column_typed("TIME", fluree_vocab::xsd::TIME),
            });
        let pushed = |pred: &str, op: ScanCmpOp, value: ScanValue| {
            let mut pattern = R2rmlPattern::new("gs:main", VarId(0), Some(VarId(1)));
            pattern.predicate_filter = Some(pred.to_string());
            pattern.scan_filters = vec![crate::ir::adapters::ScanPushdown {
                var: VarId(1),
                op,
                value,
            }];
            R2rmlScanOperator::new(Box::new(EmptyOperator::new()), pattern)
                .build_scan_filters(&tm)
                .len()
        };
        let str10 = || ScanValue::Str("10".into());
        // A string term and a typed literal, either way round: `!=` keeps every row.
        assert_eq!(
            pushed("http://ex/plain", ScanCmpOp::NotEq, ScanValue::Int(10)),
            0
        );
        assert_eq!(
            pushed("http://ex/plain", ScanCmpOp::NotEq, ScanValue::Bool(true)),
            0
        );
        assert_eq!(pushed("http://ex/typed", ScanCmpOp::NotEq, str10()), 0);
        assert_eq!(
            pushed("http://ex/typed", ScanCmpOp::NotEq, ScanValue::Bool(true)),
            0
        );
        // A datatype with no order class never pushes `!=`.
        assert_eq!(pushed("http://ex/time", ScanCmpOp::NotEq, str10()), 0);
        // Matching kinds still push, and other operators are untouched.
        assert_eq!(pushed("http://ex/plain", ScanCmpOp::NotEq, str10()), 1);
        assert_eq!(
            pushed("http://ex/typed", ScanCmpOp::NotEq, ScanValue::Int(10)),
            1
        );
        assert_eq!(
            pushed("http://ex/typed", ScanCmpOp::NotEq, ScanValue::Double(10.0)),
            1
        );
        assert_eq!(
            pushed("http://ex/plain", ScanCmpOp::Lt, ScanValue::Int(10)),
            1
        );
    }

    /// A plain string ordered against an `xsd:date` / `xsd:dateTime` map pushes
    /// as the typed value the engine compares it as; equality, an un-annotated
    /// map, and a string that does not parse push the string unchanged.
    #[test]
    fn a_range_string_over_a_temporal_map_pushes_as_the_temporal() {
        use crate::r2rml::{ScanCmpOp, ScanValue};
        use crate::seed::EmptyOperator;

        let tm = TriplesMap::new("#Cell", "CELLS")
            .with_subject_template("http://ex/cell/{ID}")
            .with_predicate_object(pom("http://ex/plain", "DAY"))
            .with_predicate_object(PredicateObjectMap {
                predicate_map: PredicateMap::constant("http://ex/day"),
                object_map: ObjectMap::column_typed("DAY", fluree_vocab::xsd::DATE),
            })
            .with_predicate_object(PredicateObjectMap {
                predicate_map: PredicateMap::constant("http://ex/at"),
                object_map: ObjectMap::column_typed("AT", fluree_vocab::xsd::DATE_TIME),
            })
            .with_predicate_object(PredicateObjectMap {
                predicate_map: PredicateMap::constant("http://ex/n"),
                object_map: ObjectMap::column_typed("N", fluree_vocab::xsd::INTEGER),
            });
        let pushed = |pred: &str, op: ScanCmpOp, lit: &str| {
            let mut pattern = R2rmlPattern::new("gs:main", VarId(0), Some(VarId(1)));
            pattern.predicate_filter = Some(pred.to_string());
            pattern.scan_filters = vec![crate::ir::adapters::ScanPushdown {
                var: VarId(1),
                op,
                value: ScanValue::Str(lit.into()),
            }];
            R2rmlScanOperator::new(Box::new(EmptyOperator::new()), pattern)
                .build_scan_filters(&tm)
                .into_iter()
                .map(|f| f.value)
                .collect::<Vec<_>>()
        };
        let s = |v: &str| vec![ScanValue::Str(v.into())];
        // 2024-01-01 is day 19_723; a source offset does not move the day.
        for op in [
            ScanCmpOp::Lt,
            ScanCmpOp::LtEq,
            ScanCmpOp::Gt,
            ScanCmpOp::GtEq,
        ] {
            assert_eq!(
                pushed("http://ex/day", op, "2024-01-01"),
                vec![ScanValue::Date(19_723)],
                "{op:?}"
            );
        }
        assert_eq!(
            pushed("http://ex/day", ScanCmpOp::Gt, "2024-01-01+05:00"),
            vec![ScanValue::Date(19_723)]
        );
        // An instant, in the UTC frame; a naive lexical reads as UTC.
        for lit in ["2024-01-01T00:00:00Z", "2024-01-01T00:00:00"] {
            assert_eq!(
                pushed("http://ex/at", ScanCmpOp::Lt, lit),
                vec![ScanValue::Timestamp {
                    micros: 1_704_067_200_000_000,
                    tz: true
                }],
                "{lit}"
            );
        }
        // Equality never coerces: a string never equals a date.
        assert_eq!(
            pushed("http://ex/day", ScanCmpOp::Eq, "2024-01-01"),
            s("2024-01-01")
        );
        // Nor `!=`, which keeps every row and so does not push at all.
        assert!(pushed("http://ex/day", ScanCmpOp::NotEq, "2024-01-01").is_empty());
        // Not a date, not a temporal map, or no datatype: the string as is.
        assert_eq!(
            pushed("http://ex/day", ScanCmpOp::Lt, "2024-13-01"),
            s("2024-13-01")
        );
        assert_eq!(
            pushed("http://ex/day", ScanCmpOp::Lt, "yesterday"),
            s("yesterday")
        );
        assert_eq!(
            pushed("http://ex/plain", ScanCmpOp::Lt, "2024-01-01"),
            s("2024-01-01")
        );
        assert_eq!(
            pushed("http://ex/n", ScanCmpOp::Lt, "2024-01-01"),
            s("2024-01-01")
        );
    }

    #[test]
    fn term_order_reads_the_object_map() {
        use crate::r2rml::TermOrder;
        use fluree_db_r2rml::mapping::ObjectMap;
        use fluree_vocab::xsd;
        let typed = |dt: &str| term_order(&ObjectMap::column_typed("C", dt));
        assert_eq!(
            term_order(&ObjectMap::column("C")),
            Some(TermOrder::Lexical)
        );
        assert_eq!(typed(xsd::STRING), Some(TermOrder::Lexical));
        for dt in [
            xsd::INTEGER,
            xsd::LONG,
            xsd::NEGATIVE_INTEGER,
            xsd::DECIMAL,
            xsd::DOUBLE,
            xsd::FLOAT,
        ] {
            assert_eq!(typed(dt), Some(TermOrder::Numeric), "{dt}");
        }
        assert_eq!(typed(xsd::DATE), Some(TermOrder::Date));
        assert_eq!(typed(xsd::DATE_TIME), Some(TermOrder::Instant));
        assert_eq!(typed(xsd::BOOLEAN), Some(TermOrder::Boolean));
        assert_eq!(typed(xsd::TIME), None);
        let other = |language: Option<&str>, term_type| ObjectMap::Column {
            column: "C".into(),
            datatype: None,
            language: language.map(Into::into),
            term_type,
        };
        assert_eq!(
            term_order(&other(Some("en"), TermType::Literal)),
            Some(TermOrder::Lexical)
        );
        assert_eq!(
            term_order(&other(None, TermType::Iri)),
            Some(TermOrder::Lexical)
        );
        assert!(term_order(&ObjectMap::template("P-{C}", vec!["C".to_string()])).is_none());
    }

    // W4-1 PRIMARY end-to-end: a scalar constant-object member of a same-subject
    // star (`?ol …key "1"; ?ol ex:order ?ord`) lands in `star_constraints` and now
    // produces a scan filter, so the multi-predicate point-lookup prunes the FACT
    // scan (was residual-only → full read). The residual guard stays intact.
    #[test]
    fn w4_1_star_constraint_pushes_scan_filter() {
        use crate::r2rml::{ObjectConstant, ScanCmpOp, ScanValue};
        use crate::seed::EmptyOperator;
        use fluree_db_r2rml::mapping::{ObjectMap, PredicateMap, PredicateObjectMap};

        let tm = TriplesMap::new("#OrderLine", "FACT_ORDER_LINE")
            .with_subject_template("http://ex/ol/{ORDER_LINE_KEY}")
            .with_predicate_object(PredicateObjectMap {
                predicate_map: PredicateMap::constant("http://ex/orderLineKey"),
                object_map: ObjectMap::column_typed("ORDER_LINE_KEY", fluree_vocab::xsd::INTEGER),
            })
            .with_predicate_object(pom("http://ex/order", "ORDER_KEY"));

        // ?ol ex:order ?ord (the star base) + ?ol ex:orderLineKey "1" (folded const).
        let mut pattern = R2rmlPattern::new("gs:main", VarId(0), Some(VarId(1)));
        pattern.predicate_filter = Some("http://ex/order".to_string());
        pattern.star_constraints = vec![(
            "http://ex/orderLineKey".to_string(),
            ObjectConstant::Scalar(ScanValue::Str("1".to_string())),
        )];
        // The star constraint is a residual filter regardless of the push (the
        // operator still enforces it post-scan) — the push is an optimization on top.
        assert!(topk_residual_filter_present(&pattern));

        let op = R2rmlScanOperator::new(Box::new(EmptyOperator::new()), pattern);
        let filters = op.build_scan_filters(&tm);
        let key = filters
            .iter()
            .find(|f| f.column == "ORDER_LINE_KEY")
            .expect("the folded key equality must now push a scan filter");
        assert!(matches!(key.op, ScanCmpOp::Eq));
        assert_eq!(key.value, ScanValue::Int(1));
    }

    /// An IRI constant on a template object pushes the template's columns: the
    /// star member `?t ex:ofAccount <…/account/4242>` (and the same as a
    /// standalone constant object) reads only the rows whose `ACCT_ID` is 4242.
    /// The constant stays a residual filter, and nothing is pushed where the
    /// template is not reversible, the constant does not match it, two object
    /// maps supply the predicate, or the predicate is `rdf:type`.
    #[test]
    fn an_iri_constant_on_a_template_object_pushes_its_columns() {
        use crate::r2rml::{ObjectConstant, ScanCmpOp, ScanValue};
        use fluree_db_r2rml::mapping::{ObjectMap, PredicateMap, PredicateObjectMap};

        let template = |pred: &str, template: &str, columns: &[&str]| PredicateObjectMap {
            predicate_map: PredicateMap::constant(pred),
            object_map: ObjectMap::template(
                template,
                columns.iter().map(|c| (*c).to_string()).collect(),
            ),
        };
        const OF: &str = "http://ex/ofAccount";
        const ACCT: &str = "http://ex/account/{ACCT_ID}";
        let pushed = |pom: Vec<PredicateObjectMap>, pred: &str, iri: &str, star: bool| {
            let mut tm = TriplesMap::new("#Txn", "TXN").with_subject_template("http://ex/t/{ID}");
            for p in pom {
                tm = tm.with_predicate_object(p);
            }
            let mut pattern = R2rmlPattern::new("gs:main", VarId(0), Some(VarId(1)));
            let constant = ObjectConstant::Iri(iri.to_string());
            if star {
                pattern.predicate_filter = Some("http://ex/amount".to_string());
                pattern.star_constraints = vec![(pred.to_string(), constant)];
            } else {
                pattern.object_var = None;
                pattern.predicate_filter = Some(pred.to_string());
                pattern.object_constant = Some(constant);
            }
            assert!(topk_residual_filter_present(&pattern));
            pattern_scan_filters(&pattern, &tm)
        };
        let key = |filters: &[crate::r2rml::ScanFilter], column: &str| {
            filters
                .iter()
                .find(|f| f.column == column)
                .map(|f| (f.op, f.value.clone()))
        };
        let want = |raw: &str| Some((ScanCmpOp::Eq, ScanValue::TemplateKey(raw.to_string())));

        for star in [false, true] {
            let filters = pushed(
                vec![template(OF, ACCT, &["ACCT_ID"])],
                OF,
                "http://ex/account/4242",
                star,
            );
            assert_eq!(key(&filters, "ACCT_ID"), want("4242"), "star={star}");

            // A composite template pushes one equality per column.
            let filters = pushed(
                vec![template(OF, "http://ex/ca/{C}/{A}", &["C", "A"])],
                OF,
                "http://ex/ca/7/4242",
                star,
            );
            assert_eq!(key(&filters, "C"), want("7"), "star={star}");
            assert_eq!(key(&filters, "A"), want("4242"), "star={star}");

            // An escape stands for its character: in the literal text the
            // constant must hold, and in the name of the column to filter.
            let filters = pushed(
                vec![template(OF, r"http://ex/\{v\}/{A\}B}", &["A}B"])],
                OF,
                "http://ex/{v}/4242",
                star,
            );
            assert_eq!(filters.len(), 1, "star={star}: {filters:?}");
            assert_eq!(key(&filters, "A}B"), want("4242"), "star={star}");

            for (pom, pred, iri) in [
                // Not valid R2RML: the placeholder is never closed.
                (
                    vec![template(OF, "http://ex/account/{ACCT_ID", &["ACCT_ID"])],
                    OF,
                    "http://ex/account/4242",
                ),
                // The constant is not an IRI the template mints.
                (
                    vec![template(OF, ACCT, &["ACCT_ID"])],
                    OF,
                    "http://ex/other/4242",
                ),
                // Not unambiguously reversible: adjacent placeholders.
                (
                    vec![template(OF, "http://ex/a/{C}{A}", &["C", "A"])],
                    OF,
                    "http://ex/a/74242",
                ),
                // Two object maps for the predicate: a row could match either.
                (
                    vec![
                        template(OF, ACCT, &["ACCT_ID"]),
                        template(OF, "http://ex/account/alt/{ALT}", &["ALT"]),
                    ],
                    OF,
                    "http://ex/account/4242",
                ),
                // `rdf:type` objects also come from `rr:class`.
                (
                    vec![template(
                        fluree_vocab::rdf::TYPE,
                        "http://ex/T/{ACCT_ID}",
                        &["ACCT_ID"],
                    )],
                    fluree_vocab::rdf::TYPE,
                    "http://ex/T/4242",
                ),
            ] {
                let filters = pushed(pom, pred, iri, star);
                assert!(filters.is_empty(), "star={star} {pred} {iri}: {filters:?}");
            }
        }
        // A column object is not a template: nothing is pushed for an IRI constant.
        let filters = pushed(
            vec![pom(OF, "ACCT_ID")],
            OF,
            "http://ex/account/4242",
            false,
        );
        assert!(filters.is_empty(), "{filters:?}");
    }

    #[test]
    fn numeric_and_date_object_matching() {
        use bigdecimal::BigDecimal;
        use std::str::FromStr;

        // Decimal: scale-insensitive numeric match (`9.99` == `9.990`).
        // (numeric_column is irrelevant to the Decimal arm; pass false.)
        let d = ObjectConstant::Decimal(BigDecimal::from_str("9.99").unwrap());
        assert!(rdf_term_eq_object_constant(
            &RdfTerm::string("9.99"),
            &d,
            false
        ));
        assert!(rdf_term_eq_object_constant(
            &RdfTerm::string("9.990"),
            &d,
            false
        ));
        assert!(!rdf_term_eq_object_constant(
            &RdfTerm::string("9.98"),
            &d,
            false
        ));
        // An IRI term never matches a literal constant.
        assert!(!rdf_term_eq_object_constant(
            &RdfTerm::iri("9.99"),
            &d,
            false
        ));

        // Cached fast-path (fed the constant's own canonical string, as the hot
        // loop does): identical results to the uncached path — an exact lexical
        // hit short-circuits, a scale variant falls back to the numeric compare.
        let canon = decimal_canonical_of(&d);
        assert_eq!(canon.as_deref(), Some("9.99"));
        let c = canon.as_deref();
        assert!(rdf_term_eq_object_constant_cached(
            &RdfTerm::string("9.99"),
            &d,
            false,
            c
        )); // fast hit
        assert!(rdf_term_eq_object_constant_cached(
            &RdfTerm::string("9.990"),
            &d,
            false,
            c
        )); // fallback
        assert!(!rdf_term_eq_object_constant_cached(
            &RdfTerm::string("9.98"),
            &d,
            false,
            c
        ));
        // With no cached string, still correct via the numeric compare.
        assert!(rdf_term_eq_object_constant_cached(
            &RdfTerm::string("9.990"),
            &d,
            false,
            None
        ));

        // Double: exact f64 value match, insensitive to trailing zeros.
        let f = ObjectConstant::Double(1.5);
        assert!(rdf_term_eq_object_constant(
            &RdfTerm::string("1.5"),
            &f,
            false
        ));
        assert!(rdf_term_eq_object_constant(
            &RdfTerm::string("1.50"),
            &f,
            false
        ));
        assert!(!rdf_term_eq_object_constant(
            &RdfTerm::string("1.6"),
            &f,
            false
        ));

        // Date: ISO 8601 materialized lexical parsed back to days-since-epoch.
        let days = fluree_db_core::Date::parse("2024-01-15")
            .unwrap()
            .days_since_epoch();
        let dt = ObjectConstant::Scalar(ScanValue::Date(days));
        assert!(rdf_term_eq_object_constant(
            &RdfTerm::string("2024-01-15"),
            &dt,
            false
        ));
        assert!(!rdf_term_eq_object_constant(
            &RdfTerm::string("2024-01-16"),
            &dt,
            false
        ));
    }

    #[test]
    fn bound_subject_matching() {
        // Subject maps always yield IRIs: exact IRI match, never a literal.
        assert!(subject_term_matches_iri(
            &RdfTerm::iri("http://ex/store/5"),
            "http://ex/store/5"
        ));
        assert!(!subject_term_matches_iri(
            &RdfTerm::iri("http://ex/store/50"),
            "http://ex/store/5"
        ));
        assert!(!subject_term_matches_iri(
            &RdfTerm::string("http://ex/store/5"),
            "http://ex/store/5"
        ));
    }

    // ---- true-wildcard rdf:type emission + non-constant predicate binding ----

    use fluree_db_tabular::{BatchSchema, FieldInfo, FieldType};

    fn iri_of(b: &Binding) -> String {
        match b {
            Binding::Iri(s) => s.to_string(),
            other => panic!("expected an IRI binding, got {other:?}"),
        }
    }

    fn find(row: &[(VarId, Binding)], v: VarId) -> Option<&Binding> {
        row.iter().find(|(rv, _)| *rv == v).map(|(_, b)| b)
    }

    fn single_col_batch(name: &str, values: Vec<Option<i64>>) -> ColumnBatch {
        let schema = Arc::new(BatchSchema::new(vec![FieldInfo {
            name: name.to_string(),
            field_type: FieldType::Int64,
            nullable: false,
            field_id: 1,
        }]));
        ColumnBatch::new(schema, vec![Column::Int64(values)]).unwrap()
    }

    /// A bound-subject true wildcard (`<iri> ?p ?o`) emits the `rr:class`-derived
    /// `rdf:type` triple that the POM loop alone omits — without it the subject
    /// inspector shows no `@type` on a virtual dataset (native returns it).
    #[test]
    fn bound_subject_wildcard_emits_rdf_type() {
        // DIM_STORE keyed on STORE_KEY, class ex:Store, no data POMs — so the
        // ONLY output is the class-derived rdf:type row.
        let tm = TriplesMap::new("#Store", "DIM_STORE")
            .with_subject_template("http://ex/store/{STORE_KEY}")
            .with_class("http://ex/Store");
        let batch = single_col_batch("STORE_KEY", vec![Some(1)]);

        // `<http://ex/store/1> ?p ?o` (?p = VarId 1, ?o = VarId 2).
        let pattern =
            R2rmlPattern::new_bound_subject("gs:main", "http://ex/store/1", Some(VarId(2)))
                .with_predicate_var(VarId(1));

        let snapshot = fluree_db_core::LedgerSnapshot::genesis("test:main");
        let encoder = LiteralEncoder::build(&tm, &snapshot);
        let lookups: HashMap<LookupCacheKey, ParentIndex> = HashMap::new();
        let shortcuts: HashMap<LookupCacheKey, RefShortcut> = HashMap::new();

        let rows = materialize_batch(&pattern, &tm, &batch, &lookups, &shortcuts, &encoder)
            .expect("materialize");

        assert_eq!(rows.len(), 1, "exactly the one rdf:type row: {rows:?}");
        let row = &rows[0];
        assert_eq!(
            find(row, VarId(1)).map(iri_of).as_deref(),
            Some(fluree_vocab::rdf::TYPE),
            "?p = rdf:type"
        );
        assert_eq!(
            find(row, VarId(2)).map(iri_of).as_deref(),
            Some("http://ex/Store"),
            "?o = the class IRI"
        );
    }

    /// A var-subject true wildcard (`?s ?p ?o`) emits each row's data POM rows
    /// PLUS one class-derived rdf:type row binding the subject — matching the
    /// native wildcard, which returns the type triple alongside the data.
    #[test]
    fn var_subject_wildcard_emits_rdf_type_rows() {
        let tm = TriplesMap::new("#Store", "DIM_STORE")
            .with_subject_template("http://ex/store/{STORE_KEY}")
            .with_class("http://ex/Store")
            .with_predicate_object(PredicateObjectMap {
                predicate_map: fluree_db_r2rml::mapping::PredicateMap::constant(
                    "http://ex/storeKey",
                ),
                object_map: ObjectMap::column("STORE_KEY"),
            });
        let batch = single_col_batch("STORE_KEY", vec![Some(7)]);

        // `?s ?p ?o` (?s = VarId 0, ?p = VarId 1, ?o = VarId 2).
        let pattern =
            R2rmlPattern::new("gs:main", VarId(0), Some(VarId(2))).with_predicate_var(VarId(1));

        let snapshot = fluree_db_core::LedgerSnapshot::genesis("test:main");
        let encoder = LiteralEncoder::build(&tm, &snapshot);
        let lookups: HashMap<LookupCacheKey, ParentIndex> = HashMap::new();
        let shortcuts: HashMap<LookupCacheKey, RefShortcut> = HashMap::new();

        let rows = materialize_batch(&pattern, &tm, &batch, &lookups, &shortcuts, &encoder)
            .expect("materialize");

        assert_eq!(rows.len(), 2, "one data row + one type row: {rows:?}");
        let type_row = rows
            .iter()
            .find(|r| {
                find(r, VarId(1))
                    .map(|b| matches!(b, Binding::Iri(s) if &**s == fluree_vocab::rdf::TYPE))
                    .unwrap_or(false)
            })
            .expect("a type row must be emitted");
        assert!(
            find(type_row, VarId(0)).is_some(),
            "type row must bind the subject var"
        );
        assert_eq!(
            find(type_row, VarId(2)).map(iri_of).as_deref(),
            Some("http://ex/Store"),
            "type row object = class IRI"
        );
        // The data row still carries its constant predicate.
        assert!(
            rows.iter().any(|r| {
                find(r, VarId(1))
                    .map(|b| matches!(b, Binding::Iri(s) if &**s == "http://ex/storeKey"))
                    .unwrap_or(false)
            }),
            "the data POM row must survive alongside the type row: {rows:?}"
        );
    }

    // W4-1b SHIP-BLOCKER regression (lambda-audit-2): a FOLDED crawl wildcard carries
    // const-object members as star_constraints. Before the execution fix,
    // has_star_members()==true routed it into the fixed-predicate star materialize,
    // which emitted a subject-only row and NEVER bound ?p/?o. It must instead behave
    // as a wildcard whose SUBJECT is filtered by the constraint: satisfied → all
    // (p,o) rows; violated → the subject drops entirely.
    #[test]
    fn w4_1b_folded_wildcard_emits_po_rows_under_star_constraint() {
        use crate::r2rml::{ObjectConstant, ScanValue};
        let tm = TriplesMap::new("#Store", "DIM_STORE")
            .with_subject_template("http://ex/store/{STORE_KEY}")
            .with_class("http://ex/Store")
            .with_predicate_object(PredicateObjectMap {
                predicate_map: fluree_db_r2rml::mapping::PredicateMap::constant(
                    "http://ex/storeKey",
                ),
                object_map: ObjectMap::column("STORE_KEY"),
            });
        let batch = single_col_batch("STORE_KEY", vec![Some(7)]);
        let snapshot = fluree_db_core::LedgerSnapshot::genesis("test:main");
        let encoder = LiteralEncoder::build(&tm, &snapshot);
        let lookups: HashMap<LookupCacheKey, ParentIndex> = HashMap::new();
        let shortcuts: HashMap<LookupCacheKey, RefShortcut> = HashMap::new();

        // `?s ?p ?o` with a folded const-object constraint storeKey==7 (SATISFIED):
        // behaves exactly like the plain wildcard — data POM row + rdf:type row, each
        // binding ?p AND ?o (this is what the ship-blocker broke).
        let mut pass =
            R2rmlPattern::new("gs:main", VarId(0), Some(VarId(2))).with_predicate_var(VarId(1));
        pass.star_constraints = vec![(
            "http://ex/storeKey".to_string(),
            ObjectConstant::Scalar(ScanValue::Int(7)),
        )];
        let rows =
            materialize_batch(&pass, &tm, &batch, &lookups, &shortcuts, &encoder).expect("mat");
        assert_eq!(
            rows.len(),
            2,
            "satisfied → wildcard emits (p,o): data POM + type row, NOT a subject-only row: {rows:?}"
        );
        // The folded wildcard must emit the SAME (p,o) triples the UNFOLDED wildcard
        // does when the subject satisfies the constraint (lambda-audit-2: assert the
        // bindings, not just the count — a count alone could pass on two subject-only
        // rows from some other path). Mirrors var_subject_wildcard_emits_rdf_type_rows.
        assert!(
            rows.iter().any(|r| {
                find(r, VarId(1))
                    .map(|b| matches!(b, Binding::Iri(s) if &**s == "http://ex/storeKey"))
                    .unwrap_or(false)
                    && find(r, VarId(2)).is_some()
            }),
            "data POM row must bind ?p=storeKey AND ?o: {rows:?}"
        );
        assert!(
            rows.iter().any(|r| {
                find(r, VarId(1))
                    .map(|b| matches!(b, Binding::Iri(s) if &**s == fluree_vocab::rdf::TYPE))
                    .unwrap_or(false)
                    && find(r, VarId(2)).map(iri_of).as_deref() == Some("http://ex/Store")
            }),
            "rdf:type row must bind ?p=rdf:type AND ?o=Store: {rows:?}"
        );

        // Same wildcard, constraint storeKey==8 (VIOLATED) → the subject drops.
        let mut fail =
            R2rmlPattern::new("gs:main", VarId(0), Some(VarId(2))).with_predicate_var(VarId(1));
        fail.star_constraints = vec![(
            "http://ex/storeKey".to_string(),
            ObjectConstant::Scalar(ScanValue::Int(8)),
        )];
        let rows =
            materialize_batch(&fail, &tm, &batch, &lookups, &shortcuts, &encoder).expect("mat");
        assert!(
            rows.is_empty(),
            "violated → no rows (subject filtered by the star_constraint): {rows:?}"
        );
    }

    /// F-16/catch-#11: the `trust_fk_refs` shortcut re-enable for a folded crawl
    /// wildcard is SCALAR-GATED. A scalar-constrained fold qualifies; an IRI
    /// constraint (which a dangling-FK template render would falsely satisfy),
    /// a mixed set, a fixed-predicate star (`star_bindings`), a plain wildcard
    /// (no constraints — governed by `!has_star_members()`, not this helper),
    /// and a non-wildcard all DISQUALIFY.
    #[test]
    fn f16_folded_wildcard_all_scalar_gate() {
        use crate::r2rml::{ObjectConstant, ScanValue};
        let scalar = |p: &str| (p.to_string(), ObjectConstant::Scalar(ScanValue::Int(7)));
        let iri = |p: &str| {
            (
                p.to_string(),
                ObjectConstant::Iri("http://ex/order/5".to_string()),
            )
        };

        // Folded wildcard, all-scalar → qualifies.
        let mut pass =
            R2rmlPattern::new("gs:main", VarId(0), Some(VarId(2))).with_predicate_var(VarId(1));
        pass.star_constraints = vec![scalar("http://ex/lineNumber")];
        assert!(R2rmlScanOperator::folded_wildcard_all_scalar(&pass));

        // IRI constraint → disqualified (dangling-FK over-match hazard).
        let mut ref_c = pass.clone();
        ref_c.star_constraints = vec![iri("http://ex/order")];
        assert!(!R2rmlScanOperator::folded_wildcard_all_scalar(&ref_c));

        // Mixed scalar + IRI → disqualified (every constraint must be scalar).
        let mut mixed = pass.clone();
        mixed.star_constraints = vec![scalar("http://ex/lineNumber"), iri("http://ex/order")];
        assert!(!R2rmlScanOperator::folded_wildcard_all_scalar(&mixed));

        // Fixed-predicate star member present → not the crawl fold.
        let mut star = pass.clone();
        star.star_bindings = vec![("http://ex/qty".to_string(), VarId(3))];
        assert!(!R2rmlScanOperator::folded_wildcard_all_scalar(&star));

        // Plain wildcard (no constraints) → not this helper's business.
        let plain =
            R2rmlPattern::new("gs:main", VarId(0), Some(VarId(2))).with_predicate_var(VarId(1));
        assert!(!R2rmlScanOperator::folded_wildcard_all_scalar(&plain));

        // Fixed-predicate pattern (no predicate_var) → disqualified.
        let mut fixed = R2rmlPattern::new("gs:main", VarId(0), Some(VarId(2)));
        fixed.star_constraints = vec![scalar("http://ex/lineNumber")];
        assert!(!R2rmlScanOperator::folded_wildcard_all_scalar(&fixed));
    }

    /// Task #17 — the F-16 closure evidence: the SHORTCUT FIRES (not merely the
    /// flag) for a scalar-folded crawl wildcard under `trust_fk_refs`. The
    /// production parent-lookup build consults `ref_template_shortcut_enabled`
    /// (this exact fn) and, when true, inserts the `build_ref_shortcut` result
    /// instead of scanning the parent — so admission==true AND
    /// build_ref_shortcut==Some together pin the fire condition for the folded
    /// shape. The corpus cannot exercise this seam: SPARQL queries run via
    /// `query_from` where `trust_fk_refs` is always false (the shortcut is a
    /// browse-crawl-API feature), so a regression here is perf-silent to q068.
    #[test]
    fn f16_ref_template_shortcut_fires_for_scalar_folded() {
        use crate::r2rml::{ObjectConstant, ScanValue};
        // The ref side: single-column templated FK — shortcut-eligible (the
        // deployed `edw:order` → FactOrder shape).
        let parent = TriplesMap::new("#Order", "FACT_ORDER")
            .with_subject_template("http://ex/order/{ORDER_KEY}");
        let rom = RefObjectMap::new("#Order", "ORDER_KEY", "ORDER_KEY");
        assert!(
            build_ref_shortcut(&parent, &rom).is_some(),
            "single-col templated FK must be shortcut-eligible"
        );

        // Scalar-folded crawl wildcard + trust ON → admission true ⇒ with the
        // eligible ref above, the build inserts the shortcut (no parent scan).
        let mut folded =
            R2rmlPattern::new("gs:main", VarId(0), Some(VarId(2))).with_predicate_var(VarId(1));
        folded.star_constraints = vec![(
            "http://ex/lineNumber".to_string(),
            ObjectConstant::Scalar(ScanValue::Int(1)),
        )];
        assert!(R2rmlScanOperator::ref_template_shortcut_enabled(
            true, &folded
        ));

        // Iri-folded → admission false (sound parent-scan path; catch #11).
        let mut iri_folded = folded.clone();
        iri_folded.star_constraints = vec![(
            "http://ex/order".to_string(),
            ObjectConstant::Iri("http://ex/order/5".to_string()),
        )];
        assert!(!R2rmlScanOperator::ref_template_shortcut_enabled(
            true,
            &iri_folded
        ));

        // Trust OFF (the chat/`query_from` path) → admission false regardless.
        assert!(!R2rmlScanOperator::ref_template_shortcut_enabled(
            false, &folded
        ));

        // Plain wildcard + trust ON → admission true (pre-existing behavior,
        // unchanged by the F-16 amendment).
        let plain =
            R2rmlPattern::new("gs:main", VarId(0), Some(VarId(2))).with_predicate_var(VarId(1));
        assert!(R2rmlScanOperator::ref_template_shortcut_enabled(
            true, &plain
        ));

        // Fixed-predicate star + trust ON → admission false (star shapes keep
        // parent-scan + dangling-FK semantics; unchanged).
        let mut star = R2rmlPattern::new("gs:main", VarId(0), Some(VarId(2)));
        star.star_constraints = vec![(
            "http://ex/lineNumber".to_string(),
            ObjectConstant::Scalar(ScanValue::Int(1)),
        )];
        assert!(!R2rmlScanOperator::ref_template_shortcut_enabled(
            true, &star
        ));
    }

    /// A templated (non-constant) predicate binds `?p` from the row when the
    /// template expands, and SKIPS the POM when a referenced column is NULL —
    /// never emitting a solution with a bound object and an unbound predicate.
    #[test]
    fn templated_predicate_binds_or_skips_never_half_bound() {
        use fluree_db_r2rml::mapping::PredicateMap;

        // Classless map (isolates POM behavior): predicate templated over
        // ATTR_NAME, object from ATTR_VAL.
        let tm = TriplesMap::new("#Attr", "ATTRS")
            .with_subject_template("http://ex/attr-row/{ID}")
            .with_predicate_object(PredicateObjectMap {
                predicate_map: PredicateMap::template(
                    "http://ex/attr/{ATTR_NAME}",
                    vec!["ATTR_NAME".to_string()],
                ),
                object_map: ObjectMap::column("ATTR_VAL"),
            });

        let schema = Arc::new(BatchSchema::new(vec![
            FieldInfo {
                name: "ID".to_string(),
                field_type: FieldType::Int64,
                nullable: false,
                field_id: 1,
            },
            FieldInfo {
                name: "ATTR_NAME".to_string(),
                field_type: FieldType::String,
                nullable: true,
                field_id: 2,
            },
            FieldInfo {
                name: "ATTR_VAL".to_string(),
                field_type: FieldType::String,
                nullable: true,
                field_id: 3,
            },
        ]));
        let batch = ColumnBatch::new(
            schema,
            vec![
                Column::Int64(vec![Some(1), Some(2)]),
                Column::String(vec![Some("color".to_string()), None]), // row 2: NULL name
                Column::String(vec![Some("red".to_string()), Some("blue".to_string())]),
            ],
        )
        .unwrap();

        let pattern =
            R2rmlPattern::new("gs:main", VarId(0), Some(VarId(2))).with_predicate_var(VarId(1));

        let snapshot = fluree_db_core::LedgerSnapshot::genesis("test:main");
        let encoder = LiteralEncoder::build(&tm, &snapshot);
        let lookups: HashMap<LookupCacheKey, ParentIndex> = HashMap::new();
        let shortcuts: HashMap<LookupCacheKey, RefShortcut> = HashMap::new();

        let rows = materialize_batch(&pattern, &tm, &batch, &lookups, &shortcuts, &encoder)
            .expect("materialize");

        // Row 1 materializes with ?p expanded from the template; row 2's POM is
        // skipped (NULL template column ⇒ the triple does not exist), so no row
        // may carry a bound object with an unbound predicate.
        assert_eq!(rows.len(), 1, "only the expandable row survives: {rows:?}");
        assert_eq!(
            find(&rows[0], VarId(1)).map(iri_of).as_deref(),
            Some("http://ex/attr/color"),
            "?p = the row-expanded templated predicate"
        );
        for row in &rows {
            assert!(
                !(find(row, VarId(2)).is_some() && find(row, VarId(1)).is_none()),
                "no solution may bind ?o while leaving ?p unbound: {row:?}"
            );
        }
    }

    /// A correlated scan joins a window of child rows per pass over its table.
    /// It used to pass once per child batch, so a child of many batches (the
    /// rows of a full class scan under a crawl's ORDER BY, say) cost a table's
    /// worth of work per batch. The pushed filter keeps every pass off the scan
    /// cache, which would otherwise replay the table unseen by the counter.
    #[tokio::test]
    async fn a_correlated_scan_passes_its_table_once_per_child_window() {
        use crate::ir::adapters::ScanPushdown;
        use crate::r2rml::{R2rmlTableProvider, ScanCmpOp, ScanValue};
        use crate::seed::BatchReplayOperator;
        use crate::var_registry::VarRegistry;
        use fluree_db_r2rml::mapping::{
            CompiledR2rmlMapping, ObjectMap, PredicateMap, PredicateObjectMap, TriplesMap,
        };
        use fluree_db_tabular::{BatchSchema, FieldInfo, FieldType};
        use std::sync::atomic::{AtomicUsize, Ordering};

        #[derive(Debug, Default)]
        struct CountingStores {
            scans: AtomicUsize,
        }
        #[async_trait::async_trait]
        impl R2rmlTableProvider for CountingStores {
            async fn scan_table(
                &self,
                _graph_source_id: &str,
                _table_name: &str,
                _projection: &[String],
                _filters: &[crate::r2rml::ScanFilter],
                _topk: Option<&crate::r2rml::ScanTopK>,
                _as_of_t: Option<i64>,
            ) -> Result<ColumnBatchStream> {
                self.scans.fetch_add(1, Ordering::SeqCst);
                let schema = Arc::new(BatchSchema::new(vec![FieldInfo {
                    name: "STORE_KEY".to_string(),
                    field_type: FieldType::Int64,
                    nullable: true,
                    field_id: 1,
                }]));
                let batch =
                    ColumnBatch::new(schema, vec![Column::Int64(vec![Some(1), Some(2), Some(3)])])
                        .unwrap();
                Ok(Box::pin(futures::stream::once(async move { Ok(batch) })))
            }
        }

        let tm = TriplesMap::new("#Store", "DIM_STORE")
            .with_subject_template("http://ex/store/{STORE_KEY}")
            .with_predicate_object(PredicateObjectMap {
                predicate_map: PredicateMap::constant("http://ex/storeKey"),
                object_map: ObjectMap::column("STORE_KEY"),
            });
        let snapshot = fluree_db_core::LedgerSnapshot::genesis("test:main");
        let vars = VarRegistry::new();
        let provider = CountingStores::default();
        let mut ctx = ExecutionContext::new(&snapshot, &vars);
        ctx.r2rml_table_provider = Some(&provider);

        // Three child batches of one bound subject each.
        let schema: Arc<[VarId]> = Arc::from(vec![VarId(0)].into_boxed_slice());
        let batches = (1..=3)
            .map(|k| {
                Batch::new(
                    Arc::clone(&schema),
                    vec![vec![Binding::iri(format!("http://ex/store/{k}"))]],
                )
                .unwrap()
            })
            .collect();
        let mut child = BatchReplayOperator::new(Arc::clone(&schema), batches);
        child.open(&ctx).await.unwrap();

        let mut pattern = R2rmlPattern::new("gs:main", VarId(0), Some(VarId(1)));
        pattern.predicate_filter = Some("http://ex/storeKey".to_string());
        pattern.scan_filters.push(ScanPushdown {
            var: VarId(1),
            op: ScanCmpOp::GtEq,
            value: ScanValue::Int(0),
        });
        let mut op = R2rmlScanOperator::new(Box::new(child), pattern);
        op.mapping = Some(Arc::new(CompiledR2rmlMapping::new(vec![tm])));
        op.state = OperatorState::Open;

        let mut rows = 0;
        while let Some(batch) = op.next_batch(&ctx).await.unwrap() {
            rows += batch.len();
        }
        assert_eq!(rows, 3, "each child subject joins its own row");
        assert_eq!(
            provider.scans.load(Ordering::SeqCst),
            1,
            "one table pass for the whole child window"
        );
    }

    // PR-4: the cross-child-batch parent-lookup memoization, CI-enforced. Drives
    // `build_progress` N times (as a correlated join / a multi-batch child stream
    // does) against a scan-COUNTING provider: with the memo ON the DIM parent is
    // scanned exactly once; with it OFF the parent is re-scanned every batch
    // (today's fan-out — the q008 DNF class). A future refactor that drops the
    // cache (e.g. reintroduces the parent-scan-per-batch bypass) trips this.
    #[test]
    fn parent_lookup_memoized_across_child_batches() {
        use crate::context::ExecutionContext;
        use crate::r2rml::R2rmlTableProvider;
        use crate::seed::EmptyOperator;
        use crate::var_registry::VarRegistry;
        use fluree_db_r2rml::mapping::{
            CompiledR2rmlMapping, ObjectMap, PredicateMap, PredicateObjectMap, RefObjectMap,
            TriplesMap,
        };
        use fluree_db_tabular::{BatchSchema, FieldInfo, FieldType};
        use std::sync::Mutex;

        #[derive(Debug, Default)]
        struct CountingProvider {
            scans: Mutex<HashMap<String, usize>>,
        }
        fn one_row(col: &str, field_id: i32) -> ColumnBatch {
            let schema = Arc::new(BatchSchema::new(vec![FieldInfo {
                name: col.to_string(),
                field_type: FieldType::Int64,
                nullable: true,
                field_id,
            }]));
            ColumnBatch::new(schema, vec![Column::Int64(vec![Some(1)])]).unwrap()
        }
        #[async_trait::async_trait]
        impl R2rmlTableProvider for CountingProvider {
            async fn scan_table(
                &self,
                _graph_source_id: &str,
                table_name: &str,
                _projection: &[String],
                _filters: &[crate::r2rml::ScanFilter],
                _topk: Option<&crate::r2rml::ScanTopK>,
                _as_of_t: Option<i64>,
            ) -> Result<ColumnBatchStream> {
                *self
                    .scans
                    .lock()
                    .unwrap()
                    .entry(table_name.to_string())
                    .or_default() += 1;
                // The parent ("customers") is consumed to build the lookup, so it
                // must carry its join column ID; the main ("orders") stream is only
                // stored by build_progress, so its content is irrelevant here.
                let batch = if table_name == "customers" {
                    one_row("ID", 1)
                } else {
                    one_row("CUST_ID", 2)
                };
                Ok(Box::pin(futures::stream::once(async move { Ok(batch) })))
            }
        }

        // orders --edw:customer (RefObjectMap)--> customers.
        let orders = TriplesMap::new("#Order", "orders")
            .with_subject_template("http://ex/order/{ORDER_KEY}")
            .with_predicate_object(PredicateObjectMap {
                predicate_map: PredicateMap::constant("edw:customer"),
                object_map: ObjectMap::RefObjectMap(RefObjectMap::new(
                    "#Customer",
                    "CUST_ID",
                    "ID",
                )),
            });
        let customers = TriplesMap::new("#Customer", "customers")
            .with_subject_template("http://ex/customer/{ID}");
        let mapping = Arc::new(CompiledR2rmlMapping::new(vec![orders, customers]));
        let snapshot = fluree_db_core::LedgerSnapshot::genesis("test:main");
        let vars = VarRegistry::new();

        // Returns (parent "customers" scans, child "orders" scans).
        let table_scans = |memo: bool| -> (usize, usize) {
            let provider = CountingProvider::default();
            {
                let mut ctx = ExecutionContext::new(&snapshot, &vars);
                ctx.r2rml_table_provider = Some(&provider);

                let mut pattern = R2rmlPattern::new("gs:main", VarId(0), Some(VarId(1)));
                pattern.predicate_filter = Some("edw:customer".to_string());
                let mut op = R2rmlScanOperator::new(Box::new(EmptyOperator::new()), pattern);
                op.mapping = Some(Arc::clone(&mapping));
                op.parent_memo = memo;
                // The parent read whole when the scan opens: the regime the
                // memo serves (a probed parent is read per window instead).
                op.key_pushdown = false;

                for _ in 0..5 {
                    futures::executor::block_on(op.build_progress(&ctx, Batch::single_empty()))
                        .expect("build_progress");
                }
            } // ctx (and its borrow of `provider`) dropped before reading the tally.
            let scans = provider.scans.lock().unwrap();
            let count = |table: &str| scans.get(table).copied().unwrap_or(0);
            (count("customers"), count("orders"))
        };

        let (parent_on, child_on) = table_scans(true);
        let (parent_off, child_off) = table_scans(false);
        assert_eq!(
            parent_on, 1,
            "memo ON: DIM parent scanned exactly once across 5 child batches"
        );
        assert_eq!(
            parent_off, 5,
            "memo OFF: DIM parent re-scanned every batch (today's fan-out)"
        );
        // The memo must change PARENT behavior only. The child ("orders") scan
        // is already deduped across batches by the pre-existing `scan_cache`
        // (unfiltered inner scans, `FLUREE_R2RML_SCAN_CACHE`), so it is 1 in
        // BOTH regimes — the parent memo neither helps nor hurts the child path.
        assert_eq!(
            child_on, 1,
            "memo ON: child scanned once total (scan_cache, not the parent memo)"
        );
        assert_eq!(
            child_off, child_on,
            "memo OFF: identical child scan count — the memo affects parents only"
        );
    }

    // PR-8b shared test rig: a scan-counting provider + an orders→customers
    // RefObjectMap mapping. `customers` (the DIM parent) carries its join column;
    // `orders` (the child) is content-irrelevant (only stored, never lookup-built).
    #[cfg(test)]
    mod pr8b {
        use super::*;
        use crate::context::ExecutionContext;
        use crate::r2rml::R2rmlTableProvider;
        use crate::seed::EmptyOperator;
        use crate::var_registry::VarRegistry;
        use fluree_db_r2rml::mapping::{
            CompiledR2rmlMapping, ObjectMap, PredicateMap, PredicateObjectMap, RefObjectMap,
            TriplesMap,
        };
        use fluree_db_tabular::{BatchSchema, FieldInfo, FieldType};
        use std::sync::Mutex;

        #[derive(Debug, Default)]
        struct CountingProvider {
            scans: Mutex<HashMap<String, usize>>,
        }
        fn one_row(col: &str, field_id: i32) -> ColumnBatch {
            let schema = Arc::new(BatchSchema::new(vec![FieldInfo {
                name: col.to_string(),
                field_type: FieldType::Int64,
                nullable: true,
                field_id,
            }]));
            ColumnBatch::new(schema, vec![Column::Int64(vec![Some(1)])]).unwrap()
        }
        #[async_trait::async_trait]
        impl R2rmlTableProvider for CountingProvider {
            async fn scan_table(
                &self,
                _graph_source_id: &str,
                table_name: &str,
                _projection: &[String],
                _filters: &[crate::r2rml::ScanFilter],
                _topk: Option<&crate::r2rml::ScanTopK>,
                _as_of_t: Option<i64>,
            ) -> Result<ColumnBatchStream> {
                *self
                    .scans
                    .lock()
                    .unwrap()
                    .entry(table_name.to_string())
                    .or_default() += 1;
                let batch = if table_name == "customers" {
                    one_row("ID", 1)
                } else {
                    one_row("CUST_ID", 2)
                };
                Ok(Box::pin(futures::stream::once(async move { Ok(batch) })))
            }
        }
        fn mapping() -> Arc<CompiledR2rmlMapping> {
            let orders = TriplesMap::new("#Order", "orders")
                .with_subject_template("http://ex/order/{ORDER_KEY}")
                .with_predicate_object(PredicateObjectMap {
                    predicate_map: PredicateMap::constant("edw:customer"),
                    object_map: ObjectMap::RefObjectMap(RefObjectMap::new(
                        "#Customer",
                        "CUST_ID",
                        "ID",
                    )),
                });
            let customers = TriplesMap::new("#Customer", "customers")
                .with_subject_template("http://ex/customer/{ID}");
            Arc::new(CompiledR2rmlMapping::new(vec![orders, customers]))
        }
        fn build_once(ctx: &ExecutionContext<'_>, mapping: &Arc<CompiledR2rmlMapping>, gs: &str) {
            let mut pattern = R2rmlPattern::new(gs, VarId(0), Some(VarId(1)));
            pattern.predicate_filter = Some("edw:customer".to_string());
            let mut op = R2rmlScanOperator::new(Box::new(EmptyOperator::new()), pattern);
            op.mapping = Some(Arc::clone(mapping));
            op.parent_memo = true;
            op.key_pushdown = false;
            futures::executor::block_on(op.build_progress(ctx, Batch::single_empty()))
                .expect("build_progress");
            // `op` dropped here → its per-operator `parent_lookup_cache` is gone; only
            // the query-scoped ctx memo persists across the next `build_once`.
        }

        // The q031 seam: an inner join with an interposed FILTER + LIMIT rebuilds the
        // R2RML operator per driving batch. PR-4's per-operator cache is reset by
        // that rebuild; the query-scoped ctx memo (PR-8b) must survive — a FRESH
        // operator each iteration against ONE ctx ⇒ the DIM parent is scanned once,
        // not once per rebuild. (Distinct from `parent_lookup_memoized_across_child_batches`,
        // which reuses ONE operator across batches.)
        #[test]
        fn parent_lookup_survives_operator_rebuild() {
            let mapping = mapping();
            let snapshot = fluree_db_core::LedgerSnapshot::genesis("test:main");
            let vars = VarRegistry::new();
            let provider = CountingProvider::default();
            {
                let mut ctx = ExecutionContext::new(&snapshot, &vars);
                ctx.r2rml_table_provider = Some(&provider);
                for _ in 0..5 {
                    build_once(&ctx, &mapping, "gs:main");
                }
            }
            assert_eq!(
                provider
                    .scans
                    .lock()
                    .unwrap()
                    .get("customers")
                    .copied()
                    .unwrap_or(0),
                1,
                "ctx memo survives the operator rebuild: parent scanned once across 5 rebuilds"
            );
        }

        // F19 residual fix: a correlated inner join rebuilt across a `with_graph_ref`
        // boundary (SERVICE / multi-source default R2RML) must ALSO keep the memo.
        // `with_graph_ref` switches store, so it re-creates `const_sid_cache` fresh —
        // but the parent-memo key is store-disambiguated (graph_source_id + as_of_t),
        // so it now CLONES the memo Arc. Deriving the ctx per rebuild via
        // `with_graph_ref` therefore scans the DIM parent ONCE, not once per rebuild.
        // (Before the fix, `with_graph_ref` used `R2rmlParentMemo::default()` and this
        // asserted 5 — the `with_active_graph`-only coverage missed this path.)
        #[test]
        fn parent_memo_survives_with_graph_ref_rebuild() {
            use crate::dataset::GraphRef;
            let mapping = mapping();
            let snapshot = fluree_db_core::LedgerSnapshot::genesis("test:main");
            let vars = VarRegistry::new();
            let no_overlay = fluree_db_core::NoOverlay;
            let graph = GraphRef::new(&snapshot, 0, &no_overlay, snapshot.t, "test/main");
            let provider = CountingProvider::default();
            {
                let mut base = ExecutionContext::new(&snapshot, &vars);
                base.r2rml_table_provider = Some(&provider);
                for _ in 0..5 {
                    let gctx = base.with_graph_ref(&graph);
                    build_once(&gctx, &mapping, "gs:main");
                }
            }
            assert_eq!(
                provider
                    .scans
                    .lock()
                    .unwrap()
                    .get("customers")
                    .copied()
                    .unwrap_or(0),
                1,
                "with_graph_ref shares the parent memo: parent scanned once across 5 rebuilds"
            );
        }

        // A query-scoped memo shared across R2RML operators must NOT cross-pollute
        // two graph sources holding a same-named parent table: the key carries
        // `graph_source_id`, so `gs:A` and `gs:B` each scan `customers` once.
        #[test]
        fn parent_memo_isolated_by_graph_source() {
            let mapping = mapping();
            let snapshot = fluree_db_core::LedgerSnapshot::genesis("test:main");
            let vars = VarRegistry::new();
            let provider = CountingProvider::default();
            {
                let mut ctx = ExecutionContext::new(&snapshot, &vars);
                ctx.r2rml_table_provider = Some(&provider);
                build_once(&ctx, &mapping, "gs:A");
                build_once(&ctx, &mapping, "gs:B");
            }
            assert_eq!(
                provider.scans.lock().unwrap().get("customers").copied().unwrap_or(0),
                2,
                "two graph sources ⇒ two parent scans (graph_source_id in the key, no cross-source pollution)"
            );
        }

        // PR-5 cache-poison guard: a top-k scan returns a PRUNED file subset, so it
        // must never populate/replay the per-operator scan_cache — a later full scan
        // of the same (table, projection) must see FULL results, not the subset.
        // Proven by scan COUNT across repeated batches: WITHOUT topk the main table
        // is cached (scanned once); WITH topk it is re-scanned each batch (the
        // `cacheable = … && self.topk.is_none()` bypass held). This is the test that
        // keeps the bypass true across future refactors.
        #[test]
        fn topk_scan_bypasses_scan_cache() {
            let orders = TriplesMap::new("#Order", "orders")
                .with_subject_template("http://ex/order/{ORDER_KEY}")
                .with_predicate_object(PredicateObjectMap {
                    predicate_map: PredicateMap::constant("edw:orderTotal"),
                    object_map: ObjectMap::column("ORDER_TOTAL"),
                });
            let mapping = Arc::new(CompiledR2rmlMapping::new(vec![orders]));

            fn orders_scans(topk: bool, mapping: &Arc<CompiledR2rmlMapping>) -> usize {
                let snapshot = fluree_db_core::LedgerSnapshot::genesis("test:main");
                let vars = VarRegistry::new();
                let provider = CountingProvider::default();
                {
                    let mut ctx = ExecutionContext::new(&snapshot, &vars);
                    ctx.r2rml_table_provider = Some(&provider);
                    let mut pattern = R2rmlPattern::new("gs:main", VarId(0), Some(VarId(1)));
                    pattern.predicate_filter = Some("edw:orderTotal".to_string());
                    let mut op = R2rmlScanOperator::new(Box::new(EmptyOperator::new()), pattern);
                    op.mapping = Some(Arc::clone(mapping));
                    if topk {
                        op.topk = Some((VarId(1), 10, false));
                    }
                    for _ in 0..3 {
                        futures::executor::block_on(op.build_progress(&ctx, Batch::single_empty()))
                            .expect("build_progress");
                    }
                }
                let count = provider
                    .scans
                    .lock()
                    .unwrap()
                    .get("orders")
                    .copied()
                    .unwrap_or(0);
                count
            }

            assert_eq!(
                orders_scans(false, &mapping),
                1,
                "no topk: the main scan is cached and replayed across batches"
            );
            assert_eq!(
                orders_scans(true, &mapping),
                3,
                "topk: the main scan bypasses the cache each batch — a pruned subset is never cached"
            );
        }
    }

    /// A float cell is read at single precision and held as a ledger float,
    /// keeping `-0.0`; a double cell keeps its precision.
    #[test]
    fn a_float_cell_is_held_as_a_ledger_float() {
        use fluree_db_core::FlakeValue;
        let stored = |f: f32| {
            Some(FlakeValue::Double(fluree_graph_ir::float_as_stored_double(
                f,
            )))
        };
        assert_eq!(
            table_number("0.1234567890123", xsd::FLOAT),
            stored(0.123_456_79_f32)
        );
        let Some(FlakeValue::Double(neg_zero)) = table_number("-0.0", xsd::FLOAT) else {
            panic!("a float cell reads as a double")
        };
        assert!(neg_zero == 0.0 && neg_zero.is_sign_negative());
        assert_eq!(
            table_number("0.1234567890123", xsd::DOUBLE),
            Some(FlakeValue::Double(0.123_456_789_012_3))
        );
    }
}
