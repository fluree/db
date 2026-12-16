//! Database struct
//!
//! The `LedgerSnapshot` struct represents a database value at a specific point in time.
//! It is a pure value type — no storage backend reference.

use crate::content_id::ContentId;
use crate::content_kind::ContentKind;
use crate::error::{Error, Result};
use crate::graph_registry::GraphRegistry;
use crate::ids::GraphId;
use crate::index_schema::IndexSchema;
use crate::index_stats::IndexStats;
use crate::ledger_id::{IntoLedgerId, LedgerId};
use crate::namespace_table::NamespaceTable;
use crate::ns_encoding::NsSplitMode;
use crate::range_provider::RangeProvider;
use crate::schema_hierarchy::SchemaHierarchy;
use crate::sid::Sid;
use crate::storage::StorageRead;
use crate::user_graph_names::UserGraphNames;
use once_cell::sync::OnceCell;
use std::collections::HashMap;
use std::sync::{Arc, PoisonError, RwLock};

/// Metadata for creating a database from its index root.
///
/// Bundles all the metadata fields extracted from a BinaryIndexRoot
/// for constructing a metadata-only `LedgerSnapshot`.
pub struct LedgerSnapshotMetadata {
    /// Ledger ID (e.g., "mydb:main")
    pub ledger_id: LedgerId,
    /// Current transaction time (upper bound of index coverage).
    pub t: i64,
    /// Earliest transaction time covered by this index.
    ///
    /// The index answers queries for any `target_t` in `base_t..=t` directly
    /// from persisted history (FIR6 Region 3). `target_t < base_t` is outside
    /// coverage and must fall back to overlay-only replay.
    ///
    /// `0` for full-history indexes and genesis snapshots.
    pub base_t: i64,
    /// Namespace code -> IRI prefix mapping
    pub namespace_codes: HashMap<u16, String>,
    /// Ledger-fixed split mode from the index root.
    pub ns_split_mode: NsSplitMode,
    /// Index statistics (flakes count, total size)
    pub stats: Option<Arc<IndexStats>>,
    /// Schema (class/property hierarchy)
    pub schema: Option<IndexSchema>,
    /// Per-namespace max local_id watermarks from the index root
    pub subject_watermarks: Vec<u64>,
    /// Max assigned string_id from the index root
    pub string_watermark: u32,
    /// Graph IRIs from index root in raw root format.
    /// Index 0 = g_id 1 (txn-meta), index 1 = g_id 2 (config),
    /// index 2 = g_id 3 (first user graph), etc.
    /// Matches `IndexRoot.graph_iris` encoding.
    pub graph_iris: Vec<String>,
    /// Sticky bit: `true` once any `f:reifies*` flake has ever been
    /// observed in this ledger's history. Carried in `IndexRoot`
    /// and consulted by the cascade fast-path in
    /// `fluree-db-transact::stage` so non-annotation ledgers skip
    /// the per-retract POST scan entirely.
    pub has_annotations: bool,

    /// The index holds annotations but predates RDF 1.2 triple-term links,
    /// so it cannot answer a link read until it is rebuilt from commits.
    pub needs_link_reindex: bool,

    /// Whether any indexed row carries an RDF-list position. `Some(false)`
    /// lets the write path skip list-meta hydration; `None` means the root
    /// predates tracking and lists must be assumed possible. See
    /// `IndexRoot.has_list_meta` in `fluree-db-binary-index` for the
    /// canonical contract.
    pub has_list_meta: Option<bool>,
    /// The root this index's root replaced, by its `prev_index` link.
    pub prev_index: Option<ContentId>,
    /// Graphs dropped at or before `t`, from the root (see
    /// `IndexRoot.graph_drops` in `fluree-db-binary-index`).
    pub graph_drops: Vec<(crate::GraphId, crate::GraphDrop)>,
    /// Content id of the index root this metadata was decoded from; `None`
    /// when the caller doesn't have it.
    pub index_root_id: Option<ContentId>,
}

/// Database value at a specific point in time.
///
/// A pure value type — no storage backend reference. All I/O (loading,
/// writing) happens at the call site, not inside `Db`.
pub struct LedgerSnapshot {
    /// Ledger ID (e.g., "mydb:main")
    pub ledger_id: LedgerId,
    /// Current transaction time
    pub t: i64,
    /// Earliest transaction time covered by the underlying index.
    ///
    /// For snapshots loaded from an index root, the index answers queries
    /// for any `target_t` in `base_t..=t`. For genesis snapshots, both
    /// `base_t` and `t` are `0`.
    pub base_t: i64,
    /// Index version
    pub version: i32,

    /// The ledger's namespace table, with the split mode its IRIs are
    /// divided under (immutable once the ledger allocates user namespace
    /// codes).
    ///
    /// Read through [`Self::namespaces`]; written by
    /// [`Self::insert_namespace_code`] and [`Self::apply_envelope_deltas`].
    /// `Arc`-wrapped so a query or a transaction holds the table by a
    /// refcount bump.
    namespaces: Arc<NamespaceTable>,

    /// Index statistics (flakes count, total size).
    ///
    /// Shared, because the class table grows with the number of distinct
    /// classes (millions on a class-per-subject ledger) and snapshots are
    /// cloned on per-query paths.
    pub stats: Option<Arc<IndexStats>>,
    /// Schema (class/property hierarchy). Shared for the same reason as
    /// `stats`: it holds an entry per class and property in a hierarchy.
    pub schema: Option<Arc<IndexSchema>>,

    /// Cached schema hierarchy for reasoning (lazily computed)
    schema_hierarchy_cache: OnceCell<SchemaHierarchy>,

    /// Per-namespace max local_id watermarks from the index root.
    ///
    /// Used by `DictNovelty` to route forward lookups between the
    /// persisted dictionary tree and the novel overlay. Empty vec
    /// means "everything is novel" (genesis or old root without watermarks).
    pub subject_watermarks: Vec<u64>,

    /// Max assigned string_id from the index root. 0 = no strings indexed.
    pub string_watermark: u32,

    /// Binary range provider.
    ///
    /// When set, `range_with_overlay()` delegates to this provider.
    /// All existing range callers (reasoner, API, policy, SHACL) use this
    /// automatically.
    pub range_provider: Option<Arc<dyn RangeProvider>>,

    /// Ledger-wide graph IRI → GraphId registry.
    ///
    /// Populated from index root (via `seed_from_root_iris`) or ledger creation
    /// (via `new_for_ledger`), and updated during novelty replay
    /// (via `apply_envelope_deltas`). Provides IRI→GraphId resolution
    /// without requiring a binary index.
    pub graph_registry: GraphRegistry,

    /// [`Self::user_graph_names`] as last derived, reused while it still
    /// names this snapshot's graphs.
    user_graph_names: RwLock<Option<Arc<UserGraphNames>>>,

    /// Sticky bit: `true` once any `f:reifies*` flake has ever been
    /// observed in this ledger's history. Carried in `IndexRoot`'s
    /// flag bits, plumbed here, and consulted by the cascade
    /// fast-path so non-annotation ledgers pay zero per-retract
    /// cost.
    pub has_annotations: bool,

    /// The index holds annotations but predates RDF 1.2 triple-term links,
    /// so it cannot answer a link read until it is rebuilt from commits.
    pub needs_link_reindex: bool,

    /// Whether any indexed row carries an RDF-list position. `Some(false)`
    /// lets the write path skip list-meta hydration; `None` means the root
    /// predates tracking and lists must be assumed possible. See
    /// `IndexRoot.has_list_meta` in `fluree-db-binary-index` for the
    /// canonical contract.
    pub has_list_meta: Option<bool>,
    /// The root this index's root replaced, by its `prev_index` link.
    pub prev_index: Option<ContentId>,
    /// Content id of the index root the stats and schema came from. Two loads of one root agree and roots with different stats
    /// don't, which makes it the stats' identity for caches derived from
    /// them. `None` when the snapshot wasn't loaded from a root, or was
    /// decoded by [`Self::from_root_bytes`] without one.
    index_root_id: Option<ContentId>,
    /// The predicates the stats were re-keyed by as they entered
    /// ([`Self::with_canonical_predicate_keys`]): what class tables read
    /// later from the index's statistics store are re-keyed by too.
    stats_predicate_keys: Arc<HashMap<Sid, Sid>>,
    /// Where the class tables the index keeps in its statistics store are
    /// found once read: the store's. See [`Self::forget_graph_stats`].
    class_tables: Option<Arc<dyn crate::index_stats::ClassTableSource>>,
    /// The graphs whose class tables have been taken out of the stats'
    /// ledger-wide union since they entered, so none is taken twice.
    class_union_forgotten: Arc<std::collections::HashSet<crate::GraphId>>,
}

impl Clone for LedgerSnapshot {
    fn clone(&self) -> Self {
        Self {
            ledger_id: self.ledger_id.clone(),
            t: self.t,
            base_t: self.base_t,
            version: self.version,
            namespaces: self.namespaces.clone(),
            stats: self.stats.clone(),
            schema: self.schema.clone(),
            schema_hierarchy_cache: self.schema_hierarchy_cache.clone(),
            subject_watermarks: self.subject_watermarks.clone(),
            string_watermark: self.string_watermark,
            range_provider: self.range_provider.clone(),
            graph_registry: self.graph_registry.clone(),
            user_graph_names: RwLock::new(self.held_user_graph_names()),
            has_annotations: self.has_annotations,
            needs_link_reindex: self.needs_link_reindex,
            has_list_meta: self.has_list_meta,
            prev_index: self.prev_index.clone(),
            index_root_id: self.index_root_id.clone(),
            stats_predicate_keys: self.stats_predicate_keys.clone(),
            class_tables: self.class_tables.clone(),
            class_union_forgotten: self.class_union_forgotten.clone(),
        }
    }
}

impl std::fmt::Debug for LedgerSnapshot {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LedgerSnapshot")
            .field("ledger_id", &self.ledger_id)
            .field("t", &self.t)
            .field("version", &self.version)
            .field(
                "range_provider",
                &self.range_provider.as_ref().map(|_| "..."),
            )
            .finish_non_exhaustive()
    }
}

impl LedgerSnapshot {
    /// Create a genesis (empty) database for a new ledger.
    ///
    /// Used when a nameservice has a commit but no index yet.
    /// The database starts at t=0 with no base data.  Queries against
    /// a genesis LedgerSnapshot return overlay (novelty) flakes only.
    ///
    /// Its split mode is [`NsSplitMode::FOR_NEW_LEDGERS`], which a new
    /// ledger's first commit declares. Replaying an existing ledger's commits
    /// takes the mode its first commit declared instead: every first commit
    /// has declared one since 4.0.
    pub fn genesis(ledger_id: impl IntoLedgerId) -> Self {
        let ledger_id = ledger_id.into_ledger_id();
        Self {
            graph_registry: GraphRegistry::new_for_ledger(&ledger_id),
            user_graph_names: RwLock::default(),
            ledger_id,
            t: 0,
            base_t: 0,
            version: 3,
            namespaces: Arc::new(NamespaceTable::with_defaults(NsSplitMode::FOR_NEW_LEDGERS)),
            stats: None,
            schema: None,
            schema_hierarchy_cache: OnceCell::new(),
            subject_watermarks: Vec::new(),
            string_watermark: 0,
            range_provider: None,
            has_annotations: false,
            needs_link_reindex: false,
            // An empty snapshot has no indexed rows, so "no list rows" is
            // exact — everything lives in novelty, which tracks its own bit.
            has_list_meta: Some(false),
            prev_index: None,
            index_root_id: None,
            stats_predicate_keys: Arc::default(),
            class_tables: None,
            class_union_forgotten: Arc::default(),
        }
    }

    /// An empty snapshot that encodes IRIs as a ledger under `mode` does: one
    /// standing in for an existing ledger's, over data already encoded there.
    pub fn genesis_with_split_mode(ledger_id: impl IntoLedgerId, mode: NsSplitMode) -> Self {
        let mut snapshot = Self::genesis(ledger_id);
        Arc::make_mut(&mut snapshot.namespaces).set_split_mode(mode);
        snapshot
    }

    /// Create a Db from metadata only (no index roots).
    ///
    /// Used when the binary columnar index is the source of truth.
    /// The Db carries namespace codes, stats, and schema for callers
    /// that need ledger metadata, while all actual range queries go
    /// through `BinaryIndexStore` / `BinaryScanOperator`.
    pub fn new_meta(meta: LedgerSnapshotMetadata) -> Result<Self> {
        // Seed graph registry from index root graph IRIs.
        // If graph_iris is empty (old index or genesis), seed with ledger-scoped txn-meta.
        let graph_registry = if meta.graph_iris.is_empty() {
            GraphRegistry::new_for_ledger(&meta.ledger_id)
        } else {
            GraphRegistry::seed_from_root_iris(&meta.graph_iris)
                .map_err(|e| Error::invalid_index(format!("graph registry seed from root: {e}")))?
        };
        let mut graph_registry = graph_registry;
        graph_registry.set_graph_drops(meta.graph_drops.iter().copied());

        let mut namespaces =
            NamespaceTable::from_code_map(&meta.namespace_codes, meta.ns_split_mode);
        // A root written before a built-in namespace was added lacks it.
        // Held here, a registry over this table adds nothing of its own and
        // so reads the table itself, under the identity its holders recorded.
        namespaces.add_defaults();
        let mut snapshot = Self {
            ledger_id: meta.ledger_id,
            t: meta.t,
            base_t: meta.base_t,
            version: 3,
            namespaces: Arc::new(namespaces),
            stats: None,
            schema: meta.schema.map(Arc::new),
            schema_hierarchy_cache: OnceCell::new(),
            subject_watermarks: meta.subject_watermarks,
            string_watermark: meta.string_watermark,
            range_provider: None,
            graph_registry,
            user_graph_names: RwLock::default(),
            has_annotations: meta.has_annotations,
            needs_link_reindex: meta.needs_link_reindex,
            has_list_meta: meta.has_list_meta,
            prev_index: meta.prev_index,
            index_root_id: meta.index_root_id,
            stats_predicate_keys: Arc::default(),
            class_tables: None,
            class_union_forgotten: Arc::default(),
        };
        let stats = meta
            .stats
            .map(|stats| snapshot.with_canonical_predicate_keys(stats));
        snapshot.stats = stats;
        Ok(snapshot)
    }

    /// Extract metadata from raw index root bytes (FIR6 binary format).
    pub fn from_root_bytes(bytes: &[u8]) -> Result<Self> {
        let meta = decode_fir6_metadata(bytes).map_err(|e| {
            let hint = if bytes.len() >= 4 && &bytes[0..4] == b"IRB1" {
                " (found IRB1 magic — this ledger uses an older index format; re-indexing is required)"
            } else {
                ""
            };
            Error::invalid_index(format!("index root: FIR6 decode: {e}{hint}"))
        })?;
        Self::new_meta(meta)
    }

    /// [`Self::from_root_bytes`] for the root `root_id` names, which then
    /// identifies the snapshot's stats.
    pub fn from_root(root_id: &ContentId, bytes: &[u8]) -> Result<Self> {
        let mut snapshot = Self::from_root_bytes(bytes)?;
        snapshot.index_root_id = Some(root_id.clone());
        Ok(snapshot)
    }

    // FIR6 decoding lives in `decode_fir6_metadata` below.

    /// Content id of the index root this snapshot's stats and schema came
    /// from.
    pub fn index_root_id(&self) -> Option<&ContentId> {
        self.index_root_id.as_ref()
    }

    /// Take the stats of the index root `root_id`, keeping the two together.
    pub fn set_index_root_stats(&mut self, stats: Option<Arc<IndexStats>>, root_id: ContentId) {
        self.stats_predicate_keys = Arc::default();
        self.class_union_forgotten = Arc::default();
        let stats = stats.map(|stats| self.with_canonical_predicate_keys(stats));
        self.stats = stats;
        self.index_root_id = Some(root_id);
    }

    /// `stats` with each predicate keyed by the Sid its IRI encodes to here,
    /// which is the Sid a query or a write gives it.
    ///
    /// Index builders key a predicate whose prefix has no code under a
    /// shorter registered prefix, or whole under EMPTY; a full table gives it
    /// `OVERFLOW`. Unless re-keyed as stats enter the snapshot, the planner
    /// reads its lookup miss as an absent predicate, and novelty's counts for
    /// it land in a second entry. Every predicate a class usage names has a
    /// property entry, so the property table is the whole key set.
    fn with_canonical_predicate_keys(&mut self, stats: Arc<IndexStats>) -> Arc<IndexStats> {
        let keys: HashMap<Sid, Sid> = stats
            .properties
            .iter()
            .flatten()
            .filter_map(|property| {
                let stored = Sid::new(property.sid.0, &property.sid.1);
                let canonical = self.namespaces.encode_iri(&self.decode_sid(&stored)?);
                (canonical != stored).then_some((stored, canonical))
            })
            .collect();
        if keys.is_empty() {
            self.stats_predicate_keys = Arc::default();
            return stats;
        }
        let mut stats = Arc::unwrap_or_clone(stats);
        stats.rekey_predicates(&keys);
        self.stats_predicate_keys = Arc::new(keys);
        Arc::new(stats)
    }

    /// The predicates the stats were re-keyed by as they entered, stored Sid
    /// to canonical. Class tables read later from the index's statistics
    /// store need the same ([`crate::index_stats::rekey_class_predicates`]).
    pub fn stats_predicate_keys(&self) -> &HashMap<Sid, Sid> {
        &self.stats_predicate_keys
    }

    /// Whether the ledger-wide class union is kept in the index's statistics
    /// store and not yet read from it.
    pub fn needs_class_union(&self) -> bool {
        self.stats.as_ref().is_some_and(|s| {
            s.class_placement == crate::index_stats::ClassPlacement::AllInStore
                && s.classes.is_none()
        })
    }

    /// Read the ledger-wide class union this snapshot is still missing
    /// ([`Self::needs_class_union`]) through its class-table source, for
    /// [`Self::fill_class_union`]. `None` when it is not missing, or cannot
    /// be read (logged).
    pub async fn read_class_union(&self) -> Option<Vec<crate::index_stats::ClassStatEntry>> {
        use crate::index_stats::CLASS_UNION_GRAPH;
        if !self.needs_class_union() {
            return None;
        }
        let source = self.class_tables.as_ref()?;
        let keys = &self.stats_predicate_keys;
        if let Err(e) = source.read(&[CLASS_UNION_GRAPH], keys).await {
            tracing::warn!(error = %e, "class union still unreadable");
            return None;
        }
        Some(source.class_table(CLASS_UNION_GRAPH, keys)?.to_vec())
    }

    /// Fill the ledger-wide class union read from the index's statistics
    /// store, keyed by [`Self::stats_predicate_keys`] as the rest of the
    /// stats were.
    pub fn fill_class_union(&mut self, classes: Vec<crate::index_stats::ClassStatEntry>) {
        if !self.needs_class_union() {
            return;
        }
        if let Some(stats) = self.stats.as_mut() {
            Arc::make_mut(stats).classes = Some(classes);
        }
    }

    /// Attach a range provider for binary index queries.
    pub fn with_range_provider(mut self, provider: Arc<dyn RangeProvider>) -> Self {
        self.range_provider = Some(provider);
        self
    }

    /// Encode an IRI to a SID using this db's namespace codes.
    ///
    /// An IRI whose canonical prefix has no code is stored whole under
    /// `OVERFLOW` once the namespace table is full, and encodes that way here.
    /// While the table has room no stored IRI has such a prefix, so it falls
    /// back to the EMPTY namespace (code 0) with the full IRI as the local
    /// name: queries for it return empty results rather than erroring.
    ///
    /// Use [`encode_iri_strict`](Self::encode_iri_strict) when unknown IRIs
    /// should produce an error (e.g., resolving policy identity IRIs). A
    /// datatype IRI is never one of those: any IRI names a datatype, so a
    /// query's datatype (a pattern constraint, `STRDT`, a typed literal in an
    /// expression) takes this fallback.
    pub fn encode_iri(&self, iri: &str) -> Option<Sid> {
        Some(self.namespaces.encode_iri(iri))
    }

    /// Encode an IRI to a SID, returning `None` for an IRI this ledger cannot
    /// hold: one whose prefix has no code while the namespace table has room.
    ///
    /// Unlike [`encode_iri`](Self::encode_iri), this does NOT fall back to
    /// the EMPTY namespace for unknown IRIs. Use this when the caller needs
    /// to distinguish between known and unknown namespaces (e.g., `IRI()` in
    /// an expression, which keeps an unknown IRI as an IRI, or policy
    /// identity resolution). Once the table is full, every IRI has a known
    /// encoding: its prefix's code, or `OVERFLOW`.
    ///
    /// Note: bare strings with no scheme (e.g., `"just-a-string"`) canonically
    /// split to the EMPTY prefix `""` and are intentionally rejected here, even
    /// though EMPTY is a registered code. This is correct — such strings are not
    /// valid IRIs in any known namespace.
    pub fn encode_iri_strict(&self, iri: &str) -> Option<Sid> {
        self.namespaces.encode_iri_strict(iri)
    }

    /// Build a reverse lookup from graph Sid → GraphId.
    ///
    /// Returns `Err` if any registered graph IRI cannot be encoded (missing
    /// namespace prefix) or if two graph IRIs collide to the same Sid.
    ///
    /// **Prerequisite**: `apply_envelope_deltas()` must be called first so that
    /// namespace codes are available for `encode_iri()`.
    pub fn build_reverse_graph(&self) -> Result<HashMap<Sid, GraphId>> {
        let mut map = HashMap::new();
        for (g_id, iri) in self.graph_registry.iter_entries() {
            if g_id == 0 {
                continue;
            } // default graph has no Sid
            let sid = self.encode_iri(iri).ok_or_else(|| {
                Error::invalid_index(format!(
                    "graph IRI '{iri}' (g_id={g_id}) has no matching namespace prefix \
                     — namespace_codes may be incomplete"
                ))
            })?;
            if let Some(prev_g_id) = map.insert(sid.clone(), g_id) {
                return Err(Error::invalid_index(format!(
                    "Sid collision: graph IRIs for g_id={prev_g_id} and g_id={g_id} encode to same Sid '{sid}'"
                )));
            }
        }
        for (g_id, iri) in self.graph_registry.iter_aliases() {
            if let Some(sid) = self.encode_iri(iri) {
                map.insert(sid, g_id);
            }
        }
        Ok(map)
    }

    /// Decode a SID to an IRI using this db's namespace codes.
    ///
    /// - `EMPTY (0)`: returns `Some(sid.name)` — name is the full IRI
    /// - `OVERFLOW (0xFFFE)`: returns `Some(sid.name)` — full IRI stored as name
    /// - Registered code: returns `Some(prefix + name)`
    /// - Unknown code: returns `None` (corruption/bug)
    pub fn decode_sid(&self, sid: &Sid) -> Option<String> {
        self.namespaces.decode_sid(sid)
    }

    /// The ledger's namespace table as of this snapshot.
    #[inline]
    pub fn namespaces(&self) -> &NamespaceTable {
        &self.namespaces
    }

    /// A shareable handle to the namespace table: a refcount bump, so a
    /// per-query consumer holds the table without copying it.
    pub fn shared_namespaces(&self) -> Arc<NamespaceTable> {
        Arc::clone(&self.namespaces)
    }

    /// The names this ledger's user graphs are listed under, each with its
    /// `Sid` under [`Self::namespaces`].
    ///
    /// Derived once and reused for as long as the ledger id, the graph
    /// registry and the namespace table it was derived from are this
    /// snapshot's ([`UserGraphNames::names`]); a snapshot that has since
    /// changed derives it again.
    pub fn user_graph_names(&self) -> Arc<UserGraphNames> {
        if let Some(names) = self
            .held_user_graph_names()
            .filter(|names| names.names(&self.ledger_id, &self.graph_registry, &self.namespaces))
        {
            return names;
        }
        let names = Arc::new(UserGraphNames::of(
            &self.ledger_id,
            &self.graph_registry,
            &self.namespaces,
        ));
        *self
            .user_graph_names
            .write()
            .unwrap_or_else(PoisonError::into_inner) = Some(Arc::clone(&names));
        names
    }

    fn held_user_graph_names(&self) -> Option<Arc<UserGraphNames>> {
        self.user_graph_names
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// Get the ledger's split mode for canonical IRI encoding.
    #[inline]
    pub fn ns_split_mode(&self) -> NsSplitMode {
        self.namespaces.split_mode()
    }

    /// Set the ledger's split mode (immutable after user namespace allocation).
    ///
    /// Validates that the mode is acceptable: if user namespaces have already
    /// been allocated under a different mode, returns `Err`. Otherwise sets the mode.
    ///
    /// `commit_t` is included in error messages for diagnostics.
    pub fn set_ns_split_mode(&mut self, mode: NsSplitMode, commit_t: i64) -> Result<()> {
        let current = self.namespaces.split_mode();
        if current == mode {
            return Ok(());
        }
        if self.has_user_namespace_codes() {
            return Err(Error::invalid_index(format!(
                "ns_split_mode conflict: commit t={commit_t} declares {mode:?} \
                 but ledger already has user namespaces under {current:?}"
            )));
        }
        Arc::make_mut(&mut self.namespaces).set_split_mode(mode);
        Ok(())
    }

    /// Read namespaces through `held`, a table of this ledger that holds
    /// every entry of this snapshot's: the two then share one table, and the
    /// identity its readers recorded carries over. `false`, changing
    /// nothing, if `held` lacks an entry or names one otherwise.
    pub fn share_namespaces(&mut self, held: &Arc<NamespaceTable>) -> bool {
        if Arc::ptr_eq(&self.namespaces, held) {
            return true;
        }
        let own = &self.namespaces;
        let holds_own = held.split_mode() == own.split_mode()
            && held.len() >= own.len()
            && own
                .iter()
                .all(|(code, prefix)| held.prefix(code) == Some(prefix));
        if holds_own {
            self.namespaces = Arc::clone(held);
        }
        holds_own
    }

    /// This snapshot as a write in flight reads it: reading namespaces
    /// through `staged`, the table the write's flakes are encoded against
    /// (this snapshot's, plus the namespaces the write registers). Every term
    /// the write's staged flakes carry then decodes and encodes through the
    /// result, so whatever reads the staged view through it (SHACL, a
    /// constraint or policy query, a report) names the write's terms as the
    /// write does.
    ///
    /// Borrowed, and free, when `staged` is this snapshot's own table: the
    /// write registers no namespace. Otherwise a clone for the read only,
    /// sharing `staged`'s entries rather than copying them; the snapshot the
    /// write commits onto is not touched.
    ///
    /// # Errors
    ///
    /// `staged` lacks an entry of this snapshot's, or names one otherwise:
    /// it is not a table this snapshot's flakes can be read through.
    pub fn with_uncommitted_namespaces<'a>(
        &'a self,
        staged: &NamespaceTable,
    ) -> Result<std::borrow::Cow<'a, LedgerSnapshot>> {
        if staged.id() == self.namespaces.id() {
            return Ok(std::borrow::Cow::Borrowed(self));
        }
        let mut read = self.clone();
        if !read.share_namespaces(&Arc::new(staged.clone())) {
            return Err(Error::invalid_index(
                "a staged namespace table must hold every namespace of the snapshot it stages on"
                    .to_string(),
            ));
        }
        Ok(std::borrow::Cow::Owned(read))
    }

    /// Insert a namespace code if not already present.
    ///
    /// Keeps the reverse map in sync. Returns `Ok(true)` if the entry was new,
    /// `Ok(false)` if the code was already registered (no-op), or `Err` if the
    /// prefix is already mapped to a different code (bimap conflict).
    pub fn insert_namespace_code(&mut self, code: u16, prefix: String) -> Result<bool> {
        let new = self
            .namespaces
            .admits(code, &prefix)
            .map_err(|e| Error::invalid_index(format!("namespace bimap conflict: {e}")))?;
        if new {
            Arc::make_mut(&mut self.namespaces)
                .insert(code, &prefix)
                .map_err(|e| Error::invalid_index(format!("namespace bimap conflict: {e}")))?;
        }
        Ok(new)
    }

    /// Apply commit envelope deltas (namespace + graph) to this snapshot.
    ///
    /// Called at commit-apply time only. Centralizes all snapshot mutations
    /// so callers don't need to know which fields to update.
    ///
    /// **Call order invariant**: namespace deltas are applied first so that
    /// `encode_iri()` can decompose graph IRIs when building reverse maps.
    ///
    /// **Cross-commit namespace conflict check**: each namespace delta entry is validated against
    /// the current table. A code that already maps to a different prefix, or
    /// a prefix that already maps to a different code, is a conflict that
    /// indicates an invalid commit chain. Returns `Err` so the caller can
    /// reject the commit rather than crashing the process.
    pub fn apply_envelope_deltas(
        &mut self,
        ns_delta: &HashMap<u16, String>,
        graph_iris: impl IntoIterator<Item = impl AsRef<str>>,
    ) -> Result<()> {
        // Each entry is checked against both directions of the bimap. The
        // table is unshared only for an entry it lacks, so a delta it already
        // holds copies nothing.
        for (&code, prefix) in ns_delta {
            let conflict = |e| Error::invalid_index(format!("commit delta: {e}"));
            if self.namespaces.admits(code, prefix).map_err(conflict)? {
                Arc::make_mut(&mut self.namespaces)
                    .insert(code, prefix)
                    .map_err(conflict)?;
            }
        }
        self.graph_registry.apply_delta(graph_iris);
        Ok(())
    }

    /// Record a commit's graph drops at `t` (see `Commit::graph_drops`): the
    /// registry marks them, and their index statistics go, since the index
    /// facts they count are no longer visible. Applies before the commit's
    /// own writes; see [`Self::revive_graphs`] for those.
    pub fn apply_graph_drops(&mut self, g_ids: &[crate::GraphId], t: i64) {
        if g_ids.is_empty() {
            return;
        }
        self.graph_registry.apply_drops(g_ids, t);
        self.forget_graph_stats(g_ids);
    }

    /// Record that a commit at `t` wrote `graph_iris` (its `graph_delta`)
    /// after its drops applied: each dropped graph among them exists again.
    pub fn revive_graphs<'a>(&mut self, graph_iris: impl IntoIterator<Item = &'a str>, t: i64) {
        self.graph_registry.revive(graph_iris, t);
    }

    /// Where the class tables the index keeps in its statistics store are
    /// found once read: what [`Self::forget_graph_stats`] takes out of the
    /// ledger-wide union for a graph dropped after the index.
    pub fn set_class_table_source(
        &mut self,
        source: Option<Arc<dyn crate::index_stats::ClassTableSource>>,
    ) {
        self.class_tables = source;
    }

    /// Graph `g_id`'s class table as the index's statistics store holds it,
    /// if it has been read ([`Self::set_class_table_source`]).
    pub fn stored_class_table(
        &self,
        g_id: crate::GraphId,
    ) -> Option<crate::index_stats::SharedList<crate::index_stats::ClassStatEntry>> {
        self.class_tables
            .as_ref()?
            .class_table(g_id, &self.stats_predicate_keys)
    }

    /// Read the class tables of `g_ids` that the index keeps in its
    /// statistics store, unless already read, so that
    /// [`Self::forget_graph_stats`] can take them out of the union. A no-op
    /// when the root keeps them; one that cannot be read leaves the union as
    /// it was. Call before applying a drop of `g_ids`.
    pub async fn read_class_tables(&self, g_ids: &[crate::GraphId]) {
        let in_store = self
            .stats
            .as_ref()
            .is_some_and(|s| s.class_placement.detail_in_store());
        if !in_store || g_ids.is_empty() {
            return;
        }
        let Some(source) = self.class_tables.as_ref() else {
            tracing::warn!("class tables kept in the store, with no source to read them");
            return;
        };
        if let Err(e) = source.read(g_ids, &self.stats_predicate_keys).await {
            tracing::warn!(error = %e, "class tables of dropped graphs unreadable; union kept");
        }
    }

    /// Forget the index statistics of `g_ids`: a reader answering from them
    /// (the count shortcuts) would count facts a drop took. They come back
    /// with the next index build, which counts what the graphs hold then.
    ///
    /// Their class tables also leave the ledger-wide union, once each. A
    /// table the index keeps in its statistics store must have been read
    /// first ([`Self::read_class_tables`]); one that has not leaves the
    /// union as it was, as before tables left it at all, until a later call
    /// finds it read.
    pub fn forget_graph_stats(&mut self, g_ids: &[crate::GraphId]) {
        if g_ids.is_empty() {
            return;
        }
        // A whole-ledger drop names every graph: membership by set.
        let g_ids: std::collections::HashSet<crate::GraphId> = g_ids.iter().copied().collect();
        self.forget_class_union(&g_ids);
        let Some(stats) = self.stats.as_mut() else {
            return;
        };
        let held = stats
            .graphs
            .as_ref()
            .is_some_and(|graphs| graphs.iter().any(|g| g_ids.contains(&g.g_id)))
            || stats
                .graph_classes
                .as_ref()
                .is_some_and(|held| held.iter().any(|(g_id, _)| g_ids.contains(g_id)));
        if !held {
            return;
        }
        let stats = Arc::make_mut(stats);
        if let Some(held) = stats.graph_classes.as_mut() {
            held.retain(|(g_id, _)| !g_ids.contains(g_id));
        }
        let (mut flakes, mut size) = (0u64, 0u64);
        if let Some(graphs) = stats.graphs.as_mut() {
            graphs.retain(|g| {
                let dropped = g_ids.contains(&g.g_id);
                if dropped {
                    flakes += g.flakes;
                    size += g.size;
                }
                !dropped
            });
        }
        stats.flakes = stats.flakes.saturating_sub(flakes);
        stats.size = stats.size.saturating_sub(size);
    }

    fn forget_class_union(&mut self, g_ids: &std::collections::HashSet<crate::GraphId>) {
        let Some(stats) = self.stats.as_ref().filter(|s| s.classes.is_some()) else {
            return;
        };
        let pending = g_ids
            .iter()
            .filter(|g| !self.class_union_forgotten.contains(g));
        let mut forgotten = Vec::new();
        let mut tables = Vec::new();
        if stats.class_placement.detail_in_store() {
            for &g_id in pending {
                let Some(table) = self
                    .class_tables
                    .as_ref()
                    .and_then(|s| s.class_table(g_id, &self.stats_predicate_keys))
                else {
                    continue;
                };
                forgotten.push(g_id);
                tables.extend((!table.is_empty()).then_some(table));
            }
        } else {
            forgotten.extend(pending.copied());
            // One pass over the graphs, not a search per dropped graph.
            let held = stats
                .graphs
                .iter()
                .flatten()
                .filter_map(|g| g.classes.as_ref().map(|c| (g.g_id, c)))
                .chain(stats.graph_classes.iter().flatten().map(|(g, c)| (*g, c)));
            for (g_id, table) in held {
                if g_ids.contains(&g_id)
                    && !self.class_union_forgotten.contains(&g_id)
                    && !table.is_empty()
                {
                    tables.push(table.clone());
                }
            }
        }
        if forgotten.is_empty() {
            return;
        }
        Arc::make_mut(&mut self.class_union_forgotten).extend(forgotten);
        if tables.is_empty() {
            return;
        }
        let tables: Vec<&[crate::index_stats::ClassStatEntry]> =
            tables.iter().map(|t| t.as_slice()).collect();
        let stats = Arc::make_mut(self.stats.as_mut().expect("checked above"));
        if let Some(union) = stats.classes.as_mut() {
            crate::index_stats::subtract_class_tables(union, &tables);
        }
    }

    /// Whether this snapshot's per-graph stats are still to be read from its
    /// index's statistics store.
    pub fn needs_graph_stats(&self) -> bool {
        self.stats.as_ref().is_some_and(|s| s.graphs_unfilled())
    }

    /// Fill the per-graph stats from the index's statistics store
    /// ([`IndexStats::fill_graphs`]), then forget the graphs a commit after
    /// the index dropped, as replaying that commit did before they were here.
    pub fn fill_graph_stats(&mut self, graphs: Vec<crate::index_stats::GraphStatsEntry>) {
        let Some(stats) = self.stats.as_mut() else {
            return;
        };
        Arc::make_mut(stats).fill_graphs(graphs);
        let dropped = self.graph_registry.dropped_after(self.t);
        self.forget_graph_stats(&dropped);
    }

    /// Whether user namespace codes have been allocated (any code >= USER_START).
    ///
    /// Once user codes exist, the `ns_split_mode` is locked — changing it would
    /// re-split existing IRIs differently, breaking decode consistency.
    pub fn has_user_namespace_codes(&self) -> bool {
        self.namespaces.has_user_codes()
    }

    /// Get the schema hierarchy for RDFS reasoning.
    pub fn schema_hierarchy(&self) -> Option<SchemaHierarchy> {
        self.schema.as_ref().map(|schema| {
            self.schema_hierarchy_cache
                .get_or_init(|| SchemaHierarchy::from_db_root_schema(schema))
                .clone()
        })
    }

    /// Get the schema epoch (transaction ID when schema was last updated).
    pub fn schema_epoch(&self) -> Option<u64> {
        self.schema.as_ref().map(|s| s.t as u64)
    }
}

// =============================================================================
// FIR6 root metadata decode (core-only, no binary-index dependency)
// =============================================================================

fn decode_fir6_metadata(bytes: &[u8]) -> std::io::Result<LedgerSnapshotMetadata> {
    use crate::stats_wire;

    let inflated = crate::fir6_frame::inflate(bytes)?;
    let bytes: &[u8] = &inflated;

    // Mirror `fluree-db-binary-index` wire format:
    // [magic(4)][version(1)][flags(1)][pad(2)][index_t(8)][base_t(8)] ...
    if bytes.len() < 24 {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            // Keep legacy substring "too short" for tests and callers that
            // match error text, while preserving FIR6 decode context.
            "FIR6: too short (truncated root < 24 bytes)",
        ));
    }
    if &bytes[0..4] != b"FIR6" {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "FIR6: expected magic bytes",
        ));
    }
    let version = bytes[4];
    // `main`'s roots (FIR6 version 2 adds `lang_id` to each
    // `FulltextArenaRef`) and v5 roots (version 4). The authoritative parser
    // (`IndexRoot::decode` in `fluree-db-binary-index`) enforces version
    // matching for the full-root deserialization path.
    if !matches!(version, 1 | 2 | 4) {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!("FIR6: unsupported version {version}"),
        ));
    }
    let flags = bytes[5];

    // Optional-section flags (must match binary-index IndexRoot).
    const FLAG_HAS_STATS: u8 = 1 << 0;
    const FLAG_HAS_SCHEMA: u8 = 1 << 1;
    const FLAG_HAS_PREV_INDEX: u8 = 1 << 2;
    const FLAG_HAS_GARBAGE: u8 = 1 << 3;
    const FLAG_HAS_SKETCH: u8 = 1 << 4;
    /// Sticky bit: this snapshot has at least one currently- or
    /// previously-asserted edge-annotation `f:reifies*` flake. Used
    /// by the cascade fast-path in `fluree-db-transact::stage` to
    /// skip the per-retract POST scan on non-annotation ledgers.
    const FLAG_HAS_ANNOTATIONS: u8 = 1 << 6;
    /// Legacy: the root carries a retired annotation-arena section, skipped.
    const FLAG_LEGACY_ANNOTATION_ARENA: u8 = 1 << 7;
    let has_annotations = flags & FLAG_HAS_ANNOTATIONS != 0;
    let has_legacy_arena_section = flags & FLAG_LEGACY_ANNOTATION_ARENA != 0;

    // Extended-flags byte at bytes[6] (must match
    // binary-index IndexRoot's `FLAG_EXT_*` set). Bit 0 is retired.
    const FLAG_EXT_LIST_META_TRACKED: u8 = 1 << 1;
    const FLAG_EXT_HAS_LIST_META: u8 = 1 << 2;
    const FLAG_EXT_GRAPH_DROPS: u8 = 1 << 3;
    const FLAG_EXT_HAS_POOL: u8 = 1 << 4;
    const FLAG_EXT_HAS_TERM_DICT: u8 = 1 << 7;
    let flags_ext = bytes[6];
    let has_term_dict_section = version == 4 && flags_ext & FLAG_EXT_HAS_TERM_DICT != 0;
    let has_graph_drops_section = flags_ext & FLAG_EXT_GRAPH_DROPS != 0;
    // Second extended-flags byte at bytes[7] (v5 only): the statistics store.
    const FLAG_EXT2_HAS_STATS_STORE: u8 = 1 << 0;
    const FLAG_EXT2_GRAPH_STATS_IN_STORE: u8 = 1 << 1;
    let has_stats_store_section = version == 4 && bytes[7] & FLAG_EXT2_HAS_STATS_STORE != 0;
    let graph_stats_in_store =
        has_stats_store_section && bytes[7] & FLAG_EXT2_GRAPH_STATS_IN_STORE != 0;
    // The per-graph class tables, and maybe their union, in the statistics
    // store's class objects, whose references follow the store's.
    const FLAG_EXT2_CLASS_DETAIL_IN_STORE: u8 = 1 << 2;
    const FLAG_EXT2_CLASS_UNION_IN_STORE: u8 = 1 << 3;
    let class_detail_in_store = version == 4 && bytes[7] & FLAG_EXT2_CLASS_DETAIL_IN_STORE != 0;
    let class_union_in_store =
        class_detail_in_store && bytes[7] & FLAG_EXT2_CLASS_UNION_IN_STORE != 0;
    let has_list_meta = if flags_ext & FLAG_EXT_LIST_META_TRACKED == 0 {
        None
    } else {
        Some(flags_ext & FLAG_EXT_HAS_LIST_META != 0)
    };

    #[inline]
    fn ensure(bytes: &[u8], pos: usize, need: usize, ctx: &str) -> std::io::Result<()> {
        if pos + need > bytes.len() {
            Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!(
                    "FIR6: truncated at {ctx} (need {need} at offset {pos}, have {})",
                    bytes.len()
                ),
            ))
        } else {
            Ok(())
        }
    }

    #[inline]
    fn read_u8(bytes: &[u8], pos: &mut usize) -> std::io::Result<u8> {
        ensure(bytes, *pos, 1, "u8")?;
        let v = bytes[*pos];
        *pos += 1;
        Ok(v)
    }
    #[inline]
    fn read_u16(bytes: &[u8], pos: &mut usize) -> std::io::Result<u16> {
        ensure(bytes, *pos, 2, "u16")?;
        let v = u16::from_le_bytes(bytes[*pos..*pos + 2].try_into().unwrap());
        *pos += 2;
        Ok(v)
    }
    #[inline]
    fn read_u32(bytes: &[u8], pos: &mut usize) -> std::io::Result<u32> {
        ensure(bytes, *pos, 4, "u32")?;
        let v = u32::from_le_bytes(bytes[*pos..*pos + 4].try_into().unwrap());
        *pos += 4;
        Ok(v)
    }
    #[inline]
    fn read_u64(bytes: &[u8], pos: &mut usize) -> std::io::Result<u64> {
        ensure(bytes, *pos, 8, "u64")?;
        let v = u64::from_le_bytes(bytes[*pos..*pos + 8].try_into().unwrap());
        *pos += 8;
        Ok(v)
    }
    #[inline]
    fn read_i64(bytes: &[u8], pos: &mut usize) -> std::io::Result<i64> {
        ensure(bytes, *pos, 8, "i64")?;
        let v = i64::from_le_bytes(bytes[*pos..*pos + 8].try_into().unwrap());
        *pos += 8;
        Ok(v)
    }

    #[inline]
    fn read_string(bytes: &[u8], pos: &mut usize) -> std::io::Result<String> {
        let len = read_u16(bytes, pos)? as usize;
        ensure(bytes, *pos, len, "string bytes")?;
        let s = std::str::from_utf8(&bytes[*pos..*pos + len]).map_err(|e| {
            std::io::Error::new(std::io::ErrorKind::InvalidData, format!("utf8: {e}"))
        })?;
        *pos += len;
        Ok(s.to_string())
    }

    #[inline]
    fn read_string_array(bytes: &[u8], pos: &mut usize) -> std::io::Result<Vec<String>> {
        let count = read_u16(bytes, pos)? as usize;
        let mut out = Vec::with_capacity(count);
        for _ in 0..count {
            out.push(read_string(bytes, pos)?);
        }
        Ok(out)
    }

    #[inline]
    fn skip_cid(bytes: &[u8], pos: &mut usize) -> std::io::Result<()> {
        let len = read_u16(bytes, pos)? as usize;
        ensure(bytes, *pos, len, "cid bytes")?;
        *pos += len;
        Ok(())
    }

    fn skip_dict_pack_refs(bytes: &[u8], pos: &mut usize) -> std::io::Result<()> {
        // string forward packs
        let sp_count = read_u16(bytes, pos)? as usize;
        for _ in 0..sp_count {
            let _first = read_u64(bytes, pos)?;
            let _last = read_u64(bytes, pos)?;
            skip_cid(bytes, pos)?;
        }
        // subject forward packs per namespace
        let ns_count = read_u16(bytes, pos)? as usize;
        for _ in 0..ns_count {
            let _ns_code = read_u16(bytes, pos)?;
            let pack_count = read_u16(bytes, pos)? as usize;
            for _ in 0..pack_count {
                let _first = read_u64(bytes, pos)?;
                let _last = read_u64(bytes, pos)?;
                skip_cid(bytes, pos)?;
            }
        }
        Ok(())
    }

    fn skip_dict_tree_refs(bytes: &[u8], pos: &mut usize) -> std::io::Result<()> {
        skip_cid(bytes, pos)?; // branch CID
        let leaf_count = read_u32(bytes, pos)? as usize;
        for _ in 0..leaf_count {
            skip_cid(bytes, pos)?;
        }
        Ok(())
    }

    /// Skip the triple-term dictionary section. Matches
    /// `write_term_dict_refs` in binary-index: version, per-predicate forward
    /// packs, reverse tree refs, per-predicate watermarks, term count, and the
    /// optional object reverse tree.
    fn skip_term_dict_refs(bytes: &[u8], pos: &mut usize) -> std::io::Result<()> {
        let version = read_u8(bytes, pos)?;
        if version != 2 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!("FIR6: unsupported term dict section version {version}"),
            ));
        }
        let p_count = read_u32(bytes, pos)? as usize;
        for _ in 0..p_count {
            let _p_id = read_u32(bytes, pos)?;
            let pack_count = read_u16(bytes, pos)? as usize;
            for _ in 0..pack_count {
                let _first = read_u64(bytes, pos)?;
                let _last = read_u64(bytes, pos)?;
                skip_cid(bytes, pos)?;
            }
        }
        skip_dict_tree_refs(bytes, pos)?;
        let wm_count = read_u32(bytes, pos)? as usize;
        for _ in 0..wm_count {
            let _p_id = read_u32(bytes, pos)?;
            let _wm = read_u32(bytes, pos)?;
        }
        let _term_count = read_u64(bytes, pos)?;
        if read_u8(bytes, pos)? != 0 {
            skip_dict_tree_refs(bytes, pos)?;
        }
        Ok(())
    }

    /// A graph id or graph count: 16-bit in `main`'s v2 roots, 32-bit in v5.
    fn read_graph_width(bytes: &[u8], pos: &mut usize, version: u8) -> std::io::Result<u32> {
        if version >= 4 {
            read_u32(bytes, pos)
        } else {
            read_u16(bytes, pos).map(u32::from)
        }
    }

    fn skip_graph_arenas(bytes: &[u8], pos: &mut usize, version: u8) -> std::io::Result<()> {
        // Matches `write_graph_arenas_v5` in binary-index.
        let _g_id = read_graph_width(bytes, pos, version)?;

        // numbig: v5 lists each arena's chunks with their entry counts.
        let nb_count = read_u16(bytes, pos)? as usize;
        for _ in 0..nb_count {
            let _p_id = read_u32(bytes, pos)?;
            if version >= 4 {
                let chunk_count = read_u32(bytes, pos)?;
                for _ in 0..chunk_count {
                    let _entries = read_u32(bytes, pos)?;
                    skip_cid(bytes, pos)?;
                }
            } else {
                skip_cid(bytes, pos)?;
            }
        }
        // vectors
        let vec_count = read_u16(bytes, pos)? as usize;
        for _ in 0..vec_count {
            let _p_id = read_u32(bytes, pos)?;
            skip_cid(bytes, pos)?; // manifest
            let shard_count = read_u16(bytes, pos)? as usize;
            for _ in 0..shard_count {
                skip_cid(bytes, pos)?;
            }
        }
        // spatial
        let sp_count = read_u16(bytes, pos)? as usize;
        for _ in 0..sp_count {
            let _p_id = read_u32(bytes, pos)?;
            skip_cid(bytes, pos)?; // root_cid
            skip_cid(bytes, pos)?; // manifest
            skip_cid(bytes, pos)?; // arena
            let leaflet_count = read_u16(bytes, pos)? as usize;
            for _ in 0..leaflet_count {
                skip_cid(bytes, pos)?;
            }
        }
        // fulltext (v2 adds `lang_id: u16` per entry)
        let ft_count = read_u16(bytes, pos)? as usize;
        for _ in 0..ft_count {
            let _p_id = read_u32(bytes, pos)?;
            if version >= 2 {
                let _lang_id = read_u16(bytes, pos)?;
            }
            skip_cid(bytes, pos)?;
        }

        Ok(())
    }

    let mut pos = 8; // skip pad(2)
    let index_t = read_i64(bytes, &mut pos)?;
    let base_t = read_i64(bytes, &mut pos)?;

    // Ledger ID. Roots are re-stamped from the nameservice record on load,
    // so this is provenance, not identity; roots written before
    // canonicalization may carry a branchless id.
    let ledger_id = LedgerId::parse(&read_string(bytes, &mut pos)?).map_err(|e| {
        std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!("index root ledger id: {e}"),
        )
    })?;

    // Subject ID encoding (skip; stored on FIR6 root only)
    let _subject_id_encoding = read_u8(bytes, &mut pos)?;

    // ns_split_mode
    let ns_split_mode_byte = read_u8(bytes, &mut pos)?;
    let ns_split_mode = crate::ns_encoding::NsSplitMode::from_byte(ns_split_mode_byte);

    // Namespace codes
    let ns_count = read_u16(bytes, &mut pos)? as usize;
    let mut namespace_codes: HashMap<u16, String> = HashMap::with_capacity(ns_count);
    for _ in 0..ns_count {
        let ns_code = read_u16(bytes, &mut pos)?;
        let prefix = read_string(bytes, &mut pos)?;
        namespace_codes.insert(ns_code, prefix);
    }

    // Predicate SIDs (skip)
    let pred_count = read_u32(bytes, &mut pos)? as usize;
    for _ in 0..pred_count {
        let _ns_code = read_u16(bytes, &mut pos)?;
        let _suffix = read_string(bytes, &mut pos)?;
    }

    // Small dict inlines
    let graph_iri_count = read_graph_width(bytes, &mut pos, version)? as usize;
    let mut graph_iris = Vec::with_capacity(graph_iri_count.min(bytes.len()));
    for _ in 0..graph_iri_count {
        graph_iris.push(read_string(bytes, &mut pos)?);
    }
    let _datatype_iris = read_string_array(bytes, &mut pos)?;
    let _language_tags = read_string_array(bytes, &mut pos)?;

    // Dict refs (skip)
    skip_dict_pack_refs(bytes, &mut pos)?;
    skip_dict_tree_refs(bytes, &mut pos)?; // subject reverse
    skip_dict_tree_refs(bytes, &mut pos)?; // string reverse

    // Per-graph specialty arenas (skip)
    let arena_count = read_graph_width(bytes, &mut pos, version)? as usize;
    for _ in 0..arena_count {
        skip_graph_arenas(bytes, &mut pos, version)?;
    }

    // Watermarks
    let wm_count = read_u16(bytes, &mut pos)? as usize;
    let mut subject_watermarks = Vec::with_capacity(wm_count);
    for _ in 0..wm_count {
        subject_watermarks.push(read_u64(bytes, &mut pos)?);
    }
    let string_watermark = read_u32(bytes, &mut pos)?;

    // Cumulative commit stats (skip)
    let _total_commit_size = read_u64(bytes, &mut pos)?;
    let _total_asserts = read_u64(bytes, &mut pos)?;
    let _total_retracts = read_u64(bytes, &mut pos)?;

    // o_type table (skip)
    let otype_count = read_u32(bytes, &mut pos)? as usize;
    for _ in 0..otype_count {
        let _o_type = read_u16(bytes, &mut pos)?;
        let _decode_kind = read_u8(bytes, &mut pos)?;
        let entry_flags = read_u8(bytes, &mut pos)?;
        if entry_flags & 1 != 0 {
            let _dt_iri = read_string(bytes, &mut pos)?;
        }
        if entry_flags & 2 != 0 {
            let _dict_family = read_u8(bytes, &mut pos)?;
        }
    }

    // Default graph routing (skip)
    let default_order_count = read_u8(bytes, &mut pos)? as usize;
    for _ in 0..default_order_count {
        let _order_id = read_u8(bytes, &mut pos)?;
        let leaf_count = read_u32(bytes, &mut pos)? as usize;
        for _ in 0..leaf_count {
            // first_key + last_key (RunRecordV2 ordered key): 34 bytes, the
            // 30 of `main`'s roots, whose keys hold a 32-bit `o_i`.
            let record_v2_wire_size: usize = if version >= 4 { 34 } else { 30 };
            ensure(bytes, pos, record_v2_wire_size, "RunRecordV2 first_key")?;
            pos += record_v2_wire_size;
            ensure(bytes, pos, record_v2_wire_size, "RunRecordV2 last_key")?;
            pos += record_v2_wire_size;
            let _row_count = read_u64(bytes, &mut pos)?;
            skip_cid(bytes, &mut pos)?;
            let has_sidecar = read_u8(bytes, &mut pos)?;
            if has_sidecar != 0 {
                skip_cid(bytes, &mut pos)?;
            }
        }
    }

    // Named graph routing (skip)
    let named_count = read_graph_width(bytes, &mut pos, version)? as usize;
    for _ in 0..named_count {
        let _g_id = read_graph_width(bytes, &mut pos, version)?;
        let order_count = read_u8(bytes, &mut pos)? as usize;
        for _ in 0..order_count {
            let _order_id = read_u8(bytes, &mut pos)?;
            skip_cid(bytes, &mut pos)?;
        }
    }

    // Pool routing (skip)
    if flags_ext & FLAG_EXT_HAS_POOL != 0 {
        let member_count = read_u32(bytes, &mut pos)? as usize;
        ensure(bytes, pos, member_count * 12, "pool members")?;
        pos += member_count * 12;
        let order_count = read_u8(bytes, &mut pos)? as usize;
        for _ in 0..order_count {
            let _order_id = read_u8(bytes, &mut pos)?;
            skip_cid(bytes, &mut pos)?;
        }
        let delta_count = read_u8(bytes, &mut pos)? as usize;
        for _ in 0..delta_count {
            let _order_id = read_u8(bytes, &mut pos)?;
            let run_count = read_u16(bytes, &mut pos)? as usize;
            for _ in 0..run_count {
                skip_cid(bytes, &mut pos)?;
                ensure(bytes, pos, 4, "pool delta run")?;
                pos += 4;
            }
        }
    }

    // Optional sections
    let stats = if flags & FLAG_HAS_STATS != 0 {
        let stats_len = read_u32(bytes, &mut pos)? as usize;
        ensure(bytes, pos, stats_len, "stats section")?;
        let (mut s, _consumed) = stats_wire::decode_stats(
            &bytes[pos..pos + stats_len],
            stats_wire::GraphWidth::for_root_version(version),
        )?;
        pos += stats_len;
        if graph_stats_in_store {
            s.mark_graphs_in_store();
        }
        if class_detail_in_store {
            s.class_placement = if class_union_in_store {
                s.classes = None;
                crate::index_stats::ClassPlacement::AllInStore
            } else {
                crate::index_stats::ClassPlacement::DetailInStore
            };
        }
        Some(Arc::new(s))
    } else {
        None
    };

    let schema = if flags & FLAG_HAS_SCHEMA != 0 {
        let schema_len = read_u32(bytes, &mut pos)? as usize;
        ensure(bytes, pos, schema_len, "schema section")?;
        let (s, _consumed) = stats_wire::decode_schema(&bytes[pos..pos + schema_len])?;
        pos += schema_len;
        Some(s)
    } else {
        None
    };

    let prev_index = if flags & FLAG_HAS_PREV_INDEX != 0 {
        let _t = read_i64(bytes, &mut pos)?;
        let len = read_u16(bytes, &mut pos)? as usize;
        ensure(bytes, pos, len, "prev index cid")?;
        let id = ContentId::from_bytes(&bytes[pos..pos + len]).map_err(|e| {
            std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!("prev index cid: {e}"),
            )
        })?;
        pos += len;
        Some(id)
    } else {
        None
    };
    if flags & FLAG_HAS_GARBAGE != 0 {
        skip_cid(bytes, &mut pos)?;
    }
    if flags & FLAG_HAS_SKETCH != 0 {
        skip_cid(bytes, &mut pos)?;
    }

    if has_legacy_arena_section {
        let len = read_u32(bytes, &mut pos)? as usize;
        ensure(bytes, pos, len, "legacy annotation arena section")?;
        pos += len;
    }

    // Optional triple-term dictionary section: the metadata view has no use
    // for it, so it is skipped structurally.
    if has_term_dict_section {
        skip_term_dict_refs(bytes, &mut pos)?;
    }

    let graph_drops = if has_graph_drops_section {
        crate::graph_registry::decode_graph_drops(
            bytes,
            &mut pos,
            crate::stats_wire::GraphWidth::for_root_version(version),
        )?
    } else {
        Vec::new()
    };

    // Statistics store references: hot tag (+ CID), then segments.
    if has_stats_store_section {
        if read_u8(bytes, &mut pos)? == 1 {
            skip_cid(bytes, &mut pos)?;
        }
        for _ in 0..read_u32(bytes, &mut pos)? {
            // first and last keys, entry count
            ensure(bytes, pos, 20, "stats store segment ref")?;
            pos += 20;
            skip_cid(bytes, &mut pos)?;
        }
    }
    // Class store references: hot tag (+ CID), then segments, each two keys
    // (`g_id u32, ns_code u16, name: u32 length + bytes`), a record count and
    // a CID.
    if class_detail_in_store {
        if read_u8(bytes, &mut pos)? == 1 {
            skip_cid(bytes, &mut pos)?;
        }
        for _ in 0..read_u32(bytes, &mut pos)? {
            for _ in 0..2 {
                ensure(bytes, pos, 6, "class store segment key")?;
                pos += 6;
                let name_len = read_u32(bytes, &mut pos)? as usize;
                ensure(bytes, pos, name_len, "class store segment key name")?;
                pos += name_len;
            }
            ensure(bytes, pos, 4, "class store segment ref")?;
            pos += 4;
            skip_cid(bytes, &mut pos)?;
        }
    }

    // How many string ids a bulk import left in the order of their strings.
    const FLAG_EXT2_ORDERED_STRING_IDS: u8 = 1 << 4;
    if version == 4 && bytes[7] & FLAG_EXT2_ORDERED_STRING_IDS != 0 {
        ensure(bytes, pos, 4, "ordered string ids")?;
        pos += 4;
    }

    // Trailing-byte sentinel: any unread bytes after the last section
    // indicate a future format extension or a writer bug. Surface that
    // explicitly rather than silently drop the bytes.
    if pos != bytes.len() {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!(
                "FIR6: trailing bytes after the last section ({} unread)",
                bytes.len() - pos
            ),
        ));
    }

    Ok(LedgerSnapshotMetadata {
        ledger_id,
        t: index_t,
        base_t,
        namespace_codes,
        ns_split_mode,
        stats,
        schema,
        subject_watermarks,
        string_watermark,
        graph_iris,
        has_annotations,
        needs_link_reindex: has_annotations && !has_term_dict_section,
        has_list_meta,
        prev_index,
        graph_drops,
        index_root_id: None,
    })
}

/// Load a database from an index root content ID.
///
/// The returned Db is metadata-only (`range_provider = None`). The caller
/// (typically the API layer) must load a `BinaryIndexStore` and attach a
/// `BinaryRangeProvider` before serving range queries.
///
/// The storage address is derived internally from the `ContentId` and the
/// branch's `namespace` using the storage backend's method identifier.
pub async fn load_ledger_snapshot(
    storage: &(impl StorageRead + crate::storage::StorageMethod),
    root_id: &ContentId,
    namespace: &crate::StorageNamespace,
) -> Result<LedgerSnapshot> {
    let root_address = crate::content_address(
        storage.storage_method(),
        ContentKind::IndexRoot,
        namespace,
        &root_id.address_digest(),
    );
    let bytes = storage.read_bytes(&root_address).await?;
    LedgerSnapshot::from_root(root_id, &bytes)
}

#[cfg(test)]
mod tests {
    use super::*;
    use fluree_vocab::namespaces::EMPTY;
    use fluree_vocab::namespaces::OVERFLOW;

    /// A snapshot derives the names of its user graphs once, shares them
    /// with its clones, and derives them again when its graph registry, its
    /// namespace table or its ledger id is no longer the one they were
    /// derived from.
    #[test]
    fn user_graph_names_are_derived_once_for_one_state_of_a_snapshot() {
        const G1: &str = "http://example.org/g1";
        const G2: &str = "http://example.org/g2";
        let code = fluree_vocab::namespaces::USER_START + 7;
        let listed = |snapshot: &LedgerSnapshot| {
            snapshot
                .user_graph_names()
                .iter()
                .map(|graph| (graph.name.to_string(), graph.sid.clone()))
                .collect::<Vec<_>>()
        };

        let mut snapshot = LedgerSnapshot::genesis("test:main");
        snapshot.graph_registry.apply_delta([G1]);
        let first = snapshot.user_graph_names();
        assert!(Arc::ptr_eq(&first, &snapshot.user_graph_names()));
        assert!(Arc::ptr_eq(&first, &snapshot.clone().user_graph_names()));
        assert_eq!(
            listed(&snapshot),
            [(G1.to_string(), snapshot.namespaces().encode_iri(G1))]
        );

        // A graph registered through the public registry field.
        snapshot.graph_registry.apply_delta([G2]);
        assert_eq!(
            listed(&snapshot)
                .iter()
                .map(|(name, _)| name.as_str())
                .collect::<Vec<_>>(),
            [G1, G2]
        );

        // A namespace the names fall in: each is encoded under it.
        let before = listed(&snapshot);
        assert!(snapshot
            .insert_namespace_code(code, "http://example.org/".to_string())
            .unwrap());
        let after = listed(&snapshot);
        assert_ne!(before, after);
        assert_eq!(after[0].1, Sid::new(code, "g1"));
        assert!(Arc::ptr_eq(
            &snapshot.user_graph_names(),
            &snapshot.user_graph_names()
        ));

        // A branch takes the snapshot under its own ledger id.
        let held = snapshot.user_graph_names();
        let mut branch = snapshot.clone();
        branch.ledger_id = "test:feature".into_ledger_id();
        assert!(!Arc::ptr_eq(&held, &branch.user_graph_names()));
        assert!(Arc::ptr_eq(&held, &snapshot.user_graph_names()));
    }

    /// Dropping a graph from a snapshot whose statistics another snapshot
    /// shares leaves that snapshot's statistics as they were, and the other
    /// graphs' property and class tables shared between the two.
    #[test]
    fn forgetting_a_dropped_graph_keeps_the_other_tables_shared() {
        use crate::index_stats::{
            ClassStatEntry, GraphPropertyStatEntry, GraphStatsEntry, SharedList,
        };
        let entry = |g_id: crate::GraphId| GraphStatsEntry {
            g_id,
            flakes: 10,
            size: 100,
            properties: vec![GraphPropertyStatEntry {
                p_id: 1,
                count: 10,
                ndv_values: 10,
                ndv_subjects: 10,
                last_modified_t: 1,
                datatypes: vec![(1, 10)],
                observed_datatypes: vec![1],
                historical_datatypes: vec![],
                integers: None,
                values: None,
            }]
            .into(),
            classes: Some(
                vec![ClassStatEntry {
                    class_sid: Sid::new(EMPTY, "C"),
                    count: 1,
                    properties: Vec::new(),
                }]
                .into(),
            ),
        };
        let mut db = LedgerSnapshot::genesis("test:main");
        db.set_index_root_stats(
            Some(Arc::new(IndexStats {
                flakes: 30,
                size: 300,
                graphs: Some(vec![entry(2), entry(3), entry(4)]),
                ..IndexStats::default()
            })),
            ContentId::new(ContentKind::IndexRoot, b"root"),
        );
        let old = db.clone();
        db.forget_graph_stats(&[3]);

        let graphs = |s: &LedgerSnapshot| s.stats.as_ref().unwrap().graphs.clone().unwrap();
        let ids = |g: &[GraphStatsEntry]| g.iter().map(|g| g.g_id).collect::<Vec<_>>();
        let (before, after) = (graphs(&old), graphs(&db));
        assert_eq!(
            ids(&before),
            [2, 3, 4],
            "the old snapshot keeps the dropped graph"
        );
        assert_eq!(old.stats.as_ref().unwrap().flakes, 30);
        assert_eq!(ids(&after), [2, 4]);
        assert_eq!(db.stats.as_ref().unwrap().flakes, 20);
        for (was, is) in [(&before[0], &after[0]), (&before[2], &after[1])] {
            assert!(SharedList::ptr_eq(&was.properties, &is.properties));
            assert!(SharedList::ptr_eq(
                was.classes.as_ref().unwrap(),
                is.classes.as_ref().unwrap()
            ));
        }
    }

    /// A dropped graph's class table leaves the ledger-wide union once,
    /// read from the stats inline or from the store's tables once read; a
    /// class another graph shares stays with that graph's counts.
    #[test]
    fn forgetting_a_dropped_graph_takes_its_classes_out_of_the_union() {
        use crate::index_stats::{
            union_class_stat_slices, ClassPlacement, ClassPropertyUsage, ClassStatEntry,
            ClassTableSource, GraphStatsEntry, SharedList,
        };
        let class = |name: &str, count: u64| ClassStatEntry {
            class_sid: Sid::new(EMPTY, name),
            count,
            properties: vec![ClassPropertyUsage {
                property_sid: Sid::new(EMPTY, "p"),
                datatypes: vec![(1, count)],
                langs: vec![("en".to_string(), count)],
                ref_classes: Vec::new(),
            }],
        };
        let g1 = vec![class("A", 2), class("C", 3)];
        let g2 = vec![class("B", 1), class("C", 4)];
        let union = union_class_stat_slices(&[&g1, &g2]).unwrap();
        let entry = |g_id, classes: Option<Vec<ClassStatEntry>>| GraphStatsEntry {
            g_id,
            flakes: 1,
            size: 0,
            properties: SharedList::default(),
            classes: classes.map(Into::into),
        };
        struct Store(Vec<(crate::GraphId, Vec<ClassStatEntry>)>);
        #[async_trait::async_trait]
        impl ClassTableSource for Store {
            async fn read(
                &self,
                _g_ids: &[crate::GraphId],
                _keys: &HashMap<Sid, Sid>,
            ) -> std::io::Result<()> {
                Ok(())
            }
            fn class_table(
                &self,
                g_id: crate::GraphId,
                _keys: &HashMap<Sid, Sid>,
            ) -> Option<SharedList<ClassStatEntry>> {
                self.0
                    .iter()
                    .find(|(g, _)| *g == g_id)
                    .map(|(_, c)| c.clone().into())
            }
        }
        let root = |placement, inline: bool| {
            let mut db = LedgerSnapshot::genesis("test:main");
            db.set_index_root_stats(
                Some(Arc::new(IndexStats {
                    classes: Some(union.clone()),
                    graphs: Some(vec![
                        entry(1, inline.then(|| g1.clone())),
                        entry(2, inline.then(|| g2.clone())),
                    ]),
                    class_placement: placement,
                    ..IndexStats::default()
                })),
                ContentId::new(ContentKind::IndexRoot, b"root"),
            );
            db
        };
        let expected = union_class_stat_slices(&[&g2]).unwrap();
        let classes = |db: &LedgerSnapshot| db.stats.as_ref().unwrap().classes.clone().unwrap();

        let mut inline = root(ClassPlacement::Inline, true);
        inline.forget_graph_stats(&[1]);
        assert_eq!(classes(&inline), expected);

        // Not read yet: the union stays, and a later call takes it out.
        let mut stored = root(ClassPlacement::DetailInStore, false);
        stored.forget_graph_stats(&[1]);
        assert_eq!(classes(&stored), union);
        stored.set_class_table_source(Some(Arc::new(Store(vec![(1, g1.clone())]))));
        stored.forget_graph_stats(&[1]);
        assert_eq!(classes(&stored), expected);
        // Once only.
        stored.forget_graph_stats(&[1]);
        assert_eq!(classes(&stored), expected);
    }

    #[test]
    fn test_from_root_bytes_rejects_non_fir6() {
        let json = b"{\"ledger_id\": \"test:main\"}";
        let err = LedgerSnapshot::from_root_bytes(json).unwrap_err();
        assert!(err.to_string().contains("FIR6"));
    }

    #[test]
    fn test_from_root_bytes_rejects_truncated() {
        let err = LedgerSnapshot::from_root_bytes(b"FI").unwrap_err();
        assert!(err.to_string().contains("too short"));
    }

    #[test]
    fn test_encode_decode_sid() {
        let mut ns = HashMap::new();
        ns.insert(0u16, String::new());
        ns.insert(100u16, "http://example.org/".to_string());
        let db = LedgerSnapshot::new_meta(LedgerSnapshotMetadata {
            ledger_id: LedgerId::parse("test:main").unwrap(),
            t: 1,
            base_t: 0,
            namespace_codes: ns,
            ns_split_mode: NsSplitMode::default(),
            stats: None,
            schema: None,
            subject_watermarks: vec![],
            string_watermark: 0,
            graph_iris: vec![],
            has_annotations: false,
            needs_link_reindex: false,
            has_list_meta: None,
            prev_index: None,
            graph_drops: Vec::new(),
            index_root_id: None,
        })
        .unwrap();

        let sid = db.encode_iri("http://example.org/Alice").unwrap();
        assert_eq!(sid.namespace_code, 100);
        assert_eq!(sid.name.as_ref(), "Alice");

        let iri = db.decode_sid(&sid).unwrap();
        assert_eq!(iri, "http://example.org/Alice");
    }

    #[test]
    fn test_genesis_db() {
        let db = LedgerSnapshot::genesis("test:main");
        assert_eq!(db.t, 0);
        assert_eq!(db.ledger_id, "test:main");
        assert!(db.range_provider.is_none());
    }

    #[test]
    fn test_encode_iri_txn_meta_graph() {
        let db = LedgerSnapshot::genesis("mydb:main");
        let txn_meta_iri = crate::graph_registry::txn_meta_graph_iri("mydb:main");
        assert_eq!(txn_meta_iri, "urn:fluree:mydb:main#txn-meta");

        // Canonical split (MostGranular) for this opaque IRI: prefix = "urn:fluree:mydb:main#"
        // Genesis db only has "urn:fluree:" (FLUREE_URN) — canonical prefix not registered.
        // Canonical encoding: no starts_with fallback → EMPTY.
        let sid = db
            .encode_iri(&txn_meta_iri)
            .expect("encode_iri always returns Some via EMPTY fallback");
        assert_eq!(sid.namespace_code, EMPTY);
        assert_eq!(sid.name.as_ref(), "urn:fluree:mydb:main#txn-meta");

        // Round-trip: EMPTY code decodes to sid.name (the full IRI).
        let decoded = db.decode_sid(&sid).unwrap();
        assert_eq!(decoded, txn_meta_iri);

        // Once the canonical prefix is registered (by the transact layer),
        // encode uses the exact prefix.
        let mut db2 = db.clone();
        db2.insert_namespace_code(100, "urn:fluree:mydb:main#".to_string())
            .unwrap();
        let sid2 = db2.encode_iri(&txn_meta_iri).unwrap();
        assert_eq!(sid2.namespace_code, 100);
        assert_eq!(sid2.name.as_ref(), "txn-meta");
        assert_eq!(db2.decode_sid(&sid2).unwrap(), txn_meta_iri);
    }

    // =========================================================================
    // apply_envelope_deltas — conflict rejection
    // =========================================================================

    /// Helper: build a genesis snapshot with one user namespace pre-registered.
    fn snapshot_with_ns(code: u16, prefix: &str) -> LedgerSnapshot {
        let mut db = LedgerSnapshot::genesis("test:main");
        db.insert_namespace_code(code, prefix.to_string()).unwrap();
        db
    }

    #[test]
    fn apply_envelope_deltas_accepts_identical_mapping() {
        let mut db = snapshot_with_ns(100, "http://example.org/");
        let mut delta = HashMap::new();
        delta.insert(100u16, "http://example.org/".to_string());
        // Same code, same prefix → no-op, no error.
        db.apply_envelope_deltas(&delta, std::iter::empty::<&str>())
            .expect("identical mapping should succeed");
    }

    #[test]
    fn apply_envelope_deltas_rejects_code_to_different_prefix() {
        let mut db = snapshot_with_ns(100, "http://example.org/");
        let mut delta = HashMap::new();
        // Same code 100, but different prefix.
        delta.insert(100u16, "http://other.org/".to_string());
        let err = db
            .apply_envelope_deltas(&delta, std::iter::empty::<&str>())
            .unwrap_err();
        assert!(
            err.to_string().contains("namespace conflict"),
            "expected code→prefix conflict, got: {err}"
        );
        assert!(err.to_string().contains("100"));
    }

    #[test]
    fn apply_envelope_deltas_rejects_prefix_to_different_code() {
        let mut db = snapshot_with_ns(100, "http://example.org/");
        let mut delta = HashMap::new();
        // Different code 200, but same prefix.
        delta.insert(200u16, "http://example.org/".to_string());
        let err = db
            .apply_envelope_deltas(&delta, std::iter::empty::<&str>())
            .unwrap_err();
        assert!(
            err.to_string().contains("namespace conflict"),
            "expected prefix→code conflict, got: {err}"
        );
        assert!(err.to_string().contains("200"));
    }

    #[test]
    fn apply_envelope_deltas_accepts_new_mapping() {
        let mut db = snapshot_with_ns(100, "http://example.org/");
        let mut delta = HashMap::new();
        delta.insert(200u16, "http://other.org/".to_string());
        db.apply_envelope_deltas(&delta, std::iter::empty::<&str>())
            .expect("new non-conflicting mapping should succeed");
        // Verify both directions.
        assert_eq!(db.namespaces().prefix(200), Some("http://other.org/"));
        assert_eq!(db.namespaces().code("http://other.org/"), Some(200u16));
    }

    #[test]
    fn stats_key_each_predicate_as_its_iri_encodes() {
        use crate::index_stats::{
            ClassPropertyUsage, ClassStatEntry, GraphStatsEntry, PropertyStatEntry,
        };
        use crate::ns_encoding::LAST_USER_CODE;

        let property = |code: u16, name: &str| PropertyStatEntry {
            sid: (code, name.to_string()),
            count: 7,
            ndv_values: 7,
            ndv_subjects: 7,
            last_modified_t: 1,
            datatypes: Vec::new(),
            observed_datatypes: Vec::new(),
            historical_datatypes: Vec::new(),
        };
        let class = |name: &str, used: &[Sid]| ClassStatEntry {
            class_sid: Sid::new(OVERFLOW, name),
            count: 1,
            properties: used
                .iter()
                .map(|sid| ClassPropertyUsage {
                    property_sid: sid.clone(),
                    datatypes: Vec::new(),
                    langs: Vec::new(),
                    ref_classes: Vec::new(),
                })
                .collect(),
        };
        // Bulk import keys an uncoded predicate whole under EMPTY; a rebuild
        // splits it at the longest registered prefix.
        let imported = "http://rev.example/r#reviewer";
        let split = "http://short.example/deep/p";
        let coded = Sid::new(LAST_USER_CODE, "p");
        let stats = Arc::new(IndexStats {
            properties: Some(vec![
                property(EMPTY, imported),
                property(200, "deep/p"),
                property(LAST_USER_CODE, "p"),
            ]),
            classes: Some(vec![class(
                "http://c.example/A",
                &[coded.clone(), Sid::new(EMPTY, imported)],
            )]),
            graphs: Some(vec![GraphStatsEntry {
                g_id: 0,
                flakes: 0,
                size: 0,
                properties: Default::default(),
                classes: Some(vec![class("http://c.example/B", &[Sid::new(200, "deep/p")])].into()),
            }]),
            ..IndexStats::default()
        });

        let mut db = LedgerSnapshot::genesis("test:main");
        db.insert_namespace_code(200, "http://short.example/".to_string())
            .unwrap();
        db.insert_namespace_code(LAST_USER_CODE, "http://last.example/".to_string())
            .unwrap();
        db.set_index_root_stats(
            Some(Arc::clone(&stats)),
            ContentId::new(ContentKind::IndexRoot, b"root"),
        );
        let rekeyed = db.stats.clone().unwrap();

        let keys: Vec<Sid> = rekeyed
            .properties
            .iter()
            .flatten()
            .map(|p| Sid::new(p.sid.0, &p.sid.1))
            .collect();
        assert_eq!(
            keys,
            [
                coded.clone(),
                Sid::new(OVERFLOW, imported),
                Sid::new(OVERFLOW, split),
            ]
        );
        let usages = |class: &ClassStatEntry| -> Vec<Sid> {
            class
                .properties
                .iter()
                .map(|u| u.property_sid.clone())
                .collect()
        };
        let top = &rekeyed.classes.as_ref().unwrap()[0];
        assert_eq!(top.class_sid, Sid::new(OVERFLOW, "http://c.example/A"));
        assert_eq!(usages(top), [coded, Sid::new(OVERFLOW, imported)]);
        let per_graph = &rekeyed.graphs.as_ref().unwrap()[0]
            .classes
            .as_ref()
            .unwrap()[0];
        assert_eq!(usages(per_graph), [Sid::new(OVERFLOW, split)]);

        // While the table has room, an uncoded prefix encodes under EMPTY too,
        // so imported keys stand and the stats are shared, not copied.
        let mut roomy = LedgerSnapshot::genesis("test:main");
        roomy
            .insert_namespace_code(LAST_USER_CODE - 1, "http://last.example/".to_string())
            .unwrap();
        let imported_only = Arc::new(IndexStats {
            properties: Some(vec![
                property(EMPTY, imported),
                property(LAST_USER_CODE - 1, "p"),
            ]),
            ..IndexStats::default()
        });
        assert!(Arc::ptr_eq(
            &roomy.with_canonical_predicate_keys(Arc::clone(&imported_only)),
            &imported_only
        ));
    }

    /// A snapshot read through a write's staged table names the write's
    /// namespaces in the read only, borrows when the table is its own, and
    /// refuses a table that is not a superset of its own.
    #[test]
    fn with_uncommitted_namespaces_reads_through_the_staged_table() {
        const FRESH: &str = "http://fresh.example/";
        let code = fluree_vocab::namespaces::USER_START + 7;
        let mut snapshot = LedgerSnapshot::genesis("test:main");
        snapshot.schema = Some(Arc::new(IndexSchema::default()));
        let term = Sid::new(code, "x");

        let own = snapshot
            .with_uncommitted_namespaces(snapshot.namespaces())
            .unwrap();
        assert!(matches!(own, std::borrow::Cow::Borrowed(_)));

        let mut staged = snapshot.namespaces().clone();
        assert!(staged.insert(code, FRESH).unwrap());
        let read = snapshot.with_uncommitted_namespaces(&staged).unwrap();
        assert!(matches!(read, std::borrow::Cow::Owned(_)));
        assert_eq!(
            read.decode_sid(&term).as_deref(),
            Some("http://fresh.example/x")
        );
        assert_eq!(
            read.encode_iri_strict("http://fresh.example/x"),
            Some(term.clone())
        );
        assert_eq!(
            snapshot.decode_sid(&term),
            None,
            "the snapshot itself is untouched"
        );
        assert!(
            Arc::ptr_eq(
                read.schema.as_ref().unwrap(),
                snapshot.schema.as_ref().unwrap()
            ),
            "the read shares the schema rather than copying it"
        );

        let mut other = NamespaceTable::empty(snapshot.ns_split_mode());
        other.insert(code, FRESH).unwrap();
        assert!(
            snapshot.with_uncommitted_namespaces(&other).is_err(),
            "a table lacking the snapshot's own entries is refused"
        );
    }
}
