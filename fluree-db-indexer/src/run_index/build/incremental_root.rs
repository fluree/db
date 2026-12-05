//! Incremental root builder for V6 (FIR6) index format.
//!
//! Provides a selective mutation builder that clones an existing `IndexRoot`
//! and applies only the fields that changed during incremental indexing.
//! Tracks replaced CIDs for garbage collection.

use fluree_db_binary_index::format::branch::LeafEntry;
use fluree_db_binary_index::format::index_root::{
    DefaultGraphOrder, IndexRoot, NamedGraphRouting, PoolMember, PoolRouting,
};
use fluree_db_binary_index::format::run_record::RunSortOrder;
use fluree_db_binary_index::{BinaryGarbageRef, BinaryPrevIndexRef};
use fluree_db_binary_index::{DictRefs, GraphArenaRefs, StatsStoreRefs};
use fluree_db_core::ContentId;
use fluree_db_core::{IndexSchema, IndexStats};
use std::collections::BTreeMap;
use std::collections::HashSet;

/// Selective mutation builder for `IndexRoot`.
///
/// Clones an existing root and applies only the fields that changed.
/// Accumulates replaced CIDs for GC.
pub struct IncrementalRootBuilder {
    root: IndexRoot,
    replaced_cids: Vec<ContentId>,
}

impl IncrementalRootBuilder {
    /// Create a builder from an existing root (cloned), re-stamped to `ledger_id`.
    ///
    /// The base root may carry a *different* ledger_id than the ledger being
    /// indexed: `create_branch` copies the parent's root by CID, and pack
    /// import/clone can restore a root under a new name. Every root this
    /// builder publishes must name the ledger it indexes, or a cached
    /// `LedgerState` for that ledger rejects it (`LedgerIdMismatch`) on refresh.
    pub fn from_old_root(root: IndexRoot, ledger_id: &str) -> Self {
        // This flag is only valid for roots produced by the bulk import pipeline.
        // Incremental dictionary updates append new string IDs above the watermark,
        // which breaks lex-order preservation. Clear on first post-import write.
        // The ids the import assigned stay in order among themselves, so the
        // root keeps how many there are.
        let mut root = root;
        root.import_ordered_string_ids = root.ordered_string_ids();
        root.lex_sorted_string_ids = false;
        if root.ledger_id != ledger_id {
            root.ledger_id = ledger_id.to_string();
        }
        Self {
            root,
            replaced_cids: Vec::new(),
        }
    }

    /// Update the index timestamp.
    pub fn set_index_t(&mut self, t: i64) {
        self.root.index_t = t;
    }

    /// Take `g_id` out of the pooled tree's graphs: it now has a dedicated
    /// tree, and this build's pool update purges its rows and history.
    pub fn remove_from_pool(&mut self, g_id: fluree_db_core::GraphId) {
        if let Some(pool) = self.root.pool.as_mut() {
            pool.members.retain(|m| m.g_id != g_id);
        }
    }

    /// Replace the pooled tree's branch for one pooled order, creating the
    /// pool if the root has none.
    ///
    /// **GC note**: Records the old branch CID as replaced, like
    /// [`Self::set_named_graph_branch`].
    pub fn set_pool_branch(&mut self, order: RunSortOrder, branch_cid: ContentId) {
        let pool = self.root.pool.get_or_insert_with(|| PoolRouting {
            members: Vec::new(),
            orders: Vec::new(),
            deltas: Vec::new(),
        });
        if let Some(entry) = pool.orders.iter_mut().find(|(o, _)| *o == order) {
            self.replaced_cids.push(entry.1.clone());
            entry.1 = branch_cid;
        } else {
            pool.orders.push((order, branch_cid));
        }
    }

    /// Append a delta run to a pooled secondary order.
    pub fn append_pool_delta_run(
        &mut self,
        order: RunSortOrder,
        run: fluree_db_binary_index::PoolDeltaRun,
    ) {
        let Some(pool) = self.root.pool.as_mut() else {
            return;
        };
        match pool.deltas.iter_mut().find(|(o, _)| *o == order) {
            Some((_, runs)) => runs.push(run),
            None => pool.deltas.push((order, vec![run])),
        }
    }

    /// Drop a pooled secondary order's delta runs: this build folds them into
    /// its base.
    ///
    /// **GC note**: Records the runs as replaced.
    pub fn clear_pool_delta(&mut self, order: RunSortOrder) {
        if let Some(pool) = self.root.pool.as_mut() {
            if let Some(at) = pool.deltas.iter().position(|(o, _)| *o == order) {
                let (_, runs) = pool.deltas.remove(at);
                self.replaced_cids.extend(runs.into_iter().map(|r| r.cid));
            }
        }
    }

    /// Admit `joined` to the pool and apply this build's per-graph changes
    /// in rows and history to its members' sizes.
    pub fn update_pool_members(
        &mut self,
        joined: &[fluree_db_core::GraphId],
        deltas: &crate::run_index::build::incremental_leaf::GraphDeltas,
    ) {
        let Some(pool) = self.root.pool.as_mut() else {
            return;
        };
        for &g_id in joined {
            if let Err(at) = pool.members.binary_search_by_key(&g_id, |m| m.g_id) {
                pool.members.insert(at, PoolMember::new(g_id));
            }
        }
        let apply =
            |size: u32, delta: i64| (i64::from(size) + delta).clamp(0, i64::from(u32::MAX)) as u32;
        for (&g_id, delta) in deltas {
            if let Ok(at) = pool.members.binary_search_by_key(&g_id, |m| m.g_id) {
                let m = &mut pool.members[at];
                m.rows = apply(m.rows, delta.rows);
                m.history = apply(m.history, delta.history);
            }
        }
    }

    /// Replace the default graph's leaf entries for one sort order.
    ///
    /// If an existing entry for `order` exists, it is replaced; otherwise appended.
    ///
    /// **GC note**: This does NOT track replaced CIDs. The caller must pass
    /// replaced CIDs from `BranchUpdateResult` via `add_replaced_cids()`,
    /// which knows exactly which leaves were rewritten vs carried forward.
    pub fn set_default_graph_order(&mut self, order: RunSortOrder, leaves: Vec<LeafEntry>) {
        if let Some(existing) = self
            .root
            .default_graph_orders
            .iter_mut()
            .find(|o| o.order == order)
        {
            existing.leaves = leaves;
        } else {
            self.root
                .default_graph_orders
                .push(DefaultGraphOrder { order, leaves });
        }
    }

    /// Replace a named graph's branch CID for one sort order.
    ///
    /// **GC note**: Records the old branch CID as replaced. The caller should
    /// also pass leaf-level replaced CIDs via `add_replaced_cids()`.
    pub fn set_named_graph_branch(
        &mut self,
        g_id: fluree_db_core::GraphId,
        order: RunSortOrder,
        branch_cid: ContentId,
    ) {
        if let Some(ng) = self.root.named_graphs.iter_mut().find(|ng| ng.g_id == g_id) {
            if let Some(entry) = ng.orders.iter_mut().find(|(o, _)| *o == order) {
                self.replaced_cids.push(entry.1.clone());
                entry.1 = branch_cid;
            } else {
                ng.orders.push((order, branch_cid));
            }
        } else {
            self.root.named_graphs.push(NamedGraphRouting {
                g_id,
                orders: vec![(order, branch_cid)],
            });
        }
    }

    /// Replace dictionary references.
    pub fn set_dict_refs(&mut self, refs: DictRefs) {
        self.replaced_cids
            .extend(replaced_dict_cids(&self.root.dict_refs, &refs));
        self.root.dict_refs = refs;
    }

    /// Update subject and string watermarks.
    /// Replace the triple-term dictionary refs, recording the old reverse
    /// tree's CIDs that the update superseded as garbage. Packs only append,
    /// so none are replaced here.
    pub fn set_term_dict(
        &mut self,
        refs: Option<fluree_db_binary_index::TermDictRefs>,
        replaced: Vec<ContentId>,
    ) {
        self.root.term_dict = refs;
        self.replaced_cids.extend(replaced);
    }

    pub fn set_watermarks(&mut self, subject_watermarks: Vec<u64>, string_watermark: u32) {
        self.root.subject_watermarks = subject_watermarks;
        self.root.string_watermark = string_watermark;
    }

    /// Update namespace codes (e.g., when new namespaces are discovered).
    pub fn set_namespace_codes(&mut self, codes: BTreeMap<u16, String>) {
        self.root.namespace_codes = codes;
    }

    /// Update inline predicate SIDs.
    ///
    /// Also OR-updates `has_annotations` whenever `rdf:reifies` or a
    /// legacy `f:reifies*` predicate SID appears in the new dict.
    /// The full-rebuild path computes the same bit at root-assembly
    /// time, but the incremental path clones the old root and would
    /// otherwise carry forward `has_annotations: false` even when the
    /// first annotation has just rolled into the indexed predicate
    /// dictionary. Sticky semantics: once flipped, stays set across
    /// reindexes (predicate dicts only accumulate).
    pub fn set_predicate_sids(&mut self, sids: Vec<(u16, String)>) {
        let saw_reifies = sids.iter().any(|(ns, name)| {
            fluree_db_core::is_annotation_predicate(&fluree_db_core::Sid::new(*ns, name.as_str()))
        });
        self.root.has_annotations |= saw_reifies;
        self.root.predicate_sids = sids;
    }

    /// Update graph IRIs.
    pub fn set_graph_iris(&mut self, iris: Vec<String>) {
        self.root.graph_iris = iris;
    }

    /// Update datatype IRIs and rebuild the o_type table.
    pub fn set_datatype_iris(&mut self, iris: Vec<String>) {
        let custom_dt_iris: Vec<String> = iris
            .iter()
            .skip(fluree_db_core::DatatypeDictId::RESERVED_COUNT as usize)
            .cloned()
            .collect();
        self.root.o_type_table =
            IndexRoot::build_o_type_table(&custom_dt_iris, &self.root.language_tags);
        self.root.datatype_iris = iris;
    }

    /// Update language tags and rebuild the o_type table.
    pub fn set_language_tags(&mut self, tags: Vec<String>) {
        let custom_dt_iris: Vec<String> = self
            .root
            .datatype_iris
            .iter()
            .skip(fluree_db_core::DatatypeDictId::RESERVED_COUNT as usize)
            .cloned()
            .collect();
        self.root.o_type_table = IndexRoot::build_o_type_table(&custom_dt_iris, &tags);
        self.root.language_tags = tags;
    }

    /// Update per-graph arena references.
    pub fn set_graph_arenas(&mut self, arenas: Vec<GraphArenaRefs>) {
        self.root.graph_arenas = arenas;
    }

    /// Update index stats.
    pub fn set_stats(&mut self, stats: Option<IndexStats>) {
        self.root.stats = stats;
    }

    /// Update schema (class/property hierarchy).
    pub fn set_schema(&mut self, schema: Option<IndexSchema>) {
        self.root.schema = schema;
    }

    /// Set prev_index ref (points to old root).
    pub fn set_prev_index(&mut self, prev: Option<BinaryPrevIndexRef>) {
        self.root.prev_index = prev;
    }

    /// Set garbage ref (points to garbage manifest).
    pub fn set_garbage(&mut self, garbage: Option<BinaryGarbageRef>) {
        self.root.garbage = garbage;
    }

    /// Update HLL sketch ref.
    ///
    /// **GC note**: Records the old sketch CID as replaced unless the new
    /// root still references it.
    pub fn set_sketch_ref(&mut self, cid: Option<ContentId>) {
        if let Some(old) = self.root.sketch_ref.take() {
            if cid.as_ref() != Some(&old) {
                self.replaced_cids.push(old);
            }
        }
        self.root.sketch_ref = cid;
    }

    /// Point the new root at its class family, retiring every object of the
    /// base's that `refs` no longer names.
    pub fn set_class_store(&mut self, refs: Option<fluree_db_binary_index::ClassStoreRefs>) {
        let kept: HashSet<&ContentId> = refs
            .iter()
            .flat_map(fluree_db_binary_index::ClassStoreRefs::cids)
            .collect();
        if let Some(old) = &self.root.class_store {
            self.replaced_cids
                .extend(old.cids().filter(|cid| !kept.contains(*cid)).cloned());
        }
        self.root.class_store = refs;
    }

    /// Replace the statistics store references.
    ///
    /// **GC note**: records every object the old references held that the
    /// new ones do not, and a legacy sketch, which the store replaces.
    pub fn set_stats_store(&mut self, refs: Option<StatsStoreRefs>) {
        let kept: HashSet<ContentId> = refs
            .iter()
            .flat_map(StatsStoreRefs::cids)
            .cloned()
            .collect();
        if let Some(old) = self.root.stats_store.take() {
            self.replaced_cids
                .extend(old.cids().filter(|cid| !kept.contains(*cid)).cloned());
        }
        if let Some(sketch) = self.root.sketch_ref.take() {
            self.replaced_cids.push(sketch);
        }
        self.root.stats_store = refs;
    }

    /// Drop the base root's legacy annotation arena, which the new root does
    /// not carry, recording its blobs as garbage.
    pub fn release_legacy_annotation_arena(&mut self, arena_cids: Vec<ContentId>) {
        self.root.legacy_annotation_arena = None;
        self.replaced_cids.extend(arena_cids);
    }

    /// Fold this pass's list-row observation into the sticky
    /// `has_list_meta` state. Seeing a list row is conclusive (`Some(true)`)
    /// regardless of the inherited state; seeing none only preserves what
    /// the base root already knew — an untracked legacy root stays
    /// untracked until a full rebuild observes every row.
    pub fn note_list_meta(&mut self, saw_list_meta: bool) {
        if saw_list_meta {
            self.root.has_list_meta = Some(true);
        }
    }

    /// Add to cumulative commit stats.
    pub fn add_commit_stats(&mut self, size: u64, asserts: u64, retracts: u64) {
        self.root.total_commit_size += size;
        self.root.total_asserts += asserts;
        self.root.total_retracts += retracts;
    }

    /// Accumulate replaced CIDs from another phase.
    pub fn add_replaced_cids(&mut self, cids: Vec<ContentId>) {
        self.replaced_cids.extend(cids);
    }

    /// Consume the builder, returning the final root and all replaced CIDs.
    pub fn build(self) -> (IndexRoot, Vec<ContentId>) {
        (self.root, self.replaced_cids)
    }
}

/// The dictionary artifacts `old` references that `new` no longer does, in a
/// deterministic order.
///
/// Only these are garbage: callers may rebuild `DictRefs` from the base root
/// when nothing changed, and the new root then still references every old
/// CID, which GC must not delete.
pub fn replaced_dict_cids(old: &DictRefs, new: &DictRefs) -> Vec<ContentId> {
    let old_cids: HashSet<ContentId> = collect_dict_cids(old).into_iter().collect();
    let new_cids: HashSet<ContentId> = collect_dict_cids(new).into_iter().collect();
    let mut replaced: Vec<ContentId> = old_cids.difference(&new_cids).cloned().collect();
    // Keep ordering deterministic for garbage manifest stability.
    replaced.sort_by_key(std::string::ToString::to_string);
    replaced
}

fn collect_dict_cids(refs: &DictRefs) -> Vec<ContentId> {
    let mut out: Vec<ContentId> = Vec::new();

    // Forward packs (FPK1)
    for entry in &refs.forward_packs.string_fwd_packs {
        out.push(entry.pack_cid.clone());
    }
    for (_, ns_packs) in &refs.forward_packs.subject_fwd_ns_packs {
        for entry in ns_packs {
            out.push(entry.pack_cid.clone());
        }
    }

    // Reverse trees (DTB1 + leaves)
    out.push(refs.subject_reverse.branch.clone());
    out.extend(refs.subject_reverse.leaves.iter().cloned());
    out.push(refs.string_reverse.branch.clone());
    out.extend(refs.string_reverse.leaves.iter().cloned());

    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use fluree_db_binary_index::{DictPackRefs, DictTreeRefs};
    use fluree_db_core::{ns_encoding::NsSplitMode, ContentKind, SubjectIdEncoding};

    fn cid(label: &[u8]) -> ContentId {
        ContentId::new(ContentKind::IndexLeaf, label)
    }

    fn minimal_root() -> IndexRoot {
        let dummy = DictTreeRefs {
            branch: cid(b"dummy"),
            leaves: Vec::new(),
        };
        IndexRoot {
            ledger_id: "test".to_string(),
            index_t: 0,
            base_t: 0,
            subject_id_encoding: SubjectIdEncoding::Narrow,
            namespace_codes: BTreeMap::new(),
            predicate_sids: Vec::new(),
            graph_iris: Vec::new(),
            datatype_iris: Vec::new(),
            language_tags: Vec::new(),
            dict_refs: DictRefs {
                forward_packs: DictPackRefs {
                    string_fwd_packs: Vec::new(),
                    subject_fwd_ns_packs: Vec::new(),
                },
                subject_reverse: dummy.clone(),
                string_reverse: dummy,
            },
            subject_watermarks: Vec::new(),
            string_watermark: 0,
            lex_sorted_string_ids: false,
            import_ordered_string_ids: 0,
            total_commit_size: 0,
            total_asserts: 0,
            total_retracts: 0,
            graph_arenas: Vec::new(),
            default_graph_orders: Vec::new(),
            named_graphs: Vec::new(),
            stats: None,
            schema: None,
            prev_index: None,
            garbage: None,
            sketch_ref: None,
            stats_store: None,
            has_annotations: false,
            legacy_annotation_arena: None,
            term_dict: None,
            has_list_meta: None,
            graph_drops: Vec::new(),
            o_type_table: IndexRoot::build_o_type_table(&[], &[]),
            ns_split_mode: NsSplitMode::default(),
            decimal_encoding: fluree_db_core::DecimalEncoding::ArenaOnly,
            num_big_typing: fluree_db_core::NumBigTyping::Declared,
            pool: None,
            class_store: None,
        }
    }

    #[test]
    fn releasing_a_legacy_arena_drops_it_and_records_its_blobs() {
        let mut root = minimal_root();
        root.legacy_annotation_arena = Some(fluree_db_binary_index::LegacyAnnotationArena {
            forward_branch_cid: cid(b"fwd-branch"),
            reverse_branch_cid: cid(b"rev-branch"),
        });
        let mut b = IncrementalRootBuilder::from_old_root(root, "test");
        let blobs = vec![cid(b"fwd-branch"), cid(b"rev-branch"), cid(b"leaf")];
        b.release_legacy_annotation_arena(blobs.clone());
        let (root, garbage) = b.build();
        assert!(root.legacy_annotation_arena.is_none());
        assert_eq!(garbage, blobs);
    }

    #[test]
    fn set_sketch_ref_retires_the_superseded_sketch() {
        let old = ContentId::new(ContentKind::StatsSketch, b"sketch-t1");
        let new = ContentId::new(ContentKind::StatsSketch, b"sketch-t2");
        let mut root = minimal_root();
        root.sketch_ref = Some(old.clone());
        let mut b = IncrementalRootBuilder::from_old_root(root, "test");
        b.set_sketch_ref(Some(new.clone()));
        let (root, garbage) = b.build();
        assert_eq!(root.sketch_ref, Some(new));
        assert_eq!(garbage, vec![old]);
    }

    #[test]
    fn set_stats_store_retires_what_the_new_refs_drop_and_the_legacy_sketch() {
        use fluree_db_binary_index::StatsSegmentRef;
        let cid = |tag: &[u8]| ContentId::new(ContentKind::StatsSketch, tag);
        let seg = |first, tag: &[u8]| StatsSegmentRef {
            first,
            last: first,
            entries: 10,
            cid: cid(tag),
        };
        let mut root = minimal_root();
        root.sketch_ref = Some(cid(b"legacy"));
        root.stats_store = Some(StatsStoreRefs {
            hot: Some(cid(b"hot-1")),
            segments: vec![seg((0, 0), b"a"), seg((5, 0), b"b")],
        });
        let mut b = IncrementalRootBuilder::from_old_root(root, "test");
        let new = StatsStoreRefs {
            hot: Some(cid(b"hot-2")),
            segments: vec![seg((0, 0), b"a"), seg((5, 0), b"b2"), seg((9, 0), b"c")],
        };
        b.set_stats_store(Some(new.clone()));
        let (root, mut garbage) = b.build();
        assert_eq!(root.stats_store, Some(new));
        assert_eq!(root.sketch_ref, None);
        garbage.sort();
        let mut want = vec![cid(b"hot-1"), cid(b"b"), cid(b"legacy")];
        want.sort();
        assert_eq!(garbage, want, "segment a is kept; the rest is garbage");
    }

    #[test]
    fn set_class_store_retires_what_the_new_refs_drop() {
        use fluree_db_binary_index::format::class_store::ClassKey;
        use fluree_db_binary_index::{ClassSegmentRef, ClassStoreRefs};
        let cid = |tag: &[u8]| ContentId::new(ContentKind::StatsSketch, tag);
        let seg = |g_id, tag: &[u8]| {
            let key = ClassKey {
                g_id,
                class: fluree_db_core::Sid::new(100, "C"),
            };
            ClassSegmentRef {
                first: key.clone(),
                last: key,
                records: 1,
                cid: cid(tag),
            }
        };
        let mut root = minimal_root();
        root.class_store = Some(ClassStoreRefs {
            hot: Some(cid(b"hot-1")),
            segments: vec![seg(1, b"a"), seg(5, b"b")],
        });
        let mut b = IncrementalRootBuilder::from_old_root(root, "test");
        let new = ClassStoreRefs {
            hot: None,
            segments: vec![seg(1, b"a"), seg(5, b"b2")],
        };
        b.set_class_store(Some(new.clone()));
        let (root, mut garbage) = b.build();
        assert_eq!(root.class_store, Some(new));
        garbage.sort();
        let mut want = vec![cid(b"hot-1"), cid(b"b")];
        want.sort();
        assert_eq!(garbage, want, "segment a is kept; the rest is garbage");
    }

    #[test]
    fn set_sketch_ref_keeps_an_unchanged_sketch_out_of_garbage() {
        let same = ContentId::new(ContentKind::StatsSketch, b"sketch");
        let mut root = minimal_root();
        root.sketch_ref = Some(same.clone());
        let mut b = IncrementalRootBuilder::from_old_root(root, "test");
        b.set_sketch_ref(Some(same.clone()));
        let (root, garbage) = b.build();
        assert_eq!(root.sketch_ref, Some(same));
        assert!(garbage.is_empty(), "live sketch must not be garbage");
    }

    #[test]
    fn from_old_root_restamps_foreign_ledger_id() {
        // A branch's base root is the parent's (copied by CID) and names the
        // parent; the root we publish for the branch must name the branch.
        let mut root = minimal_root();
        root.ledger_id = "db:main".to_string();
        let (root, _) = IncrementalRootBuilder::from_old_root(root, "db:dev").build();
        assert_eq!(root.ledger_id, "db:dev");
    }
}
