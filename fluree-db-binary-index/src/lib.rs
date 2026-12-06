//! Binary columnar index formats, codecs, and read-side runtime for Fluree DB.
//!
//! This crate owns the on-disk binary index formats (FIR6, FBR3, FLI3, FPK1,
//! DTB1, DLR1, VAS1, NB1) and the read-side runtime for loading and querying
//! binary indexes. It is the dependency for `fluree-db-query` (instead of
//! depending on the full `fluree-db-indexer` build pipeline).

pub mod analyzer;
pub mod error;
pub mod types;
pub mod wasm_compat;

pub mod arena;
pub mod dict;
pub mod dict_novelty_safe;
pub mod format;
pub mod read;

// ── Read-side types ─────────────────────────────────────────────────────────
pub use read::batched_lookup::{
    batched_lookup_inbound_refs, batched_lookup_predicate_refs, batched_lookup_subject_properties,
    for_each_subject_run,
};
pub use read::binary_cursor::BinaryCursor;
pub use read::binary_index_store::{
    ArenaVector, ArenaVectorForm, BinaryGraphView, BinaryIndexStore, GraphTree, KeyReadErrors,
    ListCensus, QueryShardPins, RemoteLeafFetch, ShardPins, TermView, VectorIdentity,
};
pub use read::cached_units::{unit_memo_hits, UnitMemoScope};
pub use read::column_types::{BinaryFilter, ColumnBatch, ColumnData, ColumnProjection, ColumnSet};
pub use read::graph_names::HeadGraphNames;
pub use read::leaflet_cache::{
    CachedOverlaySegment, FencedLeafMemory, LeafletCache, V3BatchCacheKey,
};
pub use read::need_fetch::{resident_or_need_fetch, FetchKind, NeedFetch};
pub use read::replay::{
    batch_has_rows_above_t, replay_leaflet, replay_leaflet_at_t, replay_leaflet_at_t_with,
};

// ── Format types ────────────────────────────────────────────────────────────
pub use format::branch::{BranchManifest, LeafEntry};
pub use format::expanded_cas::{
    collect_root_cas_ids_expanded, collect_root_cas_ids_expanded_tolerant,
    legacy_annotation_arena_cids, ChainCasIds,
};
pub use format::index_root::{
    BranchTree, IndexRoot, LegacyAnnotationArena, PoolDeltaRun, PoolMember, PoolRouting,
};
pub use format::run_record::{cmp_for_order, cmp_psot, cmp_spot, RunRecord, RunSortOrder};
pub use format::wire_helpers::{
    BinaryGarbageRef, BinaryPrevIndexRef, ClassSegmentRef, ClassStoreRefs, DictPackRefs, DictRefs,
    DictTreeRefs, FulltextArenaRef, GraphArenaRefs, NumBigArenaRef, NumBigChunkRef,
    PackBranchEntry, SpatialArenaRef, StatsSegmentRef, StatsStoreRefs, TermDictRefs, VectorDictRef,
};

// ── Arena ───────────────────────────────────────────────────────────────────
pub use arena::fulltext::FulltextArena;

// ── Types ───────────────────────────────────────────────────────────────────
pub use read::types::{
    overlay_window_for_range, resolve_overlay_ops, sort_overlay_ops, sort_overlay_ops_stable,
    DecodedRowV3, OverlayOp,
};
pub use types::NumericShape;

// ── Dict ────────────────────────────────────────────────────────────────────
pub use dict::{
    DictBranch, DictTreeReader, ForwardPack, ForwardPackReader, LanguageTagDict, PredicateDict,
    TreeBuildResult,
};
