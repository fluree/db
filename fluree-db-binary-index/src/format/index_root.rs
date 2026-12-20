//! Index root descriptor (`FIR6`) for the FLI3 columnar index format.
//!
//! Contains:
//! - `o_type_table`: maps OType → decode kind, datatype IRI, dict/arena family
//! - Routing using FBR3 branch / FLI3 leaf CIDs
//! - Inline small dictionaries (graphs, datatypes, languages)
//! - Dictionary tree CID references (subjects, strings)
//! - Optional sections: stats, schema, prev_index, garbage, sketch

use fluree_db_core::o_type::{DecodeKind, OType};
use fluree_db_core::ContentId;
use fluree_db_core::GraphId;
use std::collections::BTreeMap;
use std::io;

use super::branch::LeafEntry;
use super::run_record::RunSortOrder;
use super::run_record_v2::{RunRecordV2, RECORD_V2_NARROW_WIRE_SIZE, RECORD_V2_WIRE_SIZE};
use super::stats_wire;
use super::wire_helpers::{
    ensure_bytes, io_err, read_cid, read_class_store_refs, read_dict_pack_refs,
    read_dict_tree_refs, read_i64_at, read_stats_store_refs, read_string, read_string_array,
    read_term_dict_refs, read_u16_at, read_u32_at, read_u64_at, read_u8_at, write_cid,
    write_class_store_refs, write_dict_pack_refs, write_dict_tree_refs, write_stats_store_refs,
    write_str, write_string_array, write_term_dict_refs, BinaryGarbageRef, BinaryPrevIndexRef,
    ClassStoreRefs, DictRefs, FulltextArenaRef, GraphArenaRefs, NumBigArenaRef, NumBigChunkRef,
    SpatialArenaRef, StatsStoreRefs, TermDictRefs, VectorDictRef,
};
use fluree_db_core::index_schema::IndexSchema;
use fluree_db_core::index_stats::{ClassPlacement, IndexStats};
use fluree_vocab::{fluree, geo, rdf, xsd};

// ============================================================================
// OType table entry
// ============================================================================

/// Entry in the `o_type` lookup table stored in the index root.
///
/// Maps an `OType` value to its decode routing information. For built-in
/// types this is derivable from the constant tables in `o_type.rs`, but
/// for customer-defined and dynamic types it must be looked up here.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OTypeTableEntry {
    /// The `o_type` value (u16).
    pub o_type: u16,
    /// Decode routing kind.
    pub decode_kind: DecodeKind,
    /// Datatype IRI string (full IRI). Present for most literal types; absent for
    /// ref-like types where the object is a node reference (IRI/bnode).
    pub datatype_iri: Option<String>,
    /// Which dictionary/arena family `o_key` indexes into.
    /// Absent for embedded types (o_key is the value itself).
    pub dict_family: Option<DictFamily>,
}

/// Dictionary/arena family that `o_key` indexes into for dict-backed types.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum DictFamily {
    /// String dictionary (xsd:string, xsd:anyURI, langString, customer types, etc.)
    StringDict = 0,
    /// Subject dictionary (IRI references)
    SubjectDict = 1,
    /// JSON arena (per-predicate)
    JsonArena = 2,
    /// Vector arena (per-predicate)
    VectorArena = 3,
    /// NumBig arena (per-predicate)
    NumBigArena = 4,
    /// Spatial arena (per-predicate)
    SpatialArena = 5,
    /// Triple-term dictionary (ledger-global, partitioned by inner predicate)
    TermDict = 6,
}

impl DictFamily {
    pub fn from_u8(v: u8) -> Option<Self> {
        match v {
            0 => Some(Self::StringDict),
            1 => Some(Self::SubjectDict),
            2 => Some(Self::JsonArena),
            3 => Some(Self::VectorArena),
            4 => Some(Self::NumBigArena),
            5 => Some(Self::SpatialArena),
            6 => Some(Self::TermDict),
            _ => None,
        }
    }
}

// ============================================================================
// V3 routing types
// ============================================================================

/// Inline leaf routing for a single sort order in the default graph (g_id=0).
///
/// Inline order routing with `LeafEntry` key types.
/// Avoids a CAS round-trip for the default graph at load time.
#[derive(Debug, Clone)]
pub struct DefaultGraphOrder {
    pub order: RunSortOrder,
    pub leaves: Vec<LeafEntry>,
}

/// Named graph routing for V3: branch CIDs per sort order.
#[derive(Debug, Clone)]
pub struct NamedGraphRouting {
    pub g_id: GraphId,
    /// `(order, branch_cid)` pairs.
    pub orders: Vec<(RunSortOrder, ContentId)>,
}

/// The tree a branch manifest belongs to (see [`IndexRoot::branches`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BranchTree {
    /// A named graph's own tree.
    Graph(GraphId),
    /// The pooled tree.
    Pool,
}

/// A pooled graph and its size in the pool, which placement weighs: its live
/// rows and its retained history entries (both saturating).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PoolMember {
    pub g_id: GraphId,
    pub rows: u32,
    pub history: u32,
}

impl PoolMember {
    pub fn new(g_id: GraphId) -> Self {
        Self {
            g_id,
            rows: 0,
            history: 0,
        }
    }
}

/// One delta run of a pooled secondary order (see
/// [`crate::format::pool_delta`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PoolDeltaRun {
    pub cid: ContentId,
    pub events: u32,
}

/// The shared tree for small named graphs: one branch per pooled order, and
/// the graphs it holds. A graph listed here has no `NamedGraphRouting` entry.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PoolRouting {
    /// Pooled graphs, sorted by id.
    pub members: Vec<PoolMember>,
    /// `(order, branch_cid)` pairs over [`RunSortOrder::pool_build_orders`]:
    /// GSPO current, the secondary orders as of their last compaction.
    pub orders: Vec<(RunSortOrder, ContentId)>,
    /// Each secondary order's delta runs since its base, oldest first.
    pub deltas: Vec<(RunSortOrder, Vec<PoolDeltaRun>)>,
}

impl PoolRouting {
    /// Whether `g_id` lives in the pool.
    #[inline]
    pub fn contains(&self, g_id: GraphId) -> bool {
        self.member(g_id).is_some()
    }

    #[inline]
    pub fn member(&self, g_id: GraphId) -> Option<&PoolMember> {
        self.members
            .binary_search_by_key(&g_id, |m| m.g_id)
            .ok()
            .map(|i| &self.members[i])
    }

    /// Pooled graph ids, ascending.
    pub fn graph_ids(&self) -> impl Iterator<Item = GraphId> + '_ {
        self.members.iter().map(|m| m.g_id)
    }

    /// The delta runs of `order`, oldest first.
    pub fn delta(&self, order: RunSortOrder) -> &[PoolDeltaRun] {
        self.deltas
            .iter()
            .find(|(o, _)| *o == order)
            .map_or(&[], |(_, runs)| runs.as_slice())
    }
}

// ============================================================================
// IndexRoot
// ============================================================================

/// Magic bytes for the index root.
pub const ROOT_V6_MAGIC: &[u8; 4] = b"FIR6";

/// `main`'s root format version, which this build reads but never writes.
///
/// Version 2 adds `lang_id: u16` to each `FulltextArenaRef` so arenas can
/// be keyed by `(g_id, p_id, lang_id)` for multi-language full-text indexing.
/// Pre-v2 roots are refused outright — operators upgrading must run a full
/// reindex before queries resume.
pub const ROOT_V6_VERSION: u8 = 2;

/// The v5 (`next`) root format, `next`'s one version bump over `main`: inline
/// `xsd:decimal` encoding, the triple-term dictionary, the pooled tree, the
/// compressed body, graph-carrying history, 32-bit graph ids and 64-bit list
/// places all ride on it. Every root this build writes is v5, and `main`
/// refuses v5 outright rather than misreading it. The decimal policy is an
/// extended flag, so an arena-only ledger stays arena-only until a reindex.
pub const ROOT_V6_VERSION_V5: u8 = 4;

/// Whether `bytes` is a root of the format this build writes.
///
/// A root of `main`'s format is served as it is, and its ledger's next build
/// is a full rebuild, never an incremental one, so no root mixes artifacts of
/// two formats.
pub fn is_current_format(bytes: &[u8]) -> bool {
    bytes.len() > 7
        && bytes[0..4] == *ROOT_V6_MAGIC
        && bytes[4] == ROOT_V6_VERSION_V5
        // Every root this build writes carries a statistics store; an earlier
        // alpha's carries the monolithic sketch it replaced, or nothing.
        && bytes[5] & IndexRoot::FLAG_HAS_SKETCH == 0
        && bytes[7] & IndexRoot::FLAG_EXT2_HAS_STATS_STORE != 0
}

/// What garbage collection needs from a retired annotation-arena root
/// section: its two branch manifests. Decoding ignores the section's other
/// fields.
#[derive(Debug, Clone, PartialEq, Eq, serde::Deserialize)]
pub struct LegacyAnnotationArena {
    pub forward_branch_cid: ContentId,
    pub reverse_branch_cid: ContentId,
}

impl LegacyAnnotationArena {
    pub fn branches(&self) -> impl Iterator<Item = &ContentId> {
        [&self.forward_branch_cid, &self.reverse_branch_cid].into_iter()
    }
}

/// Binary index root (`FIR6`).
///
/// Contains all sections needed to load an index: dict refs, arena refs,
/// per-graph routing, o_type table, stats, schema, GC chain.
#[derive(Debug, Clone)]
pub struct IndexRoot {
    // ── Identity ───────────────────────────────────────────────────
    pub ledger_id: String,
    pub index_t: i64,
    pub base_t: i64,
    pub subject_id_encoding: fluree_db_core::SubjectIdEncoding,

    // ── Namespace / predicate metadata ─────────────────────────────
    pub namespace_codes: BTreeMap<u16, String>,
    pub predicate_sids: Vec<(u16, String)>,
    /// Ledger-fixed split mode for canonical IRI encoding.
    /// Persisted here so it survives independent of the commit chain.
    pub ns_split_mode: fluree_db_core::ns_encoding::NsSplitMode,

    // ── Inline small dictionaries ──────────────────────────────────
    pub graph_iris: Vec<String>,
    /// Datatype IRIs: index 0..RESERVED_COUNT are well-known, ≥RESERVED_COUNT are custom.
    pub datatype_iris: Vec<String>,
    /// Language tags: `lang_id → BCP 47 tag string` (index = lang_id).
    pub language_tags: Vec<String>,

    // ── Dict refs (CID trees) ──────────────────────────────────────────
    pub dict_refs: DictRefs,

    // ── Watermarks ─────────────────────────────────────────────────
    pub subject_watermarks: Vec<u64>,
    pub string_watermark: u32,

    // ── Import-only ordering invariants ────────────────────────────
    /// True if string dictionary IDs (LEX_ID / StringId) are assigned in
    /// lexicographic UTF-8 byte order of the underlying string values.
    ///
    /// This is true for ledgers created via the bulk import pipeline which
    /// assigns global string IDs via a k-way merge of per-chunk sorted vocab files.
    ///
    /// **Important**: incremental dictionary updates append new strings above the
    /// current watermark, which breaks this invariant. Indexing code must clear
    /// this flag on the first post-import write.
    pub lex_sorted_string_ids: bool,

    /// How many string ids, from 0, a bulk import assigned in the order of
    /// their strings, once a later build has added strings past them and
    /// cleared `lex_sorted_string_ids`. Those ids never change, so they stay
    /// ordered among themselves. Zero on a ledger that was never imported.
    ///
    /// Carried in the root's last section, flagged by
    /// `FLAG_EXT2_ORDERED_STRING_IDS`, and only when it is not zero.
    pub import_ordered_string_ids: u32,

    /// How this root encodes `xsd:decimal` values: arena-only for a `main` (v2)
    /// root, otherwise the `FLAG_EXT_DECIMAL_ARENA_ONLY` flag. Sticky:
    /// incremental writes preserve it; only a full reindex changes it.
    pub decimal_encoding: fluree_db_core::DecimalEncoding,

    /// How this root types its NumBig arena values. Never encoded: a `main`
    /// (v2) root types them by value, and every root this build writes by
    /// declared datatype.
    pub num_big_typing: fluree_db_core::NumBigTyping,

    // ── Cumulative commit stats ────────────────────────────────────
    pub total_commit_size: u64,
    pub total_asserts: u64,
    pub total_retracts: u64,

    // ── Per-graph specialty arenas ───────────────────────────────
    pub graph_arenas: Vec<GraphArenaRefs>,

    // ── V3-specific: o_type table ──────────────────────────────────
    /// Maps OType values to decode kind, datatype IRI, and dict family.
    /// Built-in types are included for completeness; customer types
    /// and dynamic langString entries are required.
    pub o_type_table: Vec<OTypeTableEntry>,

    // ── V3-specific: default graph routing (inline, no branch fetch) ──
    /// Default graph (g_id=0) leaf entries per sort order, inline in the root.
    /// Inline order routing with leaf entries.
    pub default_graph_orders: Vec<DefaultGraphOrder>,

    // ── V3-specific: named graph routing using V3 branch CIDs ────────
    /// Named graph routing: branch CIDs per sort order (FBR3 branches).
    pub named_graphs: Vec<NamedGraphRouting>,
    /// The pooled tree for small named graphs, when any graph lives there.
    pub pool: Option<PoolRouting>,

    // ── Optional sections ──────────────────────────────────────────────────
    pub stats: Option<IndexStats>,
    pub schema: Option<IndexSchema>,
    pub prev_index: Option<BinaryPrevIndexRef>,
    pub garbage: Option<BinaryGarbageRef>,
    /// The monolithic HLL sketch of a `main` root or an earlier alpha's.
    /// Read for garbage collection; a v5 build writes `stats_store` instead.
    pub sketch_ref: Option<ContentId>,
    /// The statistics store's objects (v5 only).
    pub stats_store: Option<StatsStoreRefs>,
    /// The statistics store's class objects, once the per-graph class tables
    /// outgrow the root ([`IndexStats::class_placement`]; v5 only).
    pub class_store: Option<ClassStoreRefs>,

    // ── Edge-annotation gate ──────────────────────────────────────
    /// Sticky bit: `true` once any `f:reifies*` flake (assertion or
    /// retract) has been observed in this ledger's history. Once
    /// set, stays set across reindexes — annotations may have been
    /// fully retracted, but the cascade pass should still scan to
    /// catch the (now-rare) case where an in-flight retract uncovers
    /// a previously-orphaned bundle.
    ///
    /// Used as a fast-path gate in
    /// `fluree-db-transact::stage::cascade_attachment_retracts`:
    /// non-annotation ledgers (those that have never seen an
    /// `@annotation` / `@reifies` write) skip the per-retract POST
    /// lookup entirely.
    pub has_annotations: bool,

    /// Branches of a retired annotation arena, read from a root that still
    /// carries one so the next build can release its blobs. Never encoded.
    pub legacy_annotation_arena: Option<LegacyAnnotationArena>,

    /// Triple-term dictionary (`OType::TRIPLE_TERM` handles ↔ encoded base
    /// edges). `None` until a build has interned reification links. Lives in
    /// its own trailing section, flagged by `FLAG_EXT_HAS_TERM_DICT`.
    pub term_dict: Option<TermDictRefs>,

    /// Whether any indexed row carries an RDF-list position (`o_i !=
    /// LIST_INDEX_NONE`, i.e. a `@list` value).
    ///
    /// - `Some(false)` — the indexer observed every row and none carried a
    ///   list index. Write-path consumers (filtered-DELETE list-meta
    ///   hydration in `fluree-db-transact::stage`) may skip their
    ///   per-retraction lookups entirely when novelty agrees.
    /// - `Some(true)` — at least one list-carrying row exists (sticky:
    ///   never cleared by any root assembly path, retractions included).
    /// - `None` — untracked: the root predates this flag (legacy FIR6
    ///   roots decode here) or was produced by a path that did not observe
    ///   the rows. Consumers must behave as if lists may exist. A full
    ///   rebuild, or any incremental pass that observes a list row, moves
    ///   the root out of this state.
    ///
    /// Carried in the FIR6 extended-flags byte as two bits
    /// (`FLAG_EXT_LIST_META_TRACKED`, `FLAG_EXT_HAS_LIST_META`) so a
    /// legacy zero byte reads as "untracked" rather than "none".
    pub has_list_meta: Option<bool>,

    /// The graphs a commit at or before `index_t` dropped, ascending by g_id,
    /// with what each latest drop left. The index holds none of a dropped
    /// graph's facts from before its floor; this is what tells a reader that
    /// the graph does not exist (until revived) and that its history before
    /// the floor is gone rather than empty.
    ///
    /// Carried in the root's last section, flagged by `FLAG_EXT_GRAPH_DROPS`
    /// as in `main`'s roots. Empty on every ledger that never dropped a graph.
    pub graph_drops: Vec<(fluree_db_core::GraphId, fluree_db_core::GraphDrop)>,
}

/// Decode the two-bit `has_list_meta` state from the FIR6 extended-flags
/// byte. Shared with `fluree-db-core`'s metadata-only decoder, which reads
/// the same byte with the same bit assignments.
pub fn decode_list_meta_flags(flags_ext: u8, tracked_bit: u8, has_bit: u8) -> Option<bool> {
    if flags_ext & tracked_bit == 0 {
        None
    } else {
        Some(flags_ext & has_bit != 0)
    }
}

impl IndexRoot {
    /// Whether this index holds data in named graph `g_id`: in branches of
    /// its own or as a member of the pooled tree. A reserved graph no commit
    /// wrote to (the config graph of a ledger never configured) holds none,
    /// though `graph_iris` names it.
    pub fn holds_named_graph(&self, g_id: GraphId) -> bool {
        self.named_graphs.iter().any(|g| g.g_id == g_id)
            || self.pool.as_ref().is_some_and(|p| p.contains(g_id))
    }

    /// Build the `o_type_table` from custom datatype IRIs and language tags.
    ///
    /// Includes all built-in OType constants plus customer-defined and
    /// langString entries.
    ///
    /// - `custom_datatype_iris`: IRIs for non-reserved datatypes only
    ///   (DatatypeDictId values ≥ RESERVED_COUNT). Do NOT include the
    ///   15 reserved well-known types — those are hardcoded.
    /// - `language_tags`: BCP 47 tag strings, one per `lang_id` (index = lang_id).
    pub fn build_o_type_table(
        custom_datatype_iris: &[String],
        language_tags: &[String],
    ) -> Vec<OTypeTableEntry> {
        let mut table = Vec::new();

        // Built-in embedded types (tag 00).
        let embedded_types: &[(u16, DecodeKind, Option<&str>)] = &[
            // Null isn't a standard RDF literal, but Fluree currently treats it as xsd:string
            // for fact identity consistency.
            (OType::NULL.as_u16(), DecodeKind::Null, Some(xsd::STRING)),
            (
                OType::XSD_BOOLEAN.as_u16(),
                DecodeKind::Bool,
                Some(xsd::BOOLEAN),
            ),
            (
                OType::XSD_INTEGER.as_u16(),
                DecodeKind::I64,
                Some(xsd::INTEGER),
            ),
            (OType::XSD_LONG.as_u16(), DecodeKind::I64, Some(xsd::LONG)),
            (OType::XSD_INT.as_u16(), DecodeKind::I64, Some(xsd::INT)),
            (OType::XSD_SHORT.as_u16(), DecodeKind::I64, Some(xsd::SHORT)),
            (OType::XSD_BYTE.as_u16(), DecodeKind::I64, Some(xsd::BYTE)),
            (
                OType::XSD_UNSIGNED_LONG.as_u16(),
                DecodeKind::I64,
                Some(xsd::UNSIGNED_LONG),
            ),
            (
                OType::XSD_UNSIGNED_INT.as_u16(),
                DecodeKind::I64,
                Some(xsd::UNSIGNED_INT),
            ),
            (
                OType::XSD_UNSIGNED_SHORT.as_u16(),
                DecodeKind::I64,
                Some(xsd::UNSIGNED_SHORT),
            ),
            (
                OType::XSD_UNSIGNED_BYTE.as_u16(),
                DecodeKind::I64,
                Some(xsd::UNSIGNED_BYTE),
            ),
            (
                OType::XSD_NON_NEGATIVE_INTEGER.as_u16(),
                DecodeKind::I64,
                Some(xsd::NON_NEGATIVE_INTEGER),
            ),
            (
                OType::XSD_POSITIVE_INTEGER.as_u16(),
                DecodeKind::I64,
                Some(xsd::POSITIVE_INTEGER),
            ),
            (
                OType::XSD_NON_POSITIVE_INTEGER.as_u16(),
                DecodeKind::I64,
                Some(xsd::NON_POSITIVE_INTEGER),
            ),
            (
                OType::XSD_NEGATIVE_INTEGER.as_u16(),
                DecodeKind::I64,
                Some(xsd::NEGATIVE_INTEGER),
            ),
            (
                OType::XSD_DOUBLE.as_u16(),
                DecodeKind::F64,
                Some(xsd::DOUBLE),
            ),
            (OType::XSD_FLOAT.as_u16(), DecodeKind::F64, Some(xsd::FLOAT)),
            (
                OType::XSD_DECIMAL.as_u16(),
                DecodeKind::F64,
                Some(xsd::DECIMAL),
            ),
            (OType::XSD_DATE.as_u16(), DecodeKind::Date, Some(xsd::DATE)),
            (OType::XSD_TIME.as_u16(), DecodeKind::Time, Some(xsd::TIME)),
            (
                OType::XSD_DATE_TIME.as_u16(),
                DecodeKind::DateTime,
                Some(xsd::DATE_TIME),
            ),
            (
                OType::XSD_G_YEAR.as_u16(),
                DecodeKind::GYear,
                Some(xsd::G_YEAR),
            ),
            (
                OType::XSD_G_YEAR_MONTH.as_u16(),
                DecodeKind::GYearMonth,
                Some(xsd::G_YEAR_MONTH),
            ),
            (
                OType::XSD_G_MONTH.as_u16(),
                DecodeKind::GMonth,
                Some(xsd::G_MONTH),
            ),
            (
                OType::XSD_G_DAY.as_u16(),
                DecodeKind::GDay,
                Some(xsd::G_DAY),
            ),
            (
                OType::XSD_G_MONTH_DAY.as_u16(),
                DecodeKind::GMonthDay,
                Some(xsd::G_MONTH_DAY),
            ),
            (
                OType::XSD_YEAR_MONTH_DURATION.as_u16(),
                DecodeKind::YearMonthDuration,
                Some(xsd::YEAR_MONTH_DURATION),
            ),
            (
                OType::XSD_DAY_TIME_DURATION.as_u16(),
                DecodeKind::DayTimeDuration,
                Some(xsd::DAY_TIME_DURATION),
            ),
            (
                OType::XSD_DURATION.as_u16(),
                DecodeKind::Duration,
                Some(xsd::DURATION),
            ),
            (
                OType::GEO_POINT.as_u16(),
                DecodeKind::GeoPoint,
                Some(geo::WKT_LITERAL),
            ),
            (OType::BLANK_NODE.as_u16(), DecodeKind::BlankNode, None),
            // Inline exact xsd:decimal (v3 roots). Maps back to xsd:decimal so
            // decoded values carry the correct datatype, distinct from the lossy
            // f64 XSD_DECIMAL lane above.
            (
                OType::XSD_DECIMAL_INLINE.as_u16(),
                DecodeKind::Decimal,
                Some(xsd::DECIMAL),
            ),
        ];

        for &(o_type, decode_kind, dt_iri) in embedded_types {
            table.push(OTypeTableEntry {
                o_type,
                decode_kind,
                datatype_iri: dt_iri.map(String::from),
                dict_family: None,
            });
        }

        // Fluree-reserved dict-backed types (tag 10).
        let fluree_types: &[(u16, DecodeKind, Option<&str>, DictFamily)] = &[
            (
                OType::XSD_STRING.as_u16(),
                DecodeKind::StringDict,
                Some(xsd::STRING),
                DictFamily::StringDict,
            ),
            (
                OType::XSD_ANY_URI.as_u16(),
                DecodeKind::StringDict,
                Some(xsd::ANY_URI),
                DictFamily::StringDict,
            ),
            (
                OType::XSD_NORMALIZED_STRING.as_u16(),
                DecodeKind::StringDict,
                Some(xsd::NORMALIZED_STRING),
                DictFamily::StringDict,
            ),
            (
                OType::XSD_TOKEN.as_u16(),
                DecodeKind::StringDict,
                Some(xsd::TOKEN),
                DictFamily::StringDict,
            ),
            (
                OType::XSD_LANGUAGE.as_u16(),
                DecodeKind::StringDict,
                Some(xsd::LANGUAGE),
                DictFamily::StringDict,
            ),
            (
                OType::XSD_BASE64_BINARY.as_u16(),
                DecodeKind::StringDict,
                Some(xsd::BASE64_BINARY),
                DictFamily::StringDict,
            ),
            (
                OType::XSD_HEX_BINARY.as_u16(),
                DecodeKind::StringDict,
                Some(xsd::HEX_BINARY),
                DictFamily::StringDict,
            ),
            (
                OType::IRI_REF.as_u16(),
                DecodeKind::IriRef,
                None,
                DictFamily::SubjectDict,
            ),
            (
                OType::RDF_JSON.as_u16(),
                DecodeKind::JsonArena,
                Some(rdf::JSON),
                DictFamily::JsonArena,
            ),
            (
                OType::VECTOR.as_u16(),
                DecodeKind::VectorArena,
                Some(fluree::EMBEDDING_VECTOR),
                DictFamily::VectorArena,
            ),
            (
                OType::FULLTEXT.as_u16(),
                DecodeKind::StringDict,
                Some(fluree::FULL_TEXT),
                DictFamily::StringDict,
            ),
            (
                OType::NUM_BIG_OVERFLOW.as_u16(),
                DecodeKind::NumBigArena,
                None,
                DictFamily::NumBigArena,
            ),
            (
                OType::NUM_BIG_INTEGER.as_u16(),
                DecodeKind::NumBigArena,
                Some(xsd::INTEGER),
                DictFamily::NumBigArena,
            ),
            (
                OType::NUM_BIG_DECIMAL.as_u16(),
                DecodeKind::NumBigArena,
                Some(xsd::DECIMAL),
                DictFamily::NumBigArena,
            ),
            (
                OType::NUM_BIG_UNSIGNED_LONG.as_u16(),
                DecodeKind::NumBigArena,
                Some(xsd::UNSIGNED_LONG),
                DictFamily::NumBigArena,
            ),
            (
                OType::NUM_BIG_NON_NEGATIVE_INTEGER.as_u16(),
                DecodeKind::NumBigArena,
                Some(xsd::NON_NEGATIVE_INTEGER),
                DictFamily::NumBigArena,
            ),
            (
                OType::NUM_BIG_POSITIVE_INTEGER.as_u16(),
                DecodeKind::NumBigArena,
                Some(xsd::POSITIVE_INTEGER),
                DictFamily::NumBigArena,
            ),
            (
                OType::NUM_BIG_NON_POSITIVE_INTEGER.as_u16(),
                DecodeKind::NumBigArena,
                Some(xsd::NON_POSITIVE_INTEGER),
                DictFamily::NumBigArena,
            ),
            (
                OType::NUM_BIG_NEGATIVE_INTEGER.as_u16(),
                DecodeKind::NumBigArena,
                Some(xsd::NEGATIVE_INTEGER),
                DictFamily::NumBigArena,
            ),
            (
                OType::SPATIAL_COMPLEX.as_u16(),
                DecodeKind::SpatialArena,
                None,
                DictFamily::SpatialArena,
            ),
            (
                OType::TRIPLE_TERM.as_u16(),
                DecodeKind::TripleTermDict,
                Some(fluree::TRIPLE_TERM),
                DictFamily::TermDict,
            ),
        ];

        for &(o_type, decode_kind, dt_iri, dict_family) in fluree_types {
            table.push(OTypeTableEntry {
                o_type,
                decode_kind,
                datatype_iri: dt_iri.map(String::from),
                dict_family: Some(dict_family),
            });
        }

        // LangString entries (tag 11).
        // LanguageTagDict is 1-based: lang_id=1 is the first tag, lang_id=0 means "no tag".
        // language_tags[0] → lang_id=1, language_tags[1] → lang_id=2, etc.
        for (i, _tag) in language_tags.iter().enumerate() {
            let lang_id = (i as u16) + 1; // 1-based
            let ot = OType::lang_string(lang_id);
            table.push(OTypeTableEntry {
                o_type: ot.as_u16(),
                decode_kind: DecodeKind::StringDict,
                datatype_iri: Some(rdf::LANG_STRING.to_string()),
                dict_family: Some(DictFamily::StringDict),
            });
        }

        // Customer-defined datatypes (tag 01).
        // Caller passes only non-reserved IRIs (DatatypeDictId ≥ RESERVED_COUNT).
        for (i, iri) in custom_datatype_iris.iter().enumerate() {
            let dt_id = fluree_db_core::DatatypeDictId::RESERVED_COUNT + i as u16;
            let ot = OType::customer_datatype(dt_id);
            table.push(OTypeTableEntry {
                o_type: ot.as_u16(),
                decode_kind: DecodeKind::StringDict,
                datatype_iri: Some(iri.clone()),
                dict_family: Some(DictFamily::StringDict),
            });
        }

        table
    }

    // ====================================================================
    // Encode / Decode
    // ====================================================================

    /// Header size in bytes: magic(4) + version(1) + flags(1) + pad(2) + index_t(8) + base_t(8).
    const HEADER_LEN: usize = 24;

    /// Flag bits for optional sections.
    const FLAG_HAS_STATS: u8 = 1 << 0;
    const FLAG_HAS_SCHEMA: u8 = 1 << 1;
    const FLAG_HAS_PREV_INDEX: u8 = 1 << 2;
    const FLAG_HAS_GARBAGE: u8 = 1 << 3;
    const FLAG_HAS_SKETCH: u8 = 1 << 4;
    const FLAG_LEX_SORTED_STRING_IDS: u8 = 1 << 5;
    /// Sticky bit: this snapshot has at least one currently- or
    /// previously-asserted edge-annotation `f:reifies*` flake.
    /// Acts as a fast-path gate for the cascade scan in
    /// `fluree-db-transact::stage` — non-annotation ledgers skip
    /// the per-retract POST lookup entirely.
    const FLAG_HAS_ANNOTATIONS: u8 = 1 << 6;
    /// Legacy: the root carries a retired annotation-arena section (u32
    /// length + CBOR) before the term dictionary. Read, never written; the
    /// bit is reserved.
    const FLAG_LEGACY_ANNOTATION_ARENA: u8 = 1 << 7;

    // Extended-flags byte (`data[6]`, the low byte of the historically-zero
    // `pad(2)` header field). Bit 0 is retired and reserved.
    /// Extended-flags bit: `has_list_meta` is tracked (`Some(_)`).
    /// Zero on legacy roots, which therefore decode to `None`.
    const FLAG_EXT_LIST_META_TRACKED: u8 = 1 << 1;
    /// Extended-flags bit: at least one indexed row carries a list index.
    /// Only meaningful when `FLAG_EXT_LIST_META_TRACKED` is set.
    const FLAG_EXT_HAS_LIST_META: u8 = 1 << 2;
    /// Root ends with the `graph_drops` section: the bit `main`'s roots use.
    const FLAG_EXT_GRAPH_DROPS: u8 = 1 << 3;
    /// Root carries a pool routing section after the named-graph routing.
    const FLAG_EXT_HAS_POOL: u8 = 1 << 4;
    // Bit 5 marks a zstd-compressed body: `fluree_db_core::fir6_frame`.
    /// v5 root whose decimals are arena-only (a `main` ledger not yet
    /// reindexed); clear means inline-when-fits.
    const FLAG_EXT_DECIMAL_ARENA_ONLY: u8 = 1 << 6;
    /// Root carries a triple-term dictionary section.
    const FLAG_EXT_HAS_TERM_DICT: u8 = 1 << 7;

    // Second extended-flags byte (`data[7]`, the high byte of the same pad,
    // zero in every earlier root). v5 only.
    /// Root ends with the statistics store references.
    const FLAG_EXT2_HAS_STATS_STORE: u8 = 1 << 0;
    /// The per-graph property stats are the statistics store's, not the
    /// stats section's (see [`IndexStats::graphs_unfilled`]).
    const FLAG_EXT2_GRAPH_STATS_IN_STORE: u8 = 1 << 1;
    /// The per-graph class tables are in the statistics store's class
    /// objects, whose references follow the statistics store's.
    const FLAG_EXT2_CLASS_DETAIL_IN_STORE: u8 = 1 << 2;
    /// Their ledger-wide union is there too, not in the stats section.
    const FLAG_EXT2_CLASS_UNION_IN_STORE: u8 = 1 << 3;
    /// Root ends with `import_ordered_string_ids`.
    const FLAG_EXT2_ORDERED_STRING_IDS: u8 = 1 << 4;

    /// How many string ids, from 0, are in the UTF-8 byte order of their
    /// strings.
    pub fn ordered_string_ids(&self) -> u32 {
        if self.lex_sorted_string_ids {
            self.string_watermark.saturating_add(1)
        } else {
            self.import_ordered_string_ids
        }
    }

    /// Before a write adds strings to the dictionary out of order (an
    /// incremental build, an import into a named graph): the ids so far keep
    /// their order, recorded in [`Self::import_ordered_string_ids`], and the
    /// flag that every id is ordered clears. Called before
    /// `string_watermark` moves.
    pub fn freeze_ordered_string_ids(&mut self) {
        self.import_ordered_string_ids = self.ordered_string_ids();
        self.lex_sorted_string_ids = false;
    }

    /// Whether the root carries [`Self::import_ordered_string_ids`].
    fn writes_ordered_string_ids(&self) -> bool {
        !self.lex_sorted_string_ids && self.import_ordered_string_ids != 0
    }

    /// The decimal-encoding policy this root writes under. Equivalent to reading
    /// [`decimal_encoding`](Self::decimal_encoding) directly; provided as the
    /// stable accessor for encode-path callers.
    #[inline]
    pub fn decimal_encoding(&self) -> fluree_db_core::DecimalEncoding {
        self.decimal_encoding
    }

    /// Make this root what decoding [`Self::encode`]'s bytes gives: every
    /// list in the order the encoding writes it, what it leaves out (an order
    /// with no delta runs) dropped, and what it implies set (the NumBig
    /// typing of every root it writes). A root a build hands to a reader
    /// without encoding it then reads as its decoded twin would.
    ///
    /// The root's own lists are ordered here and nowhere else: the writer
    /// writes them as they stand. Stats and schema keep the order their
    /// codecs write, which their `canonicalize` mirrors.
    pub fn canonicalize(&mut self) {
        self.num_big_typing = fluree_db_core::NumBigTyping::Declared;
        self.order_lists();
        if let Some(stats) = &mut self.stats {
            stats.canonicalize();
        }
        if let Some(schema) = &mut self.schema {
            schema.canonicalize();
        }
    }

    /// Whether the writer can write this root's lists as they stand.
    fn lists_in_order(&self) -> bool {
        let wire = |o: &RunSortOrder| o.to_wire_id();
        self.graph_arenas.is_sorted_by_key(|ga| ga.g_id)
            && self.graph_arenas.iter().all(|ga| {
                ga.numbig.is_sorted_by_key(|nb| nb.p_id)
                    && ga.vectors.is_sorted_by_key(|v| v.p_id)
                    && ga.spatial.is_sorted_by_key(|s| s.p_id)
                    && ga.fulltext.is_sorted_by_key(|f| (f.p_id, f.lang_id))
            })
            && self
                .default_graph_orders
                .is_sorted_by_key(|o| wire(&o.order))
            && self.named_graphs.is_sorted_by_key(|ng| ng.g_id)
            && self
                .named_graphs
                .iter()
                .all(|ng| ng.orders.is_sorted_by_key(|(order, _)| wire(order)))
            && self.pool.as_ref().is_none_or(|pool| {
                pool.members.is_sorted_by_key(|m| m.g_id)
                    && pool.orders.is_sorted_by_key(|(order, _)| wire(order))
                    && pool.deltas.iter().all(|(_, runs)| !runs.is_empty())
                    && pool.deltas.is_sorted_by_key(|(order, _)| wire(order))
            })
            && self
                .dict_refs
                .forward_packs
                .subject_fwd_ns_packs
                .is_sorted_by_key(|(ns_code, _)| *ns_code)
            && self.term_dict.as_ref().is_none_or(|td| {
                td.forward_packs.is_sorted_by_key(|(p_id, _)| *p_id)
                    && td.watermarks.is_sorted_by_key(|(p_id, _)| *p_id)
            })
    }

    fn order_lists(&mut self) {
        self.graph_arenas.sort_by_key(|ga| ga.g_id);
        for ga in &mut self.graph_arenas {
            ga.numbig.sort_by_key(|nb| nb.p_id);
            ga.vectors.sort_by_key(|v| v.p_id);
            ga.spatial.sort_by_key(|s| s.p_id);
            ga.fulltext.sort_by_key(|f| (f.p_id, f.lang_id));
        }
        self.default_graph_orders
            .sort_by_key(|o| o.order.to_wire_id());
        self.named_graphs.sort_by_key(|ng| ng.g_id);
        for ng in &mut self.named_graphs {
            ng.orders.sort_by_key(|(order, _)| order.to_wire_id());
        }
        if let Some(pool) = &mut self.pool {
            pool.members.sort_unstable_by_key(|m| m.g_id);
            pool.orders.sort_by_key(|(order, _)| order.to_wire_id());
            pool.deltas.retain(|(_, runs)| !runs.is_empty());
            pool.deltas.sort_by_key(|(order, _)| order.to_wire_id());
        }
        self.dict_refs
            .forward_packs
            .subject_fwd_ns_packs
            .sort_by_key(|(ns_code, _)| *ns_code);
        if let Some(td) = &mut self.term_dict {
            td.forward_packs.sort_by_key(|(p_id, _)| *p_id);
            td.watermarks.sort_by_key(|(p_id, _)| *p_id);
        }
    }

    /// Encode to the binary FIR6 wire format. A v5 root's body after the
    /// header is zstd-compressed (`fluree_db_core::fir6_frame`); a `main`-format
    /// root stays byte-compatible with `main`.
    ///
    /// Determinism: the lists in [`Self::canonicalize`]'s order, whatever
    /// order this root holds them in.
    pub fn encode(&self) -> Vec<u8> {
        if self.lists_in_order() {
            return self.encode_v5();
        }
        let mut ordered = self.clone();
        ordered.order_lists();
        ordered.encode_v5()
    }

    /// [`Self::canonicalize`] this root, then encode it: afterwards it is
    /// what decoding the bytes gives, for a build that keeps it.
    pub fn encode_canonical(&mut self) -> Vec<u8> {
        self.canonicalize();
        self.encode_v5()
    }

    fn encode_v5(&self) -> Vec<u8> {
        fluree_db_core::fir6_frame::deflate(&self.encode_raw(true)).expect("root has its header")
    }

    /// `main`'s v2 layout (16-bit graph ids, no v5 sections), for tests of the
    /// read path a `main` ledger's first v5 index takes.
    #[cfg(test)]
    pub(crate) fn encode_main_layout(&self) -> Vec<u8> {
        assert!(self.pool.is_none() && self.stats.is_none() && self.term_dict.is_none());
        let mut ordered = self.clone();
        ordered.order_lists();
        ordered.encode_raw(false)
    }

    /// The uncompressed encoding; `wide` is the v5 layout, otherwise `main`'s.
    /// The root's lists are written as they stand, in [`Self::order_lists`]'s
    /// order.
    fn encode_raw(&self, wide: bool) -> Vec<u8> {
        debug_assert!(self.lists_in_order(), "a root's lists are encoded in order");
        let write_graph = |buf: &mut Vec<u8>, v: u32| {
            if wide {
                buf.extend_from_slice(&v.to_le_bytes());
            } else {
                let narrow = u16::try_from(v).expect("main's layout holds 16-bit graph ids");
                buf.extend_from_slice(&narrow.to_le_bytes());
            }
        };
        let mut buf = Vec::with_capacity(8192);

        // ---- Header (24 bytes) ----
        buf.extend_from_slice(ROOT_V6_MAGIC);
        buf.push(if wide {
            ROOT_V6_VERSION_V5
        } else {
            ROOT_V6_VERSION
        });
        let flags = (if self.stats.is_some() {
            Self::FLAG_HAS_STATS
        } else {
            0
        }) | (if self.schema.is_some() {
            Self::FLAG_HAS_SCHEMA
        } else {
            0
        }) | (if self.prev_index.is_some() {
            Self::FLAG_HAS_PREV_INDEX
        } else {
            0
        }) | (if self.garbage.is_some() {
            Self::FLAG_HAS_GARBAGE
        } else {
            0
        }) | (if self.sketch_ref.is_some() {
            Self::FLAG_HAS_SKETCH
        } else {
            0
        }) | (if self.lex_sorted_string_ids {
            Self::FLAG_LEX_SORTED_STRING_IDS
        } else {
            0
        }) | (if self.has_annotations {
            Self::FLAG_HAS_ANNOTATIONS
        } else {
            0
        });
        buf.push(flags);
        // Extended-flags byte (low byte of historically-zero pad).
        // High byte stays zero (reserved for future extension).
        let mut flags_ext = 0u8;
        match self.has_list_meta {
            Some(true) => {
                flags_ext |= Self::FLAG_EXT_LIST_META_TRACKED | Self::FLAG_EXT_HAS_LIST_META;
            }
            Some(false) => flags_ext |= Self::FLAG_EXT_LIST_META_TRACKED,
            None => {}
        }
        if self.term_dict.is_some() {
            flags_ext |= Self::FLAG_EXT_HAS_TERM_DICT;
        }
        if self.pool.is_some() {
            flags_ext |= Self::FLAG_EXT_HAS_POOL;
        }
        if wide && self.decimal_encoding == fluree_db_core::DecimalEncoding::ArenaOnly {
            flags_ext |= Self::FLAG_EXT_DECIMAL_ARENA_ONLY;
        }
        if !self.graph_drops.is_empty() {
            flags_ext |= Self::FLAG_EXT_GRAPH_DROPS;
        }
        buf.push(flags_ext);
        let mut flags_ext2 = 0u8;
        if wide && self.stats_store.is_some() {
            flags_ext2 |= Self::FLAG_EXT2_HAS_STATS_STORE;
            if self.stats.as_ref().is_some_and(IndexStats::graphs_unfilled) {
                flags_ext2 |= Self::FLAG_EXT2_GRAPH_STATS_IN_STORE;
            }
        }
        let class_placement = self
            .stats
            .as_ref()
            .map_or(ClassPlacement::Inline, |s| s.class_placement);
        // A root that says its class tables are in the store must say where,
        // and one that keeps them inline names no class objects: either
        // mismatch would publish class statistics no reader can reach.
        assert_eq!(
            class_placement.detail_in_store(),
            self.class_store.is_some(),
            "class placement {class_placement:?} disagrees with the class store references"
        );
        if wide && class_placement.detail_in_store() {
            flags_ext2 |= Self::FLAG_EXT2_CLASS_DETAIL_IN_STORE;
            if class_placement == ClassPlacement::AllInStore {
                flags_ext2 |= Self::FLAG_EXT2_CLASS_UNION_IN_STORE;
            }
        }
        if wide && self.writes_ordered_string_ids() {
            flags_ext2 |= Self::FLAG_EXT2_ORDERED_STRING_IDS;
        }
        buf.push(flags_ext2);
        buf.extend_from_slice(&self.index_t.to_le_bytes());
        buf.extend_from_slice(&self.base_t.to_le_bytes());

        // ---- Ledger ID ----
        write_str(&mut buf, &self.ledger_id);

        // ---- Subject ID encoding ----
        buf.push(match self.subject_id_encoding {
            fluree_db_core::SubjectIdEncoding::Narrow => 0,
            fluree_db_core::SubjectIdEncoding::Wide => 1,
        });

        // ---- ns_split_mode (1 byte) ----
        buf.push(
            self.ns_split_mode
                .to_byte()
                .expect("ns_split_mode must be persistable"),
        );

        // ---- Namespace codes (sorted by ns_code) ----
        buf.extend_from_slice(&(self.namespace_codes.len() as u16).to_le_bytes());
        for (&ns_code, prefix) in &self.namespace_codes {
            buf.extend_from_slice(&ns_code.to_le_bytes());
            write_str(&mut buf, prefix);
        }

        // ---- Predicate SIDs ----
        buf.extend_from_slice(&(self.predicate_sids.len() as u32).to_le_bytes());
        for (ns_code, suffix) in &self.predicate_sids {
            buf.extend_from_slice(&ns_code.to_le_bytes());
            write_str(&mut buf, suffix);
        }

        // ---- Small dict inlines ----
        // A graph per document outgrows a 16-bit count: v5 counts in 32 bits.
        write_graph(&mut buf, self.graph_iris.len() as u32);
        for iri in &self.graph_iris {
            write_str(&mut buf, iri);
        }
        write_string_array(&mut buf, &self.datatype_iris);
        write_string_array(&mut buf, &self.language_tags);

        // ---- Dict refs ----
        write_dict_pack_refs(&mut buf, &self.dict_refs.forward_packs);
        write_dict_tree_refs(&mut buf, &self.dict_refs.subject_reverse);
        write_dict_tree_refs(&mut buf, &self.dict_refs.string_reverse);

        // ---- Per-graph specialty arenas ----
        write_graph(&mut buf, self.graph_arenas.len() as u32);
        for ga in &self.graph_arenas {
            write_graph(&mut buf, ga.g_id);
            write_graph_arenas_v5(&mut buf, ga, wide);
        }

        // ---- Watermarks ----
        buf.extend_from_slice(&(self.subject_watermarks.len() as u16).to_le_bytes());
        for &wm in &self.subject_watermarks {
            buf.extend_from_slice(&wm.to_le_bytes());
        }
        buf.extend_from_slice(&self.string_watermark.to_le_bytes());

        // ---- Cumulative commit stats ----
        buf.extend_from_slice(&self.total_commit_size.to_le_bytes());
        buf.extend_from_slice(&self.total_asserts.to_le_bytes());
        buf.extend_from_slice(&self.total_retracts.to_le_bytes());

        // ---- o_type table ----
        buf.extend_from_slice(&(self.o_type_table.len() as u32).to_le_bytes());
        for entry in &self.o_type_table {
            buf.extend_from_slice(&entry.o_type.to_le_bytes());
            buf.push(entry.decode_kind as u8);
            // flags: bit 0 = has_datatype_iri, bit 1 = has_dict_family
            let entry_flags = u8::from(entry.datatype_iri.is_some())
                | (if entry.dict_family.is_some() { 2u8 } else { 0 });
            buf.push(entry_flags);
            if let Some(ref iri) = entry.datatype_iri {
                write_str(&mut buf, iri);
            }
            if let Some(df) = entry.dict_family {
                buf.push(df as u8);
            }
        }

        // ---- Default graph routing (inline, V3 key types) ----
        buf.push(self.default_graph_orders.len() as u8);
        // `main`'s layout stores keys with a 32-bit `o_i`.
        let write_key = |buf: &mut Vec<u8>, key: &RunRecordV2| {
            if wide {
                let mut rec_buf = [0u8; RECORD_V2_WIRE_SIZE];
                key.write_run_le(&mut rec_buf);
                buf.extend_from_slice(&rec_buf);
            } else {
                let mut rec_buf = [0u8; RECORD_V2_NARROW_WIRE_SIZE];
                key.write_run_le_narrow(&mut rec_buf);
                buf.extend_from_slice(&rec_buf);
            }
        };
        for dgo in &self.default_graph_orders {
            buf.push(dgo.order.to_wire_id());
            buf.extend_from_slice(&(dgo.leaves.len() as u32).to_le_bytes());
            for leaf in &dgo.leaves {
                write_key(&mut buf, &leaf.first_key);
                write_key(&mut buf, &leaf.last_key);
                buf.extend_from_slice(&leaf.row_count.to_le_bytes());
                write_cid(&mut buf, &leaf.leaf_cid);
                if let Some(ref sidecar) = leaf.sidecar_cid {
                    buf.push(1);
                    write_cid(&mut buf, sidecar);
                } else {
                    buf.push(0);
                }
            }
        }

        // ---- Named graph routing (V3 branch CIDs) ----
        write_graph(&mut buf, self.named_graphs.len() as u32);
        for ng in &self.named_graphs {
            write_graph(&mut buf, ng.g_id);
            buf.push(ng.orders.len() as u8);
            for (order, branch_cid) in &ng.orders {
                buf.push(order.to_wire_id());
                write_cid(&mut buf, branch_cid);
            }
        }

        // ---- Optional: pool routing ----
        if let Some(pool) = &self.pool {
            buf.extend_from_slice(&(pool.members.len() as u32).to_le_bytes());
            for m in &pool.members {
                buf.extend_from_slice(&m.g_id.to_le_bytes());
                buf.extend_from_slice(&m.rows.to_le_bytes());
                buf.extend_from_slice(&m.history.to_le_bytes());
            }
            buf.push(pool.orders.len() as u8);
            for (order, branch_cid) in &pool.orders {
                buf.push(order.to_wire_id());
                write_cid(&mut buf, branch_cid);
            }
            buf.push(pool.deltas.len() as u8);
            for (order, runs) in &pool.deltas {
                buf.push(order.to_wire_id());
                buf.extend_from_slice(&(runs.len() as u16).to_le_bytes());
                for run in runs {
                    write_cid(&mut buf, &run.cid);
                    buf.extend_from_slice(&run.events.to_le_bytes());
                }
            }
        }

        // ---- Optional: stats ----
        if let Some(ref stats) = self.stats {
            let stats_bytes = stats_wire::encode_stats(stats);
            buf.extend_from_slice(&(stats_bytes.len() as u32).to_le_bytes());
            buf.extend_from_slice(&stats_bytes);
        }

        // ---- Optional: schema ----
        if let Some(ref schema) = self.schema {
            let schema_bytes = stats_wire::encode_schema(schema);
            buf.extend_from_slice(&(schema_bytes.len() as u32).to_le_bytes());
            buf.extend_from_slice(&schema_bytes);
        }

        // ---- Optional: prev_index ----
        if let Some(ref prev) = self.prev_index {
            buf.extend_from_slice(&prev.t.to_le_bytes());
            write_cid(&mut buf, &prev.id);
        }

        // ---- Optional: garbage ----
        if let Some(ref garbage) = self.garbage {
            write_cid(&mut buf, &garbage.id);
        }

        // ---- Optional: sketch_ref ----
        if let Some(ref sketch) = self.sketch_ref {
            write_cid(&mut buf, sketch);
        }

        // ---- Optional: triple-term dictionary ----
        if let Some(ref td) = self.term_dict {
            write_term_dict_refs(&mut buf, td);
        }

        // ---- Optional: graph_drops ----
        if !self.graph_drops.is_empty() {
            let width = if wide {
                stats_wire::GraphWidth::Wide
            } else {
                stats_wire::GraphWidth::Narrow
            };
            fluree_db_core::graph_registry::encode_graph_drops(&self.graph_drops, width, &mut buf);
        }

        // ---- Optional (v5): statistics store ----
        if let (true, Some(refs)) = (wide, &self.stats_store) {
            write_stats_store_refs(&mut buf, refs);
        }
        if let (true, Some(refs)) = (wide, &self.class_store) {
            write_class_store_refs(&mut buf, refs);
        }
        if wide && self.writes_ordered_string_ids() {
            buf.extend_from_slice(&self.import_ordered_string_ids.to_le_bytes());
        }

        buf
    }

    /// The snapshot metadata this root carries, so a caller holding the
    /// decoded root does not decode the bytes a second time for the snapshot.
    /// The large sections (stats and schema) move out; everything the binary
    /// index store reads stays in place. `root_id` is this root's content id.
    pub fn take_snapshot_metadata(
        &mut self,
        root_id: &ContentId,
    ) -> io::Result<fluree_db_core::db::LedgerSnapshotMetadata> {
        let ledger_id = fluree_db_core::LedgerId::parse(&self.ledger_id).map_err(|e| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                format!("index root ledger id: {e}"),
            )
        })?;
        Ok(fluree_db_core::db::LedgerSnapshotMetadata {
            ledger_id,
            t: self.index_t,
            base_t: self.base_t,
            namespace_codes: self
                .namespace_codes
                .iter()
                .map(|(&code, prefix)| (code, prefix.clone()))
                .collect(),
            ns_split_mode: self.ns_split_mode,
            stats: self.stats.take().map(std::sync::Arc::new),
            schema: self.schema.take(),
            subject_watermarks: self.subject_watermarks.clone(),
            string_watermark: self.string_watermark,
            graph_iris: self.graph_iris.clone(),
            has_annotations: self.has_annotations,
            needs_link_reindex: self.has_annotations && self.term_dict.is_none(),
            has_list_meta: self.has_list_meta,
            prev_index: self.prev_index.as_ref().map(|prev| prev.id.clone()),
            graph_drops: self.graph_drops.clone(),
            index_root_id: Some(root_id.clone()),
        })
    }

    /// Decode from FIR6 binary bytes.
    pub fn decode(data: &[u8]) -> io::Result<Self> {
        let inflated = fluree_db_core::fir6_frame::inflate(data)?;
        let data: &[u8] = &inflated;
        if data.len() < Self::HEADER_LEN {
            return Err(io_err("root v6: too small for header"));
        }
        if data[0..4] != *ROOT_V6_MAGIC {
            return Err(io_err(&format!(
                "root v6: expected magic FIR6, got {:?}",
                &data[0..4]
            )));
        }
        let version = data[4];
        // `main`'s v2 roots hold 16-bit graph ids and counts and keys with a
        // 32-bit `o_i`; v5 roots 32-bit ids and 64-bit list places.
        let wide = version != ROOT_V6_VERSION;
        let narrow_keys = !wide;
        // `main`'s v2 root (served until the ledger's next build rebuilds it;
        // see `is_current_format`), or v5.
        if ![ROOT_V6_VERSION, ROOT_V6_VERSION_V5].contains(&version) {
            return Err(io_err(&format!("root v6: unsupported version {version}")));
        }

        let flags = data[5];
        // Extended-flags byte at data[6]; data[7] reserved.
        // Old encoders (FIR6 with the original `pad(2)`) wrote
        // `0u16` here, so old roots decode to all extended flags
        // = false.
        let flags_ext = data[6];
        let decimal_encoding =
            if version == ROOT_V6_VERSION || flags_ext & Self::FLAG_EXT_DECIMAL_ARENA_ONLY != 0 {
                fluree_db_core::DecimalEncoding::ArenaOnly
            } else {
                fluree_db_core::DecimalEncoding::InlineWhenFits
            };
        let num_big_typing = if version == ROOT_V6_VERSION {
            fluree_db_core::NumBigTyping::ByValue
        } else {
            fluree_db_core::NumBigTyping::Declared
        };
        let mut pos = 8; // skip past flags_ext + reserved
        let index_t = read_i64_at(data, &mut pos)?;
        let base_t = read_i64_at(data, &mut pos)?;
        let lex_sorted_string_ids = (flags & Self::FLAG_LEX_SORTED_STRING_IDS) != 0;
        let has_annotations = (flags & Self::FLAG_HAS_ANNOTATIONS) != 0;
        let has_list_meta = decode_list_meta_flags(
            flags_ext,
            Self::FLAG_EXT_LIST_META_TRACKED,
            Self::FLAG_EXT_HAS_LIST_META,
        );

        // Ledger ID
        let ledger_id = read_string(data, &mut pos)?;

        // Subject ID encoding
        let enc_byte = read_u8_at(data, &mut pos)?;
        let subject_id_encoding = match enc_byte {
            0 => fluree_db_core::SubjectIdEncoding::Narrow,
            1 => fluree_db_core::SubjectIdEncoding::Wide,
            other => return Err(io_err(&format!("root v6: unknown encoding {other}"))),
        };

        // ns_split_mode
        let ns_split_mode_byte = read_u8_at(data, &mut pos)?;
        let ns_split_mode = fluree_db_core::ns_encoding::NsSplitMode::from_byte(ns_split_mode_byte);

        // Namespace codes
        let ns_count = read_u16_at(data, &mut pos)? as usize;
        let mut namespace_codes = BTreeMap::new();
        for _ in 0..ns_count {
            let ns_code = read_u16_at(data, &mut pos)?;
            let prefix = read_string(data, &mut pos)?;
            namespace_codes.insert(ns_code, prefix);
        }

        // Predicate SIDs
        let pred_count = read_u32_at(data, &mut pos)? as usize;
        let mut predicate_sids = Vec::with_capacity(pred_count.min(data.len()));
        for _ in 0..pred_count {
            let ns_code = read_u16_at(data, &mut pos)?;
            let suffix = read_string(data, &mut pos)?;
            predicate_sids.push((ns_code, suffix));
        }

        // Small dict inlines
        let graph_iri_count = read_graph_width(data, &mut pos, wide)? as usize;
        let mut graph_iris = Vec::with_capacity(graph_iri_count.min(data.len()));
        for _ in 0..graph_iri_count {
            graph_iris.push(read_string(data, &mut pos)?);
        }
        let datatype_iris = read_string_array(data, &mut pos)?;
        let language_tags = read_string_array(data, &mut pos)?;

        // Dict refs
        let forward_packs = read_dict_pack_refs(data, &mut pos)?;
        let subject_reverse = read_dict_tree_refs(data, &mut pos)?;
        let string_reverse = read_dict_tree_refs(data, &mut pos)?;
        let dict_refs = DictRefs {
            forward_packs,
            subject_reverse,
            string_reverse,
        };

        // Per-graph specialty arenas
        let arena_count = read_graph_width(data, &mut pos, wide)? as usize;
        let mut graph_arenas = Vec::with_capacity(arena_count.min(data.len()));
        for _ in 0..arena_count {
            graph_arenas.push(read_graph_arenas_v5(data, &mut pos, wide)?);
        }

        // Watermarks
        let wm_count = read_u16_at(data, &mut pos)? as usize;
        let mut subject_watermarks = Vec::with_capacity(wm_count);
        for _ in 0..wm_count {
            subject_watermarks.push(read_u64_at(data, &mut pos)?);
        }
        let string_watermark = read_u32_at(data, &mut pos)?;

        // Cumulative commit stats
        let total_commit_size = read_u64_at(data, &mut pos)?;
        let total_asserts = read_u64_at(data, &mut pos)?;
        let total_retracts = read_u64_at(data, &mut pos)?;

        // o_type table
        let otype_count = read_u32_at(data, &mut pos)? as usize;
        let mut o_type_table = Vec::with_capacity(otype_count);
        for _ in 0..otype_count {
            let o_type = read_u16_at(data, &mut pos)?;
            let dk_byte = read_u8_at(data, &mut pos)?;
            let decode_kind = DecodeKind::from_u8(dk_byte)
                .ok_or_else(|| io_err(&format!("root v6: unknown decode_kind {dk_byte}")))?;
            let entry_flags = read_u8_at(data, &mut pos)?;
            let datatype_iri = if entry_flags & 1 != 0 {
                Some(read_string(data, &mut pos)?)
            } else {
                None
            };
            let dict_family =
                if entry_flags & 2 != 0 {
                    let df_byte = read_u8_at(data, &mut pos)?;
                    Some(DictFamily::from_u8(df_byte).ok_or_else(|| {
                        io_err(&format!("root v6: unknown dict_family {df_byte}"))
                    })?)
                } else {
                    None
                };
            o_type_table.push(OTypeTableEntry {
                o_type,
                decode_kind,
                datatype_iri,
                dict_family,
            });
        }

        // Default graph routing (V3 keys)
        let order_count = read_u8_at(data, &mut pos)? as usize;
        let mut default_graph_orders = Vec::with_capacity(order_count);
        for _ in 0..order_count {
            let order_id = read_u8_at(data, &mut pos)?;
            let order = RunSortOrder::from_wire_id(order_id)
                .ok_or_else(|| io_err(&format!("root v6: invalid order_id {order_id}")))?;
            let leaf_count = read_u32_at(data, &mut pos)? as usize;
            let mut leaves = Vec::with_capacity(leaf_count.min(data.len()));
            for _ in 0..leaf_count {
                let first_key = read_run_record_v2(data, &mut pos, narrow_keys)?;
                let last_key = read_run_record_v2(data, &mut pos, narrow_keys)?;
                let row_count = read_u64_at(data, &mut pos)?;
                let leaf_cid = read_cid(data, &mut pos)?;
                let has_sidecar = read_u8_at(data, &mut pos)?;
                let sidecar_cid = if has_sidecar != 0 {
                    Some(read_cid(data, &mut pos)?)
                } else {
                    None
                };
                leaves.push(LeafEntry {
                    first_key,
                    last_key,
                    row_count,
                    leaf_cid,
                    sidecar_cid,
                });
            }
            default_graph_orders.push(DefaultGraphOrder { order, leaves });
        }

        // Named graph routing
        let named_count = read_graph_width(data, &mut pos, wide)? as usize;
        let mut named_graphs = Vec::with_capacity(named_count.min(data.len()));
        for _ in 0..named_count {
            let g_id = read_graph_width(data, &mut pos, wide)?;
            let ng_order_count = read_u8_at(data, &mut pos)? as usize;
            let mut orders = Vec::with_capacity(ng_order_count);
            for _ in 0..ng_order_count {
                let oid = read_u8_at(data, &mut pos)?;
                let order = RunSortOrder::from_wire_id(oid).ok_or_else(|| {
                    io_err(&format!("root v6: invalid named graph order_id {oid}"))
                })?;
                let branch_cid = read_cid(data, &mut pos)?;
                orders.push((order, branch_cid));
            }
            named_graphs.push(NamedGraphRouting { g_id, orders });
        }

        // Pool routing
        let pool = if flags_ext & Self::FLAG_EXT_HAS_POOL != 0 {
            let member_count = read_u32_at(data, &mut pos)? as usize;
            ensure_bytes(data, pos, member_count * 12, "pool members")?;
            let mut members = Vec::with_capacity(member_count);
            for _ in 0..member_count {
                members.push(PoolMember {
                    g_id: read_u32_at(data, &mut pos)?,
                    rows: read_u32_at(data, &mut pos)?,
                    history: read_u32_at(data, &mut pos)?,
                });
            }
            members.sort_unstable_by_key(|m| m.g_id);
            let order_count = read_u8_at(data, &mut pos)? as usize;
            let mut orders = Vec::with_capacity(order_count);
            for _ in 0..order_count {
                let oid = read_u8_at(data, &mut pos)?;
                let order = RunSortOrder::from_wire_id(oid)
                    .filter(|o| o.is_pooled())
                    .ok_or_else(|| io_err(&format!("root v6: invalid pool order_id {oid}")))?;
                orders.push((order, read_cid(data, &mut pos)?));
            }
            let delta_count = read_u8_at(data, &mut pos)? as usize;
            let mut deltas = Vec::with_capacity(delta_count);
            for _ in 0..delta_count {
                let oid = read_u8_at(data, &mut pos)?;
                let order = RunSortOrder::from_wire_id(oid)
                    .filter(|o| o.is_pooled() && *o != RunSortOrder::Gspo)
                    .ok_or_else(|| io_err(&format!("root v6: invalid delta order_id {oid}")))?;
                let run_count = read_u16_at(data, &mut pos)? as usize;
                let mut runs = Vec::with_capacity(run_count);
                for _ in 0..run_count {
                    let cid = read_cid(data, &mut pos)?;
                    runs.push(PoolDeltaRun {
                        cid,
                        events: read_u32_at(data, &mut pos)?,
                    });
                }
                deltas.push((order, runs));
            }
            Some(PoolRouting {
                members,
                orders,
                deltas,
            })
        } else {
            None
        };

        // Optional sections
        let stats = if flags & Self::FLAG_HAS_STATS != 0 {
            let stats_len = read_u32_at(data, &mut pos)? as usize;
            ensure_bytes(data, pos, stats_len, "stats section")?;
            let (stats, _) = stats_wire::decode_stats_with_len(
                &data[pos..pos + stats_len],
                stats_wire::GraphWidth::for_root_version(version),
            )?;
            pos += stats_len;
            Some(stats)
        } else {
            None
        };

        let schema = if flags & Self::FLAG_HAS_SCHEMA != 0 {
            let schema_len = read_u32_at(data, &mut pos)? as usize;
            ensure_bytes(data, pos, schema_len, "schema section")?;
            let (schema, _) = stats_wire::decode_schema_with_len(&data[pos..pos + schema_len])?;
            pos += schema_len;
            Some(schema)
        } else {
            None
        };

        let prev_index = if flags & Self::FLAG_HAS_PREV_INDEX != 0 {
            let t = read_i64_at(data, &mut pos)?;
            let id = read_cid(data, &mut pos)?;
            Some(BinaryPrevIndexRef { t, id })
        } else {
            None
        };

        let garbage = if flags & Self::FLAG_HAS_GARBAGE != 0 {
            let id = read_cid(data, &mut pos)?;
            Some(BinaryGarbageRef { id })
        } else {
            None
        };

        let sketch_ref = if flags & Self::FLAG_HAS_SKETCH != 0 {
            Some(read_cid(data, &mut pos)?)
        } else {
            None
        };

        let legacy_annotation_arena = if flags & Self::FLAG_LEGACY_ANNOTATION_ARENA != 0 {
            let len = read_u32_at(data, &mut pos)? as usize;
            ensure_bytes(data, pos, len, "legacy annotation arena section")?;
            let arena =
                ciborium::de::from_reader::<LegacyAnnotationArena, _>(&data[pos..pos + len])
                    .map_err(|e| io_err(&format!("legacy annotation arena decode: {e}")))?;
            pos += len;
            Some(arena)
        } else {
            None
        };

        let term_dict = if wide && flags_ext & Self::FLAG_EXT_HAS_TERM_DICT != 0 {
            Some(read_term_dict_refs(data, &mut pos)?)
        } else {
            None
        };

        let graph_drops = if flags_ext & Self::FLAG_EXT_GRAPH_DROPS != 0 {
            fluree_db_core::graph_registry::decode_graph_drops(
                data,
                &mut pos,
                stats_wire::GraphWidth::for_root_version(version),
            )?
        } else {
            Vec::new()
        };

        let stats_store = if wide && data[7] & Self::FLAG_EXT2_HAS_STATS_STORE != 0 {
            Some(read_stats_store_refs(data, &mut pos)?)
        } else {
            None
        };
        let class_store = if wide && data[7] & Self::FLAG_EXT2_CLASS_DETAIL_IN_STORE != 0 {
            Some(read_class_store_refs(data, &mut pos)?)
        } else {
            None
        };
        let mut stats = stats;
        if let Some(stats) = stats.as_mut() {
            if stats_store.is_some() && data[7] & Self::FLAG_EXT2_GRAPH_STATS_IN_STORE != 0 {
                stats.mark_graphs_in_store();
            }
            if class_store.is_some() {
                stats.class_placement = if data[7] & Self::FLAG_EXT2_CLASS_UNION_IN_STORE != 0 {
                    stats.classes = None;
                    ClassPlacement::AllInStore
                } else {
                    ClassPlacement::DetailInStore
                };
            }
        }

        let import_ordered_string_ids = if wide && data[7] & Self::FLAG_EXT2_ORDERED_STRING_IDS != 0
        {
            read_u32_at(data, &mut pos)?
        } else {
            0
        };

        // All optional sections consumed. `pos` should now equal the
        // input length — anything else means a future format added
        // bytes after the last section, or the writer emitted
        // garbage. Surfacing this here keeps decode strict and makes
        // appending a new section a deliberate change rather than a
        // silent compatibility break.
        if pos != data.len() {
            return Err(io_err(&format!(
                "root v6: trailing bytes after the last section ({} unread)",
                data.len() - pos
            )));
        }

        Ok(IndexRoot {
            ledger_id,
            index_t,
            base_t,
            subject_id_encoding,
            namespace_codes,
            predicate_sids,
            ns_split_mode,
            graph_iris,
            datatype_iris,
            language_tags,
            dict_refs,
            subject_watermarks,
            string_watermark,
            lex_sorted_string_ids,
            import_ordered_string_ids,
            decimal_encoding,
            num_big_typing,
            total_commit_size,
            total_asserts,
            total_retracts,
            graph_arenas,
            o_type_table,
            default_graph_orders,
            named_graphs,
            pool,
            stats,
            schema,
            prev_index,
            garbage,
            sketch_ref,
            stats_store,
            class_store,
            has_annotations,
            legacy_annotation_arena,
            term_dict,
            has_list_meta,
            graph_drops,
        })
    }
    /// Collect all CAS content-artifact CIDs referenced **directly** by this root.
    ///
    /// Returns CIDs that the root references inline — without reading any
    /// branch manifests from storage. Specifically:
    /// - Dict pack + dict tree CIDs (forward + reverse).
    /// - Per-graph arena CIDs (numbig, vectors, spatial, fulltext).
    /// - Default-graph inline leaf CIDs and their sidecar CIDs.
    /// - Named-graph **branch** CIDs (the leaves they route to are NOT included).
    /// - A legacy annotation arena's two **branch** CIDs (the leaves behind
    ///   them are NOT included).
    /// - Sketch CID, or the statistics store's hot object and segments.
    ///
    /// Does NOT include the root's own CID or the garbage manifest CID.
    ///
    /// Callers that need leaf CIDs sitting behind branches (see
    /// [`Self::branches`]) or legacy arena branches must fetch + decode those
    /// manifests from storage. See
    /// [`crate::collect_root_cas_ids_expanded`] (strict) and
    /// [`crate::collect_root_cas_ids_expanded_tolerant`] (best-effort) for
    /// the shared expansion helpers.
    /// Every branch manifest the root routes to — each named graph's own
    /// orders and the pooled tree's — with the tree it belongs to. The one
    /// enumeration every walk of the root's physical artifacts builds on
    /// (reachability, GC, pack, drop). Default-graph orders are inline
    /// leaves, not branches.
    pub fn branches(&self) -> impl Iterator<Item = (BranchTree, RunSortOrder, &ContentId)> {
        self.named_graphs
            .iter()
            .flat_map(|ng| {
                ng.orders
                    .iter()
                    .map(move |(order, cid)| (BranchTree::Graph(ng.g_id), *order, cid))
            })
            .chain(self.pool.iter().flat_map(|pool| {
                pool.orders
                    .iter()
                    .map(|(order, cid)| (BranchTree::Pool, *order, cid))
            }))
    }

    /// Every delta run of the pooled tree's secondary orders.
    pub fn pool_delta_runs(&self) -> impl Iterator<Item = &PoolDeltaRun> {
        self.pool
            .iter()
            .flat_map(|pool| pool.deltas.iter().flat_map(|(_, runs)| runs))
    }

    pub fn all_cas_ids(&self) -> Vec<ContentId> {
        let mut ids = Vec::new();

        // Forward dict pack CIDs
        for entry in &self.dict_refs.forward_packs.string_fwd_packs {
            ids.push(entry.pack_cid.clone());
        }
        for (_, ns_packs) in &self.dict_refs.forward_packs.subject_fwd_ns_packs {
            for entry in ns_packs {
                ids.push(entry.pack_cid.clone());
            }
        }

        // Reverse dict tree CIDs
        for tree in [
            &self.dict_refs.subject_reverse,
            &self.dict_refs.string_reverse,
        ] {
            ids.push(tree.branch.clone());
            ids.extend(tree.leaves.iter().cloned());
        }

        // Per-graph arenas (numbig, vectors, spatial, fulltext)
        for ga in &self.graph_arenas {
            for nb in &ga.numbig {
                ids.extend(nb.cids().cloned());
            }
            for vdr in &ga.vectors {
                ids.push(vdr.manifest.clone());
                ids.extend(vdr.shards.iter().cloned());
            }
            for sar in &ga.spatial {
                ids.push(sar.root_cid.clone());
                ids.push(sar.manifest.clone());
                ids.push(sar.arena.clone());
                ids.extend(sar.leaflets.iter().cloned());
            }
            for ftr in &ga.fulltext {
                ids.push(ftr.arena_cid.clone());
            }
        }

        // Default graph inline leaves + sidecar CIDs
        for dgo in &self.default_graph_orders {
            for leaf in &dgo.leaves {
                ids.push(leaf.leaf_cid.clone());
                if let Some(ref sidecar) = leaf.sidecar_cid {
                    ids.push(sidecar.clone());
                }
            }
        }

        ids.extend(self.branches().map(|(_, _, cid)| cid.clone()));
        ids.extend(self.pool_delta_runs().map(|run| run.cid.clone()));

        // Sketch, or the statistics store that replaces it
        if let Some(ref sketch) = self.sketch_ref {
            ids.push(sketch.clone());
        }
        if let Some(ref store) = self.stats_store {
            ids.extend(store.cids().cloned());
        }
        if let Some(ref store) = self.class_store {
            ids.extend(store.cids().cloned());
        }

        if let Some(ref arena) = self.legacy_annotation_arena {
            ids.extend(arena.branches().cloned());
        }

        // Triple-term dictionary: forward packs + both reverse trees.
        if let Some(ref td) = self.term_dict {
            for (_, packs) in &td.forward_packs {
                ids.extend(packs.iter().map(|e| e.pack_cid.clone()));
            }
            for tree in std::iter::once(&td.reverse).chain(&td.object_reverse) {
                ids.push(tree.branch.clone());
                ids.extend(tree.leaves.iter().cloned());
            }
        }

        ids.sort();
        ids.dedup();
        ids
    }
}

// ============================================================================
// Shared arena encode/decode
// ============================================================================

fn write_graph_arenas_v5(buf: &mut Vec<u8>, ga: &GraphArenaRefs, wide: bool) {
    // numbig: v5 lists each arena's chunks with their entry counts; `main`'s
    // v2 layout holds one blob per arena.
    buf.extend_from_slice(&(ga.numbig.len() as u16).to_le_bytes());
    for nb in &ga.numbig {
        buf.extend_from_slice(&nb.p_id.to_le_bytes());
        if wide {
            buf.extend_from_slice(&(nb.chunks.len() as u32).to_le_bytes());
            for chunk in &nb.chunks {
                buf.extend_from_slice(&chunk.entries.to_le_bytes());
                write_cid(buf, &chunk.cid);
            }
        } else {
            let [chunk] = nb.chunks.as_slice() else {
                panic!("main's layout holds one NumBig blob per arena");
            };
            write_cid(buf, &chunk.cid);
        }
    }
    // vectors
    buf.extend_from_slice(&(ga.vectors.len() as u16).to_le_bytes());
    for vdr in &ga.vectors {
        buf.extend_from_slice(&vdr.p_id.to_le_bytes());
        write_cid(buf, &vdr.manifest);
        buf.extend_from_slice(&(vdr.shards.len() as u16).to_le_bytes());
        for shard_cid in &vdr.shards {
            write_cid(buf, shard_cid);
        }
    }
    // spatial
    buf.extend_from_slice(&(ga.spatial.len() as u16).to_le_bytes());
    for sar in &ga.spatial {
        buf.extend_from_slice(&sar.p_id.to_le_bytes());
        write_cid(buf, &sar.root_cid);
        write_cid(buf, &sar.manifest);
        write_cid(buf, &sar.arena);
        buf.extend_from_slice(&(sar.leaflets.len() as u16).to_le_bytes());
        for leaf_cid in &sar.leaflets {
            write_cid(buf, leaf_cid);
        }
    }
    // fulltext (v6 v2: adds lang_id per entry, sorted by (p_id, lang_id))
    buf.extend_from_slice(&(ga.fulltext.len() as u16).to_le_bytes());
    for ftr in &ga.fulltext {
        buf.extend_from_slice(&ftr.p_id.to_le_bytes());
        buf.extend_from_slice(&ftr.lang_id.to_le_bytes());
        write_cid(buf, &ftr.arena_cid);
    }
}

/// A graph id or graph count: 16-bit in `main`'s v2 roots, 32-bit in v5.
fn read_graph_width(data: &[u8], pos: &mut usize, wide: bool) -> io::Result<u32> {
    if wide {
        read_u32_at(data, pos)
    } else {
        read_u16_at(data, pos).map(u32::from)
    }
}

fn read_graph_arenas_v5(data: &[u8], pos: &mut usize, wide: bool) -> io::Result<GraphArenaRefs> {
    let g_id = read_graph_width(data, pos, wide)?;
    // numbig
    let nb_count = read_u16_at(data, pos)? as usize;
    let mut numbig = Vec::with_capacity(nb_count);
    for _ in 0..nb_count {
        let p_id = read_u32_at(data, pos)?;
        let chunks = if wide {
            let chunk_count = read_u32_at(data, pos)? as usize;
            let mut chunks = Vec::with_capacity(chunk_count.min(1024));
            for _ in 0..chunk_count {
                let entries = read_u32_at(data, pos)?;
                let cid = read_cid(data, pos)?;
                chunks.push(NumBigChunkRef { cid, entries });
            }
            chunks
        } else {
            vec![NumBigChunkRef {
                cid: read_cid(data, pos)?,
                entries: 0,
            }]
        };
        numbig.push(NumBigArenaRef { p_id, chunks });
    }
    // vectors
    let vec_count = read_u16_at(data, pos)? as usize;
    let mut vectors = Vec::with_capacity(vec_count);
    for _ in 0..vec_count {
        let p_id = read_u32_at(data, pos)?;
        let manifest = read_cid(data, pos)?;
        let shard_count = read_u16_at(data, pos)? as usize;
        let mut shards = Vec::with_capacity(shard_count);
        for _ in 0..shard_count {
            shards.push(read_cid(data, pos)?);
        }
        vectors.push(VectorDictRef {
            p_id,
            manifest,
            shards,
        });
    }
    // spatial
    let sp_count = read_u16_at(data, pos)? as usize;
    let mut spatial = Vec::with_capacity(sp_count);
    for _ in 0..sp_count {
        let p_id = read_u32_at(data, pos)?;
        let root_cid = read_cid(data, pos)?;
        let manifest = read_cid(data, pos)?;
        let arena = read_cid(data, pos)?;
        let leaf_count = read_u16_at(data, pos)? as usize;
        let mut leaflets = Vec::with_capacity(leaf_count);
        for _ in 0..leaf_count {
            leaflets.push(read_cid(data, pos)?);
        }
        spatial.push(SpatialArenaRef {
            p_id,
            root_cid,
            manifest,
            arena,
            leaflets,
        });
    }
    // fulltext (v6 v2: includes lang_id)
    let ft_count = read_u16_at(data, pos)? as usize;
    let mut fulltext = Vec::with_capacity(ft_count);
    for _ in 0..ft_count {
        let p_id = read_u32_at(data, pos)?;
        let lang_id = read_u16_at(data, pos)?;
        let arena_cid = read_cid(data, pos)?;
        fulltext.push(FulltextArenaRef {
            p_id,
            lang_id,
            arena_cid,
        });
    }
    Ok(GraphArenaRefs {
        g_id,
        numbig,
        vectors,
        spatial,
        fulltext,
    })
}

/// Read a V2 run record at the current position: 34 bytes, or the 30 of a
/// root whose artifacts store a 32-bit `o_i` (`narrow`).
fn read_run_record_v2(data: &[u8], pos: &mut usize, narrow: bool) -> io::Result<RunRecordV2> {
    let len = if narrow {
        RECORD_V2_NARROW_WIRE_SIZE
    } else {
        RECORD_V2_WIRE_SIZE
    };
    ensure_bytes(data, *pos, len, "RunRecordV2")?;
    let bytes = &data[*pos..*pos + len];
    let rec = if narrow {
        RunRecordV2::read_run_le_narrow(bytes.try_into().unwrap())
    } else {
        RunRecordV2::read_run_le(bytes.try_into().unwrap())
    };
    *pos += len;
    Ok(rec)
}

#[cfg(test)]
mod tests {
    use super::super::wire_helpers::{DictPackRefs, DictRefs, DictTreeRefs, PackBranchEntry};
    use super::*;
    use crate::format::run_record::LIST_INDEX_NONE;
    use fluree_db_core::subject_id::SubjectId;
    use fluree_vocab::{rdf, xsd};

    /// Build a minimal IndexRoot for testing.
    fn minimal_root_v6() -> IndexRoot {
        // Create a dummy CID for dict refs
        let dummy_cid = ContentId::from_address_digest(
            fluree_db_core::content_kind::CODEC_FLUREE_DICT_BLOB,
            &fluree_db_core::sha256_hex(b"dummy"),
        )
        .unwrap();

        IndexRoot {
            ledger_id: "test:main".to_string(),
            index_t: 42,
            base_t: 0,
            subject_id_encoding: fluree_db_core::SubjectIdEncoding::Narrow,
            namespace_codes: {
                let mut m = BTreeMap::new();
                m.insert(0, "http://example.org/".to_string());
                m
            },
            predicate_sids: vec![(0, "name".to_string()), (0, "age".to_string())],
            graph_iris: vec![],
            datatype_iris: vec![xsd::STRING.to_string(), xsd::INTEGER.to_string()],
            language_tags: vec!["en".to_string()],
            dict_refs: DictRefs {
                forward_packs: DictPackRefs {
                    string_fwd_packs: vec![PackBranchEntry {
                        first_id: 0,
                        last_id: 100,
                        pack_cid: dummy_cid.clone(),
                    }],
                    subject_fwd_ns_packs: vec![(
                        0u16,
                        vec![PackBranchEntry {
                            first_id: 0,
                            last_id: 50,
                            pack_cid: dummy_cid.clone(),
                        }],
                    )],
                },
                subject_reverse: DictTreeRefs {
                    branch: dummy_cid.clone(),
                    leaves: vec![dummy_cid.clone()],
                },
                string_reverse: DictTreeRefs {
                    branch: dummy_cid.clone(),
                    leaves: vec![dummy_cid.clone()],
                },
            },
            subject_watermarks: vec![50],
            string_watermark: 100,
            lex_sorted_string_ids: false,
            import_ordered_string_ids: 0,
            total_commit_size: 1024,
            total_asserts: 10,
            total_retracts: 0,
            graph_arenas: vec![],
            o_type_table: IndexRoot::build_o_type_table(&[], &["en".to_string()]),
            default_graph_orders: vec![],
            named_graphs: vec![],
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
            ns_split_mode: fluree_db_core::ns_encoding::NsSplitMode::default(),
            decimal_encoding: fluree_db_core::DecimalEncoding::ArenaOnly,
            num_big_typing: fluree_db_core::NumBigTyping::Declared,
            pool: None,
            class_store: None,
        }
    }

    #[test]
    fn fir6_round_trip_minimal() {
        let root = minimal_root_v6();
        let bytes = root.encode();

        assert_eq!(&bytes[0..4], b"FIR6");
        assert_eq!(bytes[4], ROOT_V6_VERSION_V5);
        assert_eq!(bytes[5], 0); // no optional sections

        let decoded = IndexRoot::decode(&bytes).unwrap();
        assert_eq!(
            decoded.decimal_encoding(),
            fluree_db_core::DecimalEncoding::ArenaOnly
        );
        assert_eq!(decoded.ledger_id, "test:main");
        assert_eq!(decoded.index_t, 42);
        assert_eq!(decoded.base_t, 0);
        assert_eq!(decoded.namespace_codes.len(), 1);
        assert_eq!(decoded.predicate_sids.len(), 2);
        assert_eq!(decoded.language_tags, vec!["en"]);
        assert_eq!(decoded.o_type_table.len(), root.o_type_table.len());
        assert_eq!(decoded.default_graph_orders.len(), 0);
        assert_eq!(decoded.named_graphs.len(), 0);
        assert!(decoded.stats.is_none());
        assert!(decoded.legacy_annotation_arena.is_none());
    }

    /// An earlier alpha's v5 root carries the monolithic sketch the statistics
    /// store replaced, or no statistics store at all: it decodes, but is not
    /// of the format this build writes, so its ledger's next build is a full
    /// rebuild.
    #[test]
    fn a_v5_root_without_a_stats_store_is_not_current() {
        use fluree_db_core::ContentKind;
        let mut root = minimal_root_v6();
        assert!(
            !is_current_format(&root.encode()),
            "neither sketch nor store"
        );
        root.sketch_ref = Some(ContentId::new(ContentKind::StatsSketch, b"sketch"));
        let bytes = root.encode();
        assert!(!is_current_format(&bytes), "a sketch");
        assert_eq!(
            IndexRoot::decode(&bytes).unwrap().sketch_ref,
            root.sketch_ref
        );
        root.sketch_ref = None;
        root.stats_store = Some(StatsStoreRefs::default());
        let bytes = root.encode();
        assert!(is_current_format(&bytes), "an empty store");
        assert_eq!(
            IndexRoot::decode(&bytes).unwrap().stats_store,
            root.stats_store
        );
    }

    /// The statistics store references round-trip after the last other
    /// section, and GC sees the hot object and every segment.
    #[test]
    fn stats_store_refs_round_trip_and_reach_gc() {
        use fluree_db_core::ContentKind;
        let cid = |tag: &[u8]| ContentId::new(ContentKind::StatsSketch, tag);
        let refs = StatsStoreRefs {
            hot: Some(cid(b"hot")),
            segments: vec![
                crate::StatsSegmentRef {
                    first: (0, 0),
                    last: (811, 9),
                    entries: 40_000,
                    cid: cid(b"seg-0"),
                },
                crate::StatsSegmentRef {
                    first: (812, 3),
                    last: (1_500, 2),
                    entries: 38_500,
                    cid: cid(b"seg-1"),
                },
            ],
        };
        let mut root = minimal_root_v6();
        root.graph_drops = vec![(
            9,
            fluree_db_core::GraphDrop {
                floor: 5,
                revived: None,
            },
        )];
        root.stats_store = Some(refs.clone());
        let bytes = root.encode();
        let decoded = IndexRoot::decode(&bytes).unwrap();
        assert_eq!(decoded.stats_store, Some(refs.clone()));
        fluree_db_core::LedgerSnapshot::from_root_bytes(&bytes).expect("core metadata decode");
        assert_eq!(decoded.graph_drops, root.graph_drops);
        let ids = decoded.all_cas_ids();
        for c in refs.cids() {
            assert!(ids.contains(c), "{c} unreachable");
        }

        root.stats_store = Some(StatsStoreRefs::default());
        let decoded = IndexRoot::decode(&root.encode()).unwrap();
        assert_eq!(decoded.stats_store, Some(StatsStoreRefs::default()));

        root.stats_store = None;
        let decoded = IndexRoot::decode(&root.encode()).unwrap();
        assert_eq!(decoded.stats_store, None);
    }

    /// Class tables round-trip in each placement, through both root
    /// decoders: inline per graph; per-graph tables in the store with the
    /// union in the stats section; both in the store, the union unknown
    /// until read from it. The class store's objects reach GC.
    #[test]
    fn class_tables_round_trip_in_each_placement() {
        use crate::format::class_store::ClassKey;
        use crate::{ClassSegmentRef, ClassStoreRefs};
        use fluree_db_core::index_stats::{ClassPlacement, ClassStatEntry};
        use fluree_db_core::{ContentKind, Sid};
        let class = |n: &str, count| ClassStatEntry {
            class_sid: Sid::new(100, n),
            count,
            properties: Vec::new(),
        };
        let cid = |tag: &[u8]| ContentId::new(ContentKind::StatsSketch, tag);
        let refs = ClassStoreRefs {
            hot: Some(cid(b"class-hot")),
            segments: vec![ClassSegmentRef {
                first: ClassKey {
                    g_id: 0,
                    class: Sid::new(100, "Org"),
                },
                last: ClassKey {
                    g_id: 9,
                    class: Sid::new(100, "Person"),
                },
                records: 2,
                cid: cid(b"class-seg"),
            }],
        };
        let union = vec![class("Org", 3), class("Person", 5)];
        // A segment key with a name past u16 lengths reads back whole.
        let mut refs = refs;
        refs.segments[0].last.class = Sid::new(100, "P".repeat(70_000));
        let mut root = minimal_root_v6();
        root.stats_store = Some(StatsStoreRefs::default());

        root.stats = Some(IndexStats {
            flakes: 8,
            classes: Some(union.clone()),
            graph_classes: Some(vec![(0, union.clone().into())]),
            class_placement: ClassPlacement::Inline,
            ..Default::default()
        });
        let bytes = root.encode();
        let stats = IndexRoot::decode(&bytes).unwrap().stats.unwrap();
        assert_eq!(stats.class_placement, ClassPlacement::Inline);
        assert_eq!(stats.classes.as_deref(), Some(union.as_slice()));
        assert_eq!(stats.per_graph_classes().count(), 1);

        for placement in [ClassPlacement::DetailInStore, ClassPlacement::AllInStore] {
            root.class_store = Some(refs.clone());
            root.stats = Some(IndexStats {
                flakes: 8,
                classes: Some(union.clone()),
                graph_classes: Some(Vec::new()),
                class_placement: placement,
                ..Default::default()
            });
            let bytes = root.encode();
            let decoded = IndexRoot::decode(&bytes).unwrap();
            assert_eq!(decoded.class_store, Some(refs.clone()));
            let ids = decoded.all_cas_ids();
            for c in refs.cids() {
                assert!(ids.contains(c), "{c} unreachable");
            }
            let core = fluree_db_core::LedgerSnapshot::from_root_bytes(&bytes)
                .expect("core metadata decode")
                .stats
                .expect("stats");
            for stats in [decoded.stats.unwrap(), (*core).clone()] {
                assert_eq!(stats.class_placement, placement);
                assert_eq!(stats.per_graph_classes().count(), 0, "{placement:?}");
                let expected = (placement == ClassPlacement::DetailInStore).then_some(&union);
                assert_eq!(stats.classes.as_ref(), expected, "{placement:?}");
            }
        }

        // A union known to hold no class reads back known, not unknown.
        root.class_store = Some(refs.clone());
        for union in [Some(Vec::new()), None] {
            root.stats = Some(IndexStats {
                flakes: 8,
                classes: union.clone(),
                graph_classes: Some(Vec::new()),
                class_placement: ClassPlacement::DetailInStore,
                ..Default::default()
            });
            let bytes = root.encode();
            let core = fluree_db_core::LedgerSnapshot::from_root_bytes(&bytes)
                .unwrap()
                .stats
                .unwrap();
            for stats in [
                IndexRoot::decode(&bytes).unwrap().stats.unwrap(),
                (*core).clone(),
            ] {
                assert_eq!(stats.classes, union, "{union:?}");
            }
        }
    }

    /// A root whose class placement and class store references disagree is
    /// never encoded: it would publish class statistics no reader can reach.
    #[test]
    #[should_panic(expected = "disagrees with the class store references")]
    fn a_class_placement_without_references_is_refused() {
        let mut root = minimal_root_v6();
        root.stats = Some(IndexStats {
            class_placement: fluree_db_core::index_stats::ClassPlacement::DetailInStore,
            ..Default::default()
        });
        root.encode();
    }

    /// Per-graph stats round-trip in either place: inline in the stats
    /// section, or left to the statistics store, which both decoders mark.
    #[test]
    fn per_graph_stats_round_trip_inline_or_in_the_store() {
        use fluree_db_core::index_stats::GraphStatsEntry;
        let mut root = minimal_root_v6();
        root.stats_store = Some(StatsStoreRefs::default());
        root.stats = Some(IndexStats {
            flakes: 3,
            graphs: Some(vec![GraphStatsEntry {
                g_id: 0,
                flakes: 3,
                size: 0,
                properties: Default::default(),
                classes: None,
            }]),
            ..Default::default()
        });
        let bytes = root.encode();
        let decoded = IndexRoot::decode(&bytes).unwrap().stats.unwrap();
        assert!(!decoded.graphs_unfilled());
        assert_eq!(decoded.graphs.map(|g| g.len()), Some(1));
        let snapshot = fluree_db_core::LedgerSnapshot::from_root_bytes(&bytes).unwrap();
        assert!(!snapshot.needs_graph_stats(), "inline stats need no fill");

        root.stats = Some(IndexStats {
            flakes: 3,
            graph_classes: Some(Vec::new()),
            ..Default::default()
        });
        let bytes = root.encode();
        let decoded = IndexRoot::decode(&bytes).unwrap().stats.unwrap();
        assert!(decoded.graphs_unfilled());
        let snapshot = fluree_db_core::LedgerSnapshot::from_root_bytes(&bytes).unwrap();
        assert!(snapshot.needs_graph_stats(), "the store holds them");
    }

    /// The term dictionary section round-trips with both reverse trees, the
    /// core metadata decoder walks past it, and GC sees every tree CID.
    #[test]
    fn fir6_round_trip_with_term_dict_trees() {
        let cid = |tag: &[u8]| ContentId::new(fluree_db_core::ContentKind::Commit, tag);
        let tree = |tag: &str| crate::format::wire_helpers::DictTreeRefs {
            branch: cid(format!("{tag}-branch").as_bytes()),
            leaves: vec![cid(format!("{tag}-leaf").as_bytes())],
        };
        let mut root = minimal_root_v6();
        root.term_dict = Some(crate::format::wire_helpers::TermDictRefs {
            forward_packs: vec![(
                7,
                vec![crate::format::wire_helpers::PackBranchEntry {
                    first_id: 0,
                    last_id: 3,
                    pack_cid: cid(b"pack"),
                }],
            )],
            reverse: tree("subject"),
            watermarks: vec![(7, 3)],
            term_count: 4,
            object_reverse: Some(tree("object")),
        });
        let bytes = root.encode();
        let decoded = IndexRoot::decode(&bytes).unwrap();
        assert_eq!(decoded.term_dict, root.term_dict);
        fluree_db_core::LedgerSnapshot::from_root_bytes(&bytes).expect("core metadata decode");

        let ids = root.all_cas_ids();
        for c in [
            "object-branch",
            "object-leaf",
            "subject-branch",
            "subject-leaf",
        ] {
            assert!(ids.contains(&cid(c.as_bytes())), "{c} unreachable");
        }
    }

    /// A root written while the annotation arena existed still loads: both
    /// decoders step over its section to the term dictionary after it, GC
    /// still reaches the arena's branches, and re-encoding drops it.
    #[test]
    fn fir6_decodes_a_legacy_annotation_arena_section() {
        #[derive(serde::Serialize)]
        struct Section {
            version: u8,
            max_t: i64,
            forward_branch_cid: ContentId,
            reverse_branch_cid: ContentId,
            stats: BTreeMap<&'static str, u64>,
        }
        let cid = |tag: &[u8]| ContentId::new(fluree_db_core::ContentKind::Commit, tag);
        let arena = LegacyAnnotationArena {
            forward_branch_cid: cid(b"fwd"),
            reverse_branch_cid: cid(b"rev"),
        };
        let mut section = Vec::new();
        ciborium::ser::into_writer(
            &Section {
                version: 1,
                max_t: 9,
                forward_branch_cid: arena.forward_branch_cid.clone(),
                reverse_branch_cid: arena.reverse_branch_cid.clone(),
                stats: BTreeMap::from([("forward_rows", 3)]),
            },
            &mut section,
        )
        .unwrap();

        let mut root = minimal_root_v6();
        root.has_annotations = true;
        let section_at = raw(&root.encode()).len();
        root.term_dict = Some(crate::format::wire_helpers::TermDictRefs {
            forward_packs: vec![],
            reverse: crate::format::wire_helpers::DictTreeRefs {
                branch: cid(b"term-branch"),
                leaves: vec![],
            },
            watermarks: vec![],
            term_count: 0,
            object_reverse: None,
        });
        let current = raw(&root.encode());
        let mut legacy = current[..section_at].to_vec();
        legacy[5] |= IndexRoot::FLAG_LEGACY_ANNOTATION_ARENA;
        legacy[6] |= 1 << 0; // the retired sticky bit legacy encoders set
        legacy.extend_from_slice(&(section.len() as u32).to_le_bytes());
        legacy.extend_from_slice(&section);
        legacy.extend_from_slice(&current[section_at..]);

        let decoded = IndexRoot::decode(&legacy).unwrap();
        assert_eq!(decoded.legacy_annotation_arena.as_ref(), Some(&arena));
        assert_eq!(decoded.term_dict, root.term_dict);
        assert!(decoded.has_annotations);
        let snap = fluree_db_core::LedgerSnapshot::from_root_bytes(&legacy)
            .expect("core metadata decode skips the section");
        assert!(snap.has_annotations);

        let ids = decoded.all_cas_ids();
        assert!(arena.branches().all(|branch| ids.contains(branch)));

        let reencoded = raw(&decoded.encode());
        assert_eq!(reencoded, current, "re-encoding drops the legacy section");
    }

    #[test]
    fn fir6_round_trip_graph_drops() {
        use fluree_db_core::GraphDrop;

        let drops = vec![
            (
                0,
                GraphDrop {
                    floor: 7,
                    revived: Some(7),
                },
            ),
            (
                4,
                GraphDrop {
                    floor: 9,
                    revived: None,
                },
            ),
        ];
        let plain = minimal_root_v6();
        assert_eq!(plain.encode()[6] & IndexRoot::FLAG_EXT_GRAPH_DROPS, 0);

        let mut root = minimal_root_v6();
        root.graph_drops = drops.clone();
        // The section comes last.
        let (plain_raw, raw) = (plain.encode_raw(true), root.encode_raw(true));
        assert_eq!(&raw[..plain_raw.len()][8..], &plain_raw[8..]);

        // Drops take bit 3 in a v5 root, beside a term dictionary, and in
        // `main`'s v2 root, with 16-bit graph ids.
        let mut with_term_dict = root.clone();
        with_term_dict.term_dict = Some(crate::format::wire_helpers::TermDictRefs {
            forward_packs: vec![],
            reverse: crate::format::wire_helpers::DictTreeRefs {
                branch: ContentId::new(fluree_db_core::ContentKind::Commit, b"branch"),
                leaves: vec![],
            },
            watermarks: vec![],
            term_count: 0,
            object_reverse: None,
        });
        for (bytes, term_dict) in [
            (root.encode(), false),
            (with_term_dict.encode(), true),
            (root.encode_main_layout(), false),
        ] {
            assert_ne!(bytes[6] & IndexRoot::FLAG_EXT_GRAPH_DROPS, 0);
            assert_eq!(bytes[6] & IndexRoot::FLAG_EXT_HAS_TERM_DICT != 0, term_dict);

            let decoded = IndexRoot::decode(&bytes).unwrap();
            assert_eq!(decoded.graph_drops, drops);
            assert_eq!(decoded.term_dict.is_some(), term_dict);

            let snap = fluree_db_core::LedgerSnapshot::from_root_bytes(&bytes).unwrap();
            assert!(!snap.graph_registry.visible_at(0, 6));
            assert!(snap.graph_registry.visible_at(0, 7));
            assert!(snap.graph_registry.is_dropped(4));
        }
    }

    #[test]
    fn snapshot_metadata_from_the_decoded_root_matches_the_metadata_decoder() {
        use fluree_db_core::index_stats::{ClassStatEntry, GraphStatsEntry};
        use fluree_db_core::sid::Sid;
        use fluree_db_core::LedgerSnapshot;

        let mut root = minimal_root_v6();
        root.base_t = 7;
        root.graph_iris = vec!["urn:g:txn".into(), "urn:g:config".into(), "urn:g:a".into()];
        root.subject_watermarks = vec![5, 9];
        root.string_watermark = 11;
        root.has_annotations = true;
        root.has_list_meta = Some(true);
        root.stats = Some(IndexStats {
            graph_classes: None,
            flakes: 3,
            size: 30,
            properties: None,
            classes: None,
            graphs: Some(vec![GraphStatsEntry {
                g_id: 0,
                flakes: 3,
                size: 30,
                properties: vec![].into(),
                classes: Some(
                    vec![ClassStatEntry {
                        class_sid: Sid::new(0, "Person"),
                        count: 2,
                        properties: vec![],
                    }]
                    .into(),
                ),
            }]),
            historical_since_t: Some(0),
            links: None,
            class_placement: Default::default(),
        });
        root.schema = Some(IndexSchema {
            t: 4,
            ..Default::default()
        });
        root.prev_index = Some(BinaryPrevIndexRef {
            t: 7,
            id: ContentId::new(fluree_db_core::ContentKind::IndexRoot, b"replaced root"),
        });
        let bytes = root.encode();

        let view = |s: &LedgerSnapshot| {
            let namespaces: BTreeMap<_, _> = s.namespaces().iter().collect();
            let graphs: Vec<_> = s.graph_registry.iter_entries().collect();
            format!(
                "{:?}",
                (
                    &s.ledger_id,
                    s.t,
                    s.base_t,
                    namespaces,
                    s.ns_split_mode(),
                    &s.stats,
                    &s.schema,
                    &s.subject_watermarks,
                    s.string_watermark,
                    graphs,
                    s.has_annotations,
                    s.has_list_meta,
                )
            )
        };
        let root_id = ContentId::new(fluree_db_core::ContentKind::IndexRoot, &bytes);
        let from_bytes = LedgerSnapshot::from_root(&root_id, &bytes).unwrap();
        let mut decoded = IndexRoot::decode(&bytes).unwrap();
        let from_root =
            LedgerSnapshot::new_meta(decoded.take_snapshot_metadata(&root_id).unwrap()).unwrap();
        assert_eq!(from_root.index_root_id(), Some(&root_id));
        assert_eq!(from_root.index_root_id(), from_bytes.index_root_id());
        assert_eq!(view(&from_root), view(&from_bytes));
        assert!(from_root.stats.is_some() && from_root.schema.is_some());
        let replaced = root.prev_index.map(|prev| prev.id);
        assert_eq!(
            (&from_root.prev_index, &from_bytes.prev_index),
            (&replaced, &replaced)
        );
        assert!(
            decoded.stats.is_none() && decoded.schema.is_none(),
            "stats and schema move into the snapshot rather than being copied"
        );
    }

    #[test]
    fn fir6_round_trip_has_list_meta_three_state() {
        // Two bits in the extended-flags byte: TRACKED distinguishes a
        // root that observed its rows from a legacy root whose byte is
        // simply zero, so "untracked" never decodes as "no lists".
        let mut root = minimal_root_v6();
        root.has_list_meta = None;
        let bytes_none = root.encode();
        assert_eq!(bytes_none[6] & IndexRoot::FLAG_EXT_LIST_META_TRACKED, 0);
        assert_eq!(IndexRoot::decode(&bytes_none).unwrap().has_list_meta, None);

        root.has_list_meta = Some(false);
        let bytes_false = root.encode();
        assert_ne!(bytes_false[6] & IndexRoot::FLAG_EXT_LIST_META_TRACKED, 0);
        assert_eq!(bytes_false[6] & IndexRoot::FLAG_EXT_HAS_LIST_META, 0);
        assert_eq!(
            IndexRoot::decode(&bytes_false).unwrap().has_list_meta,
            Some(false)
        );
        assert_eq!(
            fluree_db_core::LedgerSnapshot::from_root_bytes(&bytes_false)
                .unwrap()
                .has_list_meta,
            Some(false),
            "metadata-only decode agrees"
        );

        root.has_list_meta = Some(true);
        let bytes_true = root.encode();
        assert_ne!(bytes_true[6] & IndexRoot::FLAG_EXT_HAS_LIST_META, 0);
        assert_eq!(
            IndexRoot::decode(&bytes_true).unwrap().has_list_meta,
            Some(true)
        );
        assert_eq!(
            fluree_db_core::LedgerSnapshot::from_root_bytes(&bytes_true)
                .unwrap()
                .has_list_meta,
            Some(true)
        );

        // Legacy: a zeroed extended-flags byte decodes to untracked.
        let mut bytes_legacy = raw(&bytes_true);
        bytes_legacy[6] = 0;
        assert_eq!(
            IndexRoot::decode(&bytes_legacy).unwrap().has_list_meta,
            None
        );
        assert_eq!(
            fluree_db_core::LedgerSnapshot::from_root_bytes(&bytes_legacy)
                .unwrap()
                .has_list_meta,
            None
        );
    }

    /// The uncompressed encoding, the layout roots had before compression.
    fn raw(bytes: &[u8]) -> Vec<u8> {
        fluree_db_core::fir6_frame::inflate(bytes)
            .unwrap()
            .into_owned()
    }

    /// An import's root has every string id in order and says so with its
    /// flag alone. Once a build has added strings, the root carries how many
    /// the import ordered, in a last section both decoders read; a root with
    /// none to carry is the bytes it always was.
    #[test]
    fn the_import_ordered_string_ids_round_trip() {
        let mut root = minimal_root_v6();
        root.string_watermark = 99;
        let never_imported = root.encode();
        assert_eq!(
            IndexRoot::decode(&never_imported)
                .unwrap()
                .ordered_string_ids(),
            0
        );

        root.lex_sorted_string_ids = true;
        let imported = root.encode();
        assert_eq!(
            raw(&imported)[7] & IndexRoot::FLAG_EXT2_ORDERED_STRING_IDS,
            0
        );
        assert_eq!(
            IndexRoot::decode(&imported).unwrap().ordered_string_ids(),
            100
        );

        root.import_ordered_string_ids = root.ordered_string_ids();
        root.lex_sorted_string_ids = false;
        root.string_watermark = 140;
        let built = root.encode();
        assert_ne!(raw(&built)[7] & IndexRoot::FLAG_EXT2_ORDERED_STRING_IDS, 0);
        let decoded = IndexRoot::decode(&built).unwrap();
        assert!(!decoded.lex_sorted_string_ids);
        assert_eq!(decoded.ordered_string_ids(), 100);
        fluree_db_core::LedgerSnapshot::from_root_bytes(&built)
            .expect("the metadata decoder reads past the section");

        root.import_ordered_string_ids = 0;
        root.string_watermark = 99;
        assert_eq!(root.encode(), never_imported);
    }

    #[test]
    fn fir6_rejects_trailing_bytes() {
        // A future format extension that appended bytes after the
        // last section must not silently load on this build.
        // Both decode paths reject the stray byte explicitly.
        let bytes = minimal_root_v6().encode();
        let mut tampered = raw(&bytes);
        tampered.push(0xff);
        let err = IndexRoot::decode(&tampered).expect_err("trailing byte must be rejected");
        assert!(err.to_string().contains("trailing bytes"), "got: {err}");
        let err = fluree_db_core::LedgerSnapshot::from_root_bytes(&tampered)
            .expect_err("metadata path must reject trailing bytes too");
        assert!(err.to_string().contains("trailing bytes"), "got: {err}");

        // After the compressed body, too.
        let mut tampered = bytes;
        tampered.push(0xff);
        assert!(IndexRoot::decode(&tampered).is_err());
        assert!(fluree_db_core::LedgerSnapshot::from_root_bytes(&tampered).is_err());
    }

    #[test]
    fn fir6_decimal_encoding_version_round_trip() {
        use fluree_db_core::DecimalEncoding;

        // Every root is written v5; the decimal policy is a flag on it.
        for encoding in [DecimalEncoding::ArenaOnly, DecimalEncoding::InlineWhenFits] {
            let mut root = minimal_root_v6();
            root.decimal_encoding = encoding;
            let bytes = root.encode();
            assert_eq!(bytes[4], ROOT_V6_VERSION_V5);
            assert_ne!(
                bytes[6] & fluree_db_core::fir6_frame::FLAG_EXT_COMPRESSED,
                0
            );
            assert_eq!(
                IndexRoot::decode(&bytes).unwrap().decimal_encoding(),
                encoding
            );
        }
    }

    /// A `main` (v2) root decodes, arena-only, so a `main` ledger upgrades on
    /// its first index.
    #[test]
    fn fir6_reads_a_main_root() {
        let mut root = minimal_root_v6();
        root.named_graphs = vec![NamedGraphRouting {
            g_id: 7,
            orders: vec![(
                RunSortOrder::Spot,
                ContentId::from_address_digest(
                    fluree_db_core::content_kind::CODEC_FLUREE_INDEX_BRANCH,
                    &fluree_db_core::sha256_hex(b"main-branch"),
                )
                .unwrap(),
            )],
        }];
        let main_root = root.encode_main_layout();
        assert_eq!(main_root[4], ROOT_V6_VERSION);
        let decoded = IndexRoot::decode(&main_root).unwrap();
        assert_eq!(decoded.named_graphs.len(), 1);
        assert_eq!(decoded.named_graphs[0].g_id, 7);
        assert_eq!(decoded.named_graphs[0].orders, root.named_graphs[0].orders);
        fluree_db_core::LedgerSnapshot::from_root_bytes(&main_root)
            .expect("core's metadata decode reads main's layout");
        assert_eq!(
            decoded.decimal_encoding(),
            fluree_db_core::DecimalEncoding::ArenaOnly
        );
        assert_eq!(decoded.index_t, minimal_root_v6().index_t);
    }

    /// A full rebuild takes the namespaces no commit defines from the
    /// previous root, and on a ledger restored from an earlier release that
    /// root is `main`'s: its namespace table decodes whole.
    #[test]
    fn fir6_reads_a_main_roots_namespace_table() {
        let mut root = minimal_root_v6();
        root.namespace_codes
            .insert(13, "http://example.org/id/".to_string());
        root.namespace_codes
            .insert(14, "http://example.org/vocab#".to_string());
        let decoded = IndexRoot::decode(&root.encode_main_layout()).unwrap();
        assert_eq!(decoded.namespace_codes, root.namespace_codes);
    }

    #[test]
    fn fir6_unknown_version_refused() {
        let mut bytes = minimal_root_v6().encode();
        bytes[4] = 99; // neither v2 nor v3
        let err = IndexRoot::decode(&bytes).unwrap_err();
        assert!(err.to_string().contains("unsupported version"));
    }

    #[test]
    fn fir6_round_trip_with_default_graph() {
        let mut root = minimal_root_v6();

        // Create dummy leaf entries for the default graph
        let dummy_cid = ContentId::from_address_digest(
            fluree_db_core::content_kind::CODEC_FLUREE_INDEX_LEAF,
            &fluree_db_core::sha256_hex(b"leaf1"),
        )
        .unwrap();
        let sidecar_cid = ContentId::from_address_digest(
            fluree_db_core::content_kind::CODEC_FLUREE_HISTORY_SIDECAR,
            &fluree_db_core::sha256_hex(b"sidecar1"),
        )
        .unwrap();

        let leaf = LeafEntry {
            first_key: RunRecordV2 {
                s_id: SubjectId(1),
                o_key: 100,
                p_id: 2,
                t: 1,
                o_i: LIST_INDEX_NONE,
                o_type: OType::XSD_INTEGER.as_u16(),
                g_id: 0,
            },
            last_key: RunRecordV2 {
                s_id: SubjectId(999),
                o_key: 500,
                p_id: 5,
                t: 1,
                o_i: LIST_INDEX_NONE,
                o_type: OType::XSD_STRING.as_u16(),
                g_id: 0,
            },
            row_count: 25000,
            leaf_cid: dummy_cid,
            sidecar_cid: Some(sidecar_cid),
        };

        root.default_graph_orders = vec![
            DefaultGraphOrder {
                order: RunSortOrder::Spot,
                leaves: vec![leaf.clone()],
            },
            DefaultGraphOrder {
                order: RunSortOrder::Post,
                leaves: vec![leaf],
            },
        ];

        let bytes = root.encode();
        let decoded = IndexRoot::decode(&bytes).unwrap();

        assert_eq!(decoded.default_graph_orders.len(), 2);
        // Orders should be sorted by wire ID (SPOT=0, POST=2)
        assert_eq!(decoded.default_graph_orders[0].order, RunSortOrder::Spot);
        assert_eq!(decoded.default_graph_orders[1].order, RunSortOrder::Post);
        assert_eq!(decoded.default_graph_orders[0].leaves.len(), 1);
        assert_eq!(decoded.default_graph_orders[0].leaves[0].row_count, 25000);
        assert_eq!(
            decoded.default_graph_orders[0].leaves[0].first_key.s_id,
            SubjectId(1)
        );
        assert!(decoded.default_graph_orders[0].leaves[0]
            .sidecar_cid
            .is_some());
    }

    /// The pool section round-trips, its branches are reachable for GC, and
    /// core's metadata-only parser skips it to read the stats behind it.
    #[test]
    fn fir6_round_trip_with_pool() {
        let cid = |tag: &[u8]| {
            ContentId::from_address_digest(
                fluree_db_core::content_kind::CODEC_FLUREE_INDEX_BRANCH,
                &fluree_db_core::sha256_hex(tag),
            )
            .unwrap()
        };
        let mut root = minimal_root_v6();
        root.decimal_encoding = fluree_db_core::DecimalEncoding::InlineWhenFits;
        root.pool = Some(PoolRouting {
            members: vec![
                PoolMember::new(3),
                PoolMember {
                    g_id: 4,
                    rows: 17,
                    history: 9,
                },
                PoolMember::new(70),
            ],
            orders: RunSortOrder::pool_build_orders()
                .iter()
                .map(|&o| (o, cid(o.dir_name().as_bytes())))
                .collect(),
            deltas: vec![(
                RunSortOrder::PostG,
                vec![
                    PoolDeltaRun {
                        cid: cid(b"post-run-1"),
                        events: 12,
                    },
                    PoolDeltaRun {
                        cid: cid(b"post-run-2"),
                        events: 3,
                    },
                ],
            )],
        });
        root.stats = Some(IndexStats {
            flakes: 42,
            ..Default::default()
        });

        let bytes = root.encode();
        let decoded = IndexRoot::decode(&bytes).unwrap();
        let pool = decoded.pool.as_ref().expect("pool decodes");
        assert_eq!(pool, root.pool.as_ref().unwrap());
        assert!(pool.contains(70) && !pool.contains(5));
        assert_eq!(pool.member(4).map(|m| (m.rows, m.history)), Some((17, 9)));
        assert_eq!(pool.delta(RunSortOrder::PostG).len(), 2);
        assert!(pool.delta(RunSortOrder::OpstG).is_empty());
        assert_eq!(decoded.stats.as_ref().unwrap().flakes, 42);

        let ids = root.all_cas_ids();
        for &o in RunSortOrder::pool_build_orders() {
            assert!(
                ids.contains(&cid(o.dir_name().as_bytes())),
                "{o:?} unreachable"
            );
        }
        assert!(ids.contains(&cid(b"post-run-1")) && ids.contains(&cid(b"post-run-2")));

        let snap =
            fluree_db_core::LedgerSnapshot::from_root_bytes(&bytes).expect("core metadata decode");
        assert_eq!(snap.stats.as_ref().map(|s| s.flakes), Some(42));
    }

    #[test]
    fn fir6_round_trip_with_named_graphs() {
        let mut root = minimal_root_v6();

        let branch_cid = ContentId::from_address_digest(
            fluree_db_core::content_kind::CODEC_FLUREE_INDEX_BRANCH,
            &fluree_db_core::sha256_hex(b"branch1"),
        )
        .unwrap();

        root.named_graphs = vec![NamedGraphRouting {
            g_id: 1,
            orders: vec![
                (RunSortOrder::Spot, branch_cid.clone()),
                (RunSortOrder::Post, branch_cid.clone()),
            ],
        }];

        let bytes = root.encode();
        let decoded = IndexRoot::decode(&bytes).unwrap();

        assert_eq!(decoded.named_graphs.len(), 1);
        assert_eq!(decoded.named_graphs[0].g_id, 1);
        assert_eq!(decoded.named_graphs[0].orders.len(), 2);
    }

    /// The writer writes a root's lists as they stand, so `encode` orders a
    /// copy of one a builder left out of order: the bytes are the same either
    /// way, and `encode_canonical` leaves the root as decoding them gives.
    #[test]
    fn lists_encode_in_one_order_whatever_order_a_builder_left() {
        use super::super::wire_helpers::{
            FulltextArenaRef, NumBigArenaRef, NumBigChunkRef, TermDictRefs,
        };
        let cid = |tag: &str| ContentId::new(fluree_db_core::ContentKind::Commit, tag.as_bytes());
        let pack = |tag: &str| PackBranchEntry {
            first_id: 0,
            last_id: 1,
            pack_cid: cid(tag),
        };
        let fulltext = |p_id, lang_id| FulltextArenaRef {
            p_id,
            lang_id,
            arena_cid: cid(&format!("ft-{p_id}-{lang_id}")),
        };
        let numbig = |p_id| NumBigArenaRef {
            p_id,
            chunks: vec![NumBigChunkRef {
                cid: cid(&format!("nb-{p_id}")),
                entries: 1,
            }],
        };
        let mut root = minimal_root_v6();
        root.decimal_encoding = fluree_db_core::DecimalEncoding::InlineWhenFits;
        root.graph_arenas = [7, 2]
            .into_iter()
            .map(|g_id| GraphArenaRefs {
                g_id,
                numbig: vec![numbig(9), numbig(4)],
                vectors: Vec::new(),
                spatial: Vec::new(),
                fulltext: vec![fulltext(5, 2), fulltext(5, 1), fulltext(3, 9)],
            })
            .collect();
        root.default_graph_orders = [RunSortOrder::Post, RunSortOrder::Spot]
            .into_iter()
            .map(|order| DefaultGraphOrder {
                order,
                leaves: Vec::new(),
            })
            .collect();
        root.named_graphs = [3, 1]
            .into_iter()
            .map(|g_id| NamedGraphRouting {
                g_id,
                orders: vec![
                    (RunSortOrder::Post, cid(&format!("{g_id}-post"))),
                    (RunSortOrder::Spot, cid(&format!("{g_id}-spot"))),
                ],
            })
            .collect();
        root.pool = Some(PoolRouting {
            members: vec![PoolMember::new(70), PoolMember::new(3)],
            orders: RunSortOrder::pool_build_orders()
                .iter()
                .rev()
                .map(|&o| (o, cid(o.dir_name())))
                .collect(),
            deltas: vec![
                (
                    RunSortOrder::PostG,
                    vec![PoolDeltaRun {
                        cid: cid("post-run"),
                        events: 2,
                    }],
                ),
                (RunSortOrder::OpstG, Vec::new()),
                (
                    RunSortOrder::SpotG,
                    vec![PoolDeltaRun {
                        cid: cid("spot-run"),
                        events: 1,
                    }],
                ),
            ],
        });
        root.dict_refs.forward_packs.subject_fwd_ns_packs =
            vec![(12, vec![pack("ns12")]), (3, vec![pack("ns3")])];
        root.term_dict = Some(TermDictRefs {
            forward_packs: vec![(8, vec![pack("t8")]), (2, vec![pack("t2")])],
            reverse: DictTreeRefs {
                branch: cid("term-branch"),
                leaves: vec![cid("term-leaf")],
            },
            watermarks: vec![(8, 1), (2, 1)],
            term_count: 4,
            object_reverse: None,
        });

        let mut ordered = root.clone();
        ordered.order_lists();
        assert!(!root.lists_in_order() && ordered.lists_in_order());
        let bytes = root.encode();
        assert_eq!(bytes, ordered.encode());

        let mut kept = root.clone();
        assert_eq!(kept.encode_canonical(), bytes);
        assert_eq!(
            format!("{:?}", IndexRoot::decode(&bytes).unwrap()),
            format!("{kept:?}"),
            "the root a build keeps is what a reader decodes"
        );
    }

    #[test]
    fn fir6_o_type_table_round_trip() {
        let root = minimal_root_v6();
        let bytes = root.encode();
        let decoded = IndexRoot::decode(&bytes).unwrap();

        // Verify o_type_table entries match
        assert_eq!(decoded.o_type_table.len(), root.o_type_table.len());
        for (orig, dec) in root.o_type_table.iter().zip(decoded.o_type_table.iter()) {
            assert_eq!(orig.o_type, dec.o_type);
            assert_eq!(orig.decode_kind, dec.decode_kind);
            assert_eq!(orig.datatype_iri, dec.datatype_iri);
            assert_eq!(orig.dict_family, dec.dict_family);
        }
    }

    #[test]
    fn fir6_bad_magic_rejected() {
        let root = minimal_root_v6();
        let mut bytes = root.encode();
        bytes[0..4].copy_from_slice(b"BAD!");
        let err = IndexRoot::decode(&bytes).unwrap_err();
        assert!(err.to_string().contains("FIR6"));
    }

    #[test]
    fn o_type_table_built_in() {
        let table = IndexRoot::build_o_type_table(&[], &[]);
        // Should contain all 32 embedded + 21 Fluree = 53 entries.
        assert_eq!(table.len(), 53);

        // Spot-check a few entries.
        let int_entry = table
            .iter()
            .find(|e| e.o_type == OType::XSD_INTEGER.as_u16())
            .unwrap();
        assert_eq!(int_entry.decode_kind, DecodeKind::I64);
        assert_eq!(int_entry.datatype_iri.as_deref(), Some(xsd::INTEGER));
        assert!(int_entry.dict_family.is_none());

        let string_entry = table
            .iter()
            .find(|e| e.o_type == OType::XSD_STRING.as_u16())
            .unwrap();
        assert_eq!(string_entry.decode_kind, DecodeKind::StringDict);
        assert_eq!(string_entry.dict_family, Some(DictFamily::StringDict));

        let ref_entry = table
            .iter()
            .find(|e| e.o_type == OType::IRI_REF.as_u16())
            .unwrap();
        assert_eq!(ref_entry.decode_kind, DecodeKind::IriRef);
        assert_eq!(ref_entry.dict_family, Some(DictFamily::SubjectDict));

        let big_entry = table
            .iter()
            .find(|e| e.o_type == OType::NUM_BIG_UNSIGNED_LONG.as_u16())
            .unwrap();
        assert_eq!(big_entry.decode_kind, DecodeKind::NumBigArena);
        assert_eq!(big_entry.datatype_iri.as_deref(), Some(xsd::UNSIGNED_LONG));
        assert_eq!(big_entry.dict_family, Some(DictFamily::NumBigArena));
    }

    #[test]
    fn o_type_table_with_langs() {
        let table = IndexRoot::build_o_type_table(&[], &["en".to_string(), "fr".to_string()]);
        // 53 built-in + 2 langString = 55.
        assert_eq!(table.len(), 55);

        // lang_id is 1-based: first tag "en" gets lang_id=1
        let en_entry = table
            .iter()
            .find(|e| e.o_type == OType::lang_string(1).as_u16())
            .unwrap();
        assert_eq!(en_entry.decode_kind, DecodeKind::StringDict);
        assert_eq!(en_entry.datatype_iri.as_deref(), Some(rdf::LANG_STRING));
    }

    #[test]
    fn o_type_table_with_custom_types() {
        let table = IndexRoot::build_o_type_table(&["http://example.org/myType".to_string()], &[]);
        // 53 built-in + 1 customer = 54.
        assert_eq!(table.len(), 54);

        let custom = table.last().unwrap();
        assert!(OType::from_u16(custom.o_type).is_customer_datatype());
        assert_eq!(
            custom.datatype_iri.as_deref(),
            Some("http://example.org/myType")
        );
    }

    #[test]
    fn all_cas_ids_includes_leaves_and_sidecars() {
        use crate::format::branch::LeafEntry;

        let leaf_cid = ContentId::new(fluree_db_core::ContentKind::IndexLeaf, b"leaf1");
        let sidecar_cid = ContentId::new(fluree_db_core::ContentKind::HistorySidecar, b"sc1");
        let leaf_no_sc = ContentId::new(fluree_db_core::ContentKind::IndexLeaf, b"leaf2");
        let branch_cid = ContentId::new(fluree_db_core::ContentKind::IndexBranch, b"br1");
        let sketch_cid = ContentId::new(fluree_db_core::ContentKind::Commit, b"sketch1");
        let ann_fwd_cid =
            ContentId::new(fluree_db_core::ContentKind::AnnotationForwardBranch, b"af1");
        let ann_rev_cid =
            ContentId::new(fluree_db_core::ContentKind::AnnotationReverseBranch, b"ar1");

        let zero_key = RunRecordV2 {
            s_id: SubjectId::from(0u64),
            o_key: 0,
            p_id: 0,
            t: 0,
            o_i: 0,
            o_type: 0,
            g_id: 0,
        };

        let mut root = minimal_root_v6();
        root.default_graph_orders = vec![DefaultGraphOrder {
            order: RunSortOrder::Spot,
            leaves: vec![
                LeafEntry {
                    first_key: zero_key,
                    last_key: zero_key,
                    row_count: 10,
                    leaf_cid: leaf_cid.clone(),
                    sidecar_cid: Some(sidecar_cid.clone()),
                },
                LeafEntry {
                    first_key: zero_key,
                    last_key: zero_key,
                    row_count: 5,
                    leaf_cid: leaf_no_sc.clone(),
                    sidecar_cid: None,
                },
            ],
        }];
        root.named_graphs = vec![NamedGraphRouting {
            g_id: 1,
            orders: vec![(RunSortOrder::Spot, branch_cid.clone())],
        }];
        root.sketch_ref = Some(sketch_cid.clone());
        root.legacy_annotation_arena = Some(LegacyAnnotationArena {
            forward_branch_cid: ann_fwd_cid.clone(),
            reverse_branch_cid: ann_rev_cid.clone(),
        });

        let ids = root.all_cas_ids();

        // Leaf CIDs present
        assert!(ids.contains(&leaf_cid), "missing leaf_cid");
        assert!(ids.contains(&leaf_no_sc), "missing leaf without sidecar");
        // Sidecar CID present
        assert!(ids.contains(&sidecar_cid), "missing sidecar_cid");
        // Branch CID present
        assert!(ids.contains(&branch_cid), "missing branch_cid");
        // Sketch present
        assert!(ids.contains(&sketch_cid), "missing sketch_cid");
        // Legacy arena branch CIDs present (leaves behind them are not).
        assert!(
            ids.contains(&ann_fwd_cid),
            "missing annotation forward branch CID"
        );
        assert!(
            ids.contains(&ann_rev_cid),
            "missing annotation reverse branch CID"
        );
        // Dict CIDs present (from minimal_root_v6)
        assert!(
            ids.len() >= 7,
            "expected at least 7 CIDs, got {}",
            ids.len()
        );
        // No duplicates (sorted + deduped)
        let mut sorted = ids.clone();
        sorted.sort();
        sorted.dedup();
        assert_eq!(ids.len(), sorted.len(), "all_cas_ids has duplicates");
    }

    /// A `main`-layout root's default-graph leaf keys hold a 32-bit `o_i`:
    /// both decoders read them, and the root is of an earlier format, so its
    /// ledger's next build is a full rebuild. A root this build writes is of
    /// the current format.
    #[test]
    fn a_main_layout_root_reads_its_narrow_keys_and_is_an_earlier_format() {
        use super::super::branch::LeafEntry;
        let key = |s_id: u64, o_i: u64| RunRecordV2 {
            s_id: fluree_db_core::subject_id::SubjectId(s_id),
            o_key: 9,
            p_id: 2,
            t: 1,
            o_i,
            o_type: 5,
            g_id: 0,
        };
        let mut root = minimal_root_v6();
        root.default_graph_orders = vec![DefaultGraphOrder {
            order: RunSortOrder::Spot,
            leaves: vec![LeafEntry {
                first_key: key(1, LIST_INDEX_NONE),
                last_key: key(8, 3),
                row_count: 8,
                leaf_cid: ContentId::from_address_digest(
                    fluree_db_core::content_kind::CODEC_FLUREE_INDEX_LEAF,
                    &fluree_db_core::sha256_hex(b"main-leaf"),
                )
                .unwrap(),
                sidecar_cid: None,
            }],
        }];
        let main_layout = root.encode_main_layout();
        root.stats_store = Some(StatsStoreRefs::default());
        for (bytes, current) in [(main_layout, false), (root.encode(), true)] {
            assert_eq!(is_current_format(&bytes), current);
            let decoded = IndexRoot::decode(&bytes).unwrap();
            let leaf = &decoded.default_graph_orders[0].leaves[0];
            assert_eq!(leaf.first_key.o_i, LIST_INDEX_NONE);
            assert_eq!(leaf.last_key.o_i, 3);
            assert_eq!(leaf.last_key.s_id.as_u64(), 8);
            fluree_db_core::LedgerSnapshot::from_root_bytes(&bytes)
                .expect("core's metadata decode skips the keys at the root's width");
        }
    }
}
