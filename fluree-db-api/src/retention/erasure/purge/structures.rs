//! The structures of a branch's index that keep a copy of what its commits
//! state, and what a purge does about each: whether erasing leaf by leaf
//! reaches it, and how the scan reads it afterwards.
//!
//! Erasing leaf by leaf rewrites the leaves holding an erased event and
//! empties a string only they used from the dictionaries. An event with a
//! copy in any other structure sends the branch to a rebuild from the
//! replacements, which writes every structure afresh.
//!
//! A structure new to the index is added here. [`IndexStructure::present_in`]
//! names every section of a root, so a root with a new section does not
//! compile until the section is given a structure, and each method matches
//! on every structure.

use std::collections::HashSet;

use fluree_db_binary_index::format::class_store::ClassObject;
use fluree_db_binary_index::format::run_record_v2::RunRecordV2;
use fluree_db_binary_index::format::stats_store::{EntrySummary, StatsEntry, StoreObject};
use fluree_db_binary_index::{BinaryIndexStore, DictRefs, GraphArenaRefs, IndexRoot};
use fluree_db_core::index_stats::{
    ClassPropertyUsage, ClassStatEntry, GraphPropertyStatEntry, GraphStatsEntry, IndexStats,
    PropertyStatEntry,
};
use fluree_db_core::o_type::{DecodeKind, OType};
use fluree_db_core::value_counts::{ValueCounts, ValueState, ValueTable};
use fluree_db_core::{
    range, ContentId, ContentStore, FlakeValue, IndexType, LedgerSnapshot, RangeMatch,
    RangeOptions, RangeTest, Sid,
};

use super::erase::{graph_id, indexed_record, Indexed};
use super::Captured;
use crate::retention::state::FactKey;
use crate::{ApiError, Result};

macro_rules! index_structures {
    ($($(#[$doc:meta])* $name:ident,)*) => {
        #[derive(Clone, Copy, Debug, PartialEq, Eq)]
        pub(crate) enum IndexStructure {
            $($(#[$doc])* $name,)*
        }

        impl IndexStructure {
            pub(crate) const ALL: &'static [Self] = &[$(Self::$name,)*];
        }
    };
}

index_structures! {
    /// Rows and their history, in the default graph's tree and in each
    /// named graph's own.
    Rows,
    /// Rows of the small named graphs that share one tree, where erasing
    /// leaf by leaf cannot drop one graph's history.
    PooledRows,
    /// Strings, JSON values and durations, which a row names by id.
    Strings,
    /// Subjects, predicates, graph names, datatypes, language tags and the
    /// class and property hierarchy: identifiers, which an erasure leaves.
    Identifiers,
    BigNumbers,
    Vectors,
    Geometries,
    /// The terms of each full-text value.
    FullText,
    TripleTerms,
    /// A property's exact value table and integer sum, in the statistics
    /// store and in the root's copy of its hot object.
    ValueStatistics,
    /// Class tables, in the root or in the statistics store's class family.
    ClassStatistics,
}

/// What the scan made of one structure.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum Residue {
    Found,
    Clean,
    /// Not read: nothing here finds a value in it. Every event that reaches
    /// it rebuilds the branch, which writes it afresh.
    Unread,
}

/// How a scan names a structure that still holds an erased value.
pub(super) enum Reported {
    Indexed,
    Dictionary,
    Statistics,
}

/// A holder's published index, and what the scan looks for in it.
pub(super) struct Reading<'a> {
    pub(super) snapshot: &'a LedgerSnapshot,
    pub(super) index: Option<&'a BinaryIndexStore>,
    pub(super) content: &'a dyn ContentStore,
    pub(super) root: &'a IndexRoot,
    /// A root of an earlier format has no statistics store.
    pub(super) current_format: bool,
    /// The erased events of the holder's own commits.
    pub(super) erased: &'a [Captured],
    /// Each erased value a surviving occurrence still states, with the
    /// property stating it.
    pub(super) in_use: &'a HashSet<(Sid, FlakeValue)>,
    /// The erased dictionary strings no surviving occurrence interns.
    pub(super) unused_strings: &'a [&'a str],
}

impl IndexStructure {
    /// The structures `root` has.
    pub(crate) fn present_in(root: &IndexRoot) -> Vec<Self> {
        let IndexRoot {
            // The index's place in its ledger, its encodings and its counts.
            ledger_id: _,
            index_t: _,
            base_t: _,
            subject_id_encoding: _,
            ns_split_mode: _,
            subject_watermarks: _,
            string_watermark: _,
            lex_sorted_string_ids: _,
            import_ordered_string_ids: _,
            decimal_encoding: _,
            num_big_typing: _,
            total_commit_size: _,
            total_asserts: _,
            total_retracts: _,
            has_annotations: _,
            has_list_meta: _,
            graph_drops: _,
            // Identifiers.
            namespace_codes: _,
            predicate_sids: _,
            graph_iris: _,
            datatype_iris: _,
            language_tags: _,
            o_type_table: _,
            schema: _,
            // Strings and identifiers, forward and reverse.
            dict_refs:
                DictRefs {
                    forward_packs: _,
                    subject_reverse: _,
                    string_reverse: _,
                },
            graph_arenas,
            // Rows.
            default_graph_orders: _,
            named_graphs: _,
            pool,
            stats,
            stats_store,
            class_store,
            // Distinct-value sketches, which give no value back.
            sketch_ref: _,
            // Earlier roots and what only they used: the purge releases them.
            prev_index: _,
            garbage: _,
            // Decoded only from a root of an earlier format, rebuilt whole.
            legacy_annotation_arena: _,
            term_dict,
        } = root;
        let mut present = vec![Self::Rows, Self::Strings, Self::Identifiers];
        if pool.is_some() {
            present.push(Self::PooledRows);
        }
        let mut arenas = [false; 4];
        for arena in graph_arenas {
            let GraphArenaRefs {
                g_id: _,
                numbig,
                vectors,
                spatial,
                fulltext,
            } = arena;
            arenas[0] |= !numbig.is_empty();
            arenas[1] |= !vectors.is_empty();
            arenas[2] |= !spatial.is_empty();
            arenas[3] |= !fulltext.is_empty();
        }
        let of_arenas = [
            Self::BigNumbers,
            Self::Vectors,
            Self::Geometries,
            Self::FullText,
        ];
        present.extend(
            of_arenas
                .into_iter()
                .zip(arenas)
                .filter_map(|(structure, has)| has.then_some(structure)),
        );
        if term_dict.is_some() {
            present.push(Self::TripleTerms);
        }
        if stats_store.is_some()
            || stats
                .as_ref()
                .is_some_and(|s| inline_tables(s).next().is_some())
        {
            present.push(Self::ValueStatistics);
        }
        if class_store.is_some() || stats.as_ref().is_some_and(has_class_tables) {
            present.push(Self::ClassStatistics);
        }
        present
    }

    /// Where a value of `kind` is kept: in its row alone when its key is
    /// the value.
    fn keeping(kind: DecodeKind) -> Self {
        match kind {
            DecodeKind::Sentinel
            | DecodeKind::Null
            | DecodeKind::Bool
            | DecodeKind::I64
            | DecodeKind::F64
            | DecodeKind::Decimal
            | DecodeKind::Date
            | DecodeKind::Time
            | DecodeKind::DateTime
            | DecodeKind::GYear
            | DecodeKind::GYearMonth
            | DecodeKind::GMonth
            | DecodeKind::GDay
            | DecodeKind::GMonthDay
            | DecodeKind::YearMonthDuration
            | DecodeKind::DayTimeDuration
            | DecodeKind::GeoPoint
            | DecodeKind::BlankNode => Self::Rows,
            DecodeKind::IriRef => Self::Identifiers,
            DecodeKind::StringDict | DecodeKind::JsonArena | DecodeKind::Duration => Self::Strings,
            DecodeKind::NumBigArena => Self::BigNumbers,
            DecodeKind::VectorArena => Self::Vectors,
            DecodeKind::SpatialArena => Self::Geometries,
            DecodeKind::TripleTermDict => Self::TripleTerms,
        }
    }

    /// The structure of `root` that would keep a copy of `event` after it
    /// was erased leaf by leaf, if any does.
    pub(super) fn outlasting_leafwise(root: &IndexRoot, event: &RunRecordV2) -> Option<Self> {
        // One the latest build dropped from the root still answers: the
        // event was indexed while it was there.
        Self::ALL
            .iter()
            .copied()
            .find(|structure| structure.outlasts_leafwise(root, event))
    }

    fn outlasts_leafwise(self, root: &IndexRoot, event: &RunRecordV2) -> bool {
        let o_type = OType::from_u16(event.o_type);
        let kept_in = Self::keeping(o_type.decode_kind());
        let in_its_graphs_arenas = |holds: &dyn Fn(&GraphArenaRefs) -> bool| {
            root.graph_arenas
                .iter()
                .any(|arena| arena.g_id == event.g_id && holds(arena))
        };
        match self {
            Self::Rows | Self::Strings | Self::Identifiers => false,
            Self::PooledRows => root.pool.as_ref().is_some_and(|p| p.contains(event.g_id)),
            // No vector has a key yet, so its erasure rebuilds before this is
            // asked; this arm is for when one does.
            Self::BigNumbers | Self::Vectors => kept_in == self,
            // A geometry's text is a string its graph's arena keeps too.
            Self::Geometries => {
                kept_in == self
                    || (kept_in == Self::Strings
                        && in_its_graphs_arenas(&|arena| {
                            arena.spatial.iter().any(|s| s.p_id == event.p_id)
                        }))
            }
            Self::FullText => {
                kept_in == Self::Strings
                    && (o_type == OType::FULLTEXT
                        || in_its_graphs_arenas(&|arena| {
                            arena.fulltext.iter().any(|f| f.p_id == event.p_id)
                        }))
            }
            // A triple term may spell any string.
            Self::TripleTerms => {
                kept_in == self || (kept_in == Self::Strings && root.term_dict.is_some())
            }
            Self::ValueStatistics => counted_in_a_segment(root, event),
            Self::ClassStatistics => named_in_class_family(root, event),
        }
    }

    pub(super) fn reported_as(self) -> Reported {
        match self {
            Self::Rows | Self::PooledRows => Reported::Indexed,
            Self::Strings
            | Self::Identifiers
            | Self::BigNumbers
            | Self::Vectors
            | Self::Geometries
            | Self::FullText
            | Self::TripleTerms => Reported::Dictionary,
            Self::ValueStatistics | Self::ClassStatistics => Reported::Statistics,
        }
    }

    /// Whether this structure of `reading`'s index still holds an erased
    /// value that no surviving occurrence uses.
    pub(super) async fn residue(self, reading: &Reading<'_>) -> Result<Residue> {
        let found = |found: bool| match found {
            true => Residue::Found,
            false => Residue::Clean,
        };
        Ok(match self {
            Self::Rows => found(replays(reading, false).await?),
            Self::PooledRows => found(replays(reading, true).await?),
            Self::Identifiers => Residue::Clean,
            Self::Vectors | Self::Geometries | Self::FullText | Self::TripleTerms => {
                Residue::Unread
            }
            Self::Strings => match reading.index {
                Some(index) => found(interns_an_erased_string(reading, index)?),
                None => Residue::Unread,
            },
            Self::BigNumbers => match reading.index {
                Some(index) => found(resolves_an_erased_number(reading, index)?),
                None => Residue::Unread,
            },
            Self::ValueStatistics => match reading.index {
                Some(index) => found(counts_an_erased_value(reading, index).await?),
                None => Residue::Unread,
            },
            Self::ClassStatistics => found(names_an_erased_class(reading).await?),
        })
    }
}

/// The value tables a root's statistics carry inline, by `(graph,
/// property)`: a copy of the statistics store's hot object, kept while the
/// store has no base segments. Every field is named, so one that holds
/// values is read here.
fn inline_tables(stats: &IndexStats) -> impl Iterator<Item = ((u32, u32), &ValueTable)> {
    let IndexStats {
        flakes: _,
        size: _,
        properties,
        // Class tables, which the class statistics are read for.
        classes: _,
        graph_classes: _,
        historical_since_t: _,
        links: _,
        class_placement: _,
        graphs,
    } = stats;
    // The ledger-wide entries, which hold counts alone.
    for property in properties.iter().flatten() {
        let PropertyStatEntry {
            sid: _,
            count: _,
            ndv_values: _,
            ndv_subjects: _,
            last_modified_t: _,
            datatypes: _,
            observed_datatypes: _,
            historical_datatypes: _,
        } = property;
    }
    graphs.iter().flatten().flat_map(|graph| {
        let GraphStatsEntry {
            g_id,
            flakes: _,
            size: _,
            properties,
            classes: _,
        } = graph;
        properties.iter().filter_map(move |property| {
            let GraphPropertyStatEntry {
                p_id,
                count: _,
                ndv_values: _,
                ndv_subjects: _,
                last_modified_t: _,
                datatypes: _,
                observed_datatypes: _,
                historical_datatypes: _,
                // A sum of live values, as the hot object's is.
                integers: _,
                values,
            } = property;
            values.as_ref().map(|table| ((*g_id, *p_id), table))
        })
    })
}

fn has_class_tables(stats: &IndexStats) -> bool {
    stats.classes.as_ref().is_some_and(|c| !c.is_empty())
        || stats.per_graph_classes().any(|(_, c)| !c.is_empty())
}

/// Whether a base segment of `root`'s statistics store may count `event`'s
/// value: a value whose key is the value, in a table or an integer summary
/// of its `(graph, property)` entry. A segment keeps an entry's earlier copy,
/// shadowed by the hot object, until compaction rewrites it, and erasing
/// leaf by leaf rewrites no segment.
fn counted_in_a_segment(root: &IndexRoot, event: &RunRecordV2) -> bool {
    if !ValueCounts::key_is_value(event.o_type) {
        return false;
    }
    let Some(store) = &root.stats_store else {
        return false;
    };
    let key = (event.g_id, event.p_id);
    // The last segment starting at or before the key owns it, the first
    // from the start of the key space, and holds it only up to its last.
    let owner = store
        .segments
        .iter()
        .rposition(|s| s.first <= key)
        .or((!store.segments.is_empty()).then_some(0));
    owner.is_some_and(|i| key <= store.segments[i].last)
}

/// Whether `event` types its subject while `root` keeps its class tables
/// in the statistics store's class family. Erasing it leaf by leaf writes
/// the class's changed record, or a tombstone, to the hot object, both
/// naming the class, and leaves a base segment's earlier copy as it was.
fn named_in_class_family(root: &IndexRoot, event: &RunRecordV2) -> bool {
    root.class_store.is_some()
        && root
            .predicate_sids
            .get(event.p_id as usize)
            .is_some_and(|(ns, name)| fluree_db_core::is_rdf_type(&Sid::new(*ns, name)))
}

/// Whether the index replays an erased assertion as of when it was made,
/// in the pooled tree or outside it.
async fn replays(reading: &Reading<'_>, pooled: bool) -> Result<bool> {
    for c in reading.erased.iter().filter(|c| c.flake.op) {
        let Some(g_id) = graph_id(reading.snapshot, &c.flake) else {
            continue;
        };
        if reading.root.pool.as_ref().is_some_and(|p| p.contains(g_id)) != pooled {
            continue;
        }
        let found = range(
            reading.snapshot,
            g_id,
            IndexType::Spot,
            RangeTest::Eq,
            RangeMatch::subject_predicate(c.flake.s.clone(), c.flake.p.clone()),
            RangeOptions {
                to_t: Some(c.flake.t),
                ..Default::default()
            },
        )
        .await?;
        let key = FactKey::of(&c.flake);
        if found.iter().any(|f| FactKey::of(f) == key) {
            return Ok(true);
        }
    }
    Ok(false)
}

fn interns_an_erased_string(reading: &Reading<'_>, index: &BinaryIndexStore) -> Result<bool> {
    for string in reading.unused_strings {
        let held = index
            .find_string_id(string)
            .map_err(|e| ApiError::internal(format!("dictionary lookup: {e}")))?;
        if held.is_some() {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Whether a big-number arena still gives an erased number a handle while
/// no surviving occurrence of its property states it.
fn resolves_an_erased_number(reading: &Reading<'_>, index: &BinaryIndexStore) -> Result<bool> {
    for c in reading.erased {
        let Indexed::At(r) = indexed_record(reading.snapshot, index, &c.flake)? else {
            continue;
        };
        let kept_in = IndexStructure::keeping(OType::from_u16(r.o_type).decode_kind());
        if kept_in == IndexStructure::BigNumbers
            && !reading
                .in_use
                .contains(&(c.flake.p.clone(), c.flake.o.clone()))
        {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Whether the statistics may still count an erased value whose key is the
/// value: a base segment's copy of its entry that the hot object shadows,
/// when its table counts the value or it has a summary and no table to tell
/// (the two describe the same rows), or, when no surviving occurrence of its
/// property uses the value, a table holding its key, in the store or in the
/// root.
async fn counts_an_erased_value(reading: &Reading<'_>, index: &BinaryIndexStore) -> Result<bool> {
    // Each erased value, and whether its property still uses it.
    let mut erased: Vec<(RunRecordV2, bool)> = Vec::new();
    for c in reading.erased {
        if let Indexed::At(r) = indexed_record(reading.snapshot, index, &c.flake)? {
            if ValueCounts::key_is_value(r.o_type) {
                let used = reading
                    .in_use
                    .contains(&(c.flake.p.clone(), c.flake.o.clone()));
                erased.push((r, used));
            }
        }
    }
    if erased.is_empty() {
        return Ok(false);
    }
    let unused_in = |key: (u32, u32), table: &ValueCounts| {
        erased.iter().any(|(r, used)| {
            !used && (r.g_id, r.p_id) == key && table.count_of(r.o_type, r.o_key) > 0
        })
    };
    if let Some(stats) = &reading.root.stats {
        if inline_tables(stats).any(|(key, table)| unused_in(key, &table.counts)) {
            return Ok(true);
        }
    }
    let Some(refs) = reading
        .root
        .stats_store
        .as_ref()
        .filter(|_| reading.current_format)
    else {
        return Ok(false);
    };
    let content = reading.content;
    let decode = |cid: &ContentId, bytes: &[u8]| {
        StoreObject::decode(bytes)
            .map_err(|e| ApiError::internal(format!("statistics object {cid}: {e}")))
    };
    // Every field of an entry: one that holds values is read here.
    let read = |entry: &StatsEntry| {
        let StatsEntry {
            summary:
                EntrySummary {
                    key,
                    values,
                    integers,
                    count: _,
                    ndv_values: _,
                    ndv_subjects: _,
                    last_modified_t: _,
                    datatypes: _,
                    historical_datatypes: _,
                },
            // Distinct-value sketches, which give no value back.
            values: _,
            subjects: _,
        } = entry;
        let key = (key.g_id, key.p_id);
        // As an earlier copy, it may count an erased value whether or not a
        // surviving occurrence uses it.
        let (tabled, may_count) = match values {
            ValueState::Exact(table) => (
                unused_in(key, table),
                erased
                    .iter()
                    .any(|(r, _)| (r.g_id, r.p_id) == key && table.count_of(r.o_type, r.o_key) > 0),
            ),
            ValueState::Unknown | ValueState::Declined => (false, integers.is_some()),
        };
        (key, tabled, may_count)
    };
    let keys: HashSet<(u32, u32)> = erased.iter().map(|(r, _)| (r.g_id, r.p_id)).collect();
    let mut hot_keys = HashSet::new();
    if let Some(hot) = &refs.hot {
        for entry in decode(hot, &content.get(hot).await?)?.entries {
            let (key, tabled, _) = read(&entry);
            if tabled {
                return Ok(true);
            }
            hot_keys.insert(key);
        }
    }
    for segment in &refs.segments {
        for entry in decode(&segment.cid, &content.get(&segment.cid).await?)?.entries {
            let (key, tabled, may_count) = read(&entry);
            if !keys.contains(&key) {
                continue;
            }
            if tabled || (hot_keys.contains(&key) && may_count) {
                return Ok(true);
            }
        }
    }
    Ok(false)
}

/// Whether the class statistics still name a class an erased type named
/// and no surviving type names, as a class or a reference target: in the
/// root's own class tables, or in any class object the root reaches, a
/// tombstone included.
async fn names_an_erased_class(reading: &Reading<'_>) -> Result<bool> {
    let erased: Vec<&Sid> = reading
        .erased
        .iter()
        .filter(|c| fluree_db_core::is_rdf_type(&c.flake.p))
        .filter(|c| {
            !reading
                .in_use
                .contains(&(c.flake.p.clone(), c.flake.o.clone()))
        })
        .filter_map(|c| match &c.flake.o {
            FlakeValue::Ref(class) => Some(class),
            _ => None,
        })
        .collect();
    if erased.is_empty() || !reading.current_format {
        return Ok(false);
    }
    // Every field of a class's record: one that names a class is read here.
    let names = |entry: &ClassStatEntry| {
        let ClassStatEntry {
            class_sid,
            count: _,
            properties,
        } = entry;
        erased.contains(&class_sid)
            || properties.iter().any(|usage| {
                let ClassPropertyUsage {
                    property_sid: _,
                    datatypes: _,
                    langs: _,
                    ref_classes,
                } = usage;
                ref_classes.iter().any(|r| erased.contains(&&r.class_sid))
            })
    };
    let root = reading.root;
    if let Some(stats) = &root.stats {
        let inline = stats
            .classes
            .iter()
            .flatten()
            .chain(stats.per_graph_classes().flat_map(|(_, c)| c));
        if inline.into_iter().any(&names) {
            return Ok(true);
        }
    }
    for cid in root
        .class_store
        .iter()
        .flat_map(fluree_db_binary_index::ClassStoreRefs::cids)
    {
        let object = ClassObject::decode(&reading.content.get(cid).await?)
            .map_err(|e| ApiError::internal(format!("class object {cid}: {e}")))?;
        if object.records.iter().any(|r| names(&r.entry)) {
            return Ok(true);
        }
    }
    Ok(false)
}
