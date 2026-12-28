//! ID-based per-(graph, property) HLL tracking for index statistics.
//!
//! [`IdStatsHook`] maintains per-(graph, property) HLL sketches and datatype
//! usage. All keys are numeric IDs — no `Sid` anywhere. Used by the import
//! and incremental indexing pipelines where GlobalDicts are available.

use std::collections::{HashMap, HashSet};

use crate::hll::HllSketch256;
use fluree_db_core::integer_summary::IntegerSummary;
use fluree_db_core::value_counts::{ValueCountsEnd, ValueState, ValueTable};
use fluree_db_core::value_id::ValueTypeTag;
use fluree_db_core::{GraphId, GraphPropertyStatEntry, GraphStatsEntry, PropertyStatEntry};
use std::sync::Arc;

use super::hashing::subject_hash;

/// Key for graph-scoped property stats (numeric IDs only): the statistics
/// store's key, ordered by graph, then property.
pub type GraphPropertyKey = fluree_db_binary_index::format::stats_store::StatsKey;

/// Per-(graph, property) HLL state with datatype tracking.
///
/// Uses signed deltas internally; clamped to 0 at finalize.
#[derive(Debug)]
pub struct IdPropertyHll {
    /// Flake count delta (signed: retractions decrement)
    pub count: i64,
    /// HLL sketch for distinct object values
    pub values_hll: HllSketch256,
    /// HLL sketch for distinct subjects
    pub subjects_hll: HllSketch256,
    /// Most recent transaction time
    pub last_modified_t: i64,
    /// Per-datatype flake count deltas: ValueTypeTag(u8) -> signed count
    pub datatypes: HashMap<u8, i64>,
    /// 256-bit set of every datatype tag this entry has *seen* — every record
    /// fed through the hook (asserts and retracts alike) plus any prior
    /// historical tags seeded by the incremental path. Unlike `datatypes`,
    /// bits are never cleared, which is what makes the finalized
    /// `historical_datatypes` monotone across publishes. A retract's tag is
    /// deliberately included: extra tags can only *decline* an optimization,
    /// never license one.
    historical_tag_bits: [u64; 4],
    /// The exact live integer summary, moved by the same deltas as `count`;
    /// `None` is unknown, which no delta changes.
    integers: Option<IntegerSummary>,
    /// Whether the store held a summary for this entry before this build,
    /// which lowers the bar for keeping it.
    integers_were_kept: bool,
    /// The exact live value frequencies, moved by the same deltas as
    /// `count`.
    values: ValueState,
    /// As `integers_were_kept`, for `values`.
    values_were_kept: bool,
}

impl IdPropertyHll {
    pub(crate) fn new() -> Self {
        Self {
            count: 0,
            values_hll: HllSketch256::new(),
            subjects_hll: HllSketch256::new(),
            last_modified_t: 0,
            datatypes: HashMap::new(),
            historical_tag_bits: [0; 4],
            integers: None,
            integers_were_kept: false,
            values: ValueState::Unknown,
            values_were_kept: false,
        }
    }

    /// A new entry of a hook whose population is complete from its first
    /// record, so its integer summary starts known and empty.
    fn new_counted_from_empty() -> Self {
        Self {
            integers: Some(IntegerSummary::EMPTY),
            values: ValueState::Exact(Default::default()),
            ..Self::new()
        }
    }

    /// Whether the entry's integer summary is unknown.
    pub(crate) fn integers_unknown(&self) -> bool {
        self.integers.is_none()
    }

    /// Seed a summary just read from the base index for an entry the store
    /// held without one: it is kept, like any new summary, from the full
    /// threshold.
    pub(crate) fn initialize_integers(&mut self, integers: IntegerSummary) {
        self.integers = Some(integers);
        self.integers_were_kept = false;
    }

    /// Seed the integer summary the store held for this entry.
    pub(crate) fn seed_integers(&mut self, integers: Option<IntegerSummary>) {
        self.integers = integers;
        self.integers_were_kept = integers.is_some();
    }

    /// Whether the entry's value frequencies are unknown.
    pub(crate) fn values_unknown(&self) -> bool {
        self.values == ValueState::Unknown
    }

    /// Whether a build declined the entry's value frequencies.
    pub(crate) fn values_declined(&self) -> bool {
        self.values == ValueState::Declined
    }

    /// Seed a table just read from the base index for an entry the store
    /// held without one, or decline it: kept, like any new table, from the
    /// full threshold.
    pub(crate) fn initialize_values(&mut self, values: ValueState) {
        self.values = values;
        self.values_were_kept = false;
    }

    /// Seed the frequency state the store held for this entry.
    pub(crate) fn seed_values(&mut self, values: ValueState) {
        self.values_were_kept = matches!(values, ValueState::Exact(_));
        self.values = values;
    }

    /// Create from loaded sketches (for incremental refresh)
    pub fn from_sketches(
        count: i64,
        values_hll: HllSketch256,
        subjects_hll: HllSketch256,
        last_modified_t: i64,
        datatypes: HashMap<u8, i64>,
    ) -> Self {
        Self {
            count,
            values_hll,
            subjects_hll,
            last_modified_t,
            datatypes,
            historical_tag_bits: [0; 4],
            integers: None,
            integers_were_kept: false,
            values: ValueState::Unknown,
            values_were_kept: false,
        }
    }

    /// Merge another IdPropertyHll into this one.
    /// HLL: register-wise max. Counts: additive. last_modified_t: max.
    pub fn merge_from(&mut self, other: &IdPropertyHll) {
        self.count += other.count;
        // Merged hooks see disjoint populations.
        self.integers = self
            .integers
            .zip(other.integers)
            .and_then(|(a, b)| a.combine(b));
        self.values = match (&self.values, &other.values) {
            (ValueState::Declined, _) | (_, ValueState::Declined) => ValueState::Declined,
            (ValueState::Exact(a), ValueState::Exact(b)) => a
                .combine(b, super::value_counts_cap())
                .map_or_else(ValueState::ended, |t| ValueState::Exact(Arc::new(t))),
            _ => ValueState::Unknown,
        };
        self.values_hll.merge(&other.values_hll);
        self.subjects_hll.merge(&other.subjects_hll);
        self.last_modified_t = self.last_modified_t.max(other.last_modified_t);
        for (&dt, &delta) in &other.datatypes {
            *self.datatypes.entry(dt).or_insert(0) += delta;
        }
        for (word, other_word) in self
            .historical_tag_bits
            .iter_mut()
            .zip(other.historical_tag_bits.iter())
        {
            *word |= other_word;
        }
    }

    #[inline]
    fn note_historical_tag(&mut self, tag: u8) {
        self.historical_tag_bits[(tag >> 6) as usize] |= 1u64 << (tag & 63);
    }

    /// A record's monotone part: the NDV sketches (assertions only), the
    /// last-modified `t` and the historical tag set.
    #[inline]
    fn observe(&mut self, rec: &StatsRecord) {
        // HLL: only insert on assertions (NDV is monotone)
        if rec.op {
            self.values_hll.insert_hash(rec.o_hash);
            self.subjects_hll.insert_hash(subject_hash(rec.s_id));
        }
        if rec.t > self.last_modified_t {
            self.last_modified_t = rec.t;
        }
        // Historical tag set: every record's tag, regardless of op or delta.
        self.note_historical_tag(rec.dt.as_u8());
    }

    /// A record's counted part: the property's count and its datatype's
    /// count move by `delta`.
    #[inline]
    fn add_count(&mut self, rec: &StatsRecord, delta: i64) {
        self.count += delta;
        *self.datatypes.entry(rec.dt.as_u8()).or_insert(0) += delta;
        self.integers = self.integers.and_then(|s| s.apply(delta, rec.integer));
        if delta != 0 {
            if let ValueState::Exact(table) = &mut self.values {
                let applied = match rec.o_type {
                    Some(o_type) => Arc::make_mut(table).apply(
                        o_type,
                        rec.o_key,
                        delta,
                        super::value_counts_cap(),
                    ),
                    None => Err(ValueCountsEnd::Inconsistent),
                };
                if let Err(end) = applied {
                    self.values = ValueState::ended(end);
                }
            }
        }
    }

    /// The table to publish, if it agrees with `count` and the entry is
    /// large enough to keep one, as for [`Self::kept_integers`].
    fn kept_values(&self, count: u64, min_rows: u64) -> Option<ValueTable> {
        let ValueState::Exact(table) = &self.values else {
            return None;
        };
        let rows = table.rows()?;
        if rows != count {
            tracing::error!(
                rows,
                count,
                "value counts disagree with their entry's count; dropped"
            );
            return None;
        }
        let bar = if self.values_were_kept {
            min_rows.div_ceil(2)
        } else {
            min_rows
        };
        (rows >= bar).then(|| ValueTable {
            counts: table.clone(),
            exact: true,
        })
    }

    /// The summary to publish, if it is consistent with `count` and the entry
    /// is large enough to keep one: at least `min_values` live values, or
    /// half that for a summary the store already held, so an entry near the
    /// threshold does not flap.
    fn kept_integers(&self, count: u64, min_values: u64) -> Option<IntegerSummary> {
        let s = self.integers?;
        let values = s.values()?;
        if values != count {
            tracing::error!(
                values,
                count,
                ?s,
                "integer summary disagrees with its entry's count; dropped"
            );
            return None;
        }
        let bar = if self.integers_were_kept {
            min_values.div_ceil(2)
        } else {
            min_values
        };
        (values >= bar).then_some(s)
    }

    /// Union prior historical tags into this entry (incremental seeding).
    pub fn seed_historical_tags(&mut self, tags: impl IntoIterator<Item = u8>) {
        for tag in tags {
            self.note_historical_tag(tag);
        }
    }

    /// The finalized historical tag set: every bit noted or seeded, unioned
    /// with every key in the seeded `datatypes` count map (belt and braces —
    /// a seeded count tag belongs to the covered range by construction, and
    /// an extra tag is only ever conservative). Sorted.
    pub fn historical_datatypes(&self) -> Vec<u8> {
        let mut bits = self.historical_tag_bits;
        for &dt in self.datatypes.keys() {
            bits[(dt >> 6) as usize] |= 1u64 << (dt & 63);
        }
        let mut tags = Vec::new();
        for (word_idx, word) in bits.iter().enumerate() {
            let mut w = *word;
            while w != 0 {
                let bit = w.trailing_zeros();
                tags.push((word_idx as u32 * 64 + bit) as u8);
                w &= w - 1;
            }
        }
        tags
    }
}

/// A single resolved record for stats collection.
///
/// Bundles the per-op fields needed by `IdStatsHook::on_record`.
#[derive(Debug, Clone, Copy)]
pub struct StatsRecord {
    /// Graph dictionary ID (0 = default)
    pub g_id: GraphId,
    /// Predicate dictionary ID
    pub p_id: u32,
    /// Subject dictionary ID
    pub s_id: u64,
    /// Datatype ID
    pub dt: ValueTypeTag,
    /// Pre-computed object value hash (from `value_hash()`)
    pub o_hash: u64,
    /// Object kind discriminant (for class tracking)
    pub o_kind: u8,
    /// Object key payload (for class tracking; sid64 when o_kind == REF_ID)
    pub o_key: u64,
    /// Transaction time
    pub t: i64,
    /// true = assertion, false = retraction
    pub op: bool,
    /// Language tag dictionary ID (0 = no language tag, >= 1 = lang_id).
    pub lang_id: u16,
    /// The object's value when it is in the integer family (an `o_type`
    /// decoding as i64). `None` for every other value, and for records whose
    /// source carries no `o_type`, whose hooks do not collect integer
    /// summaries.
    pub integer: Option<i64>,
    /// The object's `o_type`, for value frequencies; `None` for records
    /// whose source carries none, which end any table they would move.
    pub o_type: Option<u16>,
}

/// Construct a `StatsRecord` from a V2 `RunRecordV2` + op byte.
///
/// Maps `OType` to the legacy fields needed by `IdStatsHook::on_record`:
/// - `o_kind`: 0x05 (REF_ID) for `OType::IRI_REF`, TRIPLE_TERM for a term
///   handle, 0 otherwise
/// - `dt`: derived from `OType` category (approximate but consistent)
/// - `o_hash`: uses `value_hash_v2(o_type, o_key)` (V2-compatible domain separation)
/// - `lang_id`: extracted from `OType` if langString, 0 otherwise
pub fn stats_record_from_v2(
    rec: &fluree_db_binary_index::format::run_record_v2::RunRecordV2,
    op: u8,
) -> StatsRecord {
    use fluree_db_core::o_type::OType;

    let ot = OType::from_u16(rec.o_type);

    // Map OType to legacy o_kind: only REF_ID (class tracking) and
    // TRIPLE_TERM (link counts) are special-cased.
    let o_kind = if ot == OType::IRI_REF {
        0x05 // ObjKind::REF_ID
    } else if ot == OType::TRIPLE_TERM {
        fluree_db_core::value_id::ObjKind::TRIPLE_TERM.as_u8()
    } else {
        0
    };

    // Map OType to approximate ValueTypeTag for datatype counting.
    let dt = otype_to_value_type_tag(ot);

    // Extract lang_id from OType (0 if not langString).
    let lang_id = if ot.is_lang_string() {
        ot.as_u16() & 0x3FFF // payload = lang_id
    } else {
        0
    };

    StatsRecord {
        g_id: rec.g_id,
        p_id: rec.p_id,
        s_id: rec.s_id.as_u64(),
        dt,
        o_hash: super::hashing::value_hash_v2(rec.o_type, rec.o_key),
        o_kind,
        o_key: rec.o_key,
        t: rec.t as i64,
        op: op != 0,
        lang_id,
        integer: integer_value(rec.o_type, rec.o_key),
        o_type: Some(rec.o_type),
    }
}

/// An object's value when it is in the integer family: an `o_type` that
/// decodes as i64, which every SUM lane reads as an `xsd:integer`.
#[inline]
pub fn integer_value(o_type: u16, o_key: u64) -> Option<i64> {
    IntegerSummary::integer_of(o_type, o_key)
}

/// Map an `OType` to a `ValueTypeTag` for stats datatype counting.
///
/// The mapping doesn't need to be perfectly granular — it just needs to be
/// consistent so HLL datatype buckets are stable across rebuild/incremental.
fn otype_to_value_type_tag(ot: fluree_db_core::o_type::OType) -> ValueTypeTag {
    use fluree_db_core::o_type::OType;

    if ot.is_lang_string() {
        return ValueTypeTag::LANG_STRING;
    }
    // A typed NumBig o_type counts as its declared datatype, as the runtime
    // stats count the same value from novelty. The by-value
    // `NUM_BIG_OVERFLOW` of a `main` root holds integers and decimals alike,
    // so it stays UNKNOWN.
    if let Some(datatype) = ot.inline_twin() {
        return otype_to_value_type_tag(datatype);
    }

    match ot {
        OType::XSD_BOOLEAN => ValueTypeTag::BOOLEAN,
        OType::XSD_INTEGER => ValueTypeTag::INTEGER,
        OType::XSD_LONG => ValueTypeTag::LONG,
        OType::XSD_INT => ValueTypeTag::INT,
        OType::XSD_SHORT => ValueTypeTag::SHORT,
        OType::XSD_BYTE => ValueTypeTag::BYTE,
        OType::XSD_UNSIGNED_LONG => ValueTypeTag::UNSIGNED_LONG,
        OType::XSD_UNSIGNED_INT => ValueTypeTag::UNSIGNED_INT,
        OType::XSD_UNSIGNED_SHORT => ValueTypeTag::UNSIGNED_SHORT,
        OType::XSD_UNSIGNED_BYTE => ValueTypeTag::UNSIGNED_BYTE,
        OType::XSD_NON_NEGATIVE_INTEGER => ValueTypeTag::NON_NEGATIVE_INTEGER,
        OType::XSD_POSITIVE_INTEGER => ValueTypeTag::POSITIVE_INTEGER,
        OType::XSD_NON_POSITIVE_INTEGER => ValueTypeTag::NON_POSITIVE_INTEGER,
        OType::XSD_NEGATIVE_INTEGER => ValueTypeTag::NEGATIVE_INTEGER,
        OType::XSD_DOUBLE => ValueTypeTag::DOUBLE,
        OType::XSD_FLOAT => ValueTypeTag::FLOAT,
        OType::XSD_DECIMAL => ValueTypeTag::DECIMAL,
        OType::XSD_DECIMAL_INLINE => ValueTypeTag::DECIMAL,
        OType::XSD_DATE => ValueTypeTag::DATE,
        OType::XSD_TIME => ValueTypeTag::TIME,
        OType::XSD_DATE_TIME => ValueTypeTag::DATE_TIME,
        OType::XSD_G_YEAR => ValueTypeTag::G_YEAR,
        OType::XSD_G_YEAR_MONTH => ValueTypeTag::G_YEAR_MONTH,
        OType::XSD_G_MONTH => ValueTypeTag::G_MONTH,
        OType::XSD_G_DAY => ValueTypeTag::G_DAY,
        OType::XSD_G_MONTH_DAY => ValueTypeTag::G_MONTH_DAY,
        OType::XSD_STRING => ValueTypeTag::STRING,
        OType::XSD_ANY_URI => ValueTypeTag::ANY_URI,
        OType::XSD_NORMALIZED_STRING => ValueTypeTag::NORMALIZED_STRING,
        OType::XSD_TOKEN => ValueTypeTag::TOKEN,
        OType::XSD_LANGUAGE => ValueTypeTag::LANGUAGE,
        OType::XSD_BASE64_BINARY => ValueTypeTag::BASE64_BINARY,
        OType::XSD_HEX_BINARY => ValueTypeTag::HEX_BINARY,
        OType::IRI_REF => ValueTypeTag::JSON_LD_ID,
        OType::RDF_JSON => ValueTypeTag::RDF_JSON,
        OType::XSD_DURATION => ValueTypeTag::DURATION,
        OType::XSD_DAY_TIME_DURATION => ValueTypeTag::DAY_TIME_DURATION,
        OType::XSD_YEAR_MONTH_DURATION => ValueTypeTag::YEAR_MONTH_DURATION,
        OType::VECTOR => ValueTypeTag::VECTOR,
        OType::FULLTEXT => ValueTypeTag::FULL_TEXT,
        _ => ValueTypeTag::UNKNOWN,
    }
}

/// Result from `IdStatsHook::finalize()`.
pub struct IdStatsResult {
    /// Per-graph stats entries (authoritative, ID-keyed).
    pub graphs: Vec<GraphStatsEntry>,
    /// Total flake count across all graphs.
    pub total_flakes: u64,
    /// Live rows whose object is a triple term, ledger-wide, as `(p_id, the
    /// term's inner predicate, count)`; zero counts dropped, sorted.
    pub term_rows: Vec<(u32, u32, u64)>,
    /// The hook's per-entry state, moved out whole (not copied: an import's
    /// map is its largest stats allocation), for the statistics store's
    /// registers.
    pub registers: HashMap<GraphPropertyKey, IdPropertyHll>,
}

/// ID-based stats hook for import/index paths where GlobalDicts are available.
///
/// Maintains per-(graph, property) HLL sketches and datatype usage.
/// All keys are numeric IDs — no Sid anywhere.
///
/// # Usage
///
/// ```ignore
/// let mut hook = IdStatsHook::new();
/// // Per resolved op:
/// hook.on_record(&StatsRecord { g_id, p_id, s_id, dt, o_hash, o_kind, o_key, t, op });
/// // After all ops:
/// let result = hook.finalize();
/// ```
#[derive(Debug, Default)]
pub struct IdStatsHook {
    flake_count: usize,
    properties: HashMap<GraphPropertyKey, IdPropertyHll>,
    /// Per-graph flake count (signed delta)
    graph_flakes: HashMap<GraphId, i64>,
    /// p_id for rdf:type (when set, enables class tracking)
    rdf_type_p_id: Option<u32>,
    /// Whether to track reference target-class edges (class→property→ref-class).
    ///
    /// This can be very memory-intensive for large datasets because it requires
    /// retaining per-subject reference histories until finalize time.
    ///
    /// When disabled, class counts + class→property presence still work, but
    /// `finalize_with_aggregate_properties()` will return an empty `class_ref_targets`.
    track_ref_targets: bool,
    /// When true, skip all per-subject map accumulation (subject_class_deltas,
    /// subject_props, subject_prop_dts, subject_prop_langs, subject_ref_history).
    ///
    /// HLL sketches, per-property stats, and class_counts are still tracked.
    /// Use this for the full rebuild path where class stats are computed via
    /// disk-backed streaming over sorted commit files instead.
    hll_only: bool,
    /// Class membership counts: (g_id, class_sid64) → signed delta count.
    /// Graph-scoped so per-graph ClassStatEntry can be derived.
    class_counts: HashMap<(GraphId, u64), i64>,
    /// (g_id, subject) → class_sid64 → signed delta count (net rdf:type membership).
    ///
    /// This is used at finalize-time to derive the subject's current class set,
    /// which is then used to compute:
    /// - class→property presence
    /// - class→property→target-class ref-edge counts
    ///
    /// Keeping deltas (rather than a set) makes this merge-safe across commits.
    subject_class_deltas: HashMap<(GraphId, u64), HashMap<u64, i64>>,
    /// Per-subject property tracking (for retroactive class attribution).
    /// Graph-scoped: (g_id, subject_sid64) → set of p_ids.
    subject_props: HashMap<(GraphId, u64), HashSet<u32>>,
    /// Per-subject ref history: (g_id, subject sid64) → property → object sid64 → signed delta count.
    ///
    /// At finalize-time, this is combined with derived subject/object class sets
    /// to produce class→property→target-class ref-edge counts.
    subject_ref_history: HashMap<(GraphId, u64), HashMap<u32, HashMap<u64, i64>>>,
    /// Per-subject, per-property datatype tracking: (g_id, subject sid64) → p_id → dt_tag → signed delta.
    ///
    /// Used at finalize-time to derive per-class datatype distributions by
    /// cross-referencing with subject_classes.
    subject_prop_dts: HashMap<(GraphId, u64), HashMap<u32, HashMap<u8, i64>>>,
    /// Per-subject, per-property language tag tracking: (g_id, subject sid64) → p_id → lang_id → signed delta.
    ///
    /// Used at finalize-time to derive per-class language distributions by
    /// cross-referencing with subject_classes.
    subject_prop_langs: HashMap<(GraphId, u64), HashMap<u32, HashMap<u16, i64>>>,
    /// Rows whose object is a triple term: (p_id, the term's inner predicate)
    /// → signed delta count. The inner predicate is the handle's high half.
    term_rows: HashMap<(u32, u32), i64>,
    /// The base root's NDV estimates; see [`Self::set_base_ndv`].
    base_ndv: HashMap<GraphPropertyKey, (u64, u64)>,
    /// Whether records give each entry's exact live deltas from a known
    /// starting population (an incremental or full build), so a new entry's
    /// integer summary starts known. An import's hooks see raw per-chunk
    /// records instead and take their summaries from
    /// [`Self::set_integer_summaries`].
    collect_integers: bool,
    /// See [`IdPropertyHll::kept_integers`].
    integer_min_values: u64,
}

impl IdStatsHook {
    pub fn new() -> Self {
        // Default behavior preserves existing incremental stats richness.
        // Import paths may disable ref-target tracking explicitly.
        Self {
            track_ref_targets: true,
            ..Self::default()
        }
    }

    /// Create an HLL-only hook that skips all per-subject map accumulation.
    ///
    /// HLL sketches, per-property stats, and class_counts are still tracked.
    /// Per-subject maps (`subject_class_deltas`, `subject_props`, `subject_prop_dts`,
    /// `subject_prop_langs`, `subject_ref_history`) remain empty.
    ///
    /// Use for the full rebuild path where class stats are computed via
    /// disk-backed streaming over sorted commit files.
    pub fn new_hll_only() -> Self {
        Self {
            hll_only: true,
            track_ref_targets: false,
            collect_integers: true,
            integer_min_values: super::integer_summary_min_values(),
            ..Self::default()
        }
    }

    /// Create a hook seeded with prior per-property HLL sketches.
    ///
    /// Enables incremental refresh: load prior sketches from a CAS blob,
    /// then process only novelty commits. The hook's `on_record()` will
    /// merge new observations into the existing registers.
    pub fn with_prior_properties(properties: HashMap<GraphPropertyKey, IdPropertyHll>) -> Self {
        Self {
            properties,
            track_ref_targets: true,
            collect_integers: true,
            integer_min_values: super::integer_summary_min_values(),
            ..Self::default()
        }
    }

    /// Replace the integer summaries of the entries `summaries` names: those
    /// of an import, collected from its deduplicated live facts. `None` is
    /// unknown.
    pub fn set_integer_summaries(
        &mut self,
        summaries: impl IntoIterator<Item = (GraphPropertyKey, Option<IntegerSummary>)>,
    ) {
        self.integer_min_values = super::integer_summary_min_values();
        for (key, integers) in summaries {
            if let Some(hll) = self.properties.get_mut(&key) {
                hll.integers = integers;
            }
        }
    }

    /// Replace the value frequencies of `g_id`'s entries `states` names:
    /// those of an import, counted from its deduplicated live rows.
    pub fn set_value_states(
        &mut self,
        g_id: GraphId,
        states: impl IntoIterator<Item = (u32, ValueState)>,
    ) {
        self.integer_min_values = super::integer_summary_min_values();
        for (p_id, state) in states {
            if let Some(hll) = self.properties.get_mut(&GraphPropertyKey { g_id, p_id }) {
                hll.values = state;
            }
        }
    }

    /// The base root's `(ndv_values, ndv_subjects)` per entry, for an
    /// incremental build's finalize: each entry takes the larger of its new
    /// estimates and its base ones. HLL NDV only grows, and the base estimate
    /// survives registers a store-less base could not supply.
    pub fn set_base_ndv(&mut self, base: HashMap<GraphPropertyKey, (u64, u64)>) {
        self.base_ndv = base;
    }

    /// Set the predicate ID for rdf:type to enable class tracking.
    pub fn set_rdf_type_p_id(&mut self, p_id: u32) {
        self.rdf_type_p_id = Some(p_id);
    }

    pub fn rdf_type_p_id(&self) -> Option<u32> {
        self.rdf_type_p_id
    }

    /// Enable/disable tracking of reference target-class edges.
    pub fn set_track_ref_targets(&mut self, enabled: bool) {
        self.track_ref_targets = enabled;
    }

    /// Seed the triple-term row count for `(p_id, inner_p_id)` from a base
    /// index, before records move it.
    pub fn seed_term_rows(&mut self, p_id: u32, inner_p_id: u32, count: u64) {
        *self.term_rows.entry((p_id, inner_p_id)).or_insert(0) += count as i64;
    }

    /// Process a single record with resolved IDs.
    ///
    /// Called per-op after the resolver maps Sids to numeric IDs. The signed
    /// count delta is derived from the op alone (assert +1, retract -1),
    /// which is correct when counts accumulate from scratch over an ordered
    /// event replay (rebuild/import). For base-seeded counts use
    /// [`Self::on_record_with_base_presence`].
    pub fn on_record(&mut self, rec: &StatsRecord) {
        let delta: i64 = if rec.op { 1 } else { -1 };
        self.apply_record(rec, delta);
    }

    /// Process a single record whose fact identity's presence in the base
    /// index is known, deriving the signed count delta from the materialized
    /// state transition instead of the raw op: an assert creates a row only
    /// when the fact is base-absent, and a retract removes one only when it
    /// is base-present; otherwise the record changes no rows and counts by 0.
    /// Monotone accumulators (HLL sketches, touched-property sets,
    /// `last_modified_t`) still observe every record.
    ///
    /// Use for base-seeded counts (the incremental path); commit event logs
    /// legitimately contain re-asserts of present facts, and deriving ±1
    /// from the op double-counts them against the seed.
    pub fn on_record_with_base_presence(&mut self, rec: &StatsRecord, base_present: bool) {
        let delta: i64 = match (rec.op, base_present) {
            (true, false) => 1,
            (false, true) => -1,
            (true, true) | (false, false) => 0,
        };
        self.apply_record(rec, delta);
    }

    /// Observe a record without counting it: the monotone accumulators (HLL
    /// sketches, `last_modified_t`, historical datatype tags) see it, and
    /// counts move only through [`Self::count_present`], so it touches no
    /// count map. For a full rebuild,
    /// whose event log can hold what an op's sign miscounts: a retraction
    /// and an assertion of one fact at one `t` (which leave the fact
    /// present), or a retraction of a fact never asserted.
    pub fn observe_record(&mut self, rec: &StatsRecord) {
        self.flake_count += 1;
        self.property_mut(rec).observe(rec);
    }

    /// Count one fact the built index holds: its graph, property, datatype
    /// and class counts each gain one. Only for an [`Self::new_hll_only`]
    /// hook, whose per-subject maps are off; the monotone accumulators saw
    /// the fact's records through [`Self::observe_record`].
    pub fn count_present(&mut self, rec: &StatsRecord) {
        debug_assert!(self.hll_only, "count_present is for HLL-only hooks");
        *self.graph_flakes.entry(rec.g_id).or_insert(0) += 1;
        self.property_mut(rec).add_count(rec, 1);
        if self.rdf_type_p_id == Some(rec.p_id) && rec.o_kind == 0x05 {
            *self.class_counts.entry((rec.g_id, rec.o_key)).or_insert(0) += 1;
        }
    }

    #[inline]
    fn property_mut(&mut self, rec: &StatsRecord) -> &mut IdPropertyHll {
        let collect = self.collect_integers;
        self.properties
            .entry(GraphPropertyKey {
                g_id: rec.g_id,
                p_id: rec.p_id,
            })
            .or_insert_with(|| {
                if collect {
                    IdPropertyHll::new_counted_from_empty()
                } else {
                    IdPropertyHll::new()
                }
            })
    }

    fn apply_record(&mut self, rec: &StatsRecord, delta: i64) {
        self.flake_count += 1;

        // Track per-graph flake count
        *self.graph_flakes.entry(rec.g_id).or_insert(0) += delta;

        let hll = self.property_mut(rec);
        hll.add_count(rec, delta);
        hll.observe(rec);

        if rec.o_kind == fluree_db_core::value_id::ObjKind::TRIPLE_TERM.as_u8() {
            let inner = fluree_db_core::triple_term::term_handle_p_id(rec.o_key);
            *self.term_rows.entry((rec.p_id, inner)).or_insert(0) += delta;
        }

        // Track class membership and class→property attribution (graph-scoped).
        if let Some(rdf_type_pid) = self.rdf_type_p_id {
            if rec.p_id == rdf_type_pid && rec.o_kind == 0x05 {
                // ObjKind::REF_ID == 0x05: this is an rdf:type assertion/retraction.
                // class_counts is always tracked (tiny: bounded by distinct classes).
                *self.class_counts.entry((rec.g_id, rec.o_key)).or_insert(0) += delta;

                if !self.hll_only {
                    *self
                        .subject_class_deltas
                        .entry((rec.g_id, rec.s_id))
                        .or_default()
                        .entry(rec.o_key)
                        .or_insert(0) += delta;
                }
            } else if !self.hll_only {
                // Non-rdf:type property flake: track per-subject property presence on
                // BOTH assertions and retractions. Recording retractions here (issue
                // #1266) lets the incremental class-stat merge revisit a class whose
                // only change this batch is a retraction, so its datatype/lang/ref
                // decrement is applied instead of silently dropped. The set is now
                // "properties touched this batch", not "asserted this batch".
                self.subject_props
                    .entry((rec.g_id, rec.s_id))
                    .or_default()
                    .insert(rec.p_id);
            }

            if !self.hll_only && rec.p_id != rdf_type_pid {
                // Track per-subject datatype usage for class→property→datatype attribution.
                *self
                    .subject_prop_dts
                    .entry((rec.g_id, rec.s_id))
                    .or_default()
                    .entry(rec.p_id)
                    .or_default()
                    .entry(rec.dt.as_u8())
                    .or_insert(0) += delta;

                // Track per-subject language tag usage.
                if rec.lang_id != 0 && rec.dt == ValueTypeTag::LANG_STRING {
                    *self
                        .subject_prop_langs
                        .entry((rec.g_id, rec.s_id))
                        .or_default()
                        .entry(rec.p_id)
                        .or_default()
                        .entry(rec.lang_id)
                        .or_insert(0) += delta;
                }
            }

            // Track reference-valued properties for class→property ref target stats.
            //
            // We track both assertions and retractions via signed deltas.
            // Only applies to ref objects (ObjKind::REF_ID).
            if self.track_ref_targets
                && !self.hll_only
                && rec.p_id != rdf_type_pid
                && rec.o_kind == 0x05
            {
                // Record per-subject ref history (for retroactive attribution on rdf:type)
                *self
                    .subject_ref_history
                    .entry((rec.g_id, rec.s_id))
                    .or_default()
                    .entry(rec.p_id)
                    .or_default()
                    .entry(rec.o_key)
                    .or_insert(0) += delta;
            }
        }
    }

    /// Discount duplicate statements collapsed by the import SPOT merge.
    ///
    /// Import worker hooks are fed per chunk, upstream of the cross-chunk
    /// merge, so a statement duplicated across chunks was counted once per
    /// copy; the merge reports the collapsed copies here. Only the exact
    /// counters move — HLL sketches, `last_modified_t`, and historical
    /// datatype tags are duplicate-insensitive and stay untouched. Worker
    /// hooks never track class detail (rdf:type p_id unset), so class maps
    /// need no correction; the set-view class stats come from the
    /// `SpotClassStatsCollector` on the already-deduplicated merge output.
    ///
    /// `inner_p_id` is a triple-term row's inner predicate (ignored for other
    /// rows).
    pub fn discount_import_duplicates(
        &mut self,
        g_id: GraphId,
        p_id: u32,
        o_type: u16,
        inner_p_id: u32,
        n: u64,
    ) {
        let delta = n as i64;
        if fluree_db_core::o_type::OType::from_u16(o_type)
            == fluree_db_core::o_type::OType::TRIPLE_TERM
        {
            *self.term_rows.entry((p_id, inner_p_id)).or_insert(0) -= delta;
        }
        self.flake_count = self.flake_count.saturating_sub(n as usize);
        *self.graph_flakes.entry(g_id).or_insert(0) -= delta;
        let hll = self
            .properties
            .entry(GraphPropertyKey { g_id, p_id })
            .or_insert_with(IdPropertyHll::new);
        hll.count -= delta;
        let dt = otype_to_value_type_tag(fluree_db_core::o_type::OType::from_u16(o_type));
        *hll.datatypes.entry(dt.as_u8()).or_insert(0) -= delta;
    }

    /// Merge another hook into this one (for cross-commit accumulation).
    ///
    /// HLL: register-wise max. Counts: additive.
    pub fn merge_from(&mut self, other: IdStatsHook) {
        self.flake_count += other.flake_count;

        for (g_id, delta) in other.graph_flakes {
            *self.graph_flakes.entry(g_id).or_insert(0) += delta;
        }

        for (key, other_hll) in other.properties {
            match self.properties.entry(key) {
                std::collections::hash_map::Entry::Occupied(mut e) => {
                    e.get_mut().merge_from(&other_hll);
                }
                std::collections::hash_map::Entry::Vacant(e) => {
                    e.insert(other_hll);
                }
            }
        }

        // Merge class counts and attribution inputs
        if self.rdf_type_p_id.is_none() {
            self.rdf_type_p_id = other.rdf_type_p_id;
        }
        if !self.track_ref_targets {
            self.track_ref_targets = other.track_ref_targets;
        }
        for (key, delta) in other.class_counts {
            *self.class_counts.entry(key).or_insert(0) += delta;
        }
        for (key, delta) in other.term_rows {
            *self.term_rows.entry(key).or_insert(0) += delta;
        }
        if !self.hll_only {
            for (key, class_map) in other.subject_class_deltas {
                let entry = self.subject_class_deltas.entry(key).or_default();
                for (class_sid64, delta) in class_map {
                    *entry.entry(class_sid64).or_insert(0) += delta;
                }
            }
            for (key, props) in other.subject_props {
                self.subject_props.entry(key).or_default().extend(props);
            }
            // Merge per-subject, per-property datatype/language deltas. (These
            // were previously dropped here, leaving class→property→datatype/lang
            // attribution empty after any multi-worker accumulation.)
            for (key, per_prop) in other.subject_prop_dts {
                let entry = self.subject_prop_dts.entry(key).or_default();
                for (p_id, dts) in per_prop {
                    let dt_entry = entry.entry(p_id).or_default();
                    for (dt, delta) in dts {
                        *dt_entry.entry(dt).or_insert(0) += delta;
                    }
                }
            }
            for (key, per_prop) in other.subject_prop_langs {
                let entry = self.subject_prop_langs.entry(key).or_default();
                for (p_id, langs) in per_prop {
                    let lang_entry = entry.entry(p_id).or_default();
                    for (lang, delta) in langs {
                        *lang_entry.entry(lang).or_insert(0) += delta;
                    }
                }
            }
        }
        // Merge per-subject ref history.
        if self.track_ref_targets && !self.hll_only {
            for (key, per_prop) in other.subject_ref_history {
                let entry = self.subject_ref_history.entry(key).or_default();
                for (p_id, objs) in per_prop {
                    let o_entry = entry.entry(p_id).or_default();
                    for (obj, d) in objs {
                        *o_entry.entry(obj).or_insert(0) += d;
                    }
                }
            }
        }
    }

    /// Borrow the internal properties map (for sketch persistence before finalize).
    pub fn properties(&self) -> &HashMap<GraphPropertyKey, IdPropertyHll> {
        &self.properties
    }

    /// Total flake count (all graphs, all ops).
    pub fn flake_count(&self) -> usize {
        self.flake_count
    }

    /// Mutable access to per-graph flake totals.
    ///
    /// Used by incremental indexing to seed base-root flake counts before
    /// feeding novelty records, so `finalize()` produces correct totals
    /// (base + delta) rather than delta-only.
    pub fn graph_flakes_mut(&mut self) -> &mut HashMap<GraphId, i64> {
        &mut self.graph_flakes
    }

    /// Read-only access to class membership count deltas.
    ///
    /// Used by incremental indexing to extract novelty-only class count deltas
    /// (before finalize consumes the hook). Keyed by `(g_id, class_sid64)`,
    /// values are signed deltas: +1 per rdf:type assertion, -1 per retraction.
    pub fn class_count_deltas(&self) -> &HashMap<(GraphId, u64), i64> {
        &self.class_counts
    }

    /// Read-only access to per-subject rdf:type deltas.
    ///
    /// Keyed by `(g_id, subject_sid64)`, values are `class_sid64 -> signed delta`.
    /// Used by incremental indexing to merge novelty rdf:type deltas with
    /// base class memberships from the PSOT index.
    pub fn subject_class_deltas(&self) -> &HashMap<(GraphId, u64), HashMap<u64, i64>> {
        &self.subject_class_deltas
    }

    /// Read-only access to per-subject property sets.
    ///
    /// Keyed by `(g_id, subject_sid64)`, values are the set of predicate IDs
    /// that subject has in novelty. Used by incremental indexing for
    /// class-property attribution.
    pub fn subject_props(&self) -> &HashMap<(GraphId, u64), HashSet<u32>> {
        &self.subject_props
    }

    /// Read-only access to per-subject ref history.
    ///
    /// Keyed by `(g_id, subject_sid64)`, values are
    /// `property_p_id -> object_sid64 -> signed delta`.
    /// Used by incremental indexing for computing ref-class edges.
    #[allow(clippy::type_complexity)]
    pub fn subject_ref_history(&self) -> &HashMap<(GraphId, u64), HashMap<u32, HashMap<u64, i64>>> {
        &self.subject_ref_history
    }

    /// Read-only access to per-subject, per-property datatype deltas.
    ///
    /// Keyed by `(g_id, subject_sid64)`, values are `p_id -> dt_tag(u8) -> signed delta`.
    /// Used by incremental indexing for class→property→datatype attribution.
    #[allow(clippy::type_complexity)]
    pub fn subject_prop_dts(&self) -> &HashMap<(GraphId, u64), HashMap<u32, HashMap<u8, i64>>> {
        &self.subject_prop_dts
    }

    /// Read-only access to per-subject, per-property language tag deltas.
    ///
    /// Keyed by `(g_id, subject_sid64)`, values are `p_id -> lang_id(u16) -> signed delta`.
    /// Used by incremental indexing for class→property→lang attribution.
    #[allow(clippy::type_complexity)]
    pub fn subject_prop_langs(&self) -> &HashMap<(GraphId, u64), HashMap<u32, HashMap<u16, i64>>> {
        &self.subject_prop_langs
    }

    /// Produce per-graph stats and aggregate property stats.
    ///
    /// Includes all graphs (default, txn-meta, config, user named graphs).
    /// Clamps all signed deltas to 0.
    pub fn finalize(self) -> IdStatsResult {
        let mut result = self.finalize_ref();
        result.registers = self.properties;
        result
    }

    fn finalize_ref(&self) -> IdStatsResult {
        // Group by g_id, then by p_id
        let mut graph_map: HashMap<GraphId, Vec<(&GraphPropertyKey, &IdPropertyHll)>> =
            HashMap::new();
        for (key, hll) in &self.properties {
            graph_map.entry(key.g_id).or_default().push((key, hll));
        }

        // Build per-graph entries
        let mut graphs: Vec<GraphStatsEntry> = Vec::new();

        for (&g_id, entries) in &graph_map {
            let mut props: Vec<GraphPropertyStatEntry> = Vec::new();
            for (key, hll) in entries {
                // Clamp count to 0
                let count = hll.count.max(0) as u64;
                let datatypes: Vec<(u8, u64)> = hll
                    .datatypes
                    .iter()
                    .filter(|(_, &v)| v > 0)
                    .map(|(&dt, &v)| (dt, v.max(0) as u64))
                    .collect();

                let (base_values, base_subjects) =
                    self.base_ndv.get(*key).copied().unwrap_or_default();
                let values = hll.kept_values(count, self.integer_min_values);
                // An exact table counts the live distinct values, which can
                // fall; the HLL estimate counts every value ever observed.
                let ndv_values = match &values {
                    Some(t) => t.counts.len() as u64,
                    None => hll.values_hll.estimate().max(base_values),
                };
                let ndv_subjects = hll.subjects_hll.estimate().max(base_subjects);

                props.push(GraphPropertyStatEntry {
                    p_id: key.p_id,
                    count,
                    ndv_values,
                    ndv_subjects,
                    last_modified_t: hll.last_modified_t,
                    observed_datatypes: PropertyStatEntry::tags_of(&datatypes),
                    historical_datatypes: hll.historical_datatypes(),
                    integers: hll
                        .kept_integers(count, self.integer_min_values)
                        .map(Box::new),
                    values,
                    datatypes,
                });
            }

            // Sort properties by p_id for determinism
            props.sort_by_key(|p| p.p_id);

            let graph_flake_count =
                self.graph_flakes.get(&g_id).copied().unwrap_or(0).max(0) as u64;

            graphs.push(GraphStatsEntry {
                g_id,
                flakes: graph_flake_count,
                size: 0, // Populated by index build, not available here
                properties: props.into(),
                classes: None, // Populated by caller after finalize
            });
        }

        // Sort graphs by g_id for determinism
        graphs.sort_by_key(|g| g.g_id);

        let total_flakes: u64 = self
            .graph_flakes
            .iter()
            .map(|(_, &delta)| delta.max(0) as u64)
            .sum();

        let mut term_rows: Vec<(u32, u32, u64)> = self
            .term_rows
            .iter()
            .filter(|(_, &n)| n > 0)
            .map(|(&(p_id, inner), &n)| (p_id, inner, n as u64))
            .collect();
        term_rows.sort_unstable();

        IdStatsResult {
            graphs,
            total_flakes,
            term_rows,
            registers: HashMap::new(),
        }
    }

    /// Like [`finalize`], but also moves out the per-subject tracking maps
    /// instead of requiring the caller to `.clone()` them beforehand.
    ///
    /// This avoids temporarily doubling memory by cloning large maps before
    /// `finalize()` consumes the hook. The maps are moved out via
    /// `std::mem::take()`, then `finalize()` runs on the emptied struct.
    #[allow(clippy::type_complexity)]
    pub fn finalize_into_parts(
        mut self,
    ) -> (
        IdStatsResult,
        HashMap<(GraphId, u64), i64>,               // class_count_deltas
        HashMap<(GraphId, u64), HashMap<u64, i64>>, // subject_class_deltas
        HashMap<(GraphId, u64), HashSet<u32>>,      // subject_props
        HashMap<(GraphId, u64), HashMap<u32, HashMap<u8, i64>>>, // subject_prop_dts
        HashMap<(GraphId, u64), HashMap<u32, HashMap<u16, i64>>>, // subject_prop_langs
        HashMap<(GraphId, u64), HashMap<u32, HashMap<u64, i64>>>, // subject_ref_history
    ) {
        let class_count_deltas = std::mem::take(&mut self.class_counts);
        let subject_class_deltas = std::mem::take(&mut self.subject_class_deltas);
        let subject_props = std::mem::take(&mut self.subject_props);
        let subject_prop_dts = std::mem::take(&mut self.subject_prop_dts);
        let subject_prop_langs = std::mem::take(&mut self.subject_prop_langs);
        let subject_ref_history = std::mem::take(&mut self.subject_ref_history);
        let result = self.finalize();
        (
            result,
            class_count_deltas,
            subject_class_deltas,
            subject_props,
            subject_prop_dts,
            subject_prop_langs,
            subject_ref_history,
        )
    }

    /// Finalize into per-graph stats plus a ledger-wide aggregate property view
    /// and graph-scoped class membership counts.
    ///
    /// The aggregate view is keyed only by `p_id` (across all graphs), with HLL sketches
    /// merged across graphs so NDV estimates remain meaningful. Datatype counts are summed
    /// across graphs.
    ///
    /// Class outputs are graph-scoped:
    /// - `class_counts`: `(g_id, class_sid64, count)` triples
    /// - `class_properties`: `(g_id, class_sid64) -> HashSet<p_id>`
    /// - `class_ref_targets`: `(g_id, class_sid64) -> p_id -> target_class_sid64 -> delta`
    ///
    /// Includes all graphs (default, txn-meta, config, user named graphs).
    #[allow(clippy::type_complexity)]
    pub fn finalize_with_aggregate_properties(
        self,
    ) -> (
        IdStatsResult,
        Vec<GraphPropertyStatEntry>,
        Vec<(GraphId, u64, u64)>,
        HashMap<(GraphId, u64), HashSet<u32>>,
        HashMap<(GraphId, u64), HashMap<u32, HashMap<u64, i64>>>,
    ) {
        // Aggregate by p_id across all graphs
        let mut agg: HashMap<u32, IdPropertyHll> = HashMap::new();
        for (key, hll) in &self.properties {
            agg.entry(key.p_id)
                .or_insert_with(IdPropertyHll::new)
                .merge_from(hll);
        }

        let mut properties: Vec<GraphPropertyStatEntry> = agg
            .into_iter()
            .map(|(p_id, hll)| {
                let count = hll.count.max(0) as u64;
                let datatypes: Vec<(u8, u64)> = hll
                    .datatypes
                    .iter()
                    .filter(|(_, &v)| v > 0)
                    .map(|(&dt, &v)| (dt, v.max(0) as u64))
                    .collect();

                GraphPropertyStatEntry {
                    p_id,
                    count,
                    ndv_values: hll.values_hll.estimate(),
                    ndv_subjects: hll.subjects_hll.estimate(),
                    last_modified_t: hll.last_modified_t,
                    observed_datatypes: PropertyStatEntry::tags_of(&datatypes),
                    historical_datatypes: hll.historical_datatypes(),
                    integers: None,
                    values: None,
                    datatypes,
                }
            })
            .collect();

        // Deterministic ordering
        properties.sort_by_key(|p| p.p_id);

        // Extract class counts ((g_id, sid64) → count), clamped to 0
        let mut class_counts: Vec<(GraphId, u64, u64)> = self
            .class_counts
            .iter()
            .filter(|(_, &delta)| delta > 0)
            .map(|(&(g_id, sid64), &delta)| (g_id, sid64, delta as u64))
            .collect();
        class_counts.sort_by_key(|&(g_id, sid64, _)| (g_id, sid64));

        // Derive current (g_id, subject) → classes from rdf:type deltas (net membership).
        let mut subject_classes: HashMap<(GraphId, u64), Vec<u64>> = HashMap::new();
        for (&(g_id, subj_sid64), class_map) in &self.subject_class_deltas {
            let mut classes: Vec<u64> = class_map
                .iter()
                .filter_map(|(&class_sid64, &d)| (d > 0).then_some(class_sid64))
                .collect();
            if classes.is_empty() {
                continue;
            }
            classes.sort_unstable();
            subject_classes.insert((g_id, subj_sid64), classes);
        }

        // Compute class→property presence from subject_props + current classes (graph-scoped).
        let mut class_properties: HashMap<(GraphId, u64), HashSet<u32>> = HashMap::new();
        for (&(g_id, subj_sid64), props) in &self.subject_props {
            let Some(classes) = subject_classes.get(&(g_id, subj_sid64)) else {
                continue;
            };
            for &class_sid64 in classes {
                class_properties
                    .entry((g_id, class_sid64))
                    .or_default()
                    .extend(props.iter().copied());
            }
        }

        // Compute class→property→target-class ref-edge counts from subject_ref_history
        // and current (net) subject/object class sets (graph-scoped).
        let mut class_ref_targets: HashMap<(GraphId, u64), HashMap<u32, HashMap<u64, i64>>> =
            HashMap::new();
        for (&(g_id, subj_sid64), per_prop) in &self.subject_ref_history {
            let Some(subj_classes) = subject_classes.get(&(g_id, subj_sid64)) else {
                continue;
            };
            for (&p_id, objs) in per_prop {
                for (&obj_sid64, &edge_delta) in objs {
                    if edge_delta == 0 {
                        continue;
                    }
                    let Some(obj_classes) = subject_classes.get(&(g_id, obj_sid64)) else {
                        continue;
                    };
                    for &subj_class_sid64 in subj_classes {
                        for &obj_class_sid64 in obj_classes {
                            *class_ref_targets
                                .entry((g_id, subj_class_sid64))
                                .or_default()
                                .entry(p_id)
                                .or_default()
                                .entry(obj_class_sid64)
                                .or_insert(0) += edge_delta;
                        }
                    }
                }
            }
        }

        let graphs = self.finalize();
        (
            graphs,
            properties,
            class_counts,
            class_properties,
            class_ref_targets,
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use fluree_db_core::value_counts::{ValueCount, ValueCounts};
    use std::collections::HashMap;

    /// An arena-stored number counts as its declared datatype, the tag the
    /// runtime stats give the same value from novelty (#1321).
    #[test]
    fn num_big_o_types_count_as_their_declared_datatype() {
        use fluree_db_core::o_type::OType;
        assert_eq!(
            otype_to_value_type_tag(OType::NUM_BIG_UNSIGNED_LONG),
            ValueTypeTag::UNSIGNED_LONG
        );
        assert_eq!(
            otype_to_value_type_tag(OType::NUM_BIG_INTEGER),
            ValueTypeTag::INTEGER
        );
        assert_eq!(
            otype_to_value_type_tag(OType::NUM_BIG_DECIMAL),
            ValueTypeTag::DECIMAL
        );
        for ot in OType::NUM_BIG_TYPED {
            let tag = otype_to_value_type_tag(ot);
            assert_ne!(tag, ValueTypeTag::UNKNOWN, "{ot:?}");
            assert_eq!(
                tag,
                otype_to_value_type_tag(ot.inline_twin().unwrap()),
                "{ot:?}"
            );
        }
        assert_eq!(
            otype_to_value_type_tag(OType::NUM_BIG_OVERFLOW),
            ValueTypeTag::UNKNOWN
        );
    }

    #[test]
    fn test_id_stats_hook_with_prior_properties() {
        let mut prior = HashMap::new();
        let mut hll = IdPropertyHll::new();
        hll.values_hll.insert_hash(100);
        hll.subjects_hll.insert_hash(1000);
        hll.count = 5;
        hll.last_modified_t = 3;
        prior.insert(GraphPropertyKey { g_id: 0, p_id: 1 }, hll);

        let hook = IdStatsHook::with_prior_properties(prior);
        let props = hook.properties();
        assert_eq!(props.len(), 1);

        let key = GraphPropertyKey { g_id: 0, p_id: 1 };
        assert_eq!(props[&key].count, 5);
        assert_eq!(props[&key].last_modified_t, 3);
    }

    /// One entry per case: a base estimate above what empty registers give
    /// (a store-less base), below and above the new estimates, and none.
    #[test]
    fn finalize_floors_ndv_at_the_base_estimates() {
        let key = |p_id| GraphPropertyKey { g_id: 0, p_id };
        let entry = |hashes: std::ops::Range<u64>| {
            let mut hll = IdPropertyHll::new();
            for h in hashes {
                hll.values_hll
                    .insert_hash(h.wrapping_mul(0x9E37_79B9_7F4A_7C15));
                hll.subjects_hll
                    .insert_hash(h.wrapping_mul(0xC2B2_AE3D_27D4_EB4F));
            }
            hll.count = 1;
            hll
        };
        let estimates =
            |hll: &IdPropertyHll| (hll.values_hll.estimate(), hll.subjects_hll.estimate());
        let prior: HashMap<_, _> = [
            (key(1), entry(0..0)),
            (key(2), entry(0..50)),
            (key(3), entry(0..50)),
            (key(4), entry(0..50)),
        ]
        .into_iter()
        .collect();
        let fresh = estimates(&prior[&key(2)]);
        let mut hook = IdStatsHook::with_prior_properties(prior);
        hook.set_base_ndv(
            [(key(1), (700, 600)), (key(2), (900, 800)), (key(3), (1, 1))]
                .into_iter()
                .collect(),
        );

        let result = hook.finalize();
        let ndv: HashMap<u32, (u64, u64)> = result.graphs[0]
            .properties
            .iter()
            .map(|p| (p.p_id, (p.ndv_values, p.ndv_subjects)))
            .collect();
        assert_eq!(ndv[&1], (700, 600), "empty registers: the base estimates");
        assert_eq!(ndv[&2], (900, 800), "below its base: the floor");
        assert_eq!(ndv[&3], fresh, "above its base: the new estimates");
        assert_eq!(ndv[&4], fresh, "no base: the new estimates");
    }

    #[test]
    fn inline_decimal_otype_classified_as_decimal() {
        use fluree_db_core::o_type::OType;
        // Both the lossy f64 decimal lane and the exact inline lane count as
        // DECIMAL for datatype stats, so a reindexed (inline) ledger reports the
        // same property datatype as before.
        assert_eq!(
            otype_to_value_type_tag(OType::XSD_DECIMAL),
            ValueTypeTag::DECIMAL
        );
        assert_eq!(
            otype_to_value_type_tag(OType::XSD_DECIMAL_INLINE),
            ValueTypeTag::DECIMAL
        );
    }

    /// The indexer's own guard on the sketch it persists.
    ///
    /// `merge_from` is register-wise max, so merging a disjoint sketch
    /// can only raise the estimate, and the merged estimate must be
    /// near the true union cardinality. The kernel tests this too, but
    /// the indexer had no test that would redden if the kernel's merge
    /// regressed under it -- flipping that max to a min left all of the
    /// indexer's tests green.
    #[test]
    fn merge_from_unions_the_sketches() {
        // Fed the way the refresh path feeds it: `subject_hash`, not a
        // raw counter. The sketch takes an already-mixed 64-bit hash,
        // and a value with structure left in it (`i * odd`) inflates
        // the estimate by most of a factor of two.
        let mut a = IdPropertyHll::new();
        let mut b = IdPropertyHll::new();
        for i in 0..5_000u64 {
            a.subjects_hll.insert_hash(subject_hash(i));
        }
        for i in 5_000..10_000u64 {
            b.subjects_hll.insert_hash(subject_hash(i));
        }
        let (only_a, only_b) = (a.subjects_hll.estimate(), b.subjects_hll.estimate());

        a.merge_from(&b);
        let merged = a.subjects_hll.estimate();

        assert!(
            merged >= only_a && merged >= only_b,
            "merge must not lower the estimate: {only_a} + {only_b} -> {merged}"
        );
        // 256 registers is about 6.5% relative error; allow three sigma.
        let err = (merged as f64 - 10_000.0).abs() / 10_000.0;
        assert!(err < 0.20, "merged estimate {merged} is not near 10,000");
    }

    fn record(op: bool, t: i64) -> StatsRecord {
        StatsRecord {
            g_id: 0,
            p_id: 1,
            s_id: 10,
            dt: fluree_db_core::value_id::ValueTypeTag::INTEGER,
            o_hash: 42,
            o_kind: 0,
            o_key: 7,
            t,
            op,
            lang_id: 0,
            integer: Some(7),
            o_type: Some(fluree_db_core::o_type::OType::XSD_INTEGER.as_u16()),
        }
    }

    fn integers(integers: u64, others: u64) -> IdPropertyHll {
        IdPropertyHll {
            integers: Some(IntegerSummary {
                integers,
                others,
                sum: 0,
            }),
            ..IdPropertyHll::new()
        }
    }

    #[test]
    fn a_summary_is_kept_from_the_threshold_and_held_down_to_half_of_it() {
        let fresh = integers(9, 1);
        assert_eq!(fresh.kept_integers(10, 10).map(|s| s.integers), Some(9));
        assert_eq!(fresh.kept_integers(10, 11), None, "below the bar");

        let mut held = integers(4, 1);
        held.integers_were_kept = true;
        assert!(
            held.kept_integers(5, 10).is_some(),
            "half the bar for a held one"
        );
        assert!(held.kept_integers(5, 11).is_none(), "below half");
        assert!(integers(0, 0).kept_integers(0, 0).is_some(), "known-empty");
    }

    #[test]
    fn a_summary_that_disagrees_with_its_count_is_dropped() {
        assert!(integers(3, 1).kept_integers(5, 0).is_none());
        assert!(
            IdPropertyHll::new().kept_integers(0, 0).is_none(),
            "unknown"
        );
    }

    #[test]
    fn a_reassertion_or_absent_retraction_leaves_the_summary() {
        let mut hook = IdStatsHook::new_hll_only();
        let key = GraphPropertyKey { g_id: 0, p_id: 1 };
        hook.count_present(&record(true, 1));
        let mut incr = IdStatsHook::with_prior_properties(HashMap::from([(
            key.clone(),
            std::mem::replace(hook.properties.get_mut(&key).unwrap(), IdPropertyHll::new()),
        )]));
        incr.on_record_with_base_presence(&record(true, 2), true);
        incr.on_record_with_base_presence(&record(false, 2), false);
        assert_eq!(
            incr.properties[&key].integers,
            Some(IntegerSummary {
                integers: 1,
                others: 0,
                sum: 7
            })
        );
        incr.on_record_with_base_presence(&record(false, 3), true);
        assert_eq!(incr.properties[&key].integers, Some(IntegerSummary::EMPTY));
    }

    fn valued(o_type: u16, o_key: u64) -> StatsRecord {
        StatsRecord {
            o_type: Some(o_type),
            o_key,
            ..record(true, 1)
        }
    }

    fn table_of(hook: &IdStatsHook) -> Vec<(u64, u64)> {
        match &hook.properties[&GraphPropertyKey { g_id: 0, p_id: 1 }].values {
            ValueState::Exact(t) => t.values().iter().map(|v| (v.o_key, v.count)).collect(),
            other => panic!("not exact: {other:?}"),
        }
    }

    #[test]
    fn a_full_build_counts_each_value_until_the_cap_declines_it() {
        let int = fluree_db_core::o_type::OType::XSD_INTEGER.as_u16();
        let mut hook = IdStatsHook::new_hll_only();
        for key in [3, 1, 3, 3] {
            hook.count_present(&valued(int, key));
        }
        assert_eq!(table_of(&hook), vec![(1, 1), (3, 3)]);
        let entry = &hook.properties[&GraphPropertyKey { g_id: 0, p_id: 1 }];
        assert_eq!(
            entry.kept_values(4, 4).map(|t| t.counts.len()),
            Some(2),
            "kept from the threshold"
        );
        assert!(entry.kept_values(4, 5).is_none(), "below it");
        assert!(
            entry.kept_values(5, 0).is_none(),
            "disagreeing with the count"
        );

        for key in 100..100 + super::super::value_counts_cap() as u64 {
            hook.count_present(&valued(int, key));
        }
        assert!(hook.properties[&GraphPropertyKey { g_id: 0, p_id: 1 }].values_declined());
        let arena = fluree_db_core::o_type::OType::NUM_BIG_INTEGER.as_u16();
        let mut hook = IdStatsHook::new_hll_only();
        hook.count_present(&valued(arena, 1));
        assert!(
            hook.properties[&GraphPropertyKey { g_id: 0, p_id: 1 }].values_declined(),
            "an arena handle"
        );
    }

    #[test]
    fn incremental_deltas_move_a_seeded_table_and_unknown_stays_unknown() {
        let int = fluree_db_core::o_type::OType::XSD_INTEGER.as_u16();
        let key = GraphPropertyKey { g_id: 0, p_id: 1 };
        let mut seeded = IdPropertyHll::new();
        seeded.count = 2;
        seeded.seed_values(ValueState::Exact(Arc::new(
            ValueCounts::from_values(
                [ValueCount {
                    o_type: int,
                    o_key: 7,
                    count: 2,
                }],
                4,
            )
            .unwrap(),
        )));
        let mut hook = IdStatsHook::with_prior_properties(HashMap::from([(key.clone(), seeded)]));
        // A reassertion and an absent retraction move nothing.
        hook.on_record_with_base_presence(&valued(int, 7), true);
        hook.on_record_with_base_presence(
            &StatsRecord {
                op: false,
                ..valued(int, 8)
            },
            false,
        );
        hook.on_record_with_base_presence(&valued(int, 8), false);
        hook.on_record_with_base_presence(
            &StatsRecord {
                op: false,
                ..valued(int, 7)
            },
            true,
        );
        assert_eq!(table_of(&hook), vec![(7, 1), (8, 1)]);
        let entry = &hook.properties[&key];
        assert!(entry.kept_values(2, 2).is_some(), "a held table");
        // A record without an o_type ends it.
        hook.on_record_with_base_presence(
            &StatsRecord {
                o_type: None,
                ..valued(int, 9)
            },
            false,
        );
        assert!(hook.properties[&key].values_unknown());

        let mut hook = seeded_hook(0);
        hook.on_record_with_base_presence(&valued(int, 1), false);
        assert!(
            hook.properties[&key].values_unknown(),
            "an unknown entry stays unknown"
        );
    }

    fn seeded_hook(count: i64) -> IdStatsHook {
        let mut prior = HashMap::new();
        let mut hll = IdPropertyHll::new();
        hll.count = count;
        prior.insert(GraphPropertyKey { g_id: 0, p_id: 1 }, hll);
        IdStatsHook::with_prior_properties(prior)
    }

    fn property_count(hook: &IdStatsHook) -> i64 {
        hook.properties()[&GraphPropertyKey { g_id: 0, p_id: 1 }].count
    }

    /// Base-seeded counts change only on real state transitions: assert of an
    /// absent fact (+1) and retract of a present fact (-1).
    #[test]
    fn base_presence_delta_counts_transitions_only() {
        let mut hook = seeded_hook(5);
        hook.on_record_with_base_presence(&record(true, 1), false); // created
        assert_eq!(property_count(&hook), 6);
        hook.on_record_with_base_presence(&record(false, 2), true); // removed
        assert_eq!(property_count(&hook), 5);
    }

    /// A re-assert of a base-present fact and a retract of a base-absent
    /// fact are no-ops for counts; commit event logs legitimately contain
    /// both (facts are re-asserted across commits, and a window's
    /// assert+retract of a new fact dedups to a lone retract).
    #[test]
    fn base_presence_delta_ignores_noop_events() {
        let mut hook = seeded_hook(5);
        hook.on_record_with_base_presence(&record(true, 1), true); // re-assert
        assert_eq!(property_count(&hook), 5);
        hook.on_record_with_base_presence(&record(false, 2), false); // retract of absent
        assert_eq!(property_count(&hook), 5);
    }

    /// Zero-delta records still feed the monotone accumulators: NDV sketches
    /// and last-modified tracking observe every record.
    #[test]
    fn noop_events_still_feed_monotone_accumulators() {
        let mut hook = seeded_hook(5);
        hook.on_record_with_base_presence(&record(true, 9), true);
        let hll = &hook.properties()[&GraphPropertyKey { g_id: 0, p_id: 1 }];
        assert_eq!(hll.last_modified_t, 9);
        assert!(hll.values_hll.estimate() > 0, "value sketch observed");
    }

    /// Import-merge duplicate discounts move exactly the exact counters —
    /// graph flakes, property count, per-datatype count — and leave the
    /// monotone accumulators (HLL, last_modified_t, historical tags) alone.
    #[test]
    fn discount_import_duplicates_moves_exact_counters_only() {
        use fluree_db_core::o_type::OType;

        let mut hook = IdStatsHook::new();
        // Two copies of the same fact counted by per-chunk worker hooks.
        hook.on_record(&record(true, 1));
        hook.on_record(&record(true, 1));
        let hll_before = hook.properties()[&GraphPropertyKey { g_id: 0, p_id: 1 }]
            .values_hll
            .estimate();

        // The merge collapsed one copy. record() uses ValueTypeTag::INTEGER,
        // which OType::XSD_INTEGER maps back to.
        hook.discount_import_duplicates(0, 1, OType::XSD_INTEGER.as_u16(), 0, 1);

        assert_eq!(property_count(&hook), 1);
        assert_eq!(hook.graph_flakes_mut()[&0], 1);
        let hll = &hook.properties()[&GraphPropertyKey { g_id: 0, p_id: 1 }];
        assert_eq!(
            hll.datatypes[&fluree_db_core::value_id::ValueTypeTag::INTEGER.as_u8()],
            1
        );
        assert_eq!(hll.values_hll.estimate(), hll_before, "HLL untouched");
        assert_eq!(hll.last_modified_t, 1);
    }

    /// The op-derived path is unchanged: ±1 regardless of any base.
    #[test]
    fn event_delta_path_counts_every_op() {
        let mut hook = seeded_hook(0);
        hook.on_record(&record(true, 1));
        hook.on_record(&record(true, 2));
        hook.on_record(&record(false, 3));
        assert_eq!(property_count(&hook), 1);
    }

    /// Link rows count per inner predicate (the handle's high half) with the
    /// same signed deltas as property counts, through merge, the import
    /// duplicate discount and a base seed.
    #[test]
    fn triple_term_rows_count_live_links_per_inner_predicate() {
        use fluree_db_binary_index::format::run_record_v2::RunRecordV2;
        use fluree_db_core::o_type::OType;
        use fluree_db_core::subject_id::SubjectId;
        use fluree_db_core::triple_term::term_handle;

        let link = |g_id: GraphId, inner: u32, seq: u32, op: u8| {
            let rec = RunRecordV2 {
                s_id: SubjectId(10 + u64::from(seq)),
                o_key: term_handle(inner, seq),
                p_id: 3,
                t: 1,
                o_i: fluree_db_binary_index::format::run_record::LIST_INDEX_NONE,
                o_type: OType::TRIPLE_TERM.as_u16(),
                g_id,
            };
            stats_record_from_v2(&rec, op)
        };
        let rows = |hook: IdStatsHook| hook.finalize().term_rows;

        let mut hook = IdStatsHook::new();
        hook.on_record(&link(0, 7, 0, 1));
        hook.on_record(&link(2, 7, 1, 1));
        hook.on_record(&link(0, 9, 0, 1));
        hook.on_record(&link(0, 9, 0, 0));
        hook.on_record(&record(true, 1));
        let mut other = IdStatsHook::new();
        other.on_record(&link(0, 7, 2, 1));
        hook.merge_from(other);
        hook.discount_import_duplicates(0, 3, OType::TRIPLE_TERM.as_u16(), 7, 1);
        assert_eq!(rows(hook), vec![(3, 7, 2)]);

        let mut seeded = IdStatsHook::new();
        seeded.seed_term_rows(3, 9, 4);
        seeded.on_record_with_base_presence(&link(0, 9, 0, 0), true);
        seeded.on_record_with_base_presence(&link(0, 9, 5, 1), true);
        assert_eq!(rows(seeded), vec![(3, 9, 3)]);

        let entries = crate::stats::link_stat_entries(&[(3, 7, 2), (4, 7, 5)], Some(3), |p| {
            (100, format!("p{p}"))
        });
        assert_eq!(
            entries,
            vec![fluree_db_core::LinkStatEntry {
                sid: (100, "p7".to_string()),
                count: 2
            }]
        );
        assert!(
            crate::stats::link_stat_entries(&[(3, 7, 2)], None, |_| (0, String::new())).is_empty()
        );
    }

    /// A rebuild observes every record for the sketches but counts only the
    /// facts the index holds: a same-`t` retraction and assertion of a fact
    /// absent before them count once, where their op signs net to zero.
    #[test]
    fn observed_records_count_nothing_and_present_facts_count_once() {
        let mut hook = IdStatsHook::new_hll_only();
        hook.observe_record(&record(false, 5));
        hook.observe_record(&record(true, 5));
        assert_eq!(property_count(&hook), 0, "observing counts nothing");
        let key = GraphPropertyKey { g_id: 0, p_id: 1 };
        assert_eq!(
            hook.properties()[&key].last_modified_t,
            5,
            "but the sketch saw it"
        );
        hook.count_present(&record(true, 5));
        assert_eq!(property_count(&hook), 1);
        assert_eq!(hook.graph_flakes_mut()[&0], 1);
    }
}
