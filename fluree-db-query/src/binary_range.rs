//! V3 range provider — implements `RangeProvider` for V6 indexes.
//!
//! Plugs into `range_with_overlay()` so all 25+ callers (policy, SHACL,
//! reasoner, property paths, API) transparently query V3 indexes.

use fluree_db_binary_index::format::run_record::LIST_INDEX_NONE;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use fluree_db_binary_index::format::run_record_v2::cmp_v2_for_order;
use fluree_db_binary_index::format::run_record_v2::RunRecordV2;
use fluree_db_binary_index::{
    for_each_subject_run, BinaryCursor, BinaryFilter, BinaryGraphView, BinaryIndexStore,
    BranchManifest, ColumnProjection, RunSortOrder,
};
use fluree_db_core::dict_novelty::DictNovelty;
use fluree_db_core::same_t::supersedes;
use fluree_db_core::subject_id::SubjectId;
use fluree_db_core::{
    flake_matches_range_eq, overlay_eq_bounds, range_provider::RangeQuery, Flake, FlakeValue,
    GraphId, IndexType, OType, OverlayProvider, RangeMatch, RangeOptions, RangeProvider, RangeTest,
    RuntimeSmallDicts, Sid,
};

use crate::binary_scan::{
    encode_bound_object_prefilter, index_type_to_sort_order, object_slice_filters,
    untyped_numeric_slices,
};

/// Result of translating overlay flakes into V3 `OverlayOp`s.
///
/// If `failed=true`, `ops` is incomplete and callers must use `raw` to preserve correctness.
struct OverlayTranslateV3Result {
    ops: Vec<fluree_db_binary_index::OverlayOp>,
    raw: Vec<Flake>,
    ephemeral_p_id_to_sid: HashMap<u32, Sid>,
    failed: bool,
}

/// Translate overlay flakes to V3 `OverlayOp`s, capturing raw flakes on failure.
///
/// This is a correctness helper shared across range-provider entry points.
/// When translation fails (e.g., missing dict novelty), callers must not silently
/// drop overlay flakes — they should either fall back to raw overlay merging or fail.
#[allow(clippy::too_many_arguments)]
fn translate_overlay_ops_v3_with_raw(
    overlay: &dyn OverlayProvider,
    g_id: GraphId,
    index: IndexType,
    to_t: i64,
    store: &Arc<BinaryIndexStore>,
    dict_novelty: &Arc<DictNovelty>,
    runtime_small_dicts: &Arc<RuntimeSmallDicts>,
    mut include: impl FnMut(&Flake) -> bool,
    warn_ctx: &'static str,
) -> OverlayTranslateV3Result {
    let mut ephemeral_preds: HashMap<Sid, u32> = HashMap::new();
    // Runtime dicts should normally be seeded from the persisted store, but use the
    // store count as a floor so novelty-only predicates can never collide with
    // persisted predicate IDs if a caller hands us an unseeded/runtime-empty dict.
    let mut next_ep = runtime_small_dicts
        .predicate_count()
        .max(store.predicate_count());
    let mut ops: Vec<fluree_db_binary_index::OverlayOp> = Vec::new();
    let mut raw: Vec<Flake> = Vec::new();
    let mut failed = false;
    let mut unsupported_count: u64 = 0;
    let mut error_count: u64 = 0;
    let mut first_error: Option<String> = None;

    overlay.for_each_overlay_flake(g_id, index, None, None, true, to_t, &mut |flake| {
        if !include(flake) {
            return;
        }
        match crate::binary_scan::translate_one_flake_v3_pub(
            flake,
            store,
            Some(dict_novelty),
            Some(runtime_small_dicts),
            &mut ephemeral_preds,
            &mut next_ep,
            g_id,
        ) {
            Ok(op) => ops.push(op),
            Err(e) => {
                failed = true;
                raw.push(flake.clone());
                if e.kind() == std::io::ErrorKind::Unsupported {
                    unsupported_count += 1;
                } else {
                    error_count += 1;
                }
                if first_error.is_none() {
                    first_error = Some(e.to_string());
                }
                tracing::debug!(
                    ctx = warn_ctx,
                    error = %e,
                    s = %flake.s,
                    p = %flake.p,
                    t = flake.t,
                    op = flake.op,
                    "failed to translate overlay flake; will merge as raw flake"
                );
            }
        }
    });

    // One summary per translation call, not one line per flake: a novelty
    // tail full of untranslatable values (e.g. arena-new decimals) used to
    // emit a WARN per flake per query — a log storm at INFO. `Unsupported`
    // is a handled condition (the raw-flake merge is correct), so it stays
    // at debug; unexpected errors keep a warn.
    if failed {
        if error_count > 0 {
            tracing::warn!(
                ctx = warn_ctx,
                unsupported = unsupported_count,
                errors = error_count,
                first_error = first_error.as_deref().unwrap_or(""),
                "some overlay flakes failed V3 translation; merging as raw flakes"
            );
        } else {
            tracing::debug!(
                ctx = warn_ctx,
                unsupported = unsupported_count,
                first_error = first_error.as_deref().unwrap_or(""),
                "some overlay flakes are not V3-translatable; merging as raw flakes"
            );
        }
    }

    let ephemeral_p_id_to_sid: HashMap<u32, Sid> = ephemeral_preds
        .into_iter()
        .map(|(sid, id)| (id, sid))
        .collect();

    OverlayTranslateV3Result {
        ops,
        raw,
        ephemeral_p_id_to_sid,
        failed,
    }
}

/// Identity of a cached range-provider overlay translation.
///
/// Every component that can change the translated product is included:
/// `store_id` is process-unique per `BinaryIndexStore` instance (covering
/// ledger identity and same-`index_t` store rebuilds that re-rank dict ids),
/// `index_t` covers in-place incremental index advances, `content_version`
/// is the overlay's globally-unique content stamp (see
/// [`OverlayProvider::content_version`] — overlays that cannot vouch for one
/// are never cached), and `to_t` bounds which overlay flakes the walk emits.
#[derive(Clone, PartialEq, Eq, Hash)]
struct RangeTranslationKey {
    store_id: u64,
    index_t: i64,
    content_version: u64,
    to_t: i64,
    g_id: GraphId,
    index: IndexType,
}

/// Cached product of an **unfiltered** `translate_overlay_ops_v3_with_raw`
/// call: ops sorted by the key's index order with lifecycles resolved, plus
/// the raw untranslatable flakes (retracts intact — the raw-merge fallback
/// in `binary_range_eq_v3` needs them to cancel base facts) and the
/// ephemeral predicate mapping for decode.
///
/// `raw` is in the key's index order: the overlay yields in comparator order
/// and translation keeps the failures in visit order. [`raw_window`] relies
/// on that to binary-search a probe's slice instead of scanning all of it.
struct CachedRangeTranslation {
    ops: Arc<[fluree_db_binary_index::OverlayOp]>,
    raw: Arc<[Flake]>,
    ephemeral_p_id_to_sid: Arc<HashMap<u32, Sid>>,
}

/// Cross-call LRU of range-provider overlay translations.
///
/// `range_with_overlay` looks like a cheap point lookup at call sites, but
/// each call re-walked the graph's entire novelty, re-translated every flake
/// (dict probes), and re-sorted the op set — so per-flake lookup loops
/// (staging list-meta hydration, policy class lookups, upsert deletions,
/// annotation cascades) cost O(calls × novelty log novelty) on
/// novelty-heavy ledgers. Entries are large (~50 B/op), so capacity stays
/// small: one or two hot database states × a few index orders.
type RangeTranslationLru = lru::LruCache<RangeTranslationKey, Arc<CachedRangeTranslation>>;

fn range_translation_cache() -> &'static std::sync::Mutex<RangeTranslationLru> {
    use once_cell::sync::Lazy;
    static CACHE: Lazy<std::sync::Mutex<RangeTranslationLru>> = Lazy::new(|| {
        std::sync::Mutex::new(lru::LruCache::new(
            std::num::NonZeroUsize::new(8).expect("capacity must be > 0"),
        ))
    });
    &CACHE
}

/// Drop every range-provider overlay translation kept across calls.
pub(crate) fn clear_range_translations() {
    range_translation_cache()
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .clear();
}

/// Every `store_id` that has put an entry in [`range_translation_cache`]. A
/// test that rules an insertion out reads this, not the LRU: other tests'
/// insertions can evict the entry before it looks.
#[cfg(test)]
fn range_translation_inserted_stores() -> &'static std::sync::Mutex<std::collections::BTreeSet<u64>>
{
    static INSERTED: std::sync::Mutex<std::collections::BTreeSet<u64>> =
        std::sync::Mutex::new(std::collections::BTreeSet::new());
    &INSERTED
}

/// Translate the full (unfiltered) overlay for `(g_id, index, to_t)`, served
/// from [`range_translation_cache`] when the overlay reports a
/// [`content_version`](OverlayProvider::content_version). Returns `None`
/// when the overlay opts out of caching — callers fall back to a fresh
/// per-call translation, preserving pre-cache behavior.
#[allow(clippy::too_many_arguments)]
fn cached_overlay_translation(
    overlay: &dyn OverlayProvider,
    g_id: GraphId,
    index: IndexType,
    effective_to_t: i64,
    store: &Arc<BinaryIndexStore>,
    dict_novelty: &Arc<DictNovelty>,
    runtime_small_dicts: &Arc<RuntimeSmallDicts>,
    warn_ctx: &'static str,
) -> Option<Arc<CachedRangeTranslation>> {
    let content_version = overlay.content_version()?;
    let key = RangeTranslationKey {
        store_id: store.store_id(),
        index_t: store.max_t(),
        content_version,
        to_t: effective_to_t,
        g_id,
        index,
    };

    if let Some(hit) = range_translation_cache()
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .get(&key)
    {
        return Some(Arc::clone(hit));
    }

    let OverlayTranslateV3Result {
        mut ops,
        mut raw,
        ephemeral_p_id_to_sid,
        failed: _,
    } = translate_overlay_ops_v3_with_raw(
        overlay,
        g_id,
        index,
        effective_to_t,
        store,
        dict_novelty,
        runtime_small_dicts,
        |_| true,
        warn_ctx,
    );
    let order = index_type_to_sort_order(index);
    fluree_db_binary_index::read::types::sort_overlay_ops(&mut ops, order);
    fluree_db_binary_index::read::types::resolve_overlay_ops(&mut ops);

    // `raw_window` binary-searches this set, so an out-of-order overlay would
    // silently drop matches. Once per cache fill, not per probe.
    let cmp = index.comparator();
    if !raw.is_sorted_by(|a, b| cmp(a, b).is_le()) {
        debug_assert!(false, "overlay yielded out of comparator order");
        raw.sort_by(cmp);
    }

    let entry = Arc::new(CachedRangeTranslation {
        ops: ops.into(),
        raw: raw.into(),
        ephemeral_p_id_to_sid: Arc::new(ephemeral_p_id_to_sid),
    });
    #[cfg(test)]
    range_translation_inserted_stores()
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .insert(key.store_id);
    range_translation_cache()
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .put(key, Arc::clone(&entry));
    Some(entry)
}

/// Try persisted lookup first, then DictNovelty. Returns `None` if neither resolves.
fn resolve_or_novelty<T>(
    persisted: Option<T>,
    dict_novelty: &DictNovelty,
    novelty_lookup: impl FnOnce() -> Option<T>,
) -> Option<T> {
    match persisted {
        Some(id) => Some(id),
        None if dict_novelty.is_initialized() => novelty_lookup(),
        None => None,
    }
}

/// V3 range provider: wraps `BinaryIndexStore` to serve `range_with_overlay()` callers.
///
/// Graph ID is passed per-call (not embedded), so one provider serves all graphs.
pub struct BinaryRangeProvider {
    store: Arc<BinaryIndexStore>,
    dict_novelty: Arc<DictNovelty>,
    runtime_small_dicts: Arc<RuntimeSmallDicts>,
    namespace_codes_fallback: Option<Arc<fluree_db_core::NamespaceTable>>,
}

impl BinaryRangeProvider {
    pub fn new(
        store: Arc<BinaryIndexStore>,
        dict_novelty: Arc<DictNovelty>,
        runtime_small_dicts: Arc<RuntimeSmallDicts>,
        namespace_codes_fallback: Option<Arc<fluree_db_core::NamespaceTable>>,
    ) -> Self {
        Self {
            store,
            dict_novelty,
            runtime_small_dicts,
            namespace_codes_fallback,
        }
    }

    /// Access the underlying `BinaryIndexStore`.
    pub fn store(&self) -> &Arc<BinaryIndexStore> {
        &self.store
    }

    /// Access the `DictNovelty` used for overlay decoding.
    pub fn dict_novelty(&self) -> &Arc<DictNovelty> {
        &self.dict_novelty
    }

    /// Access the runtime predicate/datatype dictionaries used for overlay translation.
    pub fn runtime_small_dicts(&self) -> &Arc<RuntimeSmallDicts> {
        &self.runtime_small_dicts
    }

    /// The key a persisted row holding `flake`'s object carries in graph
    /// `g_id` under the flake's predicate: `(o_type, o_key)`, the index's
    /// identity for the object, as overlay retractions are matched against
    /// it.
    ///
    /// The index keeps less than some values carry — a big integer keeps no
    /// XSD subtype — so distinct terms can share a key. Terms that share one
    /// are one stored fact.
    ///
    /// `None` when no persisted row can hold the object: its predicate,
    /// string, subject, language tag, datatype or big number is not in the
    /// persisted dictionaries, or it is a vector (keyed by fact, not by
    /// value).
    pub fn persisted_object_key(&self, g_id: GraphId, flake: &Flake) -> Option<(u16, u64)> {
        let p_id = self.persisted_p_id(&flake.p)?;
        self.persisted_object_key_in(g_id, Some(p_id), flake)
    }

    /// The persisted id of predicate `p`: `None` when no persisted row has it.
    pub fn persisted_p_id(&self, p: &Sid) -> Option<u32> {
        self.store.sid_to_p_id(p)
    }

    /// [`Self::persisted_object_key`] for a flake whose predicate has the
    /// persisted id `p_id`, so a caller keying many objects of one predicate
    /// resolves it once. With no persisted predicate (`None`) only a big
    /// number has no key: the others' keys do not depend on the predicate,
    /// and queries over novelty key them under a runtime predicate id.
    pub fn persisted_object_key_in(
        &self,
        g_id: GraphId,
        p_id: Option<u32>,
        flake: &Flake,
    ) -> Option<(u16, u64)> {
        let lang = flake.m.as_ref().and_then(|m| m.lang.as_deref());
        crate::binary_scan::value_to_otype_okey(
            &flake.o,
            &flake.dt,
            lang,
            &self.store,
            None,
            p_id.map(|p_id| (g_id, p_id)),
        )
        .ok()
        .map(|(o_type, o_key)| (o_type.as_u16(), o_key))
    }
}

impl RangeProvider for BinaryRangeProvider {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    fn range(&self, query: &RangeQuery<'_>) -> std::io::Result<Vec<Flake>> {
        match query.test {
            RangeTest::Eq => binary_range_eq_v3(
                &self.store,
                &self.dict_novelty,
                &self.runtime_small_dicts,
                query.g_id,
                query.index,
                query.match_val,
                query.opts,
                query.overlay,
                query.tracker,
            ),
            test => Err(std::io::Error::new(
                std::io::ErrorKind::Unsupported,
                format!("V3 range provider: unsupported RangeTest {test:?}"),
            )),
        }
    }

    fn range_bounded(
        &self,
        g_id: GraphId,
        index: IndexType,
        start_bound: &Flake,
        end_bound: &Flake,
        opts: &RangeOptions,
        overlay: &dyn OverlayProvider,
    ) -> std::io::Result<Vec<Flake>> {
        binary_range_bounded_v3(
            &self.store,
            &self.dict_novelty,
            &self.runtime_small_dicts,
            &self.namespace_codes_fallback,
            g_id,
            index,
            start_bound,
            end_bound,
            opts,
            overlay,
        )
    }

    fn lookup_subject_predicate_refs_batched(
        &self,
        g_id: GraphId,
        index: IndexType,
        predicate: &Sid,
        subjects: &[Sid],
        opts: &RangeOptions,
        overlay: &dyn OverlayProvider,
    ) -> std::io::Result<HashMap<Sid, Vec<Sid>>> {
        binary_lookup_subject_predicate_refs_batched_v3(
            &self.store,
            &self.dict_novelty,
            &self.runtime_small_dicts,
            g_id,
            index,
            predicate,
            subjects,
            opts,
            overlay,
        )
    }
}

/// The attachments an index holds, read without novelty: what novelty
/// derives its reification links against. Holds only the store, so it never
/// pins the ledger's dictionaries.
pub struct IndexAttachments {
    store: Arc<BinaryIndexStore>,
    dict_novelty: Arc<DictNovelty>,
    runtime_small_dicts: Arc<RuntimeSmallDicts>,
}

impl IndexAttachments {
    pub fn new(store: Arc<BinaryIndexStore>) -> Self {
        Self {
            store,
            dict_novelty: Arc::new(DictNovelty::new_uninitialized()),
            runtime_small_dicts: Arc::new(RuntimeSmallDicts::new()),
        }
    }
}

impl std::fmt::Debug for IndexAttachments {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("IndexAttachments")
            .field("max_t", &self.store.max_t())
            .finish()
    }
}

impl fluree_db_core::link::AttachmentBase for IndexAttachments {
    fn attachments(
        &self,
        g_id: GraphId,
        reifiers: &[Sid],
    ) -> std::io::Result<Vec<fluree_db_core::link::AttachmentSlots>> {
        let opts = RangeOptions::new();
        reifiers
            .iter()
            .map(|reifier| {
                let rows = binary_range_eq_v3(
                    &self.store,
                    &self.dict_novelty,
                    &self.runtime_small_dicts,
                    g_id,
                    IndexType::Spot,
                    &RangeMatch::new().with_subject(reifier.clone()),
                    &opts,
                    &fluree_db_core::NoOverlay,
                    None,
                )?;
                let mut slots = fluree_db_core::link::AttachmentSlots::default();
                for row in &rows {
                    slots.observe(row);
                }
                Ok(slots)
            })
            .collect()
    }
}

/// The slice of `raw` — sorted in `index` order — that can hold a flake
/// matching `match_val`: the span between [`overlay_eq_bounds`]' sentinels,
/// or all of `raw` when the match binds no prefix of the order.
fn raw_window<'a>(raw: &'a [Flake], index: IndexType, match_val: &RangeMatch) -> &'a [Flake] {
    let Some((min, max)) = overlay_eq_bounds(index, RangeTest::Eq, match_val) else {
        return raw;
    };
    let cmp = index.comparator();
    let start = raw.partition_point(|f| cmp(f, &min).is_lt());
    let end = raw.partition_point(|f| cmp(f, &max).is_le());
    &raw[start..end.max(start)]
}

/// Whether an untranslated overlay flake can belong to a fact matching
/// `match_val`. Tests the fact identity only — never `t`: a retraction that
/// cancels a matching assert carries a different `t` and must still reach
/// lifecycle resolution.
fn raw_fact_may_match(f: &Flake, match_val: &RangeMatch) -> bool {
    match_val.s.as_ref().is_none_or(|s| f.s == *s)
        && match_val.p.as_ref().is_none_or(|p| f.p == *p)
        && match_val.o.as_ref().is_none_or(|o| f.o == *o)
}

/// The overlay side of one V3 range probe: the translated ops the cursor
/// merges, the untranslatable flakes that may match the probe, and the
/// ephemeral predicate ids the ops use.
struct ProbeOverlay {
    ops: Arc<[fluree_db_binary_index::OverlayOp]>,
    untranslated: Vec<Flake>,
    ephemeral_p_id_to_sid: Arc<HashMap<u32, Sid>>,
}

/// Translate `overlay` for one probe.
///
/// An effectively empty overlay (`NoOverlay`, or a novelty holding no
/// flakes) contributes nothing, so it returns before touching the
/// translation LRU. Staging reads the persisted index through `NoOverlay`
/// once per retraction group, and `NoOverlay` vouches for a content version,
/// so without this check every new `to_t` put an empty entry into the
/// process-wide LRU — eight slots, keyed on `to_t` — and evicted a live
/// query's novelty translation once per commit.
///
/// Otherwise unfiltered translations are served from the cross-call LRU when
/// the overlay reports a content version (raw `Novelty` does) — see
/// `range_translation_cache` for why fresh per-call translation makes
/// point-lookup loops quadratic in novelty size. When the caller supplied a
/// projection-predicate allow-list, the translation is fresh and filtered on
/// `flake.p`: the allow-list changes both the translated set and the
/// raw-fallback set (it must not smuggle non-selected predicates back in),
/// so that product is not cacheable under the unfiltered key. Sid match (vs
/// persisted p_id) so novel predicates still pass.
#[allow(clippy::too_many_arguments)]
fn probe_overlay(
    overlay: &dyn OverlayProvider,
    g_id: GraphId,
    index: IndexType,
    effective_to_t: i64,
    store: &Arc<BinaryIndexStore>,
    dict_novelty: &Arc<DictNovelty>,
    runtime_small_dicts: &Arc<RuntimeSmallDicts>,
    match_val: &RangeMatch,
    predicate_filter: Option<&[Sid]>,
) -> ProbeOverlay {
    if overlay.is_effectively_empty() {
        return ProbeOverlay {
            ops: Arc::from(Vec::new()),
            untranslated: Vec::new(),
            ephemeral_p_id_to_sid: Arc::new(HashMap::new()),
        };
    }
    let cached = if predicate_filter.is_none() {
        cached_overlay_translation(
            overlay,
            g_id,
            index,
            effective_to_t,
            store,
            dict_novelty,
            runtime_small_dicts,
            "V3 range",
        )
    } else {
        None
    };
    if let Some(entry) = cached {
        return ProbeOverlay {
            ops: Arc::clone(&entry.ops),
            untranslated: raw_window(&entry.raw, index, match_val)
                .iter()
                .filter(|f| raw_fact_may_match(f, match_val))
                .cloned()
                .collect(),
            ephemeral_p_id_to_sid: Arc::clone(&entry.ephemeral_p_id_to_sid),
        };
    }
    let predicate_filter_sids = predicate_filter.map(<[Sid]>::to_vec);
    let OverlayTranslateV3Result {
        mut ops,
        raw,
        ephemeral_p_id_to_sid,
        failed: _overlay_failed_translation,
    } = translate_overlay_ops_v3_with_raw(
        overlay,
        g_id,
        index,
        effective_to_t,
        store,
        dict_novelty,
        runtime_small_dicts,
        move |flake| match &predicate_filter_sids {
            Some(allow) => allow.iter().any(|p| p == &flake.p),
            None => true,
        },
        "V3 range",
    );
    let order = index_type_to_sort_order(index);
    fluree_db_binary_index::read::types::sort_overlay_ops(&mut ops, order);
    fluree_db_binary_index::read::types::resolve_overlay_ops(&mut ops);
    ProbeOverlay {
        ops: Arc::from(ops),
        untranslated: raw
            .into_iter()
            .filter(|f| raw_fact_may_match(f, match_val))
            .collect(),
        ephemeral_p_id_to_sid: Arc::new(ephemeral_p_id_to_sid),
    }
}

/// V3 equality range query: scan the appropriate index order with filters,
/// decode each row to a `Flake`, apply overlay merge.
#[allow(clippy::too_many_arguments)]
fn binary_range_eq_v3(
    store: &Arc<BinaryIndexStore>,
    dict_novelty: &Arc<DictNovelty>,
    runtime_small_dicts: &Arc<RuntimeSmallDicts>,
    g_id: GraphId,
    index: IndexType,
    match_val: &RangeMatch,
    opts: &RangeOptions,
    overlay: &dyn OverlayProvider,
    tracker: Option<&fluree_db_core::Tracker>,
) -> std::io::Result<Vec<fluree_db_core::Flake>> {
    let order = index_type_to_sort_order(index);
    let view = {
        let v =
            BinaryGraphView::with_novelty(Arc::clone(store), g_id, Some(Arc::clone(dict_novelty)));
        match tracker {
            Some(t) => v.with_tracker(t.clone()),
            None => v,
        }
    };

    // Build filter from bound match components.
    let mut filter = BinaryFilter::default();

    if let Some(s_sid) = &match_val.s {
        // Prefer persisted reverse dict, then DictNovelty. If neither can map
        // this subject to an s_id, there are no base rows to scan; return
        // overlay-only matches.
        match resolve_or_novelty(
            store.find_subject_id_by_parts(s_sid.namespace_code, &s_sid.name)?,
            dict_novelty,
            || {
                dict_novelty
                    .subjects
                    .find_subject(s_sid.namespace_code, &s_sid.name)
            },
        ) {
            Some(id) => filter.s_id = Some(id),
            None => return overlay_only_flakes(store, g_id, index, match_val, opts, overlay),
        }
    }
    if let Some(p_sid) = &match_val.p {
        match store.sid_to_p_id(p_sid) {
            Some(id) => filter.p_id = Some(id),
            None => {
                // Unknown predicate in persisted dict: base scan cannot match.
                // Overlay may still contain this predicate (novelty), so return overlay-only.
                return overlay_only_flakes(store, g_id, index, match_val, opts, overlay);
            }
        }
    }
    let mut object_slices = Vec::new();
    if let Some(o_val) = &match_val.o {
        match o_val {
            fluree_db_core::FlakeValue::Ref(sid) => {
                // Resolve ref object to an s_id (persisted → DictNovelty).
                let o_id = match resolve_or_novelty(
                    store.find_subject_id_by_parts(sid.namespace_code, &sid.name)?,
                    dict_novelty,
                    || {
                        dict_novelty
                            .subjects
                            .find_subject(sid.namespace_code, &sid.name)
                    },
                ) {
                    Some(id) => id,
                    None => {
                        return overlay_only_flakes(store, g_id, index, match_val, opts, overlay)
                    }
                };
                filter.o_type = Some(OType::IRI_REF.as_u16());
                filter.o_key = Some(o_id);
            }
            fluree_db_core::FlakeValue::String(s) => {
                // Resolve string dict id (persisted → DictNovelty).
                let str_id =
                    match resolve_or_novelty(store.find_string_id(s)?, dict_novelty, || {
                        dict_novelty.strings.find_string(s)
                    }) {
                        Some(id) => id,
                        None => {
                            return overlay_only_flakes(
                                store, g_id, index, match_val, opts, overlay,
                            )
                        }
                    };
                // The string's datatype picks its o_type: `xsd:string` when
                // none is given, the datatype's own for a custom one, and its
                // tag's for `rdf:langString` (one o_type per tag; any tag's
                // when the match names none). Rows are kept by their decoded
                // datatype below and their tag by the caller.
                let lang_string = |dt: &Sid| {
                    dt.namespace_code == fluree_vocab::namespaces::RDF
                        && dt.name.as_ref() == fluree_vocab::rdf_names::LANG_STRING
                };
                filter.o_type = match match_val.dt.as_ref() {
                    None => Some(OType::XSD_STRING.as_u16()),
                    Some(dt) if *dt == Sid::xsd_string() => Some(OType::XSD_STRING.as_u16()),
                    Some(dt) if lang_string(dt) && match_val.lang.is_none() => None,
                    // A datatype or tag the index does not hold: only novelty
                    // can.
                    Some(dt) => match encode_bound_object_prefilter(
                        o_val,
                        Some(dt),
                        match_val
                            .lang
                            .as_deref()
                            .map(|tag| fluree_db_core::normalize_lang_tag(tag))
                            .as_deref(),
                        store,
                        Some(dict_novelty),
                    ) {
                        Ok((o_type, _)) => Some(o_type.as_u16()),
                        Err(_) => {
                            return overlay_only_flakes(
                                store, g_id, index, match_val, opts, overlay,
                            )
                        }
                    },
                };
                filter.o_key = Some(str_id as u64);
            }
            fluree_db_core::FlakeValue::Json(s) => {
                // JSON values share the string dictionary but use OType::RDF_JSON.
                // Same persisted → DictNovelty resolution as strings.
                let str_id =
                    match resolve_or_novelty(store.find_string_id(s)?, dict_novelty, || {
                        dict_novelty.strings.find_string(s)
                    }) {
                        Some(id) => id,
                        None => {
                            return overlay_only_flakes(
                                store, g_id, index, match_val, opts, overlay,
                            )
                        }
                    };
                filter.o_type = Some(OType::RDF_JSON.as_u16());
                filter.o_key = Some(str_id as u64);
            }
            // A bare number matches every numeric datatype holding an equal
            // value: seek each, as `BinaryScanOperator` does. A non-finite
            // value stays unnarrowed under the row-level equality check.
            fluree_db_core::FlakeValue::Long(_) | fluree_db_core::FlakeValue::Double(_)
                if match_val.dt.is_none() =>
            {
                let arena_is_current =
                    !opts.history_mode && opts.to_t.is_none_or(|t| t >= store.max_t());
                if let Some(slices) =
                    untyped_numeric_slices(store, g_id, filter.p_id, None, o_val, arena_is_current)
                {
                    object_slices = slices;
                }
            }
            _ => {
                if let Ok((o_type, o_key)) = encode_bound_object_prefilter(
                    o_val,
                    match_val.dt.as_ref(),
                    None,
                    store,
                    Some(dict_novelty),
                ) {
                    filter.o_type = Some(o_type.as_u16());
                    filter.o_key = Some(o_key);
                }
            }
        }
    }

    // Get branch manifest.
    let Some(tree) = store.graph_tree(g_id, order) else {
        // No branch for this order — return overlay-only results if any.
        return overlay_only_flakes(store, g_id, index, match_val, opts, overlay);
    };
    let branch = tree.branch;
    // A pooled graph reads the pooled tree filtered to it; its rows arrive in
    // the pooled order's base, which is the index the overlay ops sort by.
    let (order, index) = match tree.g_filter {
        Some(g) => {
            filter.g_id = Some(g);
            (
                tree.order,
                crate::binary_scan::sort_order_to_index_type(tree.order),
            )
        }
        None => (order, index),
    };

    // Resolve the optional projection-predicate allow-list once.
    //
    // `predicate_filter_p_ids` is the row-loop's allow-set of `u32` p_ids.
    // We seed it with persisted-dict resolutions here; novelty-only
    // predicates (no persisted p_id yet) get appended below after overlay
    // translation surfaces their ephemeral p_ids via `ephemeral_p_id_to_sid`.
    // Without that extension, an overlay assert on a novelty-only selected
    // predicate would survive the overlay translator's Sid filter, land in
    // the cursor stream with an ephemeral p_id, and then get silently
    // dropped here.
    let mut predicate_filter_p_ids: Option<Vec<u32>> =
        opts.predicate_filter.as_deref().map(|sids| {
            sids.iter()
                .filter_map(|s| store.sid_to_p_id(s))
                .collect::<Vec<u32>>()
        });

    // Create cursor: use range-narrowed scan when any filter field is bound,
    // matching the pattern in BinaryScanOperator::open. For novelty-only subjects
    // this yields an empty leaf_range, so the cursor drains overlay ops directly
    // with zero leaf I/O. A bare number's slices each get a cursor, drained in
    // turn.
    let projection = ColumnProjection::all();
    let effective_to_t = opts.to_t.unwrap_or_else(|| store.max_t());
    let mut cursors: Vec<(BinaryCursor, Option<(RunRecordV2, RunRecordV2)>)> =
        object_slice_filters(order, filter, &object_slices)
            .into_iter()
            .map(|filter| {
                let use_range = filter.g_id.is_some()
                    || filter.s_id.is_some()
                    || filter.p_id.is_some()
                    || filter.o_type.is_some()
                    || filter.o_key.is_some();
                let (mut cursor, range_keys) = if use_range {
                    let min_key = RunRecordV2 {
                        s_id: SubjectId(filter.s_id.unwrap_or(0)),
                        o_key: filter.o_key.unwrap_or(0),
                        p_id: filter.p_id.unwrap_or(0),
                        t: 0,
                        o_i: 0,
                        o_type: filter.o_type.unwrap_or(0),
                        g_id,
                    };
                    let max_key = RunRecordV2 {
                        s_id: SubjectId(filter.s_id.unwrap_or(u64::MAX)),
                        o_key: filter.o_key.unwrap_or(u64::MAX),
                        p_id: filter.p_id.unwrap_or(u32::MAX),
                        t: u32::MAX,
                        o_i: LIST_INDEX_NONE,
                        o_type: filter.o_type.unwrap_or(u16::MAX),
                        g_id,
                    };
                    let cursor = BinaryCursor::new(
                        Arc::clone(store),
                        order,
                        Arc::clone(&branch),
                        &min_key,
                        &max_key,
                        filter,
                        projection,
                    );
                    (cursor, Some((min_key, max_key)))
                } else {
                    let cursor = BinaryCursor::scan_all(
                        Arc::clone(store),
                        order,
                        Arc::clone(&branch),
                        filter,
                        projection,
                    );
                    (cursor, None)
                };
                if let Some(t) = tracker {
                    cursor = cursor.with_tracker(t.clone());
                }
                cursor.set_to_t(effective_to_t);
                (cursor, range_keys)
            })
            .collect();

    let ProbeOverlay {
        ops: overlay_ops,
        untranslated,
        ephemeral_p_id_to_sid,
    } = probe_overlay(
        overlay,
        g_id,
        index,
        effective_to_t,
        store,
        dict_novelty,
        runtime_small_dicts,
        match_val,
        opts.predicate_filter.as_deref(),
    );
    if !untranslated.is_empty() {
        tracing::trace!(
            raw_merged = untranslated.len(),
            "V3 range probe merges raw overlay flakes"
        );
    }

    if !overlay_ops.is_empty() {
        // Range-bounded cursors get only the ops window intersecting
        // [min_key, max_key]: out-of-range ops can never match the filter,
        // and carrying them costs an O(overlay) merge walk per call while
        // defeating leaflet pre-skips (same pattern as
        // `BinaryScanOperator::open`).
        for (cursor, range_keys) in &mut cursors {
            let (start, end) = match range_keys {
                Some((min_key, max_key)) => fluree_db_binary_index::overlay_window_for_range(
                    &overlay_ops,
                    min_key,
                    max_key,
                    order,
                ),
                None => (0, overlay_ops.len()),
            };
            if start < end {
                cursor.set_overlay_ops_window(Arc::clone(&overlay_ops), start, end);
            }
        }
    }

    // Extend the row-loop allow-set with ephemeral p_ids whose mapped Sid is
    // in the caller's allow-list — these are novelty-only predicates that
    // have no persisted p_id yet, so they were not captured during the
    // initial Sid-to-p_id resolution. The overlay translator already let
    // them through via Sid match; without this step the row loop would
    // drop them under their cursor-side ephemeral p_id.
    if let (Some(allow_sids), Some(allow_ids)) = (
        opts.predicate_filter.as_deref(),
        predicate_filter_p_ids.as_mut(),
    ) {
        for (eph_p_id, sid) in ephemeral_p_id_to_sid.iter() {
            if allow_sids.iter().any(|s| s == sid) {
                allow_ids.push(*eph_p_id);
            }
        }
        allow_ids.sort_unstable();
        allow_ids.dedup();
    }

    // Iterate and decode to Flakes.
    let has_untranslated = !untranslated.is_empty();
    let limit = opts.flake_limit.or(opts.limit).unwrap_or(usize::MAX);
    let offset = opts.offset.unwrap_or(0);
    let mut flakes = Vec::new();
    let mut skipped = 0usize;

    // Drain each slice's cursor in turn.
    let mut cursors = cursors.into_iter().map(|(cursor, _)| cursor);
    let mut cursor = cursors.next();
    while let Some(current) = cursor.as_mut() {
        let Some(batch) = current.next_batch()? else {
            cursor = cursors.next();
            continue;
        };
        for i in 0..batch.row_count {
            let p_id = batch.p_id.get_or(i, 0);

            // Projection-predicate gate. Skip discarded predicates before any
            // dict touch (subject resolve, predicate IRI, object decode,
            // datatype/lang lookups) — purely an integer probe.
            if let Some(allow) = &predicate_filter_p_ids {
                if allow.binary_search(&p_id).is_err() {
                    continue;
                }
            }

            let s_id = batch.s_id.get(i);
            let o_type = batch.o_type.get_or(i, 0);
            let o_key = batch.o_key.get(i);
            let t = batch.t.get_or(i, 0) as i64;
            let o_i = batch.o_i.get_or(i, LIST_INDEX_NONE);

            // Resolve subject. Reuse the caller-supplied Sid when present —
            // the bound `match_val.s` IS the subject for every base row this
            // scan returns, so the per-row `resolve_subject_sid` (a dict
            // touch on the persisted path) is redundant.
            let s_sid = match &match_val.s {
                Some(sid) => sid.clone(),
                None => resolve_sid(s_id, &view)?,
            };
            // Resolve predicate: persisted table first, then ephemeral overlay map.
            let p_sid = match store.p_sid_table().get(p_id as usize) {
                Some(sid) => sid.clone(),
                None => match ephemeral_p_id_to_sid.get(&p_id) {
                    Some(sid) => sid.clone(),
                    None => continue, // truly unknown — shouldn't happen
                },
            };
            // Decode object.
            let o_val = view.decode_value(o_type, o_key, p_id)?;
            // Resolve datatype (value-aware: a by-value NUM_BIG_OVERFLOW names none).
            let dt = store
                .resolve_datatype_sid_for_value(o_type, &o_val)
                .unwrap_or_else(|| Sid::new(0, ""));
            if match_val.dt.as_ref().is_some_and(|want| *want != dt) {
                continue;
            }
            let meta = fluree_db_core::FlakeMeta::from_packed(store.resolve_lang_tag(o_type), o_i);

            let flake = fluree_db_core::Flake {
                g: None,
                s: s_sid,
                p: p_sid,
                o: o_val,
                dt,
                t,
                op: true,
                m: meta,
            };

            if has_untranslated {
                flakes.push(flake);
                continue;
            }

            if !flake_matches_range_eq(&flake, match_val) {
                continue;
            }

            // Fast path filters/limits.
            if let Some(bounds) = &opts.object_bounds {
                if !bounds.matches(&flake.o, &flake.dt) {
                    continue;
                }
            }
            if skipped < offset {
                skipped += 1;
                continue;
            }
            flakes.push(flake);
            if flakes.len() >= limit {
                return Ok(flakes);
            }
        }
    }

    if !has_untranslated {
        return Ok(flakes);
    }

    // Correctness fallback: merge untranslated overlay flakes (including retracts),
    // resolve per-fact lifecycles (latest-op-wins), then apply RangeOptions.
    flakes.extend(untranslated);
    let mut resolved = fluree_db_core::range::resolve_current_flakes(flakes, index);
    resolved.retain(|f| flake_matches_range_eq(f, match_val));

    if let Some(bounds) = &opts.object_bounds {
        let bounds = bounds.prepare();
        resolved.retain(|f| bounds.matches(&f.o, &f.dt));
    }
    if offset > 0 && !resolved.is_empty() {
        let n = offset.min(resolved.len());
        resolved.drain(0..n);
    }
    if resolved.len() > limit {
        resolved.truncate(limit);
    }

    Ok(resolved)
}

/// Resolve a subject integer ID to Sid.
///
/// Delegates to `BinaryGraphView::resolve_subject_sid` which handles
/// watermark-based novelty routing internally: novel subjects return
/// `Sid::new(ns_code, suffix)` directly (no IRI string + trie lookup).
#[inline]
fn resolve_sid(s_id: u64, view: &BinaryGraphView) -> std::io::Result<Sid> {
    view.resolve_subject_sid(s_id)
}

/// Batched lookup for ref-valued predicate objects across many subjects (V3).
///
/// For a fixed predicate, reads PSOT where the requested subjects are and
/// returns only IRI-ref-typed objects.
/// Used by policy (`rdf:type` lookups) and stats refresh.
#[allow(clippy::too_many_arguments)]
fn binary_lookup_subject_predicate_refs_batched_v3(
    store: &Arc<BinaryIndexStore>,
    dict_novelty: &Arc<DictNovelty>,
    runtime_small_dicts: &Arc<RuntimeSmallDicts>,
    g_id: GraphId,
    index: IndexType,
    predicate: &Sid,
    subjects: &[Sid],
    opts: &RangeOptions,
    overlay: &dyn OverlayProvider,
) -> std::io::Result<HashMap<Sid, Vec<Sid>>> {
    if index != IndexType::Psot {
        return Err(std::io::Error::new(
            std::io::ErrorKind::Unsupported,
            "V3 batched predicate+subject lookup currently supports PSOT only",
        ));
    }

    if subjects.is_empty() {
        return Ok(HashMap::new());
    }

    let view =
        BinaryGraphView::with_novelty(Arc::clone(store), g_id, Some(Arc::clone(dict_novelty)));

    // Resolve predicate.
    let p_id = match store.sid_to_p_id(predicate) {
        Some(id) => id,
        None => return Ok(HashMap::new()), // unknown predicate → no results
    };

    // Translate subjects to s_id and build s_id → Sid map.
    let mut s_ids: Vec<u64> = Vec::with_capacity(subjects.len());
    let mut s_id_to_sid: HashMap<u64, Sid> = HashMap::with_capacity(subjects.len());
    for sid in subjects {
        if let Ok(Some(s_id)) = store.find_subject_id_by_parts(sid.namespace_code, &sid.name) {
            s_id_to_sid.entry(s_id).or_insert_with(|| sid.clone());
            s_ids.push(s_id);
        } else if dict_novelty.is_initialized() {
            // Try DictNovelty for uncommitted subjects.
            if let Some(s_id) = dict_novelty
                .subjects
                .find_subject(sid.namespace_code, &sid.name)
            {
                s_id_to_sid.entry(s_id).or_insert_with(|| sid.clone());
                s_ids.push(s_id);
            }
        }
    }
    if s_ids.is_empty() {
        return Ok(HashMap::new());
    }
    s_ids.sort_unstable();
    s_ids.dedup();

    let key = |s_id: u64, low: bool| RunRecordV2 {
        s_id: SubjectId::from_u64(s_id),
        o_key: if low { 0 } else { u64::MAX },
        p_id,
        t: 0,
        o_i: if low { 0 } else { LIST_INDEX_NONE },
        o_type: if low { 0 } else { u16::MAX },
        g_id,
    };

    let Some(tree) = store.graph_tree(g_id, RunSortOrder::Psot) else {
        // No index for this graph — overlay-only.
        return batched_refs_overlay_only(
            store,
            dict_novelty,
            g_id,
            predicate,
            subjects,
            opts,
            overlay,
        );
    };
    let order = tree.order;

    let filter = BinaryFilter {
        p_id: Some(p_id),
        g_id: tree.g_filter,
        ..Default::default()
    };

    let effective_to_t = opts.to_t.unwrap_or_else(|| store.max_t());

    // Only overlay flakes of the predicate about the asked subjects; each
    // cursor below merges the ones inside its own key range.
    let subject_sid_set: HashSet<&Sid> = subjects.iter().collect();
    let OverlayTranslateV3Result {
        mut ops,
        raw: raw_overlay,
        ..
    } = translate_overlay_ops_v3_with_raw(
        overlay,
        g_id,
        IndexType::Psot,
        effective_to_t,
        store,
        dict_novelty,
        runtime_small_dicts,
        |flake| flake.p == *predicate && subject_sid_set.contains(&flake.s),
        "V3 batched refs",
    );
    let ops: Arc<[fluree_db_binary_index::read::types::OverlayOp]> = if ops.is_empty() {
        Arc::from(Vec::new())
    } else {
        fluree_db_binary_index::read::types::sort_overlay_ops(&mut ops, order);
        fluree_db_binary_index::read::types::resolve_overlay_ops(&mut ops);
        ops.into()
    };

    let iri_ref_o_type = OType::IRI_REF.as_u16();
    let mut found: Vec<(u64, u64)> = Vec::new();
    let (mut cursors, mut rows_read) = (0usize, 0usize);

    // Read only where the asked subjects are, not every row between the
    // smallest and the largest: they can be far apart, and the predicate
    // (rdf:type) holds rows for every subject in between. One cursor per run
    // of index leaves that each hold an asked subject, so no leaflet is read
    // twice; it skips leaflets holding none, and a lone subject binds the
    // filter so its leaflet is binary-searched rather than scanned.
    for run in leaf_runs(&s_ids, &tree.branch, order, key) {
        let (min_key, max_key) = (key(run[0], true), key(run[run.len() - 1], false));
        let mut filter = filter.clone();
        if let [only] = run {
            filter.s_id = Some(*only);
        }
        let mut cursor = BinaryCursor::new(
            Arc::clone(store),
            order,
            Arc::clone(&tree.branch),
            &min_key,
            &max_key,
            filter,
            ColumnProjection::all(),
        );
        cursor.set_to_t(effective_to_t);
        cursor.set_wanted_keys(Arc::from(run));
        let (start, end) = fluree_db_binary_index::read::types::overlay_window_for_range(
            &ops, &min_key, &max_key, order,
        );
        if start < end {
            cursor.set_overlay_ops_window(Arc::clone(&ops), start, end);
        }
        cursors += 1;

        while let Some(batch) = cursor.next_batch()? {
            rows_read += batch.row_count;
            for_each_subject_run(&batch, run, |s_id, i, batch| {
                if batch.o_type.get_or(i, 0) == iri_ref_o_type {
                    found.push((s_id, batch.o_key.get(i)));
                }
            });
        }
    }
    let mut out: HashMap<Sid, Vec<Sid>> = HashMap::new();
    for (s_id, o_key) in found {
        let subj_sid = match s_id_to_sid.get(&s_id) {
            Some(s) => s.clone(),
            None => resolve_sid(s_id, &view)?,
        };
        out.entry(subj_sid)
            .or_default()
            .push(resolve_sid(o_key, &view)?);
    }
    tracing::debug!(
        subjects = s_ids.len(),
        cursors,
        rows_read,
        "batched refs lookup"
    );

    if !raw_overlay.is_empty() {
        apply_raw_overlay_deltas_to_batched_refs(&mut out, &raw_overlay, predicate, effective_to_t);
    }

    // Dedup class vectors per subject for stable policy semantics.
    for classes in out.values_mut() {
        classes.sort();
        classes.dedup();
    }

    Ok(out)
}

/// Split sorted subject ids into runs whose rows lie in consecutive index
/// leaves: a run ends where a whole leaf holds none of them. `key(s_id, low)`
/// is the low or high key of `s_id`'s rows.
fn leaf_runs<'a>(
    s_ids: &'a [u64],
    branch: &BranchManifest,
    order: RunSortOrder,
    key: impl Fn(u64, bool) -> RunRecordV2,
) -> Vec<&'a [u64]> {
    let cmp = cmp_v2_for_order(order);
    let mut runs = Vec::new();
    let (mut start, mut leaves_end) = (0, 0);
    for (i, &s_id) in s_ids.iter().enumerate() {
        let high = key(s_id, false);
        // Rows ending inside the run's last leaf need no search.
        if i > start
            && leaves_end > 0
            && cmp(&high, &branch.leaves[leaves_end - 1].last_key) != std::cmp::Ordering::Greater
        {
            continue;
        }
        let leaves = branch.find_leaves_in_range(&key(s_id, true), &high, cmp);
        if i > start && leaves.start > leaves_end {
            runs.push(&s_ids[start..i]);
            start = i;
        }
        leaves_end = leaves.end;
    }
    runs.push(&s_ids[start..]);
    runs
}

/// Apply raw overlay deltas to the batched refs output map.
///
/// Ensures correctness when V3 overlay translation fails by applying the latest-op-wins
/// semantics for `(subject, predicate, class)` facts using raw flakes.
fn apply_raw_overlay_deltas_to_batched_refs(
    out: &mut HashMap<Sid, Vec<Sid>>,
    raw_overlay: &[Flake],
    predicate: &Sid,
    to_t: i64,
) {
    use std::collections::HashMap as StdHashMap;

    // Map: subject -> class -> (t, op)
    let mut latest: StdHashMap<&Sid, StdHashMap<&Sid, (i64, bool)>> = StdHashMap::new();

    for flake in raw_overlay {
        if flake.t > to_t {
            continue;
        }
        if flake.p != *predicate {
            continue;
        }
        let FlakeValue::Ref(ref class_sid) = flake.o else {
            continue;
        };

        let subj_entry = latest.entry(&flake.s).or_default();
        match subj_entry.get(class_sid) {
            None => {
                subj_entry.insert(class_sid, (flake.t, flake.op));
            }
            Some(&cur) => {
                // Newest op wins; at equal `t` the assertion
                // (`fluree_db_core::same_t`). Decided by rule, not by which
                // flake the walk yields first, so this lane answers as
                // `resolve_current_flakes`, `resolve_overlay_ops` and every
                // index build do.
                if supersedes((flake.t, flake.op), cur) {
                    subj_entry.insert(class_sid, (flake.t, flake.op));
                }
            }
        }
    }

    // Apply: latest assert adds, latest retract removes.
    for (subj, classes) in latest {
        let vec = out.entry(subj.clone()).or_default();
        for (class_sid, (_t, op)) in classes {
            if op {
                vec.push(class_sid.clone());
            } else {
                vec.retain(|c| c != class_sid);
            }
        }
        // A subject whose overlay flakes are all retractions would otherwise
        // be left holding an empty vector, which reads as "present with no
        // classes". `lookup_subject_classes` documents that subjects with no
        // `rdf:type` assertions are absent from the map, and its per-subject
        // fallback enforces that — so don't diverge from it here.
        if vec.is_empty() {
            out.remove(subj);
        }
    }
}

/// Overlay-only fallback for batched ref lookup when no PSOT branch exists.
///
/// The overlay is a log: an `rdf:type` asserted and then retracted inside the
/// same novelty window has both flakes here. Filtering the walk to asserts
/// would report a class that was revoked — and since this function's caller
/// serves policy `rdf:type` lookups, that means a class-based grant surviving
/// its own revocation until the first index build. So retractions are kept and
/// the merged set goes through
/// [`apply_raw_overlay_deltas_to_batched_refs`] — the same latest-op-wins rule
/// this function's two sibling paths already apply, rather than a third
/// variant of it.
#[allow(clippy::too_many_arguments)]
fn batched_refs_overlay_only(
    store: &Arc<BinaryIndexStore>,
    _dict_novelty: &Arc<DictNovelty>,
    g_id: GraphId,
    predicate: &Sid,
    subjects: &[Sid],
    opts: &RangeOptions,
    overlay: &dyn OverlayProvider,
) -> std::io::Result<HashMap<Sid, Vec<Sid>>> {
    let effective_to_t = opts.to_t.unwrap_or_else(|| store.max_t());
    let subject_set: HashSet<&Sid> = subjects.iter().collect();

    // Gate on the two components that narrow the walk; the delta helper
    // applies the `to_t` and ref-object filters itself.
    let mut raw_overlay: Vec<Flake> = Vec::new();
    overlay.for_each_overlay_flake(
        g_id,
        IndexType::Psot,
        None,
        None,
        true,
        effective_to_t,
        &mut |flake| {
            if flake.p == *predicate && subject_set.contains(&flake.s) {
                raw_overlay.push(flake.clone());
            }
        },
    );

    let mut out: HashMap<Sid, Vec<Sid>> = HashMap::new();
    apply_raw_overlay_deltas_to_batched_refs(&mut out, &raw_overlay, predicate, effective_to_t);

    for classes in out.values_mut() {
        classes.sort();
        classes.dedup();
    }

    Ok(out)
}

/// Bounded range query: scan between `start_bound` and `end_bound` in index order.
///
/// Used for subject-range queries (e.g., SHA prefix scans in `time_resolve`).
/// Currently only supports SPOT index order.
///
/// Since subject s_ids are NOT in IRI lexicographic order (they're assigned in
/// first-seen/insertion order), we cannot simply create a bounded SPOT cursor
/// between two s_ids. Instead, we:
/// 1. Use the reverse subject tree to find all persisted subjects whose suffix
///    falls in the [start_name, end_name) range within the namespace.
/// 2. Also collect overlay subjects matching the prefix (so novelty-only subjects
///    are not dropped when persisted matches exist).
/// 3. Build a HashSet of matching s_ids, create a SPOT cursor bounded to
///    [min_s_id, max_s_id] for leaf selection, then post-filter rows.
#[allow(clippy::too_many_arguments)]
fn binary_range_bounded_v3(
    store: &Arc<BinaryIndexStore>,
    dict_novelty: &Arc<DictNovelty>,
    runtime_small_dicts: &Arc<RuntimeSmallDicts>,
    namespace_codes_fallback: &Option<Arc<fluree_db_core::NamespaceTable>>,
    g_id: GraphId,
    index: IndexType,
    start_bound: &Flake,
    end_bound: &Flake,
    opts: &RangeOptions,
    overlay: &dyn OverlayProvider,
) -> std::io::Result<Vec<Flake>> {
    // Guard: range_bounded is designed for SPOT subject-prefix scans.
    if index != IndexType::Spot {
        return Err(std::io::Error::new(
            std::io::ErrorKind::Unsupported,
            format!("V3 range_bounded: only SPOT is supported, got {index:?}"),
        ));
    }

    let order = index_type_to_sort_order(index);
    let ns_code = start_bound.s.namespace_code;
    let start_name: &str = &start_bound.s.name;
    let end_name: &str = &end_bound.s.name;
    let effective_to_t = opts.to_t.unwrap_or_else(|| store.max_t());

    // Step 1: Find persisted subjects in the IRI prefix range via reverse tree.
    let matching_s_ids = store.find_subjects_by_prefix(ns_code, start_name)?;
    let mut s_id_set: HashSet<u64> = matching_s_ids.into_iter().collect();

    // Step 2: Translate overlay flakes and collect novelty-only subject s_ids
    // that match the prefix range. This ensures uncommitted subjects aren't
    // dropped when persisted matches also exist.
    let OverlayTranslateV3Result {
        ops: mut overlay_ops,
        raw: raw_overlay,
        ephemeral_p_id_to_sid,
        ..
    } = translate_overlay_ops_v3_with_raw(
        overlay,
        g_id,
        index,
        effective_to_t,
        store,
        dict_novelty,
        runtime_small_dicts,
        |flake| {
            if flake.s.namespace_code != ns_code {
                return false;
            }
            let name: &str = &flake.s.name;
            !(name < start_name || name >= end_name)
        },
        "V3 range_bounded",
    );

    // Add overlay subject s_ids from successfully-translated ops.
    for op in &overlay_ops {
        s_id_set.insert(op.s_id);
    }
    // Add overlay subject s_ids from raw flakes by resolving subject only.
    for flake in &raw_overlay {
        if flake.s.namespace_code != ns_code {
            continue;
        }
        let name: &str = &flake.s.name;
        if name < start_name || name >= end_name {
            continue;
        }
        if let Some(s_id) = resolve_or_novelty(
            store.find_subject_id_by_parts(flake.s.namespace_code, &flake.s.name)?,
            dict_novelty,
            || {
                dict_novelty
                    .subjects
                    .find_subject(flake.s.namespace_code, &flake.s.name)
            },
        ) {
            s_id_set.insert(s_id);
        }
    }

    if s_id_set.is_empty() {
        // No persisted subjects (and we couldn't resolve overlay subjects to s_id).
        // For correctness, fall back to overlay-only bounded collection + lifecycle resolution.
        return overlay_only_flakes_bounded(
            store,
            g_id,
            index,
            start_bound,
            end_bound,
            opts,
            overlay,
        );
    }

    let Some(tree) = store.graph_tree(g_id, order) else {
        // No SPOT branch — return overlay-only results (already translated above).
        return overlay_only_flakes_bounded(
            store,
            g_id,
            index,
            start_bound,
            end_bound,
            opts,
            overlay,
        );
    };
    let branch = tree.branch;
    // A pooled graph reads GSPO filtered to the graph (SPOT order within it).
    let order = tree.order;

    // Compute s_id bounds for leaf selection (narrows the leaf range).
    let min_s_id = *s_id_set.iter().min().unwrap();
    let max_s_id = *s_id_set.iter().max().unwrap();

    let min_key = RunRecordV2 {
        s_id: SubjectId::from_u64(min_s_id),
        o_key: 0,
        p_id: 0,
        t: 0,
        o_i: 0,
        o_type: 0,
        g_id,
    };
    let max_key = RunRecordV2 {
        s_id: SubjectId::from_u64(max_s_id),
        o_key: u64::MAX,
        p_id: u32::MAX,
        t: 0,
        o_i: LIST_INDEX_NONE,
        o_type: u16::MAX,
        g_id,
    };

    let filter = BinaryFilter {
        g_id: tree.g_filter,
        ..Default::default()
    };
    let projection = ColumnProjection::all();
    let mut cursor = BinaryCursor::new(
        Arc::clone(store),
        order,
        branch,
        &min_key,
        &max_key,
        filter,
        projection,
    );

    cursor.set_to_t(effective_to_t);

    // Attach pre-translated overlay ops (even if some translation failed).
    if !overlay_ops.is_empty() {
        fluree_db_binary_index::read::types::sort_overlay_ops(&mut overlay_ops, order);
        fluree_db_binary_index::read::types::resolve_overlay_ops(&mut overlay_ops);
        cursor.set_overlay_ops(overlay_ops.into());
    }

    let view =
        BinaryGraphView::with_novelty(Arc::clone(store), g_id, Some(Arc::clone(dict_novelty)))
            .with_namespace_codes_fallback(namespace_codes_fallback.clone());
    let limit = opts.flake_limit.or(opts.limit).unwrap_or(usize::MAX);
    let offset = opts.offset.unwrap_or(0);
    let mut flakes = Vec::new();
    let mut skipped = 0usize;

    let has_raw_overlay = !raw_overlay.is_empty();
    while let Some(batch) = cursor.next_batch()? {
        for i in 0..batch.row_count {
            let s_id = batch.s_id.get(i);

            // Post-filter: only accept rows for subjects in our prefix range.
            if !s_id_set.contains(&s_id) {
                continue;
            }

            let p_id = batch.p_id.get_or(i, 0);
            let o_type = batch.o_type.get_or(i, 0);
            let o_key = batch.o_key.get(i);
            let t = batch.t.get_or(i, 0) as i64;
            let o_i = batch.o_i.get_or(i, LIST_INDEX_NONE);

            let s_sid = resolve_sid(s_id, &view)?;

            // Double-check the subject name is in [start_name, end_name).
            if s_sid.namespace_code == ns_code {
                let name: &str = &s_sid.name;
                if name < start_name || name >= end_name {
                    continue;
                }
            }

            // Resolve predicate: persisted table first, then ephemeral overlay map.
            let p_sid = match store.p_sid_table().get(p_id as usize) {
                Some(sid) => sid.clone(),
                None => match ephemeral_p_id_to_sid.get(&p_id) {
                    Some(sid) => sid.clone(),
                    None => continue, // truly unknown — shouldn't happen
                },
            };
            let o_val = view.decode_value(o_type, o_key, p_id)?;
            let dt = store
                .resolve_datatype_sid_for_value(o_type, &o_val)
                .unwrap_or_else(|| Sid::new(0, ""));
            let meta = fluree_db_core::FlakeMeta::from_packed(store.resolve_lang_tag(o_type), o_i);

            let flake = Flake {
                g: None,
                s: s_sid,
                p: p_sid,
                o: o_val,
                dt,
                t,
                op: true,
                m: meta,
            };

            if has_raw_overlay {
                flakes.push(flake);
                continue;
            }

            if let Some(bounds) = &opts.object_bounds {
                if !bounds.matches(&flake.o, &flake.dt) {
                    continue;
                }
            }

            if skipped < offset {
                skipped += 1;
                continue;
            }

            flakes.push(flake);
            if flakes.len() >= limit {
                return Ok(flakes);
            }
        }
    }

    if !has_raw_overlay {
        return Ok(flakes);
    }

    // Correctness fallback: merge raw overlay flakes, resolve lifecycles, then apply options.
    flakes.extend(raw_overlay);
    let mut resolved = fluree_db_core::range::resolve_current_flakes(flakes, IndexType::Spot);

    // Re-apply subject bounds: start_bound.s <= s < end_bound.s.
    resolved.retain(|f| f.s >= start_bound.s && f.s < end_bound.s);

    if let Some(bounds) = &opts.object_bounds {
        let bounds = bounds.prepare();
        resolved.retain(|f| bounds.matches(&f.o, &f.dt));
    }
    if offset > 0 && !resolved.is_empty() {
        let n = offset.min(resolved.len());
        resolved.drain(0..n);
    }
    if resolved.len() > limit {
        resolved.truncate(limit);
    }

    Ok(resolved)
}

/// Overlay-only path for range_bounded when no branch exists.
#[allow(clippy::too_many_arguments)]
fn overlay_only_flakes_bounded(
    store: &Arc<BinaryIndexStore>,
    g_id: GraphId,
    index: IndexType,
    start_bound: &Flake,
    end_bound: &Flake,
    opts: &RangeOptions,
    overlay: &dyn OverlayProvider,
) -> std::io::Result<Vec<Flake>> {
    let effective_to_t = opts.to_t.unwrap_or_else(|| store.max_t());
    let limit = opts.flake_limit.or(opts.limit).unwrap_or(usize::MAX);
    let offset = opts.offset.unwrap_or(0);

    let mut flakes = Vec::new();

    overlay.for_each_overlay_flake(
        g_id,
        index,
        None,
        None,
        true,
        effective_to_t,
        &mut |flake| {
            // Check subject bounds: start_bound.s <= flake.s < end_bound.s.
            if flake.s < start_bound.s || flake.s >= end_bound.s {
                return;
            }

            // Keep both asserts and retracts; resolve lifecycles after collection.
            flakes.push(flake.clone());
        },
    );

    // Resolve lifecycles (latest op wins) and drop retracts.
    let mut resolved = fluree_db_core::range::resolve_current_flakes(flakes, index);

    // Apply options after lifecycle resolution.
    if let Some(ref bounds) = opts.object_bounds {
        let bounds = bounds.prepare();
        resolved.retain(|f| bounds.matches(&f.o, &f.dt));
    }
    if offset > 0 && !resolved.is_empty() {
        let n = offset.min(resolved.len());
        resolved.drain(0..n);
    }
    if resolved.len() > limit {
        resolved.truncate(limit);
    }

    Ok(resolved)
}

/// Overlay-only results when the persisted index cannot contribute a row.
///
/// Reached whenever a bound component of `match_val` has no persisted id
/// (a novelty-only subject, predicate, or object), or no branch manifest
/// exists for `(g_id, order)`.
///
/// That second trigger is broader than "genesis / pre-first-index":
/// `dedicated_branch` is keyed per graph AND order, and the bulk-import path
/// emits SPOT unconditionally while skipping PSOT/POST/OPST when the order
/// produced no run files (`index_build.rs`'s empty-run-dir early return),
/// so a graph with zero rows at the indexed `t` lands here for three of the
/// four orders. Falling back is still correct: the orders that go missing
/// are exactly the zero-row ones, so there are no persisted rows to drop.
/// The converse does NOT hold — SPOT can be `Some` with an empty branch —
/// so nothing here may treat "this order resolved" as "this graph is
/// indexed".
///
/// The overlay is a **log**, not a current-state view: an assert at `t=2`
/// and its retraction at `t=3` both sit in novelty. So retractions are kept
/// through the walk and the whole matching set is lifecycle-resolved by
/// `resolve_current_flakes` — the shared rule, hashing the full
/// `(s, p, o, dt, m)` identity, which the bounded twin and the untranslated
/// fallback also use and which the cursor path mirrors in
/// `resolve_overlay_ops`. Filtering to `op == true` inside the walk instead
/// silently resurrects every fact whose assert AND retract both live in
/// novelty.
///
/// `object_bounds` stays IN the walk: a retraction that can cancel an assert
/// carries the same `o` by construction (the fact identity requires it), so
/// the bound is true for both halves or false for both, and pruning early is
/// equivalent to pruning survivors while collecting and cloning less. The
/// `offset`/`limit` pair cannot move in with it — they count survivors, and
/// the retraction that cancels an already-counted assert can arrive after
/// the count is reached.
fn overlay_only_flakes(
    store: &Arc<BinaryIndexStore>,
    g_id: GraphId,
    index: IndexType,
    match_val: &RangeMatch,
    opts: &RangeOptions,
    overlay: &dyn OverlayProvider,
) -> std::io::Result<Vec<fluree_db_core::Flake>> {
    let effective_to_t = opts.to_t.unwrap_or_else(|| store.max_t());
    let limit = opts.flake_limit.or(opts.limit).unwrap_or(usize::MAX);
    let offset = opts.offset.unwrap_or(0);

    let mut flakes = Vec::new();

    // Seek to the match's prefix span instead of walking the whole overlay.
    // The sentinels sit strictly outside every real flake, so the overlay's
    // left-exclusive `(first, rhs]` contract loses nothing.
    let bounds = overlay_eq_bounds(index, RangeTest::Eq, match_val);
    let (first, rhs) = match &bounds {
        Some((min, max)) => (Some(min), Some(max)),
        None => (None, None),
    };

    overlay.for_each_overlay_flake(
        g_id,
        index,
        first,
        rhs,
        first.is_none(),
        effective_to_t,
        &mut |flake| {
            // Filter by match components. A retraction carries the same
            // subject/predicate/object as the assert it cancels, so these
            // gates keep both halves of a fact together.
            if let Some(ref s_sid) = match_val.s {
                if flake.s != *s_sid {
                    return;
                }
            }
            if let Some(ref p_sid) = match_val.p {
                if flake.p != *p_sid {
                    return;
                }
            }
            if let Some(ref o_val) = match_val.o {
                if flake.o != *o_val {
                    return;
                }
            }

            // Projection-predicate allow-list (parity with the indexed path).
            // Applied here for novelty-only subjects that bypass the cursor
            // loop above (subject/predicate/object Sid unresolvable in the
            // persisted dict, or no branch manifest for this order).
            if let Some(ref allow) = opts.predicate_filter {
                if !allow.iter().any(|p| p == &flake.p) {
                    return;
                }
            }

            // Object bounds are a pure function of the object term (`o` and
            // `dt`), which a fact and its retraction share, so this prunes
            // whole facts rather than splitting one — see the note above.
            if let Some(ref bounds) = opts.object_bounds {
                if !bounds.matches(&flake.o, &flake.dt) {
                    return;
                }
            }

            // Keep both asserts and retracts; resolve lifecycles below.
            flakes.push(flake.clone());
        },
    );

    let mut resolved = fluree_db_core::range::resolve_current_flakes(flakes, index);

    // Counting options apply to the resolved current state, not to the log.
    if offset > 0 && !resolved.is_empty() {
        let n = offset.min(resolved.len());
        resolved.drain(0..n);
    }
    if resolved.len() > limit {
        resolved.truncate(limit);
    }

    Ok(resolved)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn s(name: &str) -> Sid {
        Sid::new(100, name)
    }

    /// The latest-op-wins rule `batched_refs_overlay_only` delegates to.
    ///
    /// Its overlay walk is a log, so an `rdf:type` asserted and retracted in
    /// the same novelty window arrives as both flakes. Filtering to asserts
    /// (what that function used to do) reports a revoked class — and its
    /// caller serves policy `rdf:type` lookups, so a class-based grant would
    /// outlive its own revocation until the first index build.
    #[test]
    fn batched_ref_deltas_drop_a_retracted_class() {
        let rdf_type = s("type");
        let type_flake = |subject: &str, class: &str, t: i64, op: bool| {
            Flake::new(
                s(subject),
                rdf_type.clone(),
                FlakeValue::Ref(s(class)),
                Sid::new(0, ""),
                t,
                op,
                None,
            )
        };

        let mut out: HashMap<Sid, Vec<Sid>> = HashMap::new();
        apply_raw_overlay_deltas_to_batched_refs(
            &mut out,
            &[
                // Revoked in the same window.
                type_flake("alice", "Admin", 2, true),
                type_flake("alice", "Admin", 3, false),
                // Still held.
                type_flake("alice", "Person", 2, true),
                // Revoked, then granted again.
                type_flake("bob", "Admin", 2, true),
                type_flake("bob", "Admin", 3, false),
                type_flake("bob", "Admin", 4, true),
            ],
            &rdf_type,
            10,
        );

        let classes = |subject: &str| -> Vec<String> {
            let mut v: Vec<String> = out
                .get(&s(subject))
                .map(|cs| cs.iter().map(|c| c.name_str().to_string()).collect())
                .unwrap_or_default();
            v.sort();
            v
        };
        assert_eq!(
            classes("alice"),
            vec!["Person".to_string()],
            "a revoked class must not be reported"
        );
        assert_eq!(
            classes("bob"),
            vec!["Admin".to_string()],
            "a re-granted class comes back"
        );
    }

    /// The equal-`t` tie, and the map-shape contract.
    ///
    /// A same-`t` assert+retract of a class resolves by rule, not by which
    /// flake the walk yields first: the assert holds, as on every other
    /// lane and in every index build. And a subject whose overlay flakes are
    /// all retractions must be ABSENT from the map, not present with an empty
    /// vector — `lookup_subject_classes` documents that, and its per-subject
    /// fallback enforces it.
    #[test]
    fn batched_ref_deltas_tie_and_map_shape() {
        let rdf_type = s("type");
        let type_flake = |subject: &str, class: &str, t: i64, op: bool| {
            Flake::new(
                s(subject),
                rdf_type.clone(),
                FlakeValue::Ref(s(class)),
                Sid::new(0, ""),
                t,
                op,
                None,
            )
        };

        // Assert-first and retract-first orderings must agree.
        for flip in [false, true] {
            let mut raw = vec![
                type_flake("carol", "Admin", 2, true),
                type_flake("carol", "Admin", 2, false),
            ];
            if flip {
                raw.reverse();
            }
            let mut out: HashMap<Sid, Vec<Sid>> = HashMap::new();
            apply_raw_overlay_deltas_to_batched_refs(&mut out, &raw, &rdf_type, 10);
            assert_eq!(
                out.get(&s("carol")),
                Some(&vec![s("Admin")]),
                "same-t assert+retract holds the class (flip={flip})"
            );
        }

        // Retraction-only overlay for a subject: absent, not empty.
        let mut out: HashMap<Sid, Vec<Sid>> = HashMap::new();
        apply_raw_overlay_deltas_to_batched_refs(
            &mut out,
            &[type_flake("dave", "Admin", 3, false)],
            &rdf_type,
            10,
        );
        assert!(
            !out.contains_key(&s("dave")),
            "a subject with no surviving class must not appear in the map"
        );
    }

    fn weight(subject: &str, value: &str, t: i64, op: bool) -> Flake {
        Flake::new(
            s(subject),
            s("weight"),
            FlakeValue::Decimal(Box::new(value.parse().unwrap())),
            Sid::new(2, "decimal"),
            t,
            op,
            None,
        )
    }

    /// SPOT-sorted untranslated flakes for three subjects; `b`'s value was
    /// asserted at t=2 and retracted at t=3.
    fn sorted_raw() -> Vec<Flake> {
        let mut raw = vec![
            weight("a", "1.25", 2, true),
            weight("b", "2.5", 2, true),
            weight("b", "2.5", 3, false),
            weight("c", "3.75", 2, true),
        ];
        raw.sort_by(IndexType::Spot.comparator());
        raw
    }

    /// A subject+predicate probe gets exactly that subject's slice of the
    /// cached raw flakes — the retraction included, though its `t` differs,
    /// so lifecycle resolution can still cancel the assert.
    #[test]
    fn raw_window_is_the_probe_span_with_its_retractions() {
        let raw = sorted_raw();
        let window = raw_window(
            &raw,
            IndexType::Spot,
            &RangeMatch::subject_predicate(s("b"), s("weight")),
        );
        assert_eq!(window.len(), 2);
        assert!(window.iter().all(|f| f.s == s("b")));
        assert!(window.iter().any(|f| !f.op));

        let current =
            fluree_db_core::range::resolve_current_flakes(window.to_vec(), IndexType::Spot);
        assert!(current.is_empty(), "the t=3 retraction cancels b's value");
    }

    /// A match that binds no prefix of the order cannot be narrowed, so the
    /// window is everything and the per-flake test does the filtering.
    #[test]
    fn raw_window_without_a_prefix_is_everything() {
        let raw = sorted_raw();
        let by_predicate = RangeMatch::predicate(s("weight"));
        assert_eq!(
            raw_window(&raw, IndexType::Spot, &by_predicate).len(),
            raw.len()
        );
    }

    #[test]
    fn raw_fact_filter_ignores_t() {
        let probe = RangeMatch {
            t: Some(2),
            ..RangeMatch::subject_predicate(s("b"), s("weight"))
        };
        assert!(raw_fact_may_match(&weight("b", "2.5", 3, false), &probe));
        assert!(!raw_fact_may_match(&weight("a", "1.25", 2, true), &probe));
    }

    /// The window is sound only where `FlakeValue`'s ordering calls equal
    /// what its equality does — a POST probe for `Long(3)` must find a raw
    /// `BigInt(3)` or `Decimal("3")` between its sentinels. Every index order
    /// and probe shape here must answer as merging all raw flakes did: resolve
    /// the whole set, then filter.
    #[test]
    fn raw_window_answers_as_the_full_merge_in_every_order() {
        use fluree_db_core::range::{flake_matches_range_eq, resolve_current_flakes};
        use fluree_db_core::FlakeMeta;

        fn dec(v: &str) -> FlakeValue {
            FlakeValue::Decimal(Box::new(v.parse().unwrap()))
        }
        let fl = |subj: &str, pred: &str, o: FlakeValue, dt: &str, t: i64, op: bool| {
            Flake::new(s(subj), s(pred), o, Sid::new(2, dt), t, op, None)
        };
        let lang = |subj: &str, v: &str, tag: &str, t: i64, op: bool| {
            Flake::new(
                s(subj),
                s("label"),
                FlakeValue::String(v.into()),
                Sid::new(3, "langString"),
                t,
                op,
                Some(FlakeMeta::with_lang(tag)),
            )
        };
        let raw_all = vec![
            // A retraction written at another scale cancels its assert.
            fl("a", "weight", dec("2.5"), "decimal", 2, true),
            fl("a", "weight", dec("2.50"), "decimal", 3, false),
            // One numeric value across four representations.
            fl("b", "weight", FlakeValue::Long(3), "long", 2, true),
            fl(
                "c",
                "weight",
                FlakeValue::BigInt(Box::new(3.into())),
                "integer",
                2,
                true,
            ),
            fl("d", "weight", dec("3"), "decimal", 2, true),
            fl("e", "weight", FlakeValue::Double(3.0), "double", 2, true),
            fl("a", "score", FlakeValue::Long(7), "long", 2, true),
            fl("b", "score", dec("7.0"), "decimal", 2, true),
            fl("e", "knows", FlakeValue::Ref(s("a")), "id", 2, true),
            lang("c", "x", "en", 2, true),
            lang("d", "x", "fr", 2, true),
            lang("d", "x", "fr", 4, false),
        ];
        let subjects: Vec<Option<Sid>> = std::iter::once(None)
            .chain(["a", "b", "c", "d", "e", "zz"].map(|n| Some(s(n))))
            .collect();
        let predicates: Vec<Option<Sid>> = std::iter::once(None)
            .chain(["weight", "score", "knows", "label", "zz"].map(|n| Some(s(n))))
            .collect();
        let objects: Vec<Option<FlakeValue>> = vec![
            None,
            Some(FlakeValue::Long(3)),
            Some(FlakeValue::BigInt(Box::new(3.into()))),
            Some(dec("3.000")),
            Some(FlakeValue::Double(3.0)),
            Some(dec("2.5")),
            Some(FlakeValue::Long(7)),
            Some(FlakeValue::Ref(s("a"))),
            Some(FlakeValue::String("x".into())),
            Some(FlakeValue::Long(4)),
        ];

        for index in [
            IndexType::Spot,
            IndexType::Psot,
            IndexType::Post,
            IndexType::Opst,
        ] {
            let mut raw = raw_all.clone();
            raw.sort_by(index.comparator());
            let mut narrowed = 0;
            let mut non_empty = 0;
            for s_ in &subjects {
                for p_ in &predicates {
                    for o_ in &objects {
                        let probe = RangeMatch {
                            s: s_.clone(),
                            p: p_.clone(),
                            o: o_.clone(),
                            ..RangeMatch::new()
                        };
                        let mut full: Vec<Flake> = resolve_current_flakes(raw.clone(), index)
                            .into_iter()
                            .filter(|f| flake_matches_range_eq(f, &probe))
                            .collect();
                        let window = raw_window(&raw, index, &probe);
                        narrowed += usize::from(window.len() < raw.len());
                        let mut windowed: Vec<Flake> = resolve_current_flakes(
                            window
                                .iter()
                                .filter(|f| raw_fact_may_match(f, &probe))
                                .cloned()
                                .collect(),
                            index,
                        )
                        .into_iter()
                        .filter(|f| flake_matches_range_eq(f, &probe))
                        .collect();
                        full.sort_by(index.comparator());
                        windowed.sort_by(index.comparator());
                        assert_eq!(windowed, full, "{index:?} {probe:?}");
                        non_empty += usize::from(!full.is_empty());
                    }
                }
            }
            assert!(narrowed > 0, "{index:?}: no probe narrowed the window");
            assert!(non_empty > 0, "{index:?}: every answer was empty");
        }
    }

    /// Sorted-vec overlay honoring the `(first, rhs]` contract, counting what
    /// each walk yields.
    struct CountingOverlay {
        flakes: Vec<Flake>,
        yielded: std::sync::atomic::AtomicUsize,
    }

    impl OverlayProvider for CountingOverlay {
        fn as_any(&self) -> &dyn std::any::Any {
            self
        }

        fn epoch(&self) -> u64 {
            1
        }

        fn for_each_overlay_flake(
            &self,
            _g_id: GraphId,
            index: IndexType,
            first: Option<&Flake>,
            rhs: Option<&Flake>,
            leftmost: bool,
            to_t: i64,
            callback: &mut dyn FnMut(&Flake),
        ) {
            let cmp = index.comparator();
            for f in &self.flakes {
                if f.t > to_t
                    || (!leftmost && first.is_some_and(|lo| cmp(f, lo).is_le()))
                    || rhs.is_some_and(|hi| cmp(f, hi).is_gt())
                {
                    continue;
                }
                self.yielded
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                callback(f);
            }
        }
    }

    /// The overlay-only lane seeks to the probe's span: a subject+predicate
    /// probe visits only that subject's flakes, not the whole overlay, and
    /// still resolves the in-novelty retraction.
    #[test]
    fn overlay_only_probe_walks_only_its_span() {
        let overlay = CountingOverlay {
            flakes: sorted_raw(),
            yielded: std::sync::atomic::AtomicUsize::new(0),
        };
        let store = Arc::new(BinaryIndexStore::empty());
        let opts = RangeOptions {
            to_t: Some(10),
            ..Default::default()
        };

        let a = overlay_only_flakes(
            &store,
            0,
            IndexType::Spot,
            &RangeMatch::subject_predicate(s("a"), s("weight")),
            &opts,
            &overlay,
        )
        .unwrap();
        assert_eq!(a.len(), 1);
        assert_eq!(
            overlay
                .yielded
                .swap(0, std::sync::atomic::Ordering::Relaxed),
            1
        );

        let b = overlay_only_flakes(
            &store,
            0,
            IndexType::Spot,
            &RangeMatch::subject_predicate(s("b"), s("weight")),
            &opts,
            &overlay,
        )
        .unwrap();
        assert!(b.is_empty(), "the t=3 retraction cancels b's value");
        assert_eq!(
            overlay.yielded.load(std::sync::atomic::Ordering::Relaxed),
            2
        );
    }

    /// A probe through an overlay with nothing in it — `NoOverlay`, which
    /// staging uses for every base-only read — translates nothing and must
    /// leave the process-wide translation LRU alone. `NoOverlay` reports a
    /// content version, so each new `to_t` used to add an empty entry, and
    /// with eight slots a few commits evicted a live query's translation.
    /// It checks the record of insertions rather than the LRU, which other
    /// tests' insertions can empty of this store's entries first.
    #[test]
    fn an_empty_overlay_probe_leaves_the_translation_lru_alone() {
        let store = Arc::new(BinaryIndexStore::empty());
        let dict_novelty = Arc::new(DictNovelty::new_uninitialized());
        let small_dicts = Arc::new(RuntimeSmallDicts::new());
        let probe = RangeMatch::subject_predicate(s("a"), s("weight"));
        for to_t in 1..=3 {
            let out = probe_overlay(
                &fluree_db_core::NoOverlay,
                0,
                IndexType::Spot,
                to_t,
                &store,
                &dict_novelty,
                &small_dicts,
                &probe,
                None,
            );
            assert!(out.ops.is_empty() && out.untranslated.is_empty());
        }
        let inserted = range_translation_inserted_stores()
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .contains(&store.store_id());
        assert!(
            !inserted,
            "an empty overlay must not occupy translation LRU slots"
        );
    }
}
