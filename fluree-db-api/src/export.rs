//! Streaming RDF export from the binary SPOT index.
//!
//! Writes N-Triples, Turtle, N-Quads, or TriG directly to a `Write` sink,
//! one leaflet-batch at a time.  Memory usage is O(leaflet_size), not O(dataset).

use crate::export_annotations::AnnotationProbe;
use fluree_db_binary_index::format::branch::BranchManifest;
use fluree_db_binary_index::format::run_record::LIST_INDEX_NONE;
use fluree_db_binary_index::format::run_record_v2::RunRecordV2;
use fluree_db_binary_index::read::types::{resolve_overlay_ops, sort_overlay_ops};
use fluree_db_binary_index::{
    BinaryCursor, BinaryFilter, BinaryIndexStore, ColumnBatch, ColumnProjection, RunSortOrder,
};
use fluree_db_core::dict_novelty::DictNovelty;
use fluree_db_core::edge::EdgeKey;
use fluree_db_core::list_index::{self, Item, Leaf};
use fluree_db_core::subject_id::SubjectId;
use fluree_db_core::value::FlakeValue;
use fluree_db_core::{DecodeKind, Flake, GraphId, OType, OverlayProvider, Sid};
use fluree_db_query::binary_scan::{
    translate_overlay_flakes_with_untranslated, EphemeralPredicateMap,
};
use fluree_graph_ir::{canonical_xsd_double, syntax};
use fluree_vocab::{namespaces, xsd};
use std::collections::{BTreeMap, HashMap};
use std::io::{self, Write};
use std::sync::Arc;

// ---------------------------------------------------------------------------
// Public API
// ---------------------------------------------------------------------------

/// Configuration for a single-graph streaming export.
pub struct ExportConfig<'a> {
    /// Target graph ID (0 = default graph).
    pub g_id: GraphId,
    /// If `Some`, emit as N-Quads with this graph IRI as the 4th term.
    pub graph_iri: Option<String>,
    /// Time bound for the export. Rows with `t > to_t` are excluded.
    pub to_t: i64,
    /// Novelty overlay provider (committed-but-not-yet-indexed transactions).
    pub overlay: Option<&'a dyn OverlayProvider>,
    /// Dictionary novelty for resolving IDs from committed-but-not-yet-indexed transactions.
    pub dict_novelty: Option<&'a Arc<DictNovelty>>,
    /// Edge → reifier lookup. `None` means this export writes each
    /// `rdf:reifies` link as an ordinary triple (`--raw-reifies`, or a ledger
    /// that has never carried an annotation) rather than as annotation syntax.
    pub annotations: Option<&'a AnnotationProbe<'a>>,
    /// SID of the graph being scanned, as `EdgeKey.g` recorded it. `None` for
    /// the default graph. Only read when `annotations` is `Some`.
    pub graph_sid: Option<Sid>,
}

/// Counters returned after export completes.
///
/// The CLI and the HTTP route both surface these. Before they did, an export
/// that quietly dropped every named graph in the ledger was indistinguishable
/// from one that had nothing to drop — the complaint in #1847 was precisely
/// that "nothing in the output suggested anything was missing".
#[derive(Debug, Default)]
pub struct ExportStats {
    /// Base triples written. Annotation markers are not counted: RDF 1.2
    /// spells the same reifier as a suffix in Turtle and as its own
    /// `rdf:reifies` statement in N-Triples, so a count that moved with the
    /// format would say nothing about the data.
    pub triples_written: u64,
    /// Rows the writers could not represent: an unresolvable predicate id, or
    /// a value that decoded to `FlakeValue::Null`.
    pub rows_skipped: u64,
    /// Graphs that contributed at least one triple, counting the default
    /// graph. Accumulated by the builder, not the per-graph writers.
    pub graphs_written: u64,
    /// User-visible named graphs in the ledger's registry that this export did
    /// not cover, because no graph selector asked for them. System graphs are
    /// not counted: they are never user data.
    pub named_graphs_omitted: u64,
    /// Reifiers named by an annotation marker in the output whose own
    /// description is not in the output.
    ///
    /// `EdgeKey` carries a graph, and a bundle may live in a different graph
    /// from the edge it reifies, so a `--graph <IRI>` export can legitimately
    /// emit `~ <r>` while `<r>`'s own triples fall outside the selection. That
    /// is reported rather than silently dropped — and rather than suppressed,
    /// which would lose the fact that the edge is annotated at all.
    pub annotations_out_of_scope: u64,
    /// Annotation bundles the export dropped without emitting a marker for
    /// them — the count that means the output is not a faithful
    /// serialization. See `AnnotationProbe::unresolved_count` for the one case
    /// that reaches it today.
    pub annotations_unresolved: u64,
}

/// Output format for streaming export.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExportFormat {
    /// N-Triples — one triple per line, full IRIs.
    NTriples,
    /// Turtle — prefixed names, subject grouping with `;`.
    Turtle,
    /// N-Quads — N-Triples with optional 4th graph term.
    NQuads,
    /// TriG — Turtle with `GRAPH <iri> { }` blocks.
    TriG,
    /// JSON-LD — streaming from binary index with `@context` + `@graph`.
    JsonLd,
}

/// System graph IDs excluded from dataset exports.
pub const SYSTEM_GRAPH_TXN_META: GraphId = 1;
pub const SYSTEM_GRAPH_CONFIG: GraphId = 2;

/// Returns `true` if `g_id` is a system-internal graph.
///
/// `#txn-meta` and `#config` carry a ledger's own commit metadata and
/// configuration under IRIs derived from its name. Exporting them as ordinary
/// named graphs produces a file that either collides with the target ledger's
/// reserved graph ids on re-import (#1846) or lands a foreign ledger's commit
/// history in a user graph, so `--all-graphs` filters them out unless
/// `system_graphs()` is set.
pub fn is_system_graph(g_id: GraphId) -> bool {
    g_id == SYSTEM_GRAPH_TXN_META || g_id == SYSTEM_GRAPH_CONFIG
}

/// A cursor over `g_id`'s rows in SPOT order: its own SPOT branch, the
/// pooled tree's GSPO range for the graph, or an empty branch.
///
/// A graph with no branch is not a graph with no rows: an un-indexed ledger has
/// no branch for *any* graph while holding its whole contents in the novelty
/// overlay, and an indexed ledger has no branch for a graph first written after
/// the last index build. An empty [`BranchManifest`] rather than bailing lets
/// [`BinaryCursor`] exhaust its (zero-length) leaf range and fall through to its
/// overlay-only tail, which emits exactly those rows. Bailing instead is what
/// made `fluree export` fail on a never-indexed ledger.
///
/// With the graph fixed, GSPO rows come in SPOT order, so overlay ops sorted
/// by SPOT (all carrying this graph) merge as they do for a dedicated tree.
fn spot_cursor(
    store: &Arc<BinaryIndexStore>,
    g_id: GraphId,
    projection: ColumnProjection,
) -> BinaryCursor {
    match store.graph_tree(g_id, RunSortOrder::Spot) {
        Some(tree) if tree.g_filter.is_some() => {
            let bound = |s: u64, p: u32, o_type: u16, o: u64, o_i: u64| RunRecordV2 {
                s_id: SubjectId(s),
                o_key: o,
                p_id: p,
                t: 0,
                o_i,
                o_type,
                g_id,
            };
            BinaryCursor::new(
                Arc::clone(store),
                tree.order,
                tree.branch,
                &bound(0, 0, 0, 0, 0),
                &bound(u64::MAX, u32::MAX, u16::MAX, u64::MAX, u64::MAX),
                BinaryFilter {
                    g_id: tree.g_filter,
                    ..Default::default()
                },
                projection,
            )
        }
        tree => BinaryCursor::scan_all(
            Arc::clone(store),
            RunSortOrder::Spot,
            tree.map_or_else(
                || Arc::new(BranchManifest { leaves: Vec::new() }),
                |t| t.branch,
            ),
            BinaryFilter::default(),
            projection,
        ),
    }
}

/// Configure a `BinaryCursor` with time-travel bounds and novelty overlay.
///
/// Returns the ephemeral predicate map for novelty-only predicates and any
/// overlay flakes that could not be encoded into V3 overlay ops (e.g.
/// language-tagged literals whose BCP-47 tag is not yet in the persisted
/// language dictionary, or vector/bigint/decimal values). These "untranslated"
/// flakes carry their fully-decoded `(s, p, o, dt, m)` and are emitted directly
/// by the per-format writers so committed-but-not-yet-indexed novelty is never
/// silently dropped from the export.
fn apply_time_travel(
    cursor: &mut BinaryCursor,
    config: &ExportConfig,
    store: &Arc<BinaryIndexStore>,
) -> (EphemeralPredicateMap, Vec<Flake>) {
    cursor.set_to_t(config.to_t);
    if let Some(overlay) = config.overlay {
        let (mut ops, untranslated, ephemeral_preds) = translate_overlay_flakes_with_untranslated(
            overlay,
            store,
            config.dict_novelty,
            None, // no runtime_small_dicts during export
            config.to_t,
            config.g_id,
        );
        if !ops.is_empty() {
            sort_overlay_ops(&mut ops, RunSortOrder::Spot);
            // Novelty holds a fact's whole lifecycle — an assert and a later
            // retract both — and the cursor merges one op per fact: the
            // latest. Unresolved, a fact asserted and then deleted since the
            // index was built was exported.
            resolve_overlay_ops(&mut ops);
            cursor.set_overlay_ops(ops.into());
        }
        (ephemeral_preds, surviving_untranslated(untranslated))
    } else {
        (HashMap::new(), Vec::new())
    }
}

/// Resolve assert/retract set-semantics among the untranslated overlay flakes.
///
/// Untranslated flakes bypass the cursor's overlay merge, so we apply the same
/// rule here: for each fact identity `(s, p, o, dt, m)` keep the flake that
/// holds (the highest `t`, and at one `t` the assertion:
/// `fluree_db_core::same_t`) and emit it only if it is an assertion.
/// `Flake`'s `Eq`/`Hash` key on fact identity (ignoring `t`/`op`), so the map
/// collapses each identity.
fn surviving_untranslated(flakes: Vec<Flake>) -> Vec<Flake> {
    let mut latest: HashMap<Flake, Flake> = HashMap::with_capacity(flakes.len());
    for f in flakes {
        match latest.get(&f) {
            Some(existing)
                if !fluree_db_core::same_t::supersedes((f.t, f.op), (existing.t, existing.op)) => {}
            _ => {
                latest.insert(f.clone(), f);
            }
        }
    }
    let mut out: Vec<Flake> = latest.into_values().filter(|f| f.op).collect();
    // Deterministic order. `HashMap::into_values` yields in the
    // randomly-seeded hasher's order, so two exports of the same ledger
    // produced different bytes run to run whenever untranslated rows existed
    // — and #1574 makes untranslated rows the normal case rather than a
    // corner. Intra-block predicate order carries no meaning in Turtle, but
    // diffing two exports, checksumming one, or content-addressing a backup
    // all require the bytes to be stable.
    //
    // The key is the whole of `Flake`'s fact identity — `s, p, o, dt, m` per
    // its hand-written `Eq` — so it is total over the map's own key and no
    // two surviving rows can tie into an unspecified order.
    fn meta_key(f: &Flake) -> (Option<&str>, Option<fluree_db_core::list_index::ListPlace>) {
        (
            f.m.as_ref().and_then(|m| m.lang.as_deref()),
            f.m.as_ref().and_then(fluree_db_core::FlakeMeta::place),
        )
    }
    out.sort_unstable_by(|a, b| {
        a.s.cmp(&b.s)
            .then_with(|| a.p.cmp(&b.p))
            .then_with(|| a.o.cmp(&b.o))
            .then_with(|| a.dt.cmp(&b.dt))
            .then_with(|| meta_key(a).cmp(&meta_key(b)))
    });
    out
}

// ---------------------------------------------------------------------------
// ExportResolver — novelty-aware ID resolution for export
// ---------------------------------------------------------------------------

/// Wraps `BinaryIndexStore` with fallback to `DictNovelty` and an ephemeral
/// predicate map, so that export can resolve IDs for data that has been
/// committed but not yet persisted to the binary index.
struct ExportResolver<'a> {
    store: &'a Arc<BinaryIndexStore>,
    dict_novelty: Option<&'a Arc<DictNovelty>>,
    /// Reverse map: ephemeral p_id → Sid (inverted from translate_overlay_flakes_with_untranslated).
    ephemeral_preds_reverse: HashMap<u32, Sid>,
}

impl<'a> ExportResolver<'a> {
    fn new(
        store: &'a Arc<BinaryIndexStore>,
        dict_novelty: Option<&'a Arc<DictNovelty>>,
        ephemeral_preds: &EphemeralPredicateMap,
    ) -> Self {
        // Invert the Sid→p_id map to p_id→Sid for O(1) reverse lookup.
        let ephemeral_preds_reverse: HashMap<u32, Sid> = ephemeral_preds
            .iter()
            .map(|(sid, &pid)| (pid, sid.clone()))
            .collect();
        Self {
            store,
            dict_novelty,
            ephemeral_preds_reverse,
        }
    }

    /// Resolve a subject ID to an IRI string.
    ///
    /// Falls back to `DictNovelty` for IDs above the persisted watermark.
    fn resolve_subject_iri(&self, s_id: u64) -> io::Result<String> {
        match self.store.resolve_subject_iri(s_id) {
            Ok(iri) => Ok(iri),
            Err(_) => {
                if let Some(dn) = self.dict_novelty {
                    if dn.is_initialized() {
                        if let Some((ns_code, suffix)) = dn.subjects.resolve_subject(s_id) {
                            if namespaces::is_full_iri(ns_code) {
                                return Ok(suffix.to_string());
                            }
                            let prefix = self.store.namespace_prefix(ns_code)?;
                            return Ok(format!("{prefix}{suffix}"));
                        }
                    }
                }
                Err(io::Error::new(
                    io::ErrorKind::NotFound,
                    format!("subject s_id {s_id} not found in store or DictNovelty"),
                ))
            }
        }
    }

    /// Resolve a subject ID to the `Sid` the write path stored it under.
    ///
    /// Mirrors `BinaryGraphView::resolve_subject_sid_uncached`: a novel id
    /// (above its namespace's watermark) resolves straight from `DictNovelty`
    /// to `Sid(ns_code, suffix)`, which is the exact value the transaction
    /// wrote; anything persisted resolves through the subject dictionary.
    /// Exactness matters because the resulting `EdgeKey` is a seek key into
    /// arena leaves sorted by the derived `Ord` — a Sid that differs in any
    /// position lands on the wrong span and reports "no annotations" rather
    /// than failing.
    fn resolve_subject_sid(&self, s_id: u64) -> io::Result<Sid> {
        if let Some(dn) = self.dict_novelty {
            if dn.is_initialized() {
                let sid64 = fluree_db_core::subject_id::SubjectId::from_u64(s_id);
                if sid64.local_id() > dn.subjects.watermark_for_ns(sid64.ns_code()) {
                    if let Some((ns_code, suffix)) = dn.subjects.resolve_subject(s_id) {
                        return Ok(Sid::new(ns_code, suffix));
                    }
                }
            }
        }
        if let Ok((ns_code, suffix)) = self.store.resolve_subject_parts(s_id) {
            return self.store.subject_sid_of_parts(ns_code, suffix);
        }
        let iri = self.resolve_subject_iri(s_id)?;
        Ok(self
            .store
            .find_subject_sid(&iri)?
            .unwrap_or_else(|| self.store.encode_iri(&iri)))
    }

    /// Resolve a predicate ID to its `Sid`. The ephemeral map holds the
    /// original `Sid` for novelty-only predicates, so no re-encoding is needed
    /// on that branch.
    fn resolve_predicate_sid(&self, p_id: u32) -> Option<Sid> {
        self.store
            .predicate_sid(p_id)
            .or_else(|| self.ephemeral_preds_reverse.get(&p_id).cloned())
    }

    /// Resolve a predicate ID to an IRI string.
    ///
    /// Falls back to the ephemeral predicate map for novelty-only predicates.
    fn resolve_predicate_iri(&self, p_id: u32) -> Option<String> {
        if let Some(iri) = self.store.resolve_predicate_iri(p_id) {
            return Some(iri.to_string());
        }
        self.ephemeral_preds_reverse
            .get(&p_id)
            .and_then(|sid| self.store.sid_to_iri(sid))
    }

    /// Decode an object value from its binary representation.
    ///
    /// Falls back to `DictNovelty` for string-dict and IRI-ref values
    /// that are not in the persisted index.
    fn decode_value(
        &self,
        o_type: u16,
        o_key: u64,
        p_id: u32,
        g_id: GraphId,
    ) -> io::Result<FlakeValue> {
        match self.store.decode_value_v3(o_type, o_key, p_id, g_id) {
            Ok(val) => Ok(val),
            Err(e) if e.kind() == io::ErrorKind::NotFound => {
                // The persisted store couldn't find a dict entry. Try DictNovelty
                // for the decode kinds that use subject/string dictionaries.
                let ot = OType::from_u16(o_type);
                match ot.decode_kind() {
                    DecodeKind::StringDict | DecodeKind::JsonArena => {
                        self.decode_string_novelty(ot.decode_kind(), o_key)
                    }
                    DecodeKind::IriRef => self.decode_iri_ref_novelty(o_key),
                    // A provisional handle names a term only novelty holds.
                    DecodeKind::TripleTermDict => {
                        fluree_db_core::triple_term::novelty_term_index(o_key)
                            .zip(self.dict_novelty.filter(|dn| dn.is_initialized()))
                            .and_then(|(index, dn)| dn.terms.resolve(index))
                            .map(|term| FlakeValue::TripleTerm(Box::new(term.clone())))
                            .ok_or(e)
                    }
                    _ => Err(e),
                }
            }
            Err(e) => Err(e),
        }
    }

    /// Fallback for StringDict / JsonArena: resolve via DictNovelty.
    fn decode_string_novelty(&self, kind: DecodeKind, o_key: u64) -> io::Result<FlakeValue> {
        let str_id = o_key as u32;
        if let Some(dn) = self.dict_novelty {
            if dn.is_initialized() {
                if let Some(value) = dn.strings.resolve_string(str_id) {
                    return Ok(match kind {
                        DecodeKind::JsonArena => FlakeValue::Json(value.to_string()),
                        _ => FlakeValue::String(value.to_string()),
                    });
                }
            }
        }
        Err(io::Error::new(
            io::ErrorKind::NotFound,
            format!("string id {str_id} not found in store or DictNovelty"),
        ))
    }

    /// Fallback for IriRef: resolve subject ID via DictNovelty.
    fn decode_iri_ref_novelty(&self, o_key: u64) -> io::Result<FlakeValue> {
        let iri = self.resolve_subject_iri(o_key)?;
        let sid = self.store.encode_iri(&iri);
        Ok(FlakeValue::Ref(sid))
    }
}

impl crate::export_annotations::ReifierSubject for ExportResolver<'_> {
    fn reifier_sid(&self, s_id: u64) -> io::Result<Sid> {
        self.resolve_subject_sid(s_id)
    }
}

// ---------------------------------------------------------------------------
// RDF 1.2 annotations
// ---------------------------------------------------------------------------

/// Per-export state for annotation emission: which predicate ids to suppress,
/// and the bookkeeping behind `ExportStats::annotations_out_of_scope`.
///
/// Built once per graph scan; absent entirely when the export is not emitting
/// annotation syntax, so the common path allocates nothing.
struct AnnotationContext<'a> {
    probe: &'a AnnotationProbe<'a>,
    /// `p_id`s of the seven legacy `f:reifies*` predicates in this store's id
    /// space, persisted and ephemeral. Hoisted out of the row loop: suppression
    /// is then a scan of at most fourteen `u32`s, not an IRI comparison.
    reifies_p_ids: Vec<u32>,
    /// `rdf:reifies`' `p_id`s, persisted and ephemeral: a triple-term row
    /// under any other predicate is a value, not a link.
    link_p_ids: Vec<u32>,
    graph_sid: Option<Sid>,
}

impl<'a> AnnotationContext<'a> {
    fn new(resolver: &ExportResolver<'_>, config: &'a ExportConfig<'a>) -> Option<Self> {
        let probe = config.annotations?;
        let mut reifies_p_ids: Vec<u32> = fluree_vocab::reifies_iris::ALL
            .iter()
            .filter_map(|iri| resolver.store.find_predicate_id(iri))
            .collect();
        // Novelty-only predicates never reach the persisted dictionary; on a
        // never-indexed ledger *every* `f:reifies*` id is ephemeral.
        reifies_p_ids.extend(
            resolver
                .ephemeral_preds_reverse
                .iter()
                .filter(|(_, sid)| fluree_db_core::namespaces::is_reserved_reifies_predicate(sid))
                .map(|(p_id, _)| *p_id),
        );
        let mut link_p_ids: Vec<u32> = resolver
            .store
            .find_predicate_id(fluree_vocab::rdf::REIFIES)
            .into_iter()
            .collect();
        link_p_ids.extend(
            resolver
                .ephemeral_preds_reverse
                .iter()
                .filter(|(_, sid)| fluree_db_core::is_rdf_reifies(sid))
                .map(|(p_id, _)| *p_id),
        );
        Some(Self {
            probe,
            reifies_p_ids,
            link_p_ids,
            graph_sid: config.graph_sid.clone(),
        })
    }

    /// An `rdf:reifies` link row: replaced by annotation syntax, and written
    /// as the triple it is under `--raw-reifies`.
    #[inline]
    fn is_link_row(&self, p_id: u32, o_type: u16) -> bool {
        o_type == OType::TRIPLE_TERM.as_u16() && self.link_p_ids.contains(&p_id)
    }

    #[inline]
    fn is_reifies_row(&self, p_id: u32) -> bool {
        self.reifies_p_ids.contains(&p_id)
    }
}

/// A batch's annotation reads, row-aligned: each base edge's live reifiers,
/// and for each link row whether it gives way to the `~ <r>` marker on its
/// asserted edge. A link whose triple is not asserted has no edge to carry
/// it, so it is written as a row.
#[derive(Default)]
struct BatchAnnotations {
    reifiers: Vec<Vec<Sid>>,
    markers: Vec<bool>,
}

impl BatchAnnotations {
    fn reifiers(&self, row: usize) -> &[Sid] {
        self.reifiers.get(row).map_or(&[], Vec::as_slice)
    }

    fn is_marker(&self, row: usize) -> bool {
        self.markers.get(row).copied().unwrap_or(false)
    }
}

/// Read `batch`'s annotations ([`BatchAnnotations`]).
///
/// Returns empty annotations when the export is not emitting annotation
/// syntax; callers treat a missing entry as "no reifiers", so no writer needs
/// a branch on the mode.
///
/// This re-decodes each row's subject, predicate and object to build its
/// `EdgeKey` — work the row writer then does again. That duplication is
/// deliberate path separation: it happens only for ledgers that carry
/// annotations, and it keeps the row writers' existing loop untouched for
/// every ledger that does not.
async fn batch_annotations(
    resolver: &ExportResolver<'_>,
    ann: Option<&AnnotationContext<'_>>,
    batch: &ColumnBatch,
    g_id: GraphId,
) -> io::Result<BatchAnnotations> {
    let Some(ann) = ann else {
        return Ok(BatchAnnotations::default());
    };
    let mut markers = vec![false; batch.row_count];
    let mut edges: Vec<EdgeKey> = Vec::new();
    let mut edge_row: Vec<usize> = Vec::new();
    for (row, marker) in markers.iter_mut().enumerate() {
        let p_id = batch.p_id.get_or(row, 0);
        // A list item is never an annotated edge: the list index is part of
        // the edge (`EdgeKey::matches`), and the key below has none, so it
        // would name the links of the plain `s p o` edge beside it.
        if row_list_index(batch, row).is_some() {
            continue;
        }
        let o_type = batch.o_type.get_or(row, 0);
        let o_key = batch.o_key.get(row);
        if ann.is_link_row(p_id, o_type) {
            *marker = match resolver.decode_value(o_type, o_key, p_id, g_id)? {
                FlakeValue::TripleTerm(term) => !ann.probe.link_is_unasserted(g_id, &term).await?,
                _ => true,
            };
            continue;
        }
        if ann.is_reifies_row(p_id) {
            continue;
        }
        let Some(p) = resolver.resolve_predicate_sid(p_id) else {
            continue;
        };
        let Ok(s) = resolver.resolve_subject_sid(batch.s_id.get(row)) else {
            continue;
        };
        let Ok(o) = resolver.decode_value(o_type, o_key, p_id, g_id) else {
            continue;
        };
        if matches!(o, FlakeValue::Null) {
            continue;
        }
        // `resolve_datatype_sid_for_value`, not `resolve_datatype_sid`. The
        // `NUM_BIG_OVERFLOW` arena holds both overflow `xsd:integer` and
        // `xsd:decimal`, so the o_type alone names no datatype and the plain
        // form returns `None` — which made this `continue` silently skip
        // building a seek key for those rows, so they could never be matched
        // against the arena and lost their `~ <r>` marker whatever the
        // annotation source. The value-aware form exists for exactly this
        // ambiguity (added for #1329, where the same gap rendered big
        // numerics with an empty `@type`); this call site had not adopted it.
        let Some(dt) = resolver.store.resolve_datatype_sid_for_value(o_type, &o) else {
            continue;
        };
        edges.push(EdgeKey {
            g: ann.graph_sid.clone(),
            s,
            p,
            o,
            dt,
            lang: resolver.store.resolve_lang_tag(o_type).map(str::to_owned),
            // v1 stores `None` for every edge; list-occurrence annotations
            // are deferred (see `EdgeKey::list_i`).
            list_i: None,
        });
        edge_row.push(row);
    }
    let per_edge = ann
        .probe
        .live_reifiers(g_id, &edges, resolver.store, resolver.dict_novelty)
        .await?;
    let mut reifiers = vec![Vec::new(); batch.row_count];
    for (row, edge_reifiers) in edge_row.into_iter().zip(per_edge) {
        reifiers[row] = edge_reifiers;
    }
    Ok(BatchAnnotations { reifiers, markers })
}

// ---------------------------------------------------------------------------
// Lists
// ---------------------------------------------------------------------------

/// A subject's stored lists, gathered while its rows stream past.
///
/// A list item is a row with a list index: a JSON-LD `@list` member, or an
/// item of a Turtle `( … )` in object position. SPOT order reaches a
/// predicate's items in object order, not list order, and overlay rows that
/// missed V3 translation join only when the subject closes, so a list is
/// written once its subject's last row has been read. Memory is the
/// subject's list items.
struct SubjectLists<T> {
    lists: Vec<(String, Vec<(u64, T)>)>,
}

impl<T> SubjectLists<T> {
    fn new() -> Self {
        Self { lists: Vec::new() }
    }

    fn is_empty(&self) -> bool {
        self.lists.is_empty()
    }

    fn push(&mut self, p_iri: &str, index: u64, item: T) {
        match self.lists.iter_mut().find(|(p, _)| p == p_iri) {
            Some((_, items)) => items.push((index, item)),
            None => self.lists.push((p_iri.to_string(), vec![(index, item)])),
        }
    }

    /// Add `other`'s items after this subject's own.
    fn absorb(&mut self, other: SubjectLists<T>) {
        for (p_iri, items) in other.lists {
            for (index, item) in items {
                self.push(&p_iri, index, item);
            }
        }
    }

    /// Each list, in the order its predicate was first seen and then by
    /// list, with its items in position order, a list it holds an item of
    /// its own. Items that share a place keep scan order.
    fn take(&mut self) -> Vec<(String, Vec<Item<T>>)> {
        let mut out: Vec<(String, Vec<Item<T>>)> = Vec::new();
        for (p_iri, mut items) in std::mem::take(&mut self.lists) {
            items.sort_by_key(|(index, _)| *index);
            // The list is the packed place's high half.
            let mut lists: Vec<(u32, Vec<(T, Leaf)>)> = Vec::new();
            for (index, item) in items {
                let (list, position) = ((index >> 32) as u32, index as u32 as i32);
                let leaf = Leaf::of(list, position);
                match lists.last_mut() {
                    Some((at, members)) if *at == list => members.push((item, leaf)),
                    _ => lists.push((list, vec![(item, leaf)])),
                }
            }
            for (_, members) in lists {
                out.push((p_iri.clone(), list_index::items(members)));
            }
        }
        out
    }
}

/// The list place of a scanned row, packed ([`fluree_db_core::list_index`]),
/// or `None` for an ordinary value.
#[inline]
fn row_list_index(batch: &ColumnBatch, row: usize) -> Option<u64> {
    let index = batch.o_i.get_or(row, LIST_INDEX_NONE);
    (index != LIST_INDEX_NONE).then_some(index)
}

/// The list place of an untranslated overlay flake, packed.
fn flake_list_index(flake: &Flake) -> Option<u64> {
    flake
        .m
        .as_ref()
        .map(fluree_db_core::FlakeMeta::packed_place)
        .filter(|&p| p != LIST_INDEX_NONE)
}

/// IRI → prefixed name compression for Turtle/TriG (and JSON-LD compact IRIs).
pub use fluree_graph_format::PrefixMap;

// ---------------------------------------------------------------------------
// Turtle streaming export
// ---------------------------------------------------------------------------

/// Stream triples from the SPOT index of one graph as Turtle to `writer`.
///
/// Uses subject grouping (`;` between predicates of the same subject)
/// and prefixed names where possible.
pub async fn export_graph_turtle<W: Write>(
    store: &Arc<BinaryIndexStore>,
    config: &ExportConfig<'_>,
    prefixes: &PrefixMap,
    writer: &mut W,
) -> io::Result<ExportStats> {
    // Full identity projection (incl. OI): when a novelty overlay is attached,
    // the cursor merges base rows against overlay ops on the full V3 identity
    // (s_id, p_id, o_type, o_key, o_i). A narrower projection makes the missing
    // columns read as defaults and corrupts the merge.
    let mut cursor = spot_cursor(store, config.g_id, ColumnProjection::all());
    let (ephemeral_preds, untranslated) = apply_time_travel(&mut cursor, config, store);
    let resolver = ExportResolver::new(store, config.dict_novelty, &ephemeral_preds);
    let ann = AnnotationContext::new(&resolver, config);

    let mut stats = ExportStats::default();
    let mut block: Option<TurtleBlock> = None;

    // Untranslated overlay rows are folded into the subject block they belong
    // to rather than appended after the stream, so a subject never opens twice
    // (see `UntranslatedBySubject`).
    let (untranslated, untranslated_reifiers) =
        resolve_untranslated(&resolver, ann.as_ref(), untranslated, config.g_id).await?;
    let mut untranslated = UntranslatedBySubject::new(store, untranslated);

    while let Some(batch) = cursor.next_batch()? {
        let reifiers = batch_annotations(&resolver, ann.as_ref(), &batch, config.g_id).await?;
        write_turtle_batch(
            &resolver,
            ann.as_ref(),
            &reifiers,
            &untranslated_reifiers,
            &batch,
            config.g_id,
            prefixes,
            &mut block,
            &mut untranslated,
            &mut stats,
            writer,
        )?;
    }

    // Close last subject if any, folding in its untranslated rows first.
    if let Some(mut last) = block.take() {
        if let Some(flakes) = untranslated.take(&last.subject) {
            write_untranslated_turtle_rows(
                &resolver,
                ann.as_ref(),
                &untranslated_reifiers,
                &mut last,
                &flakes,
                prefixes,
                &mut stats,
                writer,
            )?;
        }
        last.close(writer, prefixes)?;
    }

    // Subjects the base stream never reached get their own blocks.
    let (remaining, unresolved) = untranslated.into_remaining();
    for (s_iri, flakes) in &remaining {
        write_untranslated_turtle_block(
            &resolver,
            ann.as_ref(),
            &untranslated_reifiers,
            s_iri,
            flakes,
            prefixes,
            &mut stats,
            writer,
        )?;
    }
    for flake in &unresolved {
        write_raw_flake_turtle(&resolver, flake, prefixes, &mut stats, writer)?;
    }

    Ok(stats)
}

/// Split untranslated overlay rows into the link rows annotation syntax
/// replaces and the base rows that may carry a marker, resolving every
/// reifier in one probe call. Suppressed links are noted in scope, as the
/// translated writers note theirs, so the unresolved count stays honest.
async fn resolve_untranslated(
    resolver: &ExportResolver<'_>,
    ann: Option<&AnnotationContext<'_>>,
    rows: Vec<Flake>,
    g_id: GraphId,
) -> io::Result<(Vec<Flake>, HashMap<EdgeKey, Vec<Sid>>)> {
    let Some(ann) = ann else {
        // `--raw-reifies` and annotation-free ledgers want the rows verbatim.
        return Ok((rows, HashMap::new()));
    };
    let mut base: Vec<Flake> = Vec::with_capacity(rows.len());
    for f in rows {
        if fluree_db_core::is_rdf_reifies(&f.p) {
            let unasserted = match &f.o {
                FlakeValue::TripleTerm(term) => ann.probe.link_is_unasserted(g_id, term).await?,
                _ => false,
            };
            if !unasserted {
                ann.probe.note_link_sid(&f.s);
                continue;
            }
        }
        if fluree_db_core::namespaces::is_reserved_reifies_predicate(&f.p) {
            continue;
        }
        base.push(f);
    }
    let keys: Vec<EdgeKey> = base.iter().map(EdgeKey::from_flake).collect();
    let live = ann
        .probe
        .live_reifiers(g_id, &keys, resolver.store, resolver.dict_novelty)
        .await?;
    let mut map: HashMap<EdgeKey, Vec<Sid>> = HashMap::new();
    for (key, reifiers) in keys.into_iter().zip(live) {
        if !reifiers.is_empty() {
            map.insert(key, reifiers);
        }
    }
    Ok((base, map))
}

/// Reifiers for an untranslated row, from the map `resolve_untranslated`
/// built. Empty when the row is not an annotated edge.
fn untranslated_reifiers_for<'m>(map: &'m HashMap<EdgeKey, Vec<Sid>>, flake: &Flake) -> &'m [Sid] {
    map.get(&EdgeKey::from_flake(flake))
        .map(Vec::as_slice)
        .unwrap_or(&[])
}

/// The Turtle subject block being written.
struct TurtleBlock {
    subject: String,
    /// `predicate object` pairs written so far, which decides the separator.
    pairs: usize,
    lists: SubjectLists<Vec<u8>>,
}

impl TurtleBlock {
    /// Write the subject term and open its block.
    fn open<W: Write>(writer: &mut W, subject: String, prefixes: &PrefixMap) -> io::Result<Self> {
        write_turtle_iri_or_bnode(writer, &subject, prefixes)?;
        writer.write_all(b"\n    ")?;
        Ok(Self {
            subject,
            pairs: 0,
            lists: SubjectLists::new(),
        })
    }

    fn is_empty(&self) -> bool {
        self.pairs == 0 && self.lists.is_empty()
    }

    /// Start the next `predicate object` pair.
    fn next_pair<W: Write>(&mut self, writer: &mut W) -> io::Result<()> {
        if self.pairs > 0 {
            writer.write_all(b" ;\n    ")?;
        }
        self.pairs += 1;
        Ok(())
    }

    /// Write the block's lists as `p ( … )` and close it.
    fn close<W: Write>(mut self, writer: &mut W, prefixes: &PrefixMap) -> io::Result<()> {
        for (p_iri, items) in self.lists.take() {
            self.next_pair(writer)?;
            write_turtle_predicate(writer, &p_iri, prefixes)?;
            writer.write_all(b" ")?;
            write_turtle_list(writer, &items)?;
        }
        writer.write_all(b" .\n")
    }
}

/// `items` as a Turtle `( … )`, a list among them a `( … )` of its own.
fn write_turtle_list<W: Write>(writer: &mut W, items: &[Item<Vec<u8>>]) -> io::Result<()> {
    writer.write_all(b"(")?;
    for item in items {
        writer.write_all(b" ")?;
        match item {
            Item::Value(object) => writer.write_all(object)?,
            Item::List(inner) => write_turtle_list(writer, inner)?,
        }
    }
    writer.write_all(b" )")
}

/// Write a predicate as Turtle: `a` for `rdf:type`, else as `PrefixMap`
/// writes an IRI.
fn write_turtle_predicate<W: Write>(
    w: &mut W,
    p_iri: &str,
    prefixes: &PrefixMap,
) -> io::Result<()> {
    if p_iri == fluree_vocab::rdf::TYPE {
        w.write_all(b"a")
    } else {
        prefixes.write_iri(w, p_iri)
    }
}

/// Write a batch of rows as Turtle, grouping by subject.
#[allow(clippy::too_many_arguments)]
fn write_turtle_batch<W: Write>(
    resolver: &ExportResolver,
    ann: Option<&AnnotationContext<'_>>,
    reifiers: &BatchAnnotations,
    untranslated_reifiers: &HashMap<EdgeKey, Vec<Sid>>,
    batch: &ColumnBatch,
    g_id: GraphId,
    prefixes: &PrefixMap,
    block: &mut Option<TurtleBlock>,
    untranslated: &mut UntranslatedBySubject,
    stats: &mut ExportStats,
    writer: &mut W,
) -> io::Result<()> {
    for row in 0..batch.row_count {
        let s_id = batch.s_id.get(row);
        let p_id = batch.p_id.get_or(row, 0);
        let o_type = batch.o_type.get_or(row, 0);
        let o_key = batch.o_key.get(row);
        // Annotation syntax replaces each link with the `~ <r>` marker
        // emitted below; a legacy `f:reifies*` bundle is read as its link.
        if let Some(ann) = ann {
            if ann.is_link_row(p_id, o_type) && reifiers.is_marker(row) {
                ann.probe.note_link_in_scope(resolver, s_id);
                continue;
            }
            if ann.is_reifies_row(p_id) {
                continue;
            }
        }

        let s_iri = resolver.resolve_subject_iri(s_id)?;
        let p_iri = match resolver.resolve_predicate_iri(p_id) {
            Some(p) => p,
            None => {
                stats.rows_skipped += 1;
                continue;
            }
        };
        let value = resolver.decode_value(o_type, o_key, p_id, g_id)?;
        if matches!(value, FlakeValue::Null) {
            stats.rows_skipped += 1;
            continue;
        }

        let open = match block.take() {
            Some(open) if open.subject == s_iri => open,
            prev => {
                // New subject — close the previous block, folding in the
                // untranslated rows that belong to it so it is written once.
                if let Some(mut prev) = prev {
                    if let Some(flakes) = untranslated.take(&prev.subject) {
                        write_untranslated_turtle_rows(
                            resolver,
                            ann,
                            untranslated_reifiers,
                            &mut prev,
                            &flakes,
                            prefixes,
                            stats,
                            writer,
                        )?;
                    }
                    prev.close(writer, prefixes)?;
                }
                TurtleBlock::open(writer, s_iri, prefixes)?
            }
        };
        let open = block.insert(open);

        if let Some(index) = row_list_index(batch, row) {
            let mut object = Vec::new();
            write_turtle_object(&mut object, &value, resolver.store, o_type, prefixes)?;
            open.lists.push(&p_iri, index, object);
            stats.triples_written += 1;
            continue;
        }

        open.next_pair(writer)?;
        write_turtle_predicate(writer, &p_iri, prefixes)?;
        writer.write_all(b" ")?;

        // Write object
        write_turtle_object(writer, &value, resolver.store, o_type, prefixes)?;

        // RDF 1.2 reifier markers: `s p o ~ <r1> ~ <r2>`. The reifiers' own
        // property blocks are left where the scan puts them, later in the
        // stream as ordinary subjects — inlining a `{| … |}` body would need
        // a random seek per reifier, out of scan order, at the exact moment
        // the base edge is written.
        if let Some(ann) = ann {
            for reifier in reifiers.reifiers(row) {
                let Some(iri) = resolver.store.sid_to_iri(reifier) else {
                    continue;
                };
                writer.write_all(b" ~ ")?;
                write_turtle_iri_or_bnode(writer, &iri, prefixes)?;
                ann.probe.note_reifier_named(reifier);
            }
        }

        stats.triples_written += 1;
    }
    Ok(())
}

/// Write a subject term as Turtle (prefixed name, `<iri>`, or `_:bnode`).
///
/// A blank node is written by its stored label, so re-inserting the export
/// addresses the same `_:fdb-…` node. Labels minted now are all valid Turtle:
/// import mints `[0-9a-z-]` (see `fluree_db_core::skolem`), a transaction
/// mints hex plus the label it was given or a `-`-prefixed one of its own,
/// and `BNODE()` mints a UUID. Older data can hold labels the grammar
/// rejects: SPARQL UPDATE used to mint labels such as `#bnpl0` and `[]0`,
/// and imports by Fluree 4.1.4 or earlier embedded the ledger id (`/`, `:`).
/// Those are escaped as every RDF text writer escapes them
/// ([`syntax::escape_blank_label`]), so the export parses, and the node
/// re-inserts as a new blank node.
fn write_turtle_iri_or_bnode<W: Write>(
    w: &mut W,
    iri: &str,
    prefixes: &PrefixMap,
) -> io::Result<()> {
    write_bnode_or(w, iri, |w| prefixes.write_iri(w, iri))
}

/// Write `iri` as a blank node when it is one (see
/// [`write_turtle_iri_or_bnode`]), else as `write_iri` writes it.
fn write_bnode_or<W: Write>(
    w: &mut W,
    iri: &str,
    write_iri: impl FnOnce(&mut W) -> io::Result<()>,
) -> io::Result<()> {
    match iri.strip_prefix("_:") {
        Some(label) => {
            w.write_all(b"_:")?;
            syntax::write_blank_label(w, label)
        }
        None => write_iri(w),
    }
}

/// Write a Turtle object term (with prefix compression for IRI refs).
fn write_turtle_object<W: Write>(
    w: &mut W,
    value: &FlakeValue,
    store: &BinaryIndexStore,
    o_type: u16,
    prefixes: &PrefixMap,
) -> io::Result<()> {
    match value {
        FlakeValue::Ref(sid) => {
            let iri = store
                .sid_to_iri(sid)
                .unwrap_or_else(|| format!("_:unknown_{sid}"));
            write_turtle_iri_or_bnode(w, &iri, prefixes)
        }
        // For all literal types, reuse the N-Triples formatting
        // (Turtle literal syntax is a superset of N-Triples)
        _ => write_object(w, value, store, o_type),
    }
}

// ---------------------------------------------------------------------------
// JSON-LD streaming export
// ---------------------------------------------------------------------------

/// Stream triples from the SPOT index of one graph as JSON-LD to `writer`.
///
/// Produces a JSON-LD document with `@context` and `@graph`.  Streams one
/// subject at a time — memory is O(largest subject), not O(dataset).
///
/// Value rules:
/// - `xsd:string` → plain JSON string (no `@type`)
/// - `xsd:boolean` → native JSON boolean
/// - `xsd:integer`/`xsd:long`/etc. → `{"@value": n, "@type": "xsd:integer"}`
/// - `xsd:decimal` → `{"@value": "...", "@type": "xsd:decimal"}`
/// - `xsd:double` → `{"@value": n, "@type": "xsd:double"}`
/// - Language strings → `{"@value": "...", "@language": "..."}`
/// - Other typed literals → `{"@value": "...", "@type": "..."}`
/// - Refs → `{"@id": "iri"}`
/// - Single-cardinality properties are unwrapped (not in `[]`)
pub async fn export_graph_jsonld<W: Write>(
    store: &Arc<BinaryIndexStore>,
    config: &ExportConfig<'_>,
    prefixes: &PrefixMap,
    writer: &mut W,
) -> io::Result<ExportStats> {
    // Full identity projection (incl. OI): when a novelty overlay is attached,
    // the cursor merges base rows against overlay ops on the full V3 identity
    // (s_id, p_id, o_type, o_key, o_i). A narrower projection makes the missing
    // columns read as defaults and corrupts the merge.
    let mut cursor = spot_cursor(store, config.g_id, ColumnProjection::all());
    let (ephemeral_preds, untranslated) = apply_time_travel(&mut cursor, config, store);
    let resolver = ExportResolver::new(store, config.dict_novelty, &ephemeral_preds);
    let ann = AnnotationContext::new(&resolver, config);

    let mut stats = ExportStats::default();

    let mut current_subject: Option<String> = None;
    let mut current_node = JsonLdNode::new();
    let mut first_node = true;
    let (untranslated, untranslated_reifiers) =
        resolve_untranslated(&resolver, ann.as_ref(), untranslated, config.g_id).await?;
    let mut untranslated = UntranslatedBySubject::new(store, untranslated);

    while let Some(batch) = cursor.next_batch()? {
        let reifiers = batch_annotations(&resolver, ann.as_ref(), &batch, config.g_id).await?;
        for row in 0..batch.row_count {
            let s_id = batch.s_id.get(row);
            let p_id = batch.p_id.get_or(row, 0);
            let o_type = batch.o_type.get_or(row, 0);
            let o_key = batch.o_key.get(row);
            if let Some(ann) = ann.as_ref() {
                if ann.is_link_row(p_id, o_type) && reifiers.is_marker(row) {
                    ann.probe.note_link_in_scope(&resolver, s_id);
                    continue;
                }
                if ann.is_reifies_row(p_id) {
                    continue;
                }
            }

            let s_iri = resolver.resolve_subject_iri(s_id)?;
            let p_iri = match resolver.resolve_predicate_iri(p_id) {
                Some(p) => p.to_string(),
                None => {
                    stats.rows_skipped += 1;
                    continue;
                }
            };
            let value = resolver.decode_value(o_type, o_key, p_id, config.g_id)?;
            if matches!(value, FlakeValue::Null) {
                stats.rows_skipped += 1;
                continue;
            }

            // Check if we've moved to a new subject
            let same_subject = current_subject.as_deref() == Some(&s_iri);
            if !same_subject {
                // Flush previous subject, folding in its untranslated rows.
                if let Some(subj_iri) = current_subject.take() {
                    if let Some(flakes) = untranslated.take(&subj_iri) {
                        merge_untranslated_jsonld(
                            &resolver,
                            ann.as_ref(),
                            &untranslated_reifiers,
                            &flakes,
                            prefixes,
                            &mut current_node,
                            &mut stats,
                        );
                    }
                    let props = std::mem::replace(&mut current_node, JsonLdNode::new()).finish();
                    write_jsonld_node(writer, &subj_iri, &props, prefixes, first_node)?;
                    first_node = false;
                }
                current_subject = Some(s_iri);
            }

            if let Some(block) = reifies_jsonld(&p_iri, &value, store, prefixes) {
                // An `rdf:reifies` link's triple, as the `@reifies` block
                // JSON-LD inserts take.
                current_node.push(REIFIES_KEY.to_string(), [block]);
            } else {
                let jval = flake_to_jsonld(&value, store, o_type, prefixes);
                let compact_p = compact_iri(&p_iri, prefixes);
                match (row_list_index(&batch, row), ann.as_ref()) {
                    (Some(index), _) => current_node.lists.push(&compact_p, index, jval),
                    // One value per reifier, each carrying `@annotation` — the
                    // JSON-LD shape `parse/edge_annotations.rs` ingests.
                    // Repeating the base value is how the keyword attaches to
                    // an edge: two reifiers on one edge are two annotated
                    // occurrences of the same triple, which re-ingest to one
                    // triple and two links.
                    (None, Some(ann)) => current_node.push(
                        compact_p,
                        annotated_jsonld_values(
                            &resolver,
                            ann,
                            &jval,
                            reifiers.reifiers(row),
                            prefixes,
                        ),
                    ),
                    (None, None) => current_node.push(compact_p, [jval]),
                }
            }

            stats.triples_written += 1;
        }
    }

    // Flush last subject, folding in its untranslated rows.
    if let Some(subj_iri) = current_subject.take() {
        if let Some(flakes) = untranslated.take(&subj_iri) {
            merge_untranslated_jsonld(
                &resolver,
                ann.as_ref(),
                &untranslated_reifiers,
                &flakes,
                prefixes,
                &mut current_node,
                &mut stats,
            );
        }
        write_jsonld_node(
            writer,
            &subj_iri,
            &current_node.finish(),
            prefixes,
            first_node,
        )?;
        first_node = false;
    }

    // Subjects the base stream never reached get their own node objects. Rows
    // whose subject IRI does not resolve cannot be placed and are counted as
    // skipped, matching every other writer.
    let (remaining, unresolved) = untranslated.into_remaining();
    for (subj_iri, flakes) in &remaining {
        let mut node = JsonLdNode::new();
        merge_untranslated_jsonld(
            &resolver,
            ann.as_ref(),
            &untranslated_reifiers,
            flakes,
            prefixes,
            &mut node,
            &mut stats,
        );
        let props = node.finish();
        if props.is_empty() {
            continue;
        }
        write_jsonld_node(writer, subj_iri, &props, prefixes, first_node)?;
        first_node = false;
    }
    stats.rows_skipped += unresolved.len() as u64;

    Ok(stats)
}

/// Fold a subject's untranslated rows into the property list about to be
/// written for that subject, so the node object is emitted once.
///
/// Mirrors the accumulator in `export_graph_jsonld`: same predicate bucketing,
/// same compaction. A repeated `@id` node object is legal JSON-LD and merges
/// on parse, but it is still a shape that depends on index state, which is
/// what `UntranslatedBySubject` exists to remove.
fn merge_untranslated_jsonld(
    resolver: &ExportResolver,
    ann: Option<&AnnotationContext<'_>>,
    reifier_map: &HashMap<EdgeKey, Vec<Sid>>,
    flakes: &[Flake],
    prefixes: &PrefixMap,
    node: &mut JsonLdNode,
    stats: &mut ExportStats,
) {
    let store = resolver.store;
    for flake in flakes {
        let Some(p_iri) = store.sid_to_iri(&flake.p) else {
            stats.rows_skipped += 1;
            continue;
        };
        if let Some(block) = reifies_jsonld(&p_iri, &flake.o, store, prefixes) {
            node.push(REIFIES_KEY.to_string(), [block]);
            stats.triples_written += 1;
            continue;
        }
        let Some(jval) = flake_to_jsonld_raw(flake, store, prefixes) else {
            stats.rows_skipped += 1;
            continue;
        };
        let compact_p = compact_iri(&p_iri, prefixes);
        // Same `@annotation` shape the translated path emits, via the same
        // helper — an untranslated row is no less annotated.
        match (flake_list_index(flake), ann) {
            (Some(index), _) => node.lists.push(&compact_p, index, jval),
            (None, Some(ann)) => node.push(
                compact_p,
                annotated_jsonld_values(
                    resolver,
                    ann,
                    &jval,
                    untranslated_reifiers_for(reifier_map, flake),
                    prefixes,
                ),
            ),
            (None, None) => node.push(compact_p, [jval]),
        }
        stats.triples_written += 1;
    }
}

const REIFIES_KEY: &str = "@reifies";

/// An `rdf:reifies` link's triple as the JSON-LD `@reifies` block — the
/// form JSON-LD inserts take for a reification. `None` for any other row.
fn reifies_jsonld(
    p_iri: &str,
    value: &FlakeValue,
    store: &BinaryIndexStore,
    prefixes: &PrefixMap,
) -> Option<serde_json::Value> {
    match value {
        FlakeValue::TripleTerm(term) if p_iri == fluree_vocab::rdf::REIFIES => {
            triple_term_jsonld(term, store, prefixes)
        }
        _ => None,
    }
}

/// A triple term as the JSON-LD node naming its triple, `{"@id": s, p: o}`;
/// as a value it is wrapped as `{"@id": {...}}`, a nested term included.
/// `None` when a component has no IRI.
fn triple_term_jsonld(
    term: &fluree_db_core::TripleTermValue,
    store: &BinaryIndexStore,
    prefixes: &PrefixMap,
) -> Option<serde_json::Value> {
    let meta = term.lang.clone().map(fluree_db_core::FlakeMeta::with_lang);
    let object = Flake::new(
        term.s.clone(),
        term.p.clone(),
        term.o.clone(),
        term.dt.clone(),
        0,
        true,
        meta,
    );
    let object = flake_to_jsonld_raw(&object, store, prefixes)?;
    let mut block = serde_json::Map::new();
    block.insert(
        "@id".to_string(),
        serde_json::Value::String(compact_iri(&store.sid_to_iri(&term.s)?, prefixes)),
    );
    block.insert(compact_iri(&store.sid_to_iri(&term.p)?, prefixes), object);
    Some(serde_json::Value::Object(block))
}

/// One subject's JSON-LD properties, accumulated until the subject closes.
struct JsonLdNode {
    /// Compact predicate → its values, in the order predicates were first seen.
    props: Vec<(String, Vec<serde_json::Value>)>,
    lists: SubjectLists<serde_json::Value>,
}

impl JsonLdNode {
    fn new() -> Self {
        Self {
            props: Vec::new(),
            lists: SubjectLists::new(),
        }
    }

    fn push(&mut self, compact_p: String, values: impl IntoIterator<Item = serde_json::Value>) {
        match self.props.iter_mut().find(|(k, _)| *k == compact_p) {
            Some((_, existing)) => existing.extend(values),
            None => self.props.push((compact_p, values.into_iter().collect())),
        }
    }

    /// The node's properties, each list a `{"@list": […]}` value of its
    /// predicate.
    fn finish(mut self) -> Vec<(String, Vec<serde_json::Value>)> {
        fn list(items: Vec<Item<serde_json::Value>>) -> serde_json::Value {
            let items: Vec<serde_json::Value> = items
                .into_iter()
                .map(|item| match item {
                    Item::Value(v) => v,
                    Item::List(inner) => list(inner),
                })
                .collect();
            serde_json::json!({ "@list": items })
        }
        for (compact_p, items) in self.lists.take() {
            self.push(compact_p, [list(items)]);
        }
        self.props
    }
}

/// JSON-LD value for an untranslated overlay flake, deriving the language tag
/// from `flake.m` and the datatype from `flake.dt`. Returns `None` for value
/// variants that should never reach the untranslated set.
fn flake_to_jsonld_raw(
    flake: &Flake,
    store: &BinaryIndexStore,
    prefixes: &PrefixMap,
) -> Option<serde_json::Value> {
    let lang = flake.m.as_ref().and_then(|m| m.lang.as_deref());
    let dt_iri = || store.sid_to_iri(&flake.dt);
    let typed = |s: String, dt: String| serde_json::json!({ "@value": s, "@type": compact_iri(&dt, prefixes) });
    match &flake.o {
        FlakeValue::Ref(sid) => {
            let iri = store
                .sid_to_iri(sid)
                .unwrap_or_else(|| format!("_:unknown_{sid}"));
            Some(serde_json::json!({ "@id": compact_iri(&iri, prefixes) }))
        }
        FlakeValue::String(s) => {
            if let Some(lang) = lang {
                return Some(crate::format::language_tagged(serde_json::json!(s), lang));
            }
            match dt_iri().as_deref() {
                None | Some(xsd::STRING) => Some(serde_json::Value::String(s.clone())),
                Some(dt) => {
                    Some(serde_json::json!({ "@value": s, "@type": compact_iri(dt, prefixes) }))
                }
            }
        }
        FlakeValue::Boolean(b) => Some(serde_json::Value::Bool(*b)),
        FlakeValue::Long(n) => Some(serde_json::json!({
            "@value": n,
            "@type": compact_iri(&dt_iri().unwrap_or_else(|| xsd::LONG.to_string()), prefixes)
        })),
        FlakeValue::BigInt(n) => Some(typed(
            n.to_string(),
            dt_iri().unwrap_or_else(|| xsd::INTEGER.to_string()),
        )),
        FlakeValue::Decimal(d) => Some(typed(
            d.to_plain_string(),
            dt_iri().unwrap_or_else(|| xsd::DECIMAL.to_string()),
        )),
        FlakeValue::Double(f) => {
            let dt = compact_iri(
                &dt_iri().unwrap_or_else(|| xsd::DOUBLE.to_string()),
                prefixes,
            );
            if f.is_finite() {
                Some(serde_json::json!({ "@value": f, "@type": dt }))
            } else {
                let lexical = if f.is_nan() {
                    "NaN"
                } else if f.is_sign_positive() {
                    "INF"
                } else {
                    "-INF"
                };
                Some(serde_json::json!({ "@value": lexical, "@type": dt }))
            }
        }
        FlakeValue::Vector(v) => Some(serde_json::json!({
            "@value": v,
            "@type": compact_iri(&dt_iri().unwrap_or_else(|| "https://ns.flur.ee/db#vector".to_string()), prefixes)
        })),
        FlakeValue::TripleTerm(term) => {
            Some(serde_json::json!({ "@id": triple_term_jsonld(term, store, prefixes)? }))
        }
        // Temporal / other types always encode into V3 ops.
        _ => None,
    }
}

/// One JSON-LD value per reifier, each carrying an `@annotation` block; the
/// bare value when the edge has none.
///
/// A scalar value (`"ex:name": "Alice"`) has nowhere to hang a keyword, so an
/// annotated one is promoted to its `{"@value": …}` object form. `{"@id": …}`
/// objects take the keyword directly.
fn annotated_jsonld_values(
    resolver: &ExportResolver,
    ann: &AnnotationContext<'_>,
    jval: &serde_json::Value,
    reifiers: &[Sid],
    prefixes: &PrefixMap,
) -> Vec<serde_json::Value> {
    if reifiers.is_empty() {
        return vec![jval.clone()];
    }
    let mut out = Vec::with_capacity(reifiers.len());
    for reifier in reifiers {
        let Some(r_iri) = resolver.store.sid_to_iri(reifier) else {
            continue;
        };
        let mut obj = match jval {
            serde_json::Value::Object(map) => map.clone(),
            scalar => {
                let mut map = serde_json::Map::new();
                map.insert("@value".to_string(), scalar.clone());
                map
            }
        };
        obj.insert(
            "@annotation".to_string(),
            serde_json::json!({ "@id": compact_iri(&r_iri, prefixes) }),
        );
        out.push(serde_json::Value::Object(obj));
        ann.probe.note_reifier_named(reifier);
    }
    if out.is_empty() {
        out.push(jval.clone());
    }
    out
}

/// Write the JSON-LD document header: `{"@context": {...}, "@graph": [`
pub fn write_jsonld_header<W: Write>(prefixes: &PrefixMap, writer: &mut W) -> io::Result<()> {
    writer.write_all(b"{\n  \"@context\": ")?;

    // Build context object
    let mut ctx = serde_json::Map::new();
    // Sort alphabetically for deterministic output
    let mut sorted: Vec<(&str, &str)> = prefixes.iter().collect();
    sorted.sort_by_key(|(p, _)| *p);
    for (prefix, ns) in sorted {
        ctx.insert(
            prefix.to_string(),
            serde_json::Value::String(ns.to_string()),
        );
    }

    let ctx_json =
        serde_json::to_string_pretty(&serde_json::Value::Object(ctx)).unwrap_or_default();
    // Indent context to match nesting
    for (i, line) in ctx_json.lines().enumerate() {
        if i > 0 {
            writer.write_all(b"\n  ")?;
        }
        writer.write_all(line.as_bytes())?;
    }

    writer.write_all(b",\n  \"@graph\": [")?;
    Ok(())
}

/// Write the JSON-LD document footer: `]}`
pub fn write_jsonld_footer<W: Write>(writer: &mut W) -> io::Result<()> {
    writer.write_all(b"\n  ]\n}\n")
}

/// Write a single JSON-LD node object for a subject.
fn write_jsonld_node<W: Write>(
    writer: &mut W,
    subject_iri: &str,
    props: &[(String, Vec<serde_json::Value>)],
    prefixes: &PrefixMap,
    first: bool,
) -> io::Result<()> {
    if !first {
        writer.write_all(b",")?;
    }
    writer.write_all(b"\n    {")?;

    // @id
    let compact_id = compact_iri(subject_iri, prefixes);
    write!(writer, "\"@id\": \"{}\"", escape_json_string(&compact_id))?;

    // Separate @type from other properties
    let rdf_type = "http://www.w3.org/1999/02/22-rdf-syntax-ns#type";
    let rdf_type_compact = compact_iri(rdf_type, prefixes);

    for (pred, values) in props {
        // rdf:type gets special @type treatment
        if *pred == rdf_type_compact || *pred == rdf_type {
            let type_iris: Vec<&str> = values.iter().filter_map(bare_id).collect();
            if !type_iris.is_empty() {
                writer.write_all(b", \"@type\": ")?;
                if type_iris.len() == 1 {
                    write!(writer, "\"{}\"", escape_json_string(type_iris[0]))?;
                } else {
                    writer.write_all(b"[")?;
                    for (i, t) in type_iris.iter().enumerate() {
                        if i > 0 {
                            writer.write_all(b", ")?;
                        }
                        write!(writer, "\"{}\"", escape_json_string(t))?;
                    }
                    writer.write_all(b"]")?;
                }
            }
            // `@type` holds IRIs only: a list, or a type carrying an
            // `@annotation`, stays an `rdf:type` property.
            let rest: Vec<&serde_json::Value> =
                values.iter().filter(|v| bare_id(v).is_none()).collect();
            if !rest.is_empty() {
                write_jsonld_property(writer, pred, rest.into_iter())?;
            }
            continue;
        }

        write_jsonld_property(writer, pred, values.iter())?;
    }

    writer.write_all(b"}")
}

/// The IRI of a `{"@id": …}` value with nothing else in it.
fn bare_id(value: &serde_json::Value) -> Option<&str> {
    let obj = value.as_object().filter(|o| o.len() == 1)?;
    obj.get("@id")?.as_str()
}

/// Write `, "pred": value`: a single value unwrapped, several as an array.
fn write_jsonld_property<'v, W: Write>(
    writer: &mut W,
    pred: &str,
    values: impl ExactSizeIterator<Item = &'v serde_json::Value>,
) -> io::Result<()> {
    write!(writer, ", \"{}\": ", escape_json_string(pred))?;
    let single = values.len() == 1;
    if !single {
        writer.write_all(b"[")?;
    }
    for (i, v) in values.enumerate() {
        if i > 0 {
            writer.write_all(b", ")?;
        }
        let json_str = serde_json::to_string(v).unwrap_or_default();
        writer.write_all(json_str.as_bytes())?;
    }
    if !single {
        writer.write_all(b"]")?;
    }
    Ok(())
}

/// Convert a FlakeValue to a JSON-LD value representation.
fn flake_to_jsonld(
    value: &FlakeValue,
    store: &BinaryIndexStore,
    o_type: u16,
    prefixes: &PrefixMap,
) -> serde_json::Value {
    match value {
        FlakeValue::Ref(sid) => {
            let iri = store
                .sid_to_iri(sid)
                .unwrap_or_else(|| format!("_:unknown_{sid}"));
            let compact = compact_iri(&iri, prefixes);
            serde_json::json!({ "@id": compact })
        }

        FlakeValue::String(s) => {
            // Language-tagged string
            if let Some(lang) = store.resolve_lang_tag(o_type) {
                return crate::format::language_tagged(serde_json::json!(s), lang);
            }

            // Resolve datatype
            let dt_iri = resolve_datatype_iri(store, o_type);
            match dt_iri.as_deref() {
                None | Some(xsd::STRING) => {
                    // Plain string — no @type needed
                    serde_json::Value::String(s.clone())
                }
                Some(dt) => {
                    let compact_dt = compact_iri(dt, prefixes);
                    serde_json::json!({ "@value": s, "@type": compact_dt })
                }
            }
        }

        FlakeValue::Boolean(b) => {
            // Native JSON boolean
            serde_json::Value::Bool(*b)
        }

        FlakeValue::Long(n) => {
            let dt = resolve_datatype_iri(store, o_type).unwrap_or_else(|| xsd::LONG.to_string());
            let compact_dt = compact_iri(&dt, prefixes);
            serde_json::json!({ "@value": n, "@type": compact_dt })
        }

        FlakeValue::Double(f) => {
            let dt = resolve_datatype_iri(store, o_type).unwrap_or_else(|| xsd::DOUBLE.to_string());
            let compact_dt = compact_iri(&dt, prefixes);
            if f.is_finite() {
                serde_json::json!({ "@value": f, "@type": compact_dt })
            } else {
                // NaN/Infinity must be string-encoded
                let lexical = if f.is_nan() {
                    "NaN"
                } else if f.is_sign_positive() {
                    "INF"
                } else {
                    "-INF"
                };
                serde_json::json!({ "@value": lexical, "@type": compact_dt })
            }
        }

        FlakeValue::BigInt(n) => {
            let dt =
                resolve_datatype_iri(store, o_type).unwrap_or_else(|| xsd::INTEGER.to_string());
            let compact_dt = compact_iri(&dt, prefixes);
            // Try to fit in i64 for native JSON number
            let s = n.to_string();
            if let Ok(i) = s.parse::<i64>() {
                serde_json::json!({ "@value": i, "@type": compact_dt })
            } else {
                serde_json::json!({ "@value": s, "@type": compact_dt })
            }
        }

        FlakeValue::Decimal(d) => {
            let dt =
                resolve_datatype_iri(store, o_type).unwrap_or_else(|| xsd::DECIMAL.to_string());
            let compact_dt = compact_iri(&dt, prefixes);
            serde_json::json!({ "@value": d.to_plain_string(), "@type": compact_dt })
        }

        // Temporal types
        FlakeValue::DateTime(v) => {
            typed_value_display(v.as_ref(), store, o_type, xsd::DATE_TIME, prefixes)
        }
        FlakeValue::Date(v) => typed_value_display(v.as_ref(), store, o_type, xsd::DATE, prefixes),
        FlakeValue::Time(v) => typed_value_display(v.as_ref(), store, o_type, xsd::TIME, prefixes),
        FlakeValue::GYear(v) => {
            typed_value_display(v.as_ref(), store, o_type, xsd::G_YEAR, prefixes)
        }
        FlakeValue::GYearMonth(v) => {
            typed_value_display(v.as_ref(), store, o_type, xsd::G_YEAR_MONTH, prefixes)
        }
        FlakeValue::GMonth(v) => {
            typed_value_display(v.as_ref(), store, o_type, xsd::G_MONTH, prefixes)
        }
        FlakeValue::GDay(v) => typed_value_display(v.as_ref(), store, o_type, xsd::G_DAY, prefixes),
        FlakeValue::GMonthDay(v) => typed_value_display(
            v.as_ref(),
            store,
            o_type,
            "http://www.w3.org/2001/XMLSchema#gMonthDay",
            prefixes,
        ),
        FlakeValue::YearMonthDuration(v) => typed_value_display(
            v.as_ref(),
            store,
            o_type,
            "http://www.w3.org/2001/XMLSchema#yearMonthDuration",
            prefixes,
        ),
        FlakeValue::DayTimeDuration(v) => typed_value_display(
            v.as_ref(),
            store,
            o_type,
            "http://www.w3.org/2001/XMLSchema#dayTimeDuration",
            prefixes,
        ),
        FlakeValue::Duration(v) => typed_value_display(
            v.as_ref(),
            store,
            o_type,
            "http://www.w3.org/2001/XMLSchema#duration",
            prefixes,
        ),

        // Extension types
        FlakeValue::Json(s) => {
            let dt = resolve_datatype_iri(store, o_type)
                .unwrap_or_else(|| "http://www.w3.org/1999/02/22-rdf-syntax-ns#JSON".to_string());
            let compact_dt = compact_iri(&dt, prefixes);
            // Try to parse the JSON string into a native JSON value
            if let Ok(parsed) = serde_json::from_str::<serde_json::Value>(s) {
                serde_json::json!({ "@value": parsed, "@type": compact_dt })
            } else {
                serde_json::json!({ "@value": s, "@type": compact_dt })
            }
        }

        FlakeValue::Vector(v) => {
            let dt = resolve_datatype_iri(store, o_type)
                .unwrap_or_else(|| "https://ns.flur.ee/db#vector".to_string());
            let compact_dt = compact_iri(&dt, prefixes);
            serde_json::json!({ "@value": v, "@type": compact_dt })
        }

        FlakeValue::GeoPoint(bits) => {
            let dt = resolve_datatype_iri(store, o_type)
                .unwrap_or_else(|| "http://www.opengis.net/ont/geosparql#wktLiteral".to_string());
            let compact_dt = compact_iri(&dt, prefixes);
            serde_json::json!({ "@value": bits.to_string(), "@type": compact_dt })
        }

        FlakeValue::Null => serde_json::Value::Null,
        FlakeValue::TripleTerm(term) => match triple_term_jsonld(term, store, prefixes) {
            Some(node) => serde_json::json!({ "@id": node }),
            None => {
                let dt = resolve_datatype_iri(store, o_type)
                    .unwrap_or_else(|| format!("{}tripleTerm", fluree_vocab::fluree::DB));
                let compact_dt = compact_iri(&dt, prefixes);
                serde_json::json!({ "@value": value.to_string(), "@type": compact_dt })
            }
        },
    }
}

/// Helper: create a `{"@value": "display", "@type": "dt"}` JSON-LD value.
fn typed_value_display<T: std::fmt::Display>(
    value: &T,
    store: &BinaryIndexStore,
    o_type: u16,
    fallback_dt: &str,
    prefixes: &PrefixMap,
) -> serde_json::Value {
    let dt = resolve_datatype_iri(store, o_type).unwrap_or_else(|| fallback_dt.to_string());
    let compact_dt = compact_iri(&dt, prefixes);
    serde_json::json!({ "@value": value.to_string(), "@type": compact_dt })
}

/// Compact an IRI using the prefix map, falling back to the full IRI.
fn compact_iri(iri: &str, prefixes: &PrefixMap) -> String {
    // Blank nodes pass through
    if iri.starts_with("_:") {
        return iri.to_string();
    }
    prefixes.compact(iri).unwrap_or_else(|| iri.to_string())
}

/// Escape a string for use as a JSON string value (without outer quotes).
fn escape_json_string(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for ch in s.chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if c.is_control() => {
                let cp = c as u32;
                out.push_str(&format!("\\u{cp:04X}"));
            }
            c => out.push(c),
        }
    }
    out
}

/// Stream triples/quads from the SPOT index of one graph to `writer`.
///
/// Includes novelty overlay and respects `to_t` for time-travel export.
pub async fn export_graph_ntriples<W: Write>(
    store: &Arc<BinaryIndexStore>,
    config: &ExportConfig<'_>,
    writer: &mut W,
) -> io::Result<ExportStats> {
    // Full identity projection (incl. OI): when a novelty overlay is attached,
    // the cursor merges base rows against overlay ops on the full V3 identity
    // (s_id, p_id, o_type, o_key, o_i). A narrower projection makes the missing
    // columns read as defaults and corrupts the merge.
    let mut cursor = spot_cursor(store, config.g_id, ColumnProjection::all());
    let (ephemeral_preds, untranslated) = apply_time_travel(&mut cursor, config, store);
    let resolver = ExportResolver::new(store, config.dict_novelty, &ephemeral_preds);
    let ann = AnnotationContext::new(&resolver, config);
    let (untranslated, untranslated_reifiers) =
        resolve_untranslated(&resolver, ann.as_ref(), untranslated, config.g_id).await?;

    let mut stats = ExportStats::default();
    let graph_term = config.graph_iri.as_deref().map(|iri| {
        let mut buf = String::with_capacity(iri.len() + 2);
        buf.push('<');
        syntax::push_iri(&mut buf, iri);
        buf.push('>');
        buf
    });

    // Untranslated list items join their subject's lists; the other rows are
    // written after the stream.
    let mut lists = NtLists::new(config.g_id, graph_term.as_deref());
    let untranslated = lists.take_untranslated_items(store, untranslated, &mut stats)?;

    while let Some(batch) = cursor.next_batch()? {
        let reifiers = batch_annotations(&resolver, ann.as_ref(), &batch, config.g_id).await?;
        write_batch(
            &resolver,
            ann.as_ref(),
            &reifiers,
            &batch,
            config.g_id,
            &mut lists,
            &mut stats,
            writer,
        )?;
    }
    lists.finish(writer)?;

    // Emit overlay flakes that could not be encoded into V3 ops (e.g.
    // novelty-only language tags) directly from their decoded form.
    for flake in &untranslated {
        let reifiers = untranslated_reifiers_for(&untranslated_reifiers, flake);
        write_raw_flake_ntriples(
            &resolver,
            ann.as_ref(),
            reifiers,
            flake,
            graph_term.as_deref(),
            &mut stats,
            writer,
        )?;
    }

    Ok(stats)
}

// ---------------------------------------------------------------------------
// Batch → N-Triples / N-Quads
// ---------------------------------------------------------------------------

#[allow(clippy::too_many_arguments)]
fn write_batch<W: Write>(
    resolver: &ExportResolver,
    ann: Option<&AnnotationContext<'_>>,
    reifiers: &BatchAnnotations,
    batch: &ColumnBatch,
    g_id: GraphId,
    lists: &mut NtLists<'_>,
    stats: &mut ExportStats,
    writer: &mut W,
) -> io::Result<()> {
    let graph_term = lists.graph_term;
    for row in 0..batch.row_count {
        let s_id = batch.s_id.get(row);
        let p_id = batch.p_id.get_or(row, 0);
        let o_type = batch.o_type.get_or(row, 0);
        let o_key = batch.o_key.get(row);
        if let Some(ann) = ann {
            if ann.is_link_row(p_id, o_type) && reifiers.is_marker(row) {
                ann.probe.note_link_in_scope(resolver, s_id);
                continue;
            }
            if ann.is_reifies_row(p_id) {
                continue;
            }
        }

        // Resolve subject
        let s_iri = resolver.resolve_subject_iri(s_id)?;

        // Resolve predicate
        let p_iri = match resolver.resolve_predicate_iri(p_id) {
            Some(p) => p,
            None => {
                stats.rows_skipped += 1;
                continue;
            }
        };

        // Resolve object value
        let value = resolver.decode_value(o_type, o_key, p_id, g_id)?;
        if matches!(value, FlakeValue::Null) {
            stats.rows_skipped += 1;
            continue;
        }

        lists.enter(s_id, writer)?;
        if let Some(index) = row_list_index(batch, row) {
            let mut object = Vec::new();
            write_object(&mut object, &value, resolver.store, o_type)?;
            lists.push(&s_iri, &p_iri, index, object);
            stats.triples_written += 1;
            continue;
        }

        // Write subject
        write_iri_or_bnode(writer, &s_iri)?;
        writer.write_all(b" ")?;

        // Write predicate (always an IRI)
        writer.write_all(b"<")?;
        syntax::write_iri(writer, &p_iri)?;
        writer.write_all(b"> ")?;

        // Write object
        write_object(writer, &value, resolver.store, o_type)?;

        // Write optional graph term (N-Quads)
        if let Some(g) = graph_term {
            writer.write_all(b" ")?;
            writer.write_all(g.as_bytes())?;
        }

        writer.write_all(b" .\n")?;
        stats.triples_written += 1;

        // N-Triples has no annotation sugar, by design. The standards-correct
        // spelling is a triple term as the object of `rdf:reifies`, which
        // Fluree's Turtle and N-Quads readers both accept.
        if let Some(ann) = ann {
            for reifier in reifiers.reifiers(row) {
                let Some(r_iri) = resolver.store.sid_to_iri(reifier) else {
                    continue;
                };
                write_iri_or_bnode(writer, &r_iri)?;
                writer.write_all(b" <")?;
                syntax::write_iri(writer, fluree_vocab::rdf::REIFIES)?;
                writer.write_all(b"> <<( ")?;
                write_iri_or_bnode(writer, &s_iri)?;
                writer.write_all(b" <")?;
                syntax::write_iri(writer, &p_iri)?;
                writer.write_all(b"> ")?;
                write_object(writer, &value, resolver.store, o_type)?;
                writer.write_all(b" )>>")?;
                if let Some(g) = graph_term {
                    writer.write_all(b" ")?;
                    writer.write_all(g.as_bytes())?;
                }
                writer.write_all(b" .\n")?;
                ann.probe.note_reifier_named(reifier);
            }
        }
    }
    Ok(())
}

/// Stored lists for N-Triples and N-Quads, which have no `( … )`. Each is
/// written once its subject's rows are read, as the `rdf:first`/`rdf:rest`
/// spine a Turtle collection denotes.
struct NtLists<'a> {
    graph_term: Option<&'a str>,
    g_id: GraphId,
    /// The subject the scan is on, and its IRI once it has a list item.
    s_id: Option<u64>,
    s_iri: Option<String>,
    items: SubjectLists<Vec<u8>>,
    /// Untranslated list items, by subject IRI.
    untranslated: BTreeMap<String, SubjectLists<Vec<u8>>>,
    cells: u64,
}

impl<'a> NtLists<'a> {
    fn new(g_id: GraphId, graph_term: Option<&'a str>) -> Self {
        Self {
            graph_term,
            g_id,
            s_id: None,
            s_iri: None,
            items: SubjectLists::new(),
            untranslated: BTreeMap::new(),
            cells: 0,
        }
    }

    /// Hold the list items among `flakes` for their subjects, and return the
    /// rest.
    fn take_untranslated_items(
        &mut self,
        store: &BinaryIndexStore,
        flakes: Vec<Flake>,
        stats: &mut ExportStats,
    ) -> io::Result<Vec<Flake>> {
        let mut rest = Vec::with_capacity(flakes.len());
        for flake in flakes {
            let Some(index) = flake_list_index(&flake) else {
                rest.push(flake);
                continue;
            };
            let (Some(s_iri), Some(p_iri)) =
                (store.sid_to_iri(&flake.s), store.sid_to_iri(&flake.p))
            else {
                stats.rows_skipped += 1;
                continue;
            };
            let mut object = Vec::new();
            if !write_raw_object(&mut object, store, &flake, None)? {
                stats.rows_skipped += 1;
                continue;
            }
            self.untranslated
                .entry(s_iri)
                .or_insert_with(SubjectLists::new)
                .push(&p_iri, index, object);
            stats.triples_written += 1;
        }
        Ok(rest)
    }

    /// Note that the scan is on `s_id`, writing the previous subject's lists
    /// if it has moved on.
    fn enter<W: Write>(&mut self, s_id: u64, writer: &mut W) -> io::Result<()> {
        if self.s_id != Some(s_id) {
            self.flush(writer)?;
            self.s_id = Some(s_id);
        }
        Ok(())
    }

    fn push(&mut self, s_iri: &str, p_iri: &str, index: u64, object: Vec<u8>) {
        if self.s_iri.is_none() {
            self.s_iri = Some(s_iri.to_string());
        }
        self.items.push(p_iri, index, object);
    }

    /// Write the current subject's lists, with its untranslated items.
    fn flush<W: Write>(&mut self, writer: &mut W) -> io::Result<()> {
        let Some(s_iri) = self.s_iri.take() else {
            return Ok(());
        };
        if let Some(untranslated) = self.untranslated.remove(&s_iri) {
            self.items.absorb(untranslated);
        }
        for (p_iri, items) in self.items.take() {
            self.write_spine(writer, &s_iri, &p_iri, &items)?;
        }
        Ok(())
    }

    /// Write the last subject's lists, then those of the subjects only
    /// untranslated rows reached.
    fn finish<W: Write>(mut self, writer: &mut W) -> io::Result<()> {
        self.flush(writer)?;
        for (s_iri, mut lists) in std::mem::take(&mut self.untranslated) {
            for (p_iri, items) in lists.take() {
                self.write_spine(writer, &s_iri, &p_iri, &items)?;
            }
        }
        Ok(())
    }

    /// `s <p> _:c0`, then `_:cK rdf:first item` and `_:cK rdf:rest` the next
    /// cell, the last one's `rdf:rest` being `rdf:nil`. A list among the
    /// items is a spine of its own, its head the cell's `rdf:first`.
    fn write_spine<W: Write>(
        &mut self,
        writer: &mut W,
        s_iri: &str,
        p_iri: &str,
        items: &[Item<Vec<u8>>],
    ) -> io::Result<()> {
        let head = self.mint();
        write_ntriples_triple(writer, s_iri, p_iri, head.as_bytes())?;
        end_statement(writer, self.graph_term)?;
        self.write_cells(writer, head, items)
    }

    fn write_cells<W: Write>(
        &mut self,
        writer: &mut W,
        mut cell: String,
        items: &[Item<Vec<u8>>],
    ) -> io::Result<()> {
        for (k, item) in items.iter().enumerate() {
            match item {
                Item::Value(object) => {
                    write_ntriples_triple(writer, &cell, fluree_vocab::rdf::FIRST, object)?;
                    end_statement(writer, self.graph_term)?;
                }
                Item::List(inner) => {
                    let head = self.mint();
                    write_ntriples_triple(
                        writer,
                        &cell,
                        fluree_vocab::rdf::FIRST,
                        head.as_bytes(),
                    )?;
                    end_statement(writer, self.graph_term)?;
                    self.write_cells(writer, head, inner)?;
                }
            }
            let rest = if k + 1 == items.len() {
                format!("<{}>", fluree_vocab::rdf::NIL)
            } else {
                self.mint()
            };
            write_ntriples_triple(writer, &cell, fluree_vocab::rdf::REST, rest.as_bytes())?;
            end_statement(writer, self.graph_term)?;
            cell = rest;
        }
        Ok(())
    }

    /// A fresh spine cell, `_:l<graph id>-<n>`. A stored blank node is
    /// written with the `fdb-…` label it was minted under or escaped as
    /// `x…`, so no cell shares a label with one; the graph id keeps the
    /// graphs of an N-Quads dataset, each written by its own call, from
    /// sharing cells.
    fn mint(&mut self) -> String {
        let cell = format!("_:l{}-{}", self.g_id, self.cells);
        self.cells += 1;
        cell
    }
}

/// `s <p> o`, with `o` already written as a term.
fn write_ntriples_triple<W: Write>(
    w: &mut W,
    s_iri: &str,
    p_iri: &str,
    object: &[u8],
) -> io::Result<()> {
    write_iri_or_bnode(w, s_iri)?;
    w.write_all(b" <")?;
    syntax::write_iri(w, p_iri)?;
    w.write_all(b"> ")?;
    w.write_all(object)
}

/// End an N-Triples statement, or an N-Quads one in `graph_term`.
fn end_statement<W: Write>(w: &mut W, graph_term: Option<&str>) -> io::Result<()> {
    if let Some(g) = graph_term {
        w.write_all(b" ")?;
        w.write_all(g.as_bytes())?;
    }
    w.write_all(b" .\n")
}

// ---------------------------------------------------------------------------
// Term formatting
// ---------------------------------------------------------------------------

/// Write a subject term: `<iri>` or `_:bnode` (see
/// [`write_turtle_iri_or_bnode`] for blank-node labels).
fn write_iri_or_bnode<W: Write>(w: &mut W, iri: &str) -> io::Result<()> {
    write_bnode_or(w, iri, |w| syntax::write_iri_ref(w, iri))
}

/// Write an object value as an N-Triples term.
/// `@tag` after a literal. A tag has no escape form, so an invalid one would
/// end the literal and read back as more triples: refuse it instead.
fn write_lang_tag<W: Write>(w: &mut W, lang: &str) -> io::Result<()> {
    if !syntax::is_lang_tag(lang) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("language tag {lang:?} cannot be written as Turtle or N-Triples"),
        ));
    }
    w.write_all(b"\"@")?;
    w.write_all(lang.as_bytes())
}

fn write_object<W: Write>(
    w: &mut W,
    value: &FlakeValue,
    store: &BinaryIndexStore,
    o_type: u16,
) -> io::Result<()> {
    let dt = resolve_datatype_iri(store, o_type);
    write_value(
        w,
        value,
        store,
        store.resolve_lang_tag(o_type),
        dt.as_deref(),
    )
}

/// Write an object value as an N-Triples term, given its language tag and
/// datatype IRI.
fn write_value<W: Write>(
    w: &mut W,
    value: &FlakeValue,
    store: &BinaryIndexStore,
    lang: Option<&str>,
    dt: Option<&str>,
) -> io::Result<()> {
    match value {
        FlakeValue::Ref(sid) => {
            let iri = store
                .sid_to_iri(sid)
                .unwrap_or_else(|| format!("_:unknown_{sid}"));
            write_iri_or_bnode(w, &iri)
        }

        FlakeValue::String(s) => {
            // Check for language tag first (takes precedence over datatype)
            if let Some(lang) = lang {
                w.write_all(b"\"")?;
                syntax::write_string(w, s)?;
                write_lang_tag(w, lang)?;
                return Ok(());
            }

            // Resolve datatype; omit ^^<xsd:string> (implicit)
            w.write_all(b"\"")?;
            syntax::write_string(w, s)?;
            w.write_all(b"\"")?;
            if let Some(dt) = dt {
                if dt != xsd::STRING {
                    w.write_all(b"^^<")?;
                    syntax::write_iri(w, dt)?;
                    w.write_all(b">")?;
                }
            }
            Ok(())
        }

        FlakeValue::Boolean(b) => {
            write_typed_literal(w, if *b { "true" } else { "false" }, xsd::BOOLEAN)
        }
        FlakeValue::Long(n) => write_typed_literal(
            w,
            &n.to_string(),
            &dt.map(str::to_string)
                .unwrap_or_else(|| xsd::LONG.to_string()),
        ),
        FlakeValue::Double(f) => write_typed_literal(
            // W3C canonical xsd:double form (1.0E6; NaN/INF/-INF preserved). Resolve
            // the DECLARED datatype like the Long/BigInt/Decimal arms below rather
            // than hardcoding xsd:double: a value stored as Double but declared under
            // another datatype (e.g. xsd:float) must render its declared type, not be
            // silently re-typed (CRITICAL-3 #1529 review).
            w,
            &canonical_xsd_double(*f),
            &dt.map(str::to_string)
                .unwrap_or_else(|| xsd::DOUBLE.to_string()),
        ),
        FlakeValue::BigInt(n) => write_typed_literal(
            w,
            &n.to_string(),
            &dt.map(str::to_string)
                .unwrap_or_else(|| xsd::INTEGER.to_string()),
        ),
        FlakeValue::Decimal(d) => write_typed_literal(
            w,
            &d.to_plain_string(),
            &dt.map(str::to_string)
                .unwrap_or_else(|| "http://www.w3.org/2001/XMLSchema#decimal".to_string()),
        ),

        // Temporal types — use Display for canonical lexical form
        FlakeValue::DateTime(v) => write_typed_literal_display(
            w,
            v.as_ref(),
            dt,
            "http://www.w3.org/2001/XMLSchema#dateTime",
        ),
        FlakeValue::Date(v) => {
            write_typed_literal_display(w, v.as_ref(), dt, "http://www.w3.org/2001/XMLSchema#date")
        }
        FlakeValue::Time(v) => {
            write_typed_literal_display(w, v.as_ref(), dt, "http://www.w3.org/2001/XMLSchema#time")
        }
        FlakeValue::GYear(v) => {
            write_typed_literal_display(w, v.as_ref(), dt, "http://www.w3.org/2001/XMLSchema#gYear")
        }
        FlakeValue::GYearMonth(v) => write_typed_literal_display(
            w,
            v.as_ref(),
            dt,
            "http://www.w3.org/2001/XMLSchema#gYearMonth",
        ),
        FlakeValue::GMonth(v) => write_typed_literal_display(
            w,
            v.as_ref(),
            dt,
            "http://www.w3.org/2001/XMLSchema#gMonth",
        ),
        FlakeValue::GDay(v) => {
            write_typed_literal_display(w, v.as_ref(), dt, "http://www.w3.org/2001/XMLSchema#gDay")
        }
        FlakeValue::GMonthDay(v) => write_typed_literal_display(
            w,
            v.as_ref(),
            dt,
            "http://www.w3.org/2001/XMLSchema#gMonthDay",
        ),
        FlakeValue::YearMonthDuration(v) => write_typed_literal_display(
            w,
            v.as_ref(),
            dt,
            "http://www.w3.org/2001/XMLSchema#yearMonthDuration",
        ),
        FlakeValue::DayTimeDuration(v) => write_typed_literal_display(
            w,
            v.as_ref(),
            dt,
            "http://www.w3.org/2001/XMLSchema#dayTimeDuration",
        ),
        FlakeValue::Duration(v) => write_typed_literal_display(
            w,
            v.as_ref(),
            dt,
            "http://www.w3.org/2001/XMLSchema#duration",
        ),

        // Extension types
        FlakeValue::Json(s) => {
            let dt = dt
                .map(str::to_string)
                .unwrap_or_else(|| "http://www.w3.org/1999/02/22-rdf-syntax-ns#JSON".to_string());
            w.write_all(b"\"")?;
            syntax::write_string(w, s)?;
            w.write_all(b"\"^^<")?;
            syntax::write_iri(w, &dt)?;
            w.write_all(b">")
        }
        FlakeValue::Vector(v) => {
            let dt = dt
                .map(str::to_string)
                .unwrap_or_else(|| "https://ns.flur.ee/db#vector".to_string());
            // Serialize as JSON array string
            let json = serde_json::to_string(v).unwrap_or_else(|_| "[]".to_string());
            w.write_all(b"\"")?;
            syntax::write_string(w, &json)?;
            w.write_all(b"\"^^<")?;
            syntax::write_iri(w, &dt)?;
            w.write_all(b">")
        }
        FlakeValue::GeoPoint(bits) => {
            let dt = dt
                .map(str::to_string)
                .unwrap_or_else(|| "http://www.opengis.net/ont/geosparql#wktLiteral".to_string());
            let wkt = bits.to_string(); // "POINT(lng lat)"
            w.write_all(b"\"")?;
            syntax::write_string(w, &wkt)?;
            w.write_all(b"\"^^<")?;
            syntax::write_iri(w, &dt)?;
            w.write_all(b">")
        }

        FlakeValue::Null => Ok(()), // should have been filtered above
        FlakeValue::TripleTerm(term) => {
            let iri = |sid: &Sid| {
                store
                    .sid_to_iri(sid)
                    .unwrap_or_else(|| format!("_:unknown_{sid}"))
            };
            w.write_all(b"<<( ")?;
            write_iri_or_bnode(w, &iri(&term.s))?;
            w.write_all(b" ")?;
            write_iri_or_bnode(w, &iri(&term.p))?;
            w.write_all(b" ")?;
            let dt = store.sid_to_iri(&term.dt);
            write_value(w, &term.o, store, term.lang.as_deref(), dt.as_deref())?;
            w.write_all(b" )>>")
        }
    }
}

// ---------------------------------------------------------------------------
// Raw (untranslated) overlay flake emission
// ---------------------------------------------------------------------------
//
// Overlay flakes that could not be encoded into V3 ops (novelty-only language
// tags, vector/bigint/decimal values, novelty-only custom datatypes) carry
// their fully-decoded `(s, p, o, dt, m)`. These writers emit them directly,
// deriving the language tag from `flake.m` and the datatype IRI from
// `flake.dt`, instead of from an `o_type` the cursor never produced.

/// Resolve a raw flake's object term lexical form + datatype/lang, writing it
/// in N-Triples literal syntax. `prefixes` enables Turtle prefixed-name
/// compression for IRI refs (N-Triples passes `None`). Returns `false` if the
/// value variant is not representable (the caller counts it as skipped).
fn write_raw_object<W: Write>(
    w: &mut W,
    store: &BinaryIndexStore,
    flake: &Flake,
    prefixes: Option<&PrefixMap>,
) -> io::Result<bool> {
    let lang = flake.m.as_ref().and_then(|m| m.lang.as_deref());
    let dt_iri = || store.sid_to_iri(&flake.dt);
    match &flake.o {
        FlakeValue::Ref(sid) => {
            let iri = store
                .sid_to_iri(sid)
                .unwrap_or_else(|| format!("_:unknown_{sid}"));
            match prefixes {
                Some(p) => write_turtle_iri_or_bnode(w, &iri, p)?,
                None => write_iri_or_bnode(w, &iri)?,
            }
            Ok(true)
        }
        FlakeValue::String(s) => {
            if let Some(lang) = lang {
                w.write_all(b"\"")?;
                syntax::write_string(w, s)?;
                write_lang_tag(w, lang)?;
            } else {
                w.write_all(b"\"")?;
                syntax::write_string(w, s)?;
                w.write_all(b"\"")?;
                if let Some(dt) = dt_iri() {
                    if dt != xsd::STRING {
                        w.write_all(b"^^<")?;
                        syntax::write_iri(w, &dt)?;
                        w.write_all(b">")?;
                    }
                }
            }
            Ok(true)
        }
        FlakeValue::Json(s) => {
            let dt = dt_iri()
                .unwrap_or_else(|| "http://www.w3.org/1999/02/22-rdf-syntax-ns#JSON".to_string());
            write_typed_literal(w, s, &dt)?;
            Ok(true)
        }
        FlakeValue::Boolean(b) => {
            write_typed_literal(w, if *b { "true" } else { "false" }, xsd::BOOLEAN)?;
            Ok(true)
        }
        FlakeValue::Long(n) => {
            write_typed_literal(
                w,
                &n.to_string(),
                &dt_iri().unwrap_or_else(|| xsd::LONG.to_string()),
            )?;
            Ok(true)
        }
        FlakeValue::BigInt(n) => {
            write_typed_literal(
                w,
                &n.to_string(),
                &dt_iri().unwrap_or_else(|| xsd::INTEGER.to_string()),
            )?;
            Ok(true)
        }
        FlakeValue::Decimal(d) => {
            write_typed_literal(
                w,
                &d.to_plain_string(),
                &dt_iri().unwrap_or_else(|| "http://www.w3.org/2001/XMLSchema#decimal".to_string()),
            )?;
            Ok(true)
        }
        FlakeValue::Double(f) => {
            // W3C canonical xsd:double form (1.0E6; NaN/INF/-INF preserved)
            write_typed_literal(w, &canonical_xsd_double(*f), xsd::DOUBLE)?;
            Ok(true)
        }
        FlakeValue::Vector(v) => {
            let dt = dt_iri().unwrap_or_else(|| "https://ns.flur.ee/db#vector".to_string());
            let json = serde_json::to_string(v).unwrap_or_else(|_| "[]".to_string());
            write_typed_literal(w, &json, &dt)?;
            Ok(true)
        }
        FlakeValue::TripleTerm(_) => {
            write_value(w, &flake.o, store, None, None)?;
            Ok(true)
        }
        // Temporal and other types always encode into V3 ops, so they should
        // never reach the untranslated set. Decline rather than emit a
        // potentially non-canonical lexical form.
        _ => Ok(false),
    }
}

/// Emit a single untranslated overlay flake as an N-Triples / N-Quads statement.
fn write_raw_flake_ntriples<W: Write>(
    resolver: &ExportResolver,
    ann: Option<&AnnotationContext<'_>>,
    reifiers: &[Sid],
    flake: &Flake,
    graph_term: Option<&str>,
    stats: &mut ExportStats,
    writer: &mut W,
) -> io::Result<()> {
    let (Some(s_iri), Some(p_iri)) = (
        resolver.store.sid_to_iri(&flake.s),
        resolver.store.sid_to_iri(&flake.p),
    ) else {
        stats.rows_skipped += 1;
        return Ok(());
    };

    let mut body: Vec<u8> = Vec::new();
    write_iri_or_bnode(&mut body, &s_iri)?;
    body.write_all(b" <")?;
    syntax::write_iri(&mut body, &p_iri)?;
    body.write_all(b"> ")?;
    if !write_raw_object(&mut body, resolver.store, flake, None)? {
        stats.rows_skipped += 1;
        return Ok(());
    }
    writer.write_all(&body)?;
    if let Some(g) = graph_term {
        writer.write_all(b" ")?;
        writer.write_all(g.as_bytes())?;
    }
    writer.write_all(b" .\n")?;
    stats.triples_written += 1;

    // Same spelling the translated path uses: a triple term as the object of
    // `rdf:reifies`. `body` already holds `s <p> o`, which is exactly the
    // term, so it is reused rather than re-serialised.
    if let Some(ann) = ann {
        for reifier in reifiers {
            let Some(r_iri) = resolver.store.sid_to_iri(reifier) else {
                continue;
            };
            write_iri_or_bnode(writer, &r_iri)?;
            writer.write_all(b" <")?;
            syntax::write_iri(writer, fluree_vocab::rdf::REIFIES)?;
            writer.write_all(b"> <<( ")?;
            writer.write_all(&body)?;
            writer.write_all(b" )>>")?;
            if let Some(g) = graph_term {
                writer.write_all(b" ")?;
                writer.write_all(g.as_bytes())?;
            }
            writer.write_all(b" .\n")?;
            ann.probe.note_reifier_named(reifier);
        }
    }
    Ok(())
}

/// Overlay rows that missed V3 translation, indexed by the subject they belong
/// to.
///
/// `apply_time_travel` hands the cursor the overlay ops it could encode and
/// returns the rest; those bypass the cursor's sorted merge entirely, as
/// `surviving_untranslated`'s own contract says. Emitting them after the stream
/// stranded each one outside the subject block it belongs to, so a subject
/// could open twice in the same file.
///
/// That was always reachable — any commit after the last index build can
/// produce an untranslated row — but #1574 made it the normal case rather than
/// the edge one: a never-indexed ledger has no persisted dictionary to encode
/// against, so most of the ledger misses translation. Export's output *shape*
/// would then depend on whether the ledger happened to be indexed, which is
/// the one property a faithful-round-trip change cannot afford to add.
///
/// Keying by subject lets each writer fold a subject's untranslated rows into
/// that subject's block as it closes, and emit whatever the base stream never
/// reached as its own blocks afterwards. Memory is unchanged: these flakes were
/// already held for the whole export as a `Vec`.
struct UntranslatedBySubject {
    by_subject: BTreeMap<String, Vec<Flake>>,
    /// Rows whose subject IRI does not resolve. They cannot be grouped, and
    /// the per-row writers already count them as skipped; kept separate so
    /// that stays the writers' decision rather than being silently dropped
    /// here.
    unresolved: Vec<Flake>,
}

impl UntranslatedBySubject {
    fn new(store: &BinaryIndexStore, flakes: Vec<Flake>) -> Self {
        let mut by_subject: BTreeMap<String, Vec<Flake>> = BTreeMap::new();
        let mut unresolved = Vec::new();
        for flake in flakes {
            match store.sid_to_iri(&flake.s) {
                Some(s_iri) => by_subject.entry(s_iri).or_default().push(flake),
                None => unresolved.push(flake),
            }
        }
        Self {
            by_subject,
            unresolved,
        }
    }

    /// Rows for `s_iri`, removed so the closing pass cannot emit them twice.
    fn take(&mut self, s_iri: &str) -> Option<Vec<Flake>> {
        self.by_subject.remove(s_iri)
    }

    /// Subjects the base stream never reached, in IRI order for determinism.
    fn into_remaining(self) -> (Vec<(String, Vec<Flake>)>, Vec<Flake>) {
        (self.by_subject.into_iter().collect(), self.unresolved)
    }
}

/// Write one untranslated row's `predicate object` pair into `out`.
///
/// Returns `false` when the value variant is not representable, which is the
/// caller's cue to count a skipped row and emit nothing.
fn write_raw_po_turtle(
    resolver: &ExportResolver,
    ann: Option<&AnnotationContext<'_>>,
    reifiers: &[Sid],
    flake: &Flake,
    prefixes: &PrefixMap,
    out: &mut Vec<u8>,
) -> io::Result<bool> {
    let Some(p_iri) = resolver.store.sid_to_iri(&flake.p) else {
        return Ok(false);
    };
    write_turtle_predicate(out, &p_iri, prefixes)?;
    out.write_all(b" ")?;
    if !write_raw_object(out, resolver.store, flake, Some(prefixes))? {
        return Ok(false);
    }
    // Same `~ <r>` marker the translated path writes, for a row that reached
    // the output without ever passing through it.
    if let Some(ann) = ann {
        for reifier in reifiers {
            let Some(iri) = resolver.store.sid_to_iri(reifier) else {
                continue;
            };
            out.write_all(b" ~ ")?;
            write_turtle_iri_or_bnode(out, &iri, prefixes)?;
            ann.probe.note_reifier_named(reifier);
        }
    }
    Ok(true)
}

/// Add a subject's untranslated rows to its open Turtle block.
#[allow(clippy::too_many_arguments)]
fn write_untranslated_turtle_rows<W: Write>(
    resolver: &ExportResolver,
    ann: Option<&AnnotationContext<'_>>,
    reifier_map: &HashMap<EdgeKey, Vec<Sid>>,
    block: &mut TurtleBlock,
    flakes: &[Flake],
    prefixes: &PrefixMap,
    stats: &mut ExportStats,
    writer: &mut W,
) -> io::Result<()> {
    for flake in flakes {
        if let Some(index) = flake_list_index(flake) {
            let mut object: Vec<u8> = Vec::new();
            let Some(p_iri) = resolver.store.sid_to_iri(&flake.p) else {
                stats.rows_skipped += 1;
                continue;
            };
            if !write_raw_object(&mut object, resolver.store, flake, Some(prefixes))? {
                stats.rows_skipped += 1;
                continue;
            }
            block.lists.push(&p_iri, index, object);
        } else {
            let mut body: Vec<u8> = Vec::new();
            let reifiers = untranslated_reifiers_for(reifier_map, flake);
            if !write_raw_po_turtle(resolver, ann, reifiers, flake, prefixes, &mut body)? {
                stats.rows_skipped += 1;
                continue;
            }
            block.next_pair(writer)?;
            writer.write_all(&body)?;
        }
        stats.triples_written += 1;
    }
    Ok(())
}

/// Emit a whole subject block for untranslated rows the base stream never
/// reached.
#[allow(clippy::too_many_arguments)]
fn write_untranslated_turtle_block<W: Write>(
    resolver: &ExportResolver,
    ann: Option<&AnnotationContext<'_>>,
    reifier_map: &HashMap<EdgeKey, Vec<Sid>>,
    s_iri: &str,
    flakes: &[Flake],
    prefixes: &PrefixMap,
    stats: &mut ExportStats,
    writer: &mut W,
) -> io::Result<()> {
    // Render the block first: a subject whose every row is unrepresentable
    // must not leave a dangling subject term behind.
    let mut out: Vec<u8> = Vec::new();
    let mut block = TurtleBlock::open(&mut out, s_iri.to_string(), prefixes)?;
    write_untranslated_turtle_rows(
        resolver,
        ann,
        reifier_map,
        &mut block,
        flakes,
        prefixes,
        stats,
        &mut out,
    )?;
    if block.is_empty() {
        return Ok(());
    }
    block.close(&mut out, prefixes)?;
    writer.write_all(&out)
}

/// Emit a single untranslated overlay flake as a standalone Turtle statement.
fn write_raw_flake_turtle<W: Write>(
    resolver: &ExportResolver,
    flake: &Flake,
    prefixes: &PrefixMap,
    stats: &mut ExportStats,
    writer: &mut W,
) -> io::Result<()> {
    let (Some(s_iri), Some(p_iri)) = (
        resolver.store.sid_to_iri(&flake.s),
        resolver.store.sid_to_iri(&flake.p),
    ) else {
        stats.rows_skipped += 1;
        return Ok(());
    };

    let mut body: Vec<u8> = Vec::new();
    write_turtle_iri_or_bnode(&mut body, &s_iri, prefixes)?;
    body.write_all(b" ")?;
    write_turtle_predicate(&mut body, &p_iri, prefixes)?;
    body.write_all(b" ")?;
    if !write_raw_object(&mut body, resolver.store, flake, Some(prefixes))? {
        stats.rows_skipped += 1;
        return Ok(());
    }
    writer.write_all(&body)?;
    writer.write_all(b" .\n")?;
    stats.triples_written += 1;
    Ok(())
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

/// Resolve the datatype IRI for an `o_type` code.
fn resolve_datatype_iri(store: &BinaryIndexStore, o_type: u16) -> Option<String> {
    store
        .resolve_datatype_sid(o_type)
        .and_then(|sid| store.sid_to_iri(&sid))
}

/// Write `"lexical"^^<datatype_iri>`.
fn write_typed_literal<W: Write>(w: &mut W, lexical: &str, datatype_iri: &str) -> io::Result<()> {
    w.write_all(b"\"")?;
    syntax::write_string(w, lexical)?;
    w.write_all(b"\"^^<")?;
    syntax::write_iri(w, datatype_iri)?;
    w.write_all(b">")
}

/// Write a typed literal using the Display impl for the lexical form.
fn write_typed_literal_display<W: Write, T: std::fmt::Display>(
    w: &mut W,
    value: &T,
    dt: Option<&str>,
    fallback_dt: &str,
) -> io::Result<()> {
    write_typed_literal(w, &value.to_string(), dt.unwrap_or(fallback_dt))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A retraction and an assertion of one untranslated fact at one `t`
    /// leave the fact, in either order; a later retraction removes it.
    #[test]
    fn surviving_untranslated_holds_a_same_t_pairs_assertion() {
        let f = |t: i64, op: bool| {
            Flake::new(
                fluree_db_core::Sid::new(100, "s"),
                fluree_db_core::Sid::new(100, "p"),
                fluree_db_core::FlakeValue::String("v".to_string()),
                fluree_db_core::Sid::new(fluree_vocab::namespaces::XSD, "string"),
                t,
                op,
                None,
            )
        };
        for ops in [[false, true], [true, false]] {
            let out = surviving_untranslated(ops.iter().map(|&op| f(5, op)).collect());
            assert_eq!(out.len(), 1, "{ops:?}");
            assert!(out[0].op);
        }
        assert!(surviving_untranslated(vec![f(5, false), f(5, true), f(6, false)]).is_empty());
    }

    #[test]
    fn test_write_iri_or_bnode() {
        let mut buf = Vec::new();
        write_iri_or_bnode(&mut buf, "http://example.org/alice").unwrap();
        assert_eq!(
            String::from_utf8(buf).unwrap(),
            "<http://example.org/alice>"
        );

        let mut buf = Vec::new();
        write_iri_or_bnode(&mut buf, "_:b123").unwrap();
        assert_eq!(String::from_utf8(buf).unwrap(), "_:b123");
    }

    /// A stored label the Turtle grammar rejects is escaped, in N-Triples and
    /// Turtle alike; a valid one, the `-` mints included, is written as is.
    #[test]
    fn blank_labels_the_grammar_rejects_are_escaped() {
        let pm = PrefixMap::from_context(&serde_json::json!({}));
        for (stored, written) in [
            ("_:fdb-1a-0--bnpl0", "_:fdb-1a-0--bnpl0"),
            ("_:fdb-1a-0-#bnpl0", "_:x6664622d31612d302d23626e706c30"),
            ("_:fdb-1a-0-[]0", "_:x6664622d31612d302d5b5d30"),
            ("_:fdb-lubm:main-1", "_:x6664622d6c75626d3a6d61696e2d31"),
        ] {
            let mut nt = Vec::new();
            write_iri_or_bnode(&mut nt, stored).unwrap();
            assert_eq!(String::from_utf8(nt).unwrap(), written, "{stored}");
            let mut ttl = Vec::new();
            write_turtle_iri_or_bnode(&mut ttl, stored, &pm).unwrap();
            assert_eq!(String::from_utf8(ttl).unwrap(), written, "{stored}");
        }
    }

    #[test]
    fn test_compact_iri() {
        let ctx = serde_json::json!({"ex": "http://example.org/"});
        let pm = PrefixMap::from_context(&ctx);
        assert_eq!(compact_iri("http://example.org/alice", &pm), "ex:alice");
        assert_eq!(
            compact_iri("http://other.org/bob", &pm),
            "http://other.org/bob"
        );
        // Blank nodes pass through
        assert_eq!(compact_iri("_:b42", &pm), "_:b42");
    }

    #[test]
    fn test_escape_json_string() {
        assert_eq!(escape_json_string("hello"), "hello");
        assert_eq!(escape_json_string("a\"b"), "a\\\"b");
        assert_eq!(escape_json_string("a\\b"), "a\\\\b");
        assert_eq!(escape_json_string("a\nb\tc"), "a\\nb\\tc");
    }

    #[test]
    fn test_write_jsonld_header_footer() {
        let ctx = serde_json::json!({"ex": "http://example.org/"});
        let pm = PrefixMap::from_context(&ctx);

        let mut buf = Vec::new();
        write_jsonld_header(&pm, &mut buf).unwrap();
        write_jsonld_footer(&mut buf).unwrap();
        let output = String::from_utf8(buf).unwrap();

        assert!(output.contains("\"@context\""));
        assert!(output.contains("\"ex\": \"http://example.org/\""));
        assert!(output.contains("\"@graph\": ["));
        assert!(output.ends_with("  ]\n}\n"));
    }

    #[test]
    fn test_write_jsonld_node_single_value() {
        let ctx = serde_json::json!({"ex": "http://example.org/"});
        let pm = PrefixMap::from_context(&ctx);

        let mut buf = Vec::new();
        let props = vec![("ex:name".to_string(), vec![serde_json::json!("Alice")])];
        write_jsonld_node(&mut buf, "http://example.org/alice", &props, &pm, true).unwrap();
        let output = String::from_utf8(buf).unwrap();

        assert!(output.contains("\"@id\": \"ex:alice\""));
        // Single value should NOT be wrapped in array
        assert!(output.contains("\"ex:name\": \"Alice\""));
        assert!(!output.contains("[\"Alice\"]"));
    }

    #[test]
    fn test_write_jsonld_node_multi_value() {
        let ctx = serde_json::json!({"ex": "http://example.org/"});
        let pm = PrefixMap::from_context(&ctx);

        let mut buf = Vec::new();
        let props = vec![(
            "ex:tag".to_string(),
            vec![serde_json::json!("a"), serde_json::json!("b")],
        )];
        write_jsonld_node(&mut buf, "http://example.org/thing", &props, &pm, true).unwrap();
        let output = String::from_utf8(buf).unwrap();

        // Multi-value SHOULD be wrapped in array
        assert!(output.contains("\"ex:tag\": [\"a\", \"b\"]"));
    }

    #[test]
    fn test_write_jsonld_node_rdf_type() {
        let ctx = serde_json::json!({"ex": "http://example.org/"});
        let pm = PrefixMap::from_context(&ctx);

        let rdf_type = compact_iri("http://www.w3.org/1999/02/22-rdf-syntax-ns#type", &pm);
        let mut buf = Vec::new();
        let props = vec![(rdf_type, vec![serde_json::json!({"@id": "ex:Person"})])];
        write_jsonld_node(&mut buf, "http://example.org/alice", &props, &pm, true).unwrap();
        let output = String::from_utf8(buf).unwrap();

        // rdf:type should become @type with unwrapped single value
        assert!(output.contains("\"@type\": \"ex:Person\""));
        assert!(!output.contains("rdf:type"));
    }
}
