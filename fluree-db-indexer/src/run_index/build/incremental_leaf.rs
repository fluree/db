//! Incremental leaf update for V3 index format (FLI3).
//!
//! Given an existing V3 leaf blob + sorted novelty records, produces one or more
//! new V3 leaf blobs with the novelty merged in.
//!
//! ## Strategy
//!
//! 1. Decode the FLI3 header and leaflet directory.
//! 2. Slice novelty to leaflets using half-open boundary intervals.
//! 3. Untouched leaflets: passthrough (raw `EncodedLeaflet` + payload bytes).
//! 4. Touched leaflets: decode columns → `merge_novelty` → re-encode via
//!    `encode_leaflet` (one encode per segmentation-safe chunk).
//! 5. Small leaflets are folded into a neighbour of their segment
//!    ([`fold_small_leaflets`]).
//! 6. Assemble all leaflets into new leaf blob(s) via `build_leaf_blob`.
//!
//! Empty-after-retract leaflets with remaining history are valid in V3 (unlike V5).
//! Their `row_count=0` but `history_offset/len/min_t/max_t` are preserved so
//! time-travel replay can discover them.

use fluree_db_binary_index::format::run_record::LIST_INDEX_NONE;
use std::io;

use fluree_db_binary_index::format::history_sidecar::{
    decode_history_segment, HistEntryV2, HistSidecarBuilder, HistorySegmentRef,
};
use fluree_db_binary_index::format::leaf::{
    build_leaf_blob_raw_keys, compute_cid_leaf, compute_cid_sidecar, decode_leaf_dir_v3_with_base,
    decode_leaf_header_v3, DecodedLeafDirV3, LeafInfo, LeafletDirEntryV3, LiveEdges,
};
use fluree_db_binary_index::format::leaflet::encode_leaflet;
use fluree_db_binary_index::format::run_record::RunSortOrder;
use fluree_db_binary_index::format::run_record_v2::{
    cmp_v2_for_order, write_ordered_key_v2, RunRecordV2, ORDERED_KEY_V2_SIZE,
};
use fluree_db_binary_index::read::column_loader::load_leaflet_columns;
use fluree_db_binary_index::read::column_types::{ColumnBatch, ColumnProjection};

use super::novelty_merge::{column_batch_to_records, merge_novelty, MergeInput, MergeOutput};

// ============================================================================
// Configuration and output types
// ============================================================================

/// What a pooled-tree leaf update does besides merging novelty.
#[derive(Clone, Copy, Default)]
pub struct PoolMerge<'a> {
    /// Graphs leaving the pool, sorted: their rows and history are dropped
    /// from every leaflet the update touches. Novelty carries an
    /// [`OP_PURGE`](super::novelty_merge::OP_PURGE) marker per identity they
    /// hold, so every leaflet holding them is touched.
    pub purge: &'a [fluree_db_core::GraphId],
    /// Report each graph's change in rows and history entries.
    pub tally: bool,
}

/// One graph's change in rows and history entries across an update.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct GraphDelta {
    pub rows: i64,
    pub history: i64,
}

/// Per-graph deltas, keyed by graph.
pub type GraphDeltas = std::collections::BTreeMap<fluree_db_core::GraphId, GraphDelta>;

/// Configuration for a single leaf update.
pub struct LeafUpdateInput<'a> {
    /// Raw FLI3 leaf bytes.
    pub leaf_bytes: &'a [u8],
    /// Sorted novelty records for this leaf's key range (by `order`).
    pub novelty: &'a [RunRecordV2],
    /// Parallel ops array (same length as `novelty`): 1=assert, 0=retract.
    pub novelty_ops: &'a [u8],
    /// Superseded events for this leaf's key range, sorted by `order`
    /// (see [`MergeInput::superseded`]). Every superseded event's identity
    /// has a winner in `novelty`.
    pub superseded: &'a [RunRecordV2],
    /// Parallel ops array for `superseded`.
    pub superseded_ops: &'a [u8],
    /// Sort order.
    pub order: RunSortOrder,
    /// Graph id (for routing context; not encoded in leaf V3).
    pub g_id: fluree_db_core::GraphId,
    /// Zstd compression level for re-encoded leaflets.
    pub zstd_level: i32,
    /// Target rows per leaflet (for splitting oversized merged results).
    pub leaflet_target_rows: usize,
    /// Target rows per leaf (for splitting into multiple leaf blobs).
    pub leaf_target_rows: usize,
    /// Existing history sidecar bytes (None if no sidecar exists).
    /// Used to carry forward existing history for touched leaflets.
    pub sidecar_bytes: Option<&'a [u8]>,
    /// History entries retention leaves out.
    pub history_drop:
        Option<std::sync::Arc<fluree_db_binary_index::format::history_sidecar::HistoryDrop>>,
    /// Rebuild the history even without novelty: it holds erased events.
    pub rewrite_history: bool,
    /// Pooled tree only: graphs to purge and whether to tally graphs.
    pub pool: PoolMerge<'a>,
}

/// A new leaf blob produced by the update.
#[derive(Debug)]
pub struct NewLeafBlob {
    pub info: LeafInfo,
    /// Where each of this leaf's leaflets came from in the leaf it replaced,
    /// in leaflet order. Empty for a leaf with no predecessor.
    pub leaflet_origins: Vec<LeafletOrigin>,
    /// The leaf this one replaced; set by the branch update.
    pub replaced_leaf_cid: Option<fluree_db_core::ContentId>,
}

impl NewLeafBlob {
    pub fn fresh(info: LeafInfo) -> Self {
        Self {
            info,
            leaflet_origins: Vec::new(),
            replaced_leaf_cid: None,
        }
    }
}

/// The leaflet of the replaced leaf a new leaflet was derived from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LeafletOrigin {
    /// Index of the source leaflet in the replaced leaf.
    pub leaflet_idx: u32,
    /// The new leaflet is a byte copy of the source, so it decodes to the
    /// same columns.
    pub copied: bool,
}

/// Output of a leaf update: one or more new leaf blobs.
pub struct LeafUpdateOutput {
    /// New leaf blobs (1 in common case; 2+ if splits occurred).
    pub leaves: Vec<NewLeafBlob>,
    /// Novelty ops whose identity matched an existing base row, aggregated
    /// across this leaf's merged leaflets (see [`MergeOutput::matched`]).
    pub matched: Vec<RunRecordV2>,
    /// Each graph's change in rows and history (empty unless
    /// [`PoolMerge::tally`]).
    pub graph_deltas: GraphDeltas,
}

/// One key range's portion of the winner and superseded streams, sliced
/// together so the two can never be indexed inconsistently. Constructed
/// only by the paired slicing functions ([`slice_streams_to_leaflets`],
/// `slice_streams_to_leaves`), which establish the co-routing invariant at
/// the single point where slices come into existence: a range without
/// novelty holds no superseded events, because every superseded identity
/// routes with its winner.
///
/// Co-routing is sound because slicing compares sort-key identity columns
/// only ([`fluree_db_binary_index::format::run_record_v2::cmp_v2_for_order`]
/// carries no `t` or `op`): all events of one identity compare equal to
/// each other and to any boundary key, so a
/// partition point can never fall between a winner and its superseded
/// events — a boundary key taken from an existing row cannot sort between
/// two same-identity events.
#[derive(Clone, Copy)]
pub struct StreamSlices<'a> {
    pub novelty: &'a [RunRecordV2],
    pub novelty_ops: &'a [u8],
    pub superseded: &'a [RunRecordV2],
    pub superseded_ops: &'a [u8],
    /// Keys of erased events whose history this leaf holds.
    pub erase: &'a [RunRecordV2],
}

impl StreamSlices<'_> {
    /// Whether the leaf these slices route to is rewritten.
    pub fn touched(&self) -> bool {
        !self.novelty.is_empty() || !self.erase.is_empty()
    }
}

// ============================================================================
// Processed leaflet (internal)
// ============================================================================

/// A leaflet after processing: either passthrough or re-encoded.
struct ProcessedLeafletV3 {
    /// Encoded leaflet (column blocks + metadata).
    encoded: EncodedLeafletInfo,
    /// Index of the source leaflet in the leaf being updated.
    source_idx: u32,
    /// History entries for this leaflet (merged: new + existing).
    history: Vec<HistEntryV2>,
}

/// Encoded leaflet representation — either raw passthrough bytes or newly encoded.
enum EncodedLeafletInfo {
    /// Passthrough: raw payload bytes + original directory entry metadata.
    Passthrough {
        dir_entry: LeafletDirEntryV3,
        payload: Vec<u8>,
    },
    /// Re-encoded leaflet(s) from merge result.
    Encoded(fluree_db_binary_index::format::leaflet::EncodedLeaflet),
}

/// A leaflet of the updated leaf before it is encoded.
enum PendingLeaflet {
    /// No novelty reached it: its bytes are copied.
    Copied { source_idx: u32 },
    /// Rows of one segment, at most the leaflet target, to encode.
    Rows {
        records: Vec<RunRecordV2>,
        history: Vec<HistEntryV2>,
        source_idx: u32,
    },
    /// Every row retracted: history kept under the source leaflet's keys.
    Emptied {
        history: Vec<HistEntryV2>,
        source_idx: u32,
    },
    /// History of a segment (predicate or object type) that has no rows in
    /// this update: a zero-row leaflet with that segment's constant and keys
    /// drawn from the history itself.
    HistoryOnly {
        history: Vec<HistEntryV2>,
        source_idx: u32,
    },
}

impl PendingLeaflet {
    fn row_count(&self, dir: &DecodedLeafDirV3) -> usize {
        match self {
            Self::Copied { source_idx } => dir.entries[*source_idx as usize].row_count as usize,
            Self::Rows { records, .. } => records.len(),
            Self::Emptied { .. } | Self::HistoryOnly { .. } => 0,
        }
    }

    /// What the order segments leaflets by: the predicate (PSOT, POST) or the
    /// object type (OPST). `None` when a copied leaflet does not record it.
    fn segment(&self, dir: &DecodedLeafDirV3, order: RunSortOrder) -> Option<u32> {
        match (self, order.base()) {
            (Self::Emptied { .. } | Self::HistoryOnly { .. }, _) => None,
            (Self::Copied { source_idx }, RunSortOrder::Psot | RunSortOrder::Post) => {
                dir.entries[*source_idx as usize].p_const
            }
            (Self::Copied { source_idx }, RunSortOrder::Opst) => dir.entries[*source_idx as usize]
                .o_type_const
                .map(u32::from),
            (Self::Rows { records, .. }, RunSortOrder::Psot | RunSortOrder::Post) => {
                records.first().map(|r| r.p_id)
            }
            (Self::Rows { records, .. }, RunSortOrder::Opst) => {
                records.first().map(|r| u32::from(r.o_type))
            }
            _ => Some(0),
        }
    }
}

// ============================================================================
// Main entry point
// ============================================================================

/// Update a V3 leaf file with sorted novelty records.
///
/// Returns one or more new leaf blobs (split when row count exceeds
/// `leaf_target_rows`).
pub fn update_leaf(input: &LeafUpdateInput<'_>) -> io::Result<LeafUpdateOutput> {
    debug_assert_eq!(input.novelty.len(), input.novelty_ops.len());

    if input.novelty.is_empty() {
        // No novelty — return the leaf unchanged.
        // The caller should detect this and skip the update entirely,
        // but we handle it gracefully.
        debug_assert!(
            input.superseded.is_empty(),
            "a leaf without novelty cannot hold superseded events: every \
             superseded identity routes with its winner"
        );
        if !input.rewrite_history {
            return passthrough_entire_leaf(input);
        }
        return rewrite_leaf_history(input);
    }

    let header = decode_leaf_header_v3(input.leaf_bytes)?;
    let dir = decode_leaf_dir_v3_with_base(input.leaf_bytes, &header)?;

    let leaflet_slices = slice_streams_to_leaflets(input, &dir);

    // Merge novelty into each leaflet it reaches.
    let mut pending: Vec<PendingLeaflet> = Vec::with_capacity(
        header.leaflet_count as usize + input.novelty.len() / input.leaflet_target_rows.max(1),
    );
    let mut matched: Vec<RunRecordV2> = Vec::new();
    let mut graph_deltas = GraphDeltas::new();

    for (i, slices) in leaflet_slices.iter().enumerate() {
        if slices.novelty.is_empty() {
            pending.push(PendingLeaflet::Copied {
                source_idx: i as u32,
            });
        } else {
            merge_leaflet(
                input,
                &dir.entries[i],
                i as u32,
                dir.payload_base,
                (slices.novelty, slices.novelty_ops),
                (slices.superseded, slices.superseded_ops),
                &mut matched,
                &mut graph_deltas,
                &mut pending,
            )?;
        }
    }

    let pending = fold_small_leaflets(pending, input, &dir)?;

    let mut processed: Vec<ProcessedLeafletV3> = Vec::with_capacity(pending.len());
    for leaflet in pending {
        processed.push(match leaflet {
            PendingLeaflet::Copied { source_idx } => passthrough_leaflet(
                input.leaf_bytes,
                &dir.entries[source_idx as usize],
                source_idx,
                dir.payload_base,
                input.sidecar_bytes,
            )?,
            PendingLeaflet::Rows {
                records,
                history,
                source_idx,
            } => {
                let mut encoded = encode_leaflet(&records, input.order, input.zstd_level)?;
                widen_leaflet_keys_over_history(&mut encoded, &history, input.order);
                ProcessedLeafletV3 {
                    encoded: EncodedLeafletInfo::Encoded(encoded),
                    source_idx,
                    history,
                }
            }
            // Valid in V3: the source leaflet's key range and constants keep
            // branch routing correct and let replay find the segment.
            PendingLeaflet::Emptied {
                history,
                source_idx,
            } => ProcessedLeafletV3 {
                encoded: EncodedLeafletInfo::Encoded(empty_encoded_leaflet_with_keys(
                    &dir.entries[source_idx as usize],
                )),
                source_idx,
                history,
            },
            // A segment with no rows here: its constant and keys come from
            // its own history, as a full rebuild writes them.
            PendingLeaflet::HistoryOnly {
                history,
                source_idx,
            } => ProcessedLeafletV3 {
                encoded: EncodedLeafletInfo::Encoded(history_only_leaflet(&history, input.order)),
                source_idx,
                history,
            },
        });
    }

    // Assemble processed leaflets into leaf blob(s).
    let mut output = assemble_output_leaves(processed, input)?;
    output.matched = matched;
    for (g_id, delta) in graph_deltas {
        let net = output.graph_deltas.entry(g_id).or_default();
        net.rows += delta.rows;
        net.history += delta.history;
    }
    Ok(output)
}

// ============================================================================
// Novelty slicing
// ============================================================================

/// Slice both streams to leaflets as paired [`StreamSlices`], checking the
/// co-routing invariant where the slices are created.
fn slice_streams_to_leaflets<'a>(
    input: &LeafUpdateInput<'a>,
    dir: &DecodedLeafDirV3,
) -> Vec<StreamSlices<'a>> {
    let novelty = slice_novelty_to_leaflets(input.novelty, input.novelty_ops, dir, input.order);
    let superseded =
        slice_novelty_to_leaflets(input.superseded, input.superseded_ops, dir, input.order);
    novelty
        .into_iter()
        .zip(superseded)
        .map(|((novelty, novelty_ops), (superseded, superseded_ops))| {
            debug_assert!(
                !novelty.is_empty() || superseded.is_empty(),
                "a leaflet without novelty cannot hold superseded events: \
                     every superseded identity routes with its winner"
            );
            StreamSlices {
                novelty,
                novelty_ops,
                superseded,
                superseded_ops,
                erase: &[],
            }
        })
        .collect()
}

/// Slice novelty records and ops to leaflets using half-open boundary intervals.
///
/// Returns a parallel vec of `(&[RunRecordV2], &[u8])` per leaflet.
///
/// Boundary model:
/// - Leaflet 0: (-∞, boundary[1])
/// - Leaflet i: [boundary[i], boundary[i+1])
/// - Last:      [boundary[last], +∞)
fn slice_novelty_to_leaflets<'a>(
    novelty: &'a [RunRecordV2],
    ops: &'a [u8],
    dir: &DecodedLeafDirV3,
    order: RunSortOrder,
) -> Vec<(&'a [RunRecordV2], &'a [u8])> {
    let n_leaflets = dir.entries.len();
    if n_leaflets == 0 {
        return vec![];
    }
    if n_leaflets == 1 {
        // Single leaflet gets all novelty.
        return vec![(novelty, ops)];
    }

    // Build ordered keys from leaflet first_keys for comparison.
    let cmp_rec =
        |rec: &RunRecordV2, boundary_key: &[u8; ORDERED_KEY_V2_SIZE]| -> std::cmp::Ordering {
            let mut rec_key = [0u8; ORDERED_KEY_V2_SIZE];
            write_ordered_key_v2(order, rec, &mut rec_key);
            rec_key.cmp(boundary_key)
        };

    let mut result = Vec::with_capacity(n_leaflets);
    let mut remaining_records = novelty;
    let mut remaining_ops = ops;

    for i in 0..n_leaflets {
        if i + 1 < n_leaflets {
            // Find the split point: first record >= next leaflet's first_key.
            let next_boundary = &dir.entries[i + 1].first_key;
            let split_pos = remaining_records
                .partition_point(|rec| cmp_rec(rec, next_boundary) == std::cmp::Ordering::Less);

            let (this_recs, rest_recs) = remaining_records.split_at(split_pos);
            let (this_ops, rest_ops) = remaining_ops.split_at(split_pos);
            result.push((this_recs, this_ops));
            remaining_records = rest_recs;
            remaining_ops = rest_ops;
        } else {
            // Last leaflet gets everything remaining.
            result.push((remaining_records, remaining_ops));
        }
    }

    result
}

// ============================================================================
// Passthrough
// ============================================================================

/// Passthrough entire leaf when no novelty exists.
fn passthrough_entire_leaf(input: &LeafUpdateInput<'_>) -> io::Result<LeafUpdateOutput> {
    // Re-wrap existing bytes as a single leaf blob.
    let leaf_bytes = input.leaf_bytes.to_vec();
    let leaf_cid = compute_cid_leaf(&leaf_bytes);

    // Decode header for routing keys.
    let header = decode_leaf_header_v3(input.leaf_bytes)?;

    // Routing keys: placeholders (branch code reads leaf header directly).
    let first_key = zeroed_record();
    let last_key = zeroed_record();

    // Pass through existing sidecar unchanged.
    let (sidecar_cid, sidecar_bytes) = match input.sidecar_bytes {
        Some(bytes) => {
            let cid = compute_cid_sidecar(bytes);
            (Some(cid), Some(bytes.to_vec()))
        }
        None => (None, None),
    };

    Ok(LeafUpdateOutput {
        leaves: vec![NewLeafBlob {
            info: LeafInfo {
                leaf_cid,
                leaf_bytes,
                sidecar_cid,
                sidecar_bytes,
                total_rows: header.total_rows,
                first_key,
                last_key,
                re_encoded_leaflet_count: 0,
            },
            leaflet_origins: (0..header.leaflet_count)
                .map(|leaflet_idx| LeafletOrigin {
                    leaflet_idx,
                    copied: true,
                })
                .collect(),
            replaced_leaf_cid: None,
        }],
        matched: Vec::new(),
        graph_deltas: GraphDeltas::new(),
    })
}

/// Keep every leaflet's rows as they are and rebuild the history, which
/// [`assemble_output_leaves`] filters through the input's `history_drop`.
fn rewrite_leaf_history(input: &LeafUpdateInput<'_>) -> io::Result<LeafUpdateOutput> {
    let header = decode_leaf_header_v3(input.leaf_bytes)?;
    let dir = decode_leaf_dir_v3_with_base(input.leaf_bytes, &header)?;
    let processed = dir
        .entries
        .iter()
        .enumerate()
        .map(|(i, entry)| {
            passthrough_leaflet(
                input.leaf_bytes,
                entry,
                i as u32,
                dir.payload_base,
                input.sidecar_bytes,
            )
        })
        .collect::<io::Result<Vec<_>>>()?;
    assemble_output_leaves(processed, input)
}

/// Passthrough a single untouched leaflet.
fn passthrough_leaflet(
    leaf_bytes: &[u8],
    entry: &LeafletDirEntryV3,
    source_idx: u32,
    payload_base: usize,
    sidecar_bytes: Option<&[u8]>,
) -> io::Result<ProcessedLeafletV3> {
    // Extract raw payload bytes.
    let start = payload_base + entry.payload_offset as usize;
    let end = start + entry.payload_len as usize;
    let payload = leaf_bytes[start..end].to_vec();

    // Carry forward existing history entries from sidecar.
    let history = load_existing_history(entry, sidecar_bytes)?;

    Ok(ProcessedLeafletV3 {
        encoded: EncodedLeafletInfo::Passthrough {
            dir_entry: clone_dir_entry(entry),
            payload,
        },
        source_idx,
        history,
    })
}

// ============================================================================
// Merge and re-encode
// ============================================================================

/// Decode a leaflet's columns and merge novelty into them.
///
/// Pushes more than one leaflet when the merged rows exceed
/// `leaflet_target_rows` or span segments, and none when a purge leaves
/// neither rows nor history.
#[allow(clippy::too_many_arguments)]
fn merge_leaflet(
    input: &LeafUpdateInput<'_>,
    entry: &LeafletDirEntryV3,
    source_idx: u32,
    payload_base: usize,
    (novelty, novelty_ops): (&[RunRecordV2], &[u8]),
    (superseded, superseded_ops): (&[RunRecordV2], &[u8]),
    matched: &mut Vec<RunRecordV2>,
    graph_deltas: &mut GraphDeltas,
    pending: &mut Vec<PendingLeaflet>,
) -> io::Result<()> {
    // 1. Load existing leaflet columns. A leaflet emptied by a prior
    //    retract-all (`empty_encoded_leaflet_with_keys`) carries no column
    //    blocks at all — treat it as zero rows instead of demanding blocks
    //    that were never written.
    let batch = if entry.row_count == 0 {
        ColumnBatch::empty()
    } else {
        let projection = ColumnProjection::all();
        load_leaflet_columns(
            input.leaf_bytes,
            entry,
            payload_base,
            &projection,
            input.order,
        )?
    };

    // 2. Load existing history from sidecar.
    let existing_history = load_existing_history(entry, input.sidecar_bytes)?;

    let order = input.order;
    let leaflet_target_rows = input.leaflet_target_rows;

    // 3. Merge.
    let merge_input = MergeInput {
        batch: &batch,
        existing_history: &existing_history,
        novelty,
        novelty_ops,
        superseded,
        superseded_ops,
        order,
        purge: input.pool.purge,
    };
    let MergeOutput {
        records: merged,
        history,
        matched: leaflet_matched,
    } = merge_novelty(&merge_input);
    matched.extend(leaflet_matched);
    if input.pool.tally {
        for row in 0..batch.row_count {
            graph_deltas
                .entry(batch.g_id.get_or(row, 0))
                .or_default()
                .rows -= 1;
        }
        for rec in &merged {
            graph_deltas.entry(rec.g_id).or_default().rows += 1;
        }
        for h in &existing_history {
            graph_deltas.entry(h.g_id).or_default().history -= 1;
        }
        for h in &history {
            graph_deltas.entry(h.g_id).or_default().history += 1;
        }
    }

    // A leaflet left with neither rows nor history (only a purge empties
    // one: a retraction always leaves history) has nothing to keep.
    if merged.is_empty() && history.is_empty() {
        return Ok(());
    }

    // 4. Split by segmentation + row count. Rows that all sort after the
    //    leaflet's own are an append: the next ones will follow them, so the
    //    leaflets before the last are left full.
    let appended = match batch.row_count.checked_sub(1) {
        None => true,
        Some(last) => merged
            .get(last)
            .is_some_and(|row| cmp_v2_for_order(order)(row, &novelty[0]).is_lt()),
    };
    let chunks = split_by_segmentation_and_size(&merged, order, leaflet_target_rows, appended);

    // 5. Place the history. In a segmented order a fact belongs with the
    //    leaflets of its own predicate (or object type), never with a
    //    neighbour's: readers skip a leaflet by its constant.
    if segment_of(order, 0, 0).is_none() {
        // SPOT / GSPO: no segments.
        if chunks.is_empty() {
            pending.push(PendingLeaflet::Emptied {
                history,
                source_idx,
            });
        } else if chunks.len() == 1 {
            // Common case: no split, all history stays with the single chunk.
            pending.push(PendingLeaflet::Rows {
                records: merged,
                history,
                source_idx,
            });
        } else {
            let partitioned = partition_history_to_chunks(&chunks, &history, order);
            for (chunk, chunk_history) in chunks.iter().zip(partitioned) {
                pending.push(PendingLeaflet::Rows {
                    records: chunk.to_vec(),
                    history: chunk_history,
                    source_idx,
                });
            }
        }
        return Ok(());
    }

    let source_segment = match order.base() {
        RunSortOrder::Opst => entry.o_type_const.map(u32::from),
        _ => entry.p_const,
    };
    let placed = place_segmented_history(&chunks, &history, order);
    let mut history_only = placed.history_only.into_iter().peekable();
    for (i, (chunk, chunk_history)) in chunks.iter().zip(placed.chunk_history).enumerate() {
        while let Some((_, group)) = history_only.next_if(|(before, _)| *before <= i) {
            pending.push(PendingLeaflet::HistoryOnly {
                history: group,
                source_idx,
            });
        }
        pending.push(PendingLeaflet::Rows {
            records: chunk.to_vec(),
            history: chunk_history,
            source_idx,
        });
    }
    for (_, group) in history_only {
        // With no rows left, the source segment keeps its leaflet's own keys.
        let seg = group
            .first()
            .and_then(|h| segment_of(order, h.p_id, h.o_type));
        if chunks.is_empty() && seg.is_some() && seg == source_segment {
            pending.push(PendingLeaflet::Emptied {
                history: group,
                source_idx,
            });
        } else {
            pending.push(PendingLeaflet::HistoryOnly {
                history: group,
                source_idx,
            });
        }
    }

    Ok(())
}

// ============================================================================
// Folding small leaflets
// ============================================================================

/// A leaflet under `target / SMALL_LEAFLET_DIVISOR` rows is folded into a
/// neighbour. Half of a split leaflet is well above it, so a fold never undoes
/// a split.
const SMALL_LEAFLET_DIVISOR: usize = 4;

/// Most rows a folded leaflet holds: under the target, so the next write into
/// it does not split it.
fn folded_leaflet_rows(leaflet_target_rows: usize) -> usize {
    leaflet_target_rows / 5 * 4
}

/// Fold each small leaflet into the neighbour before it when both belong to
/// one segment and fit together, so a leaf that is rewritten anyway sheds the
/// small leaflets earlier splits and segment boundaries left in it.
///
/// A leaflet with no rows is left alone: its keys cover history only.
fn fold_small_leaflets(
    pending: Vec<PendingLeaflet>,
    input: &LeafUpdateInput<'_>,
    dir: &DecodedLeafDirV3,
) -> io::Result<Vec<PendingLeaflet>> {
    let small = input.leaflet_target_rows / SMALL_LEAFLET_DIVISOR;
    let most = folded_leaflet_rows(input.leaflet_target_rows);
    let mut folded: Vec<PendingLeaflet> = Vec::with_capacity(pending.len());
    for next in pending {
        let fits = folded.last().is_some_and(|prev| {
            let (a, b) = (prev.row_count(dir), next.row_count(dir));
            a > 0
                && b > 0
                && a.min(b) < small
                && a + b <= most
                && prev.segment(dir, input.order).is_some()
                && prev.segment(dir, input.order) == next.segment(dir, input.order)
        });
        if !fits {
            folded.push(next);
            continue;
        }
        let prev = folded.pop().expect("checked above");
        let (mut records, mut history, source_idx) = pending_rows(prev, input, dir)?;
        let (next_records, next_history, _) = pending_rows(next, input, dir)?;
        records.extend(next_records);
        // The sidecar writer orders a segment's entries, so they need no order here.
        history.extend(next_history);
        folded.push(PendingLeaflet::Rows {
            records,
            history,
            source_idx,
        });
    }
    Ok(folded)
}

/// A pending leaflet's rows and history, decoding a copied one.
fn pending_rows(
    leaflet: PendingLeaflet,
    input: &LeafUpdateInput<'_>,
    dir: &DecodedLeafDirV3,
) -> io::Result<(Vec<RunRecordV2>, Vec<HistEntryV2>, u32)> {
    match leaflet {
        PendingLeaflet::Copied { source_idx } => {
            let entry = &dir.entries[source_idx as usize];
            let batch = load_leaflet_columns(
                input.leaf_bytes,
                entry,
                dir.payload_base,
                &ColumnProjection::all(),
                input.order,
            )?;
            Ok((
                column_batch_to_records(&batch),
                load_existing_history(entry, input.sidecar_bytes)?,
                source_idx,
            ))
        }
        PendingLeaflet::Rows {
            records,
            history,
            source_idx,
        } => Ok((records, history, source_idx)),
        PendingLeaflet::Emptied {
            history,
            source_idx,
        }
        | PendingLeaflet::HistoryOnly {
            history,
            source_idx,
        } => Ok((Vec::new(), history, source_idx)),
    }
}

/// Grow a re-encoded leaflet's routing keys to span the history kept with it.
///
/// `encode_leaflet` derives keys from live rows alone, but a leaflet's sidecar
/// can hold facts sorting outside them — a fully-retracted subject in SPOT, or
/// one above the last live row in PSOT/POST. Routing, the
/// `leaflet_out_of_range` prune, and the leaf header (hence the branch entry,
/// via `build_leaf_from_group`) all read these keys, so a leaflet that stops
/// at its rows makes that history unreachable at a historical `t`. The
/// empty-after-retract branch above already preserves the range for the
/// zero-row case; this is the same contract for a leaflet that still has rows.
///
/// The union stays inside the leaflet's routing interval — carried-forward
/// history was already in it and novelty is sliced to it — so widening cannot
/// make sibling leaflets overlap.
fn widen_leaflet_keys_over_history(
    encoded: &mut fluree_db_binary_index::format::leaflet::EncodedLeaflet,
    history: &[HistEntryV2],
    order: RunSortOrder,
) {
    let mut key = [0u8; ORDERED_KEY_V2_SIZE];
    for entry in history {
        let rec = RunRecordV2 {
            s_id: entry.s_id,
            o_key: entry.o_key,
            p_id: entry.p_id,
            t: entry.t,
            o_i: entry.o_i,
            o_type: entry.o_type,
            g_id: entry.g_id,
        };
        write_ordered_key_v2(order, &rec, &mut key);
        if key < encoded.first_key {
            encoded.first_key = key;
        }
        if key > encoded.last_key {
            encoded.last_key = key;
        }
    }
}

/// Split merged records by segmentation constraints and row-count limits.
///
/// For POST/PSOT: split on `p_id` transitions.
/// For OPST: split on `o_type` transitions.
/// For SPOT: split by row count only.
///
/// A segment over `target_rows` is cut into the fewest pieces that fit, of
/// equal size, so each has room for the writes that follow. When `appended`,
/// the pieces before the last are full instead: later rows go after them.
fn split_by_segmentation_and_size(
    records: &[RunRecordV2],
    order: RunSortOrder,
    target_rows: usize,
    appended: bool,
) -> Vec<&[RunRecordV2]> {
    let target_rows = target_rows.max(1);
    let mut chunks = Vec::new();
    let mut start = 0;

    while start < records.len() {
        // Find the end of the current homogeneous segment.
        let seg_end = find_segment_end(records, start, order);
        let segment = &records[start..seg_end];

        if appended {
            chunks.extend(segment.chunks(target_rows));
        } else {
            let pieces = segment.len().div_ceil(target_rows);
            let (rows, longer) = (segment.len() / pieces, segment.len() % pieces);
            let mut rest = segment;
            for piece in 0..pieces {
                let (chunk, tail) = rest.split_at(rows + usize::from(piece < longer));
                chunks.push(chunk);
                rest = tail;
            }
        }

        start = seg_end;
    }

    chunks
}

/// Find the end of the homogeneous segment starting at `start`.
fn find_segment_end(records: &[RunRecordV2], start: usize, order: RunSortOrder) -> usize {
    match order.base() {
        RunSortOrder::Post | RunSortOrder::Psot => {
            let p_id = records[start].p_id;
            records[start..]
                .iter()
                .position(|r| r.p_id != p_id)
                .map_or(records.len(), |pos| start + pos)
        }
        RunSortOrder::Opst => {
            let o_type = records[start].o_type;
            records[start..]
                .iter()
                .position(|r| r.o_type != o_type)
                .map_or(records.len(), |pos| start + pos)
        }
        _ => {
            // SPOT / GSPO: no segmentation — entire slice is one segment.
            records.len()
        }
    }
}

/// What a segmented order (PSOT, POST, OPST) keeps in one leaflet: the
/// predicate, or the object type. `None` for orders without segments.
fn segment_of(order: RunSortOrder, p_id: u32, o_type: u16) -> Option<u32> {
    match order.base() {
        RunSortOrder::Psot | RunSortOrder::Post => Some(p_id),
        RunSortOrder::Opst => Some(u32::from(o_type)),
        _ => None,
    }
}

/// History placed against the chunks of a segmented order.
struct PlacedHistory {
    /// History of each chunk, in chunk order.
    chunk_history: Vec<Vec<HistEntryV2>>,
    /// History of segments with no chunk, as `(index of the first chunk after
    /// it, entries)`, in key order.
    history_only: Vec<(usize, Vec<HistEntryV2>)>,
}

/// Place each history entry with a chunk of its own segment, or in a
/// history-only group when none of the chunks belongs to it.
fn place_segmented_history(
    chunks: &[&[RunRecordV2]],
    history: &[HistEntryV2],
    order: RunSortOrder,
) -> PlacedHistory {
    let mut chunk_history: Vec<Vec<HistEntryV2>> = (0..chunks.len()).map(|_| Vec::new()).collect();
    let mut groups: std::collections::BTreeMap<u32, Vec<HistEntryV2>> =
        std::collections::BTreeMap::new();
    let cmp = cmp_v2_for_order(order);
    let seg_of_chunk = |c: &&[RunRecordV2]| segment_of(order, c[0].p_id, c[0].o_type);

    for entry in history {
        let seg = segment_of(order, entry.p_id, entry.o_type).unwrap_or(0);
        let lo = chunks.partition_point(|c| seg_of_chunk(c).is_some_and(|s| s < seg));
        let hi = lo + chunks[lo..].partition_point(|c| seg_of_chunk(c) == Some(seg));
        if lo == hi {
            groups.entry(seg).or_default().push(*entry);
            continue;
        }
        let entry_rec = RunRecordV2 {
            s_id: entry.s_id,
            o_key: entry.o_key,
            p_id: entry.p_id,
            t: 0,
            o_i: entry.o_i,
            o_type: entry.o_type,
            g_id: entry.g_id,
        };
        // Inside the segment's own chunks, the first record of each chunk
        // after the first is the boundary.
        let idx = lo
            + chunks[lo + 1..hi]
                .partition_point(|c| cmp(&entry_rec, &c[0]) != std::cmp::Ordering::Less);
        chunk_history[idx].push(*entry);
    }

    let history_only = groups
        .into_iter()
        .map(|(seg, group)| {
            let before = chunks.partition_point(|c| seg_of_chunk(c).is_some_and(|s| s < seg));
            (before, group)
        })
        .collect();
    PlacedHistory {
        chunk_history,
        history_only,
    }
}

/// A zero-row leaflet for the history of one segment: the constant of the
/// segment and keys spanning the history, as `LeafWriter` writes it in a
/// full rebuild.
fn history_only_leaflet(
    history: &[HistEntryV2],
    order: RunSortOrder,
) -> fluree_db_binary_index::format::leaflet::EncodedLeaflet {
    let mut first_key = [0xFFu8; ORDERED_KEY_V2_SIZE];
    let mut last_key = [0u8; ORDERED_KEY_V2_SIZE];
    let mut key = [0u8; ORDERED_KEY_V2_SIZE];
    for entry in history {
        let rec = RunRecordV2 {
            s_id: entry.s_id,
            o_key: entry.o_key,
            p_id: entry.p_id,
            t: entry.t,
            o_i: entry.o_i,
            o_type: entry.o_type,
            g_id: entry.g_id,
        };
        write_ordered_key_v2(order, &rec, &mut key);
        first_key = first_key.min(key);
        last_key = last_key.max(key);
    }
    let first = history.first();
    fluree_db_binary_index::format::leaflet::EncodedLeaflet {
        row_count: 0,
        lead_group_count: 0,
        first_key,
        last_key,
        live_edges: None,
        p_const: match order.base() {
            RunSortOrder::Post | RunSortOrder::Psot => first.map(|h| h.p_id),
            _ => None,
        },
        o_type_const: match order.base() {
            RunSortOrder::Opst => first.map(|h| h.o_type),
            _ => first.and_then(|f| {
                history
                    .iter()
                    .all(|h| h.o_type == f.o_type)
                    .then_some(f.o_type)
            }),
        },
        flags: 0,
        column_refs: Vec::new(),
        payload: Vec::new(),
    }
}

/// Partition history entries across chunks based on key boundaries.
///
/// Each history entry is assigned to the chunk whose key range contains its
/// identity. Uses the first record of each chunk (except the first) as boundary
/// markers, similar to the novelty slicing approach.
fn partition_history_to_chunks(
    chunks: &[&[RunRecordV2]],
    history: &[HistEntryV2],
    order: RunSortOrder,
) -> Vec<Vec<HistEntryV2>> {
    let n = chunks.len();
    let mut partitioned: Vec<Vec<HistEntryV2>> = (0..n).map(|_| Vec::new()).collect();

    if n == 0 || history.is_empty() {
        return partitioned;
    }

    let cmp = cmp_v2_for_order(order);

    // Build boundary keys: the first record of each chunk (starting from chunk 1).
    // A history entry belongs to chunk i if it's < boundary[i+1] (or is in the last chunk).
    let boundaries: Vec<&RunRecordV2> = chunks[1..].iter().map(|c| &c[0]).collect();

    for entry in history {
        // Convert history entry to a minimal RunRecordV2 for comparison.
        let entry_rec = RunRecordV2 {
            s_id: entry.s_id,
            o_key: entry.o_key,
            p_id: entry.p_id,
            t: 0,
            o_i: entry.o_i,
            o_type: entry.o_type,
            g_id: entry.g_id,
        };

        // Find the chunk this entry belongs to via binary search on boundaries.
        let chunk_idx = boundaries
            .partition_point(|boundary| cmp(&entry_rec, boundary) != std::cmp::Ordering::Less);

        partitioned[chunk_idx].push(*entry);
    }

    partitioned
}

// ============================================================================
// Assembly into leaf blobs
// ============================================================================

/// Assemble processed leaflets into one or more leaf blobs.
fn assemble_output_leaves(
    processed: Vec<ProcessedLeafletV3>,
    input: &LeafUpdateInput<'_>,
) -> io::Result<LeafUpdateOutput> {
    use fluree_db_binary_index::format::leaflet::EncodedLeaflet;

    if processed.is_empty() {
        return Ok(LeafUpdateOutput {
            leaves: vec![],
            matched: Vec::new(),
            graph_deltas: GraphDeltas::new(),
        });
    }

    // Convert ProcessedLeafletV3 into (EncodedLeaflet, Vec<HistEntryV2>, was_re_encoded)
    // triples for assembly. `was_re_encoded` distinguishes passthrough byte-copies
    // from leaflets that the merge actually re-encoded; the count is propagated
    // into LeafInfo and drives the per-leaflet portion of CAS-write fuel.
    let mut leaflet_data: Vec<(EncodedLeaflet, Vec<HistEntryV2>, bool)> =
        Vec::with_capacity(processed.len());
    let mut origins: Vec<LeafletOrigin> = Vec::with_capacity(processed.len());

    for p in processed {
        let (encoded, was_re_encoded) = match p.encoded {
            EncodedLeafletInfo::Passthrough { dir_entry, payload } => {
                (reconstruct_encoded_leaflet(dir_entry, payload)?, false)
            }
            EncodedLeafletInfo::Encoded(e) => (e, true),
        };
        origins.push(LeafletOrigin {
            leaflet_idx: p.source_idx,
            copied: !was_re_encoded,
        });
        leaflet_data.push((encoded, p.history, was_re_encoded));
    }

    // Group leaflets into leaves by row count.
    let mut leaves = Vec::new();
    let mut current_group: Vec<(EncodedLeaflet, Vec<HistEntryV2>, bool)> = Vec::new();
    let mut current_rows: u64 = 0;

    for item in leaflet_data {
        let rows = item.0.row_count as u64;
        current_rows += rows;
        current_group.push(item);

        if current_rows >= input.leaf_target_rows as u64 {
            leaves.push(std::mem::take(&mut current_group));
            current_rows = 0;
        }
    }
    if !current_group.is_empty() {
        leaves.push(current_group);
    }

    // Build each leaf blob.
    let mut output = Vec::with_capacity(leaves.len());
    let mut origins = origins.into_iter();
    let mut dropped = GraphDeltas::new();
    for group in leaves {
        let leaflet_origins = origins.by_ref().take(group.len()).collect();
        let leaf_info = build_leaf_from_group(
            group,
            input.order,
            input.history_drop.as_deref(),
            input.pool.tally.then_some(&mut dropped),
        )?;
        output.push(NewLeafBlob {
            info: leaf_info,
            leaflet_origins,
            replaced_leaf_cid: None,
        });
    }

    Ok(LeafUpdateOutput {
        leaves: output,
        matched: Vec::new(),
        graph_deltas: dropped,
    })
}

/// Build a single leaf blob from a group of (EncodedLeaflet, history, was_re_encoded) triples.
/// `dropped`, when given, takes each graph's history entries that retention
/// leaves out.
fn build_leaf_from_group(
    mut group: Vec<(
        fluree_db_binary_index::format::leaflet::EncodedLeaflet,
        Vec<HistEntryV2>,
        bool,
    )>,
    order: RunSortOrder,
    history_drop: Option<&fluree_db_binary_index::format::history_sidecar::HistoryDrop>,
    mut dropped: Option<&mut GraphDeltas>,
) -> io::Result<LeafInfo> {
    use fluree_db_binary_index::format::leaflet::EncodedLeaflet;

    // Build sidecar from history entries, leaving out what retention drops
    // (carried-forward history included).
    let mut sidecar_builder = HistSidecarBuilder::for_order(order);
    for (_, history, _) in &mut group {
        if let Some(drop) = history_drop {
            let tally = |deltas: &mut GraphDeltas, history: &[HistEntryV2], by: i64| {
                for e in history {
                    deltas.entry(e.g_id).or_default().history += by;
                }
            };
            if let Some(deltas) = dropped.as_deref_mut() {
                tally(deltas, history, -1);
            }
            drop.retain(history);
            if let Some(deltas) = dropped.as_deref_mut() {
                tally(deltas, history, 1);
            }
        }
        sidecar_builder.start_leaflet();
        for entry in history.iter() {
            sidecar_builder.push_entry(*entry);
        }
    }

    let (sidecar_cid, sidecar_bytes, seg_refs) = if sidecar_builder.has_history() {
        let (bytes, refs) = sidecar_builder.build();
        let cid = compute_cid_sidecar(&bytes);
        (Some(cid), Some(bytes), refs)
    } else {
        (None, None, Vec::new())
    };

    // Extract first/last routing keys (raw ordered key bytes).
    let first_key_bytes = group
        .first()
        .map(|(e, _, _)| e.first_key)
        .unwrap_or([0u8; ORDERED_KEY_V2_SIZE]);
    let last_key_bytes = group
        .last()
        .map(|(e, _, _)| e.last_key)
        .unwrap_or([0u8; ORDERED_KEY_V2_SIZE]);

    let re_encoded_leaflet_count = group.iter().filter(|(_, _, was_re)| *was_re).count() as u32;
    let owned_leaflets: Vec<EncodedLeaflet> = group.into_iter().map(|(e, _, _)| e).collect();

    let leaf_bytes = build_leaf_blob_raw_keys(
        order,
        &owned_leaflets,
        &seg_refs,
        &first_key_bytes,
        &last_key_bytes,
    );
    let leaf_cid = compute_cid_leaf(&leaf_bytes);
    let total_rows: u64 = owned_leaflets.iter().map(|l| l.row_count as u64).sum();

    // For LeafInfo, first_key/last_key are RunRecordV2 — but for incremental
    // we only need them for branch manifest routing. The branch code reads the
    // leaf header's raw key bytes directly, so these are placeholders.
    let first_key = zeroed_record();
    let last_key = zeroed_record();

    Ok(LeafInfo {
        leaf_cid,
        leaf_bytes,
        sidecar_cid,
        sidecar_bytes,
        total_rows,
        first_key,
        last_key,
        re_encoded_leaflet_count,
    })
}

// ============================================================================
// Helpers
// ============================================================================

/// Load existing history entries for a leaflet from the sidecar.
///
/// Returns an error if the leaflet claims to have history (`history_len > 0`)
/// but no sidecar bytes are available — this indicates a missing sidecar that
/// would silently corrupt time-travel.
fn load_existing_history(
    entry: &LeafletDirEntryV3,
    sidecar_bytes: Option<&[u8]>,
) -> io::Result<Vec<HistEntryV2>> {
    if entry.history_len == 0 {
        return Ok(Vec::new());
    }
    let sb = sidecar_bytes.ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::NotFound,
            format!(
                "leaflet has history_len={} but no sidecar bytes available; \
                 cannot preserve time-travel history",
                entry.history_len,
            ),
        )
    })?;
    let seg_ref = HistorySegmentRef {
        offset: entry.history_offset,
        len: entry.history_len,
        min_t: entry.history_min_t,
        max_t: entry.history_max_t,
    };
    decode_history_segment(sb, &seg_ref)
}

/// Placeholder RunRecordV2 with all fields zeroed.
fn zeroed_record() -> RunRecordV2 {
    RunRecordV2 {
        s_id: fluree_db_core::subject_id::SubjectId(0),
        o_key: 0,
        p_id: 0,
        t: 0,
        o_i: LIST_INDEX_NONE,
        o_type: 0,
        g_id: 0,
    }
}

/// Reconstruct an `EncodedLeaflet` from a passthrough directory entry + payload.
///
/// Its rows are copied as they are, so their live groups carry over. A v4
/// leaflet has none to carry, and a v5 build never copies one (its first build
/// of a v4 ledger is a full rebuild).
fn reconstruct_encoded_leaflet(
    entry: LeafletDirEntryV3,
    payload: Vec<u8>,
) -> io::Result<fluree_db_binary_index::format::leaflet::EncodedLeaflet> {
    let live_edges = match entry.live_edges {
        LiveEdges::Exact { first, last } => Some((first, last)),
        LiveEdges::Empty => None,
        LiveEdges::Legacy => {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "a v4 leaflet cannot be copied into a v5 leaf",
            ))
        }
    };
    Ok(fluree_db_binary_index::format::leaflet::EncodedLeaflet {
        row_count: entry.row_count,
        lead_group_count: entry.lead_group_count,
        first_key: entry.first_key,
        last_key: entry.last_key,
        live_edges,
        p_const: entry.p_const,
        o_type_const: entry.o_type_const,
        flags: entry.flags,
        column_refs: entry.column_refs,
        payload,
    })
}

/// Clone a `LeafletDirEntryV3`.
fn clone_dir_entry(entry: &LeafletDirEntryV3) -> LeafletDirEntryV3 {
    LeafletDirEntryV3 {
        row_count: entry.row_count,
        lead_group_count: entry.lead_group_count,
        first_key: entry.first_key,
        last_key: entry.last_key,
        live_edges: entry.live_edges,
        p_const: entry.p_const,
        o_type_const: entry.o_type_const,
        flags: entry.flags,
        payload_offset: entry.payload_offset,
        payload_len: entry.payload_len,
        column_refs: entry.column_refs.clone(),
        history_offset: entry.history_offset,
        history_len: entry.history_len,
        history_min_t: entry.history_min_t,
        history_max_t: entry.history_max_t,
    }
}

/// Create an empty encoded leaflet (zero rows, no columns) that preserves
/// the original leaflet's key range and constants for correct branch routing.
fn empty_encoded_leaflet_with_keys(
    entry: &LeafletDirEntryV3,
) -> fluree_db_binary_index::format::leaflet::EncodedLeaflet {
    fluree_db_binary_index::format::leaflet::EncodedLeaflet {
        row_count: 0,
        lead_group_count: 0,
        first_key: entry.first_key,
        last_key: entry.last_key,
        live_edges: None,
        p_const: entry.p_const,
        o_type_const: entry.o_type_const,
        flags: 0,
        column_refs: Vec::new(),
        payload: Vec::new(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use fluree_db_binary_index::format::leaf::LeafWriter;
    use fluree_db_binary_index::format::run_record_v2::RunRecordV2;
    use fluree_db_core::o_type::OType;
    use fluree_db_core::subject_id::SubjectId;
    use fluree_db_core::value_id::ObjKey;

    const OI_NONE: u64 = LIST_INDEX_NONE;

    fn rec2(s_id: u64, p_id: u32, val: i64, t: u32) -> RunRecordV2 {
        RunRecordV2 {
            s_id: SubjectId(s_id),
            o_key: ObjKey::encode_i64(val).as_u64(),
            p_id,
            t,
            o_i: OI_NONE,
            o_type: OType::XSD_INTEGER.as_u16(),
            g_id: 0,
        }
    }

    fn batch_rows(batch: &ColumnBatch) -> Vec<(u64, u64, u32)> {
        (0..batch.row_count)
            .map(|i| (batch.s_id.get(i), batch.o_key.get(i), batch.t.get(i)))
            .collect()
    }

    /// Latest-state rows of a leaf as `(s_id, o_key, t)`, in stored order.
    fn live_rows(leaf_bytes: &[u8]) -> Vec<(u64, u64, u32)> {
        let header = decode_leaf_header_v3(leaf_bytes).unwrap();
        let dir = decode_leaf_dir_v3_with_base(leaf_bytes, &header).unwrap();
        dir.entries
            .iter()
            .filter(|e| e.row_count > 0)
            .flat_map(|e| {
                let batch = load_leaflet_columns(
                    leaf_bytes,
                    e,
                    dir.payload_base,
                    &ColumnProjection::all(),
                    header.order,
                )
                .unwrap();
                batch_rows(&batch)
            })
            .collect()
    }

    /// Rows visible at `to_t` after history replay, as `(s_id, o_key, t)`.
    fn replayed_rows(leaf_bytes: &[u8], sidecar: Option<&[u8]>, to_t: i64) -> Vec<(u64, u64, u32)> {
        use fluree_db_binary_index::read::replay::replay_leaflet_at_t;
        let header = decode_leaf_header_v3(leaf_bytes).unwrap();
        let dir = decode_leaf_dir_v3_with_base(leaf_bytes, &header).unwrap();
        let mut out = Vec::new();
        for e in &dir.entries {
            let batch = if e.row_count == 0 {
                ColumnBatch::empty()
            } else {
                load_leaflet_columns(
                    leaf_bytes,
                    e,
                    dir.payload_base,
                    &ColumnProjection::all(),
                    header.order,
                )
                .unwrap()
            };
            match replay_leaflet_at_t(&batch, e, sidecar, to_t, header.order).unwrap() {
                Some(replayed) => out.extend(batch_rows(&replayed)),
                None => out.extend(batch_rows(&batch)),
            }
        }
        out
    }

    /// Every history entry across every leaflet of a leaf.
    fn all_history(leaf_bytes: &[u8], sidecar: Option<&[u8]>) -> Vec<HistEntryV2> {
        let header = decode_leaf_header_v3(leaf_bytes).unwrap();
        let dir = decode_leaf_dir_v3_with_base(leaf_bytes, &header).unwrap();
        dir.entries
            .iter()
            .flat_map(|e| load_existing_history(e, sidecar).unwrap())
            .collect()
    }

    /// Build a V3 leaf from records using LeafWriter.
    fn build_test_leaf(records: &[RunRecordV2], order: RunSortOrder) -> (Vec<u8>, Option<Vec<u8>>) {
        let mut writer = LeafWriter::new(order, 100, 10000, 1);
        writer.set_skip_history(true);
        for rec in records {
            writer.push_record(*rec).unwrap();
        }
        let leaves = writer.finish().unwrap();
        assert_eq!(leaves.len(), 1, "test helper expects single leaf");
        let leaf = &leaves[0];
        (leaf.leaf_bytes.clone(), leaf.sidecar_bytes.clone())
    }

    fn typed_rec(s_id: u64, p_id: u32, o_type: OType, val: i64, t: u32) -> RunRecordV2 {
        RunRecordV2 {
            o_type: o_type.as_u16(),
            ..rec2(s_id, p_id, val, t)
        }
    }

    /// Update `leaf` with `novelty` (`(record, op)`) and `superseded` (asserts
    /// replaced by a newer event), in `order`.
    fn update_segmented(
        leaf: &(Vec<u8>, Option<Vec<u8>>),
        order: RunSortOrder,
        novelty: &[(RunRecordV2, u8)],
        superseded: &[(RunRecordV2, u8)],
    ) -> NewLeafBlob {
        let (records, ops): (Vec<_>, Vec<_>) = novelty.iter().copied().unzip();
        let (sup, sup_ops): (Vec<_>, Vec<_>) = superseded.iter().copied().unzip();
        let input = LeafUpdateInput {
            pool: Default::default(),
            leaf_bytes: &leaf.0,
            novelty: &records,
            novelty_ops: &ops,
            superseded: &sup,
            superseded_ops: &sup_ops,
            order,
            g_id: 0,
            zstd_level: 1,
            leaflet_target_rows: 100,
            leaf_target_rows: 10000,
            sidecar_bytes: leaf.1.as_deref(),
            history_drop: None,
            rewrite_history: false,
        };
        let mut output = update_leaf(&input).unwrap();
        assert_eq!(output.leaves.len(), 1);
        output.leaves.remove(0)
    }

    /// `(segment constant, segment of each history entry)` per leaflet.
    fn leaflet_segments(leaf: &NewLeafBlob, order: RunSortOrder) -> Vec<(Option<u32>, Vec<u32>)> {
        let header = decode_leaf_header_v3(&leaf.info.leaf_bytes).unwrap();
        let dir = decode_leaf_dir_v3_with_base(&leaf.info.leaf_bytes, &header).unwrap();
        dir.entries
            .iter()
            .map(|e| {
                let constant = match order.base() {
                    RunSortOrder::Opst => e.o_type_const.map(u32::from),
                    _ => e.p_const,
                };
                let history = load_existing_history(e, leaf.info.sidecar_bytes.as_deref())
                    .unwrap()
                    .iter()
                    .map(|h| segment_of(order, h.p_id, h.o_type).unwrap())
                    .collect();
                (constant, history)
            })
            .collect()
    }

    /// A property new since the last index, whose first value was replaced
    /// inside the window: the replaced value sorts before the live one, so it
    /// used to land in the leaflet of the property before it.
    #[test]
    fn replaced_value_of_a_new_property_stays_with_its_property() {
        for order in [RunSortOrder::Psot, RunSortOrder::Post] {
            let leaf = build_test_leaf(&[rec2(1, 1, 10, 1)], order);
            let updated = update_segmented(
                &leaf,
                order,
                &[(rec2(5, 2, 5, 3), 0), (rec2(5, 2, 9, 3), 1)],
                &[(rec2(5, 2, 5, 2), 1)],
            );
            let segments = leaflet_segments(&updated, order);
            assert_eq!(
                segments,
                vec![(Some(1), vec![]), (Some(2), vec![2, 2])],
                "{order:?}: history of p=2 belongs to the leaflet of p=2"
            );
        }
    }

    /// Same, when every row of the leaflet is retracted in the window, so that
    /// no chunk is left and the history of the new property has no leaflet.
    #[test]
    fn history_of_a_property_with_no_rows_gets_its_own_leaflet() {
        let order = RunSortOrder::Psot;
        let leaf = build_test_leaf(&[rec2(1, 1, 10, 1)], order);
        let updated = update_segmented(
            &leaf,
            order,
            &[(rec2(1, 1, 10, 4), 0), (rec2(5, 2, 5, 3), 0)],
            &[(rec2(5, 2, 5, 2), 1)],
        );
        let segments = leaflet_segments(&updated, order);
        assert_eq!(
            segments,
            vec![(Some(1), vec![1, 1]), (Some(2), vec![2, 2])],
            "each property keeps its history under its own constant"
        );
        assert_eq!(updated.info.total_rows, 0);
    }

    /// Rows of the new property sort after the old one's, and the replaced
    /// value of a property already in the leaf sorts before the leaf's rows:
    /// it stays with that property.
    #[test]
    fn replaced_value_of_a_known_property_stays_in_its_leaflet() {
        let order = RunSortOrder::Psot;
        let leaf = build_test_leaf(&[rec2(1, 1, 10, 1), rec2(9, 2, 10, 1)], order);
        let updated = update_segmented(
            &leaf,
            order,
            &[(rec2(5, 2, 5, 3), 0), (rec2(5, 2, 9, 3), 1)],
            &[(rec2(5, 2, 5, 2), 1)],
        );
        let segments = leaflet_segments(&updated, order);
        assert_eq!(
            segments,
            vec![(Some(1), vec![]), (Some(2), vec![2, 2])],
            "history of p=2 stays with p=2"
        );
    }

    /// OPST segments by object type: a replaced value of a type new to the
    /// leaf is filed with its own type, not the one sorting before it.
    #[test]
    fn replaced_value_of_a_new_object_type_stays_with_its_type() {
        let order = RunSortOrder::Opst;
        let (a, b) = (OType::XSD_INTEGER, OType::XSD_BOOLEAN);
        let (lo, hi) = if a.as_u16() < b.as_u16() {
            (a, b)
        } else {
            (b, a)
        };
        let leaf = build_test_leaf(&[typed_rec(1, 1, lo, 10, 1)], order);
        let updated = update_segmented(
            &leaf,
            order,
            &[
                (typed_rec(5, 2, hi, 5, 3), 0),
                (typed_rec(5, 2, hi, 9, 3), 1),
            ],
            &[(typed_rec(5, 2, hi, 5, 2), 1)],
        );
        let segments = leaflet_segments(&updated, order);
        let (lo, hi) = (u32::from(lo.as_u16()), u32::from(hi.as_u16()));
        assert_eq!(segments, vec![(Some(lo), vec![]), (Some(hi), vec![hi, hi])]);
    }

    /// OPST, every row retracted: the history of the other type keeps a leaflet.
    #[test]
    fn history_of_an_object_type_with_no_rows_gets_its_own_leaflet() {
        let order = RunSortOrder::Opst;
        let (a, b) = (OType::XSD_INTEGER, OType::XSD_BOOLEAN);
        let (lo, hi) = if a.as_u16() < b.as_u16() {
            (a, b)
        } else {
            (b, a)
        };
        let leaf = build_test_leaf(&[typed_rec(1, 1, lo, 10, 1)], order);
        let updated = update_segmented(
            &leaf,
            order,
            &[
                (typed_rec(1, 1, lo, 10, 4), 0),
                (typed_rec(5, 2, hi, 5, 3), 0),
            ],
            &[(typed_rec(5, 2, hi, 5, 2), 1)],
        );
        let segments = leaflet_segments(&updated, order);
        let (lo, hi) = (u32::from(lo.as_u16()), u32::from(hi.as_u16()));
        assert_eq!(
            segments,
            vec![(Some(lo), vec![lo, lo]), (Some(hi), vec![hi, hi])]
        );
    }

    #[test]
    fn test_update_no_novelty() {
        let records = vec![rec2(1, 1, 10, 1), rec2(2, 1, 20, 1)];
        let (leaf_bytes, sidecar) = build_test_leaf(&records, RunSortOrder::Spot);

        let input = LeafUpdateInput {
            pool: Default::default(),
            leaf_bytes: &leaf_bytes,
            novelty: &[],
            novelty_ops: &[],
            superseded: &[],
            superseded_ops: &[],
            order: RunSortOrder::Spot,
            g_id: 0,
            zstd_level: 1,
            leaflet_target_rows: 100,
            leaf_target_rows: 10000,
            sidecar_bytes: sidecar.as_deref(),
            history_drop: None,
            rewrite_history: false,
        };

        let output = update_leaf(&input).unwrap();
        assert_eq!(output.leaves.len(), 1);
        assert_eq!(output.leaves[0].info.total_rows, 2);
    }

    #[test]
    fn test_update_splits_oversized_leaf_gap_free() {
        // Base leaf: subjects 1..=200 (SPOT). Novelty appends 201..=400.
        let base: Vec<RunRecordV2> = (1..=200).map(|s| rec2(s, 1, s as i64, 1)).collect();
        let (leaf_bytes, sidecar) = build_test_leaf(&base, RunSortOrder::Spot);
        let novelty: Vec<RunRecordV2> = (201..=400).map(|s| rec2(s, 1, s as i64, 5)).collect();
        let ops = vec![1u8; novelty.len()];

        // Small targets force the merged 400 rows to split into multiple leaves.
        let input = LeafUpdateInput {
            pool: Default::default(),
            leaf_bytes: &leaf_bytes,
            novelty: &novelty,
            novelty_ops: &ops,
            superseded: &[],
            superseded_ops: &[],
            order: RunSortOrder::Spot,
            g_id: 0,
            zstd_level: 1,
            leaflet_target_rows: 50,
            leaf_target_rows: 100,
            sidecar_bytes: sidecar.as_deref(),
            history_drop: None,
            rewrite_history: false,
        };
        let output = update_leaf(&input).unwrap();

        // Split occurred.
        assert!(
            output.leaves.len() >= 2,
            "expected a split into multiple leaves, got {}",
            output.leaves.len()
        );
        // No rows lost across the split.
        let total: u64 = output.leaves.iter().map(|l| l.info.total_rows).sum();
        assert_eq!(total, 400, "row count must be preserved across the split");
        // Decode each leaf's header for its real routing keys (LeafInfo's
        // first_key/last_key are zeroed placeholders; the keys live in the blob).
        use fluree_db_binary_index::format::leaf::decode_leaf_header_v3;
        use fluree_db_binary_index::format::run_record_v2::read_ordered_key_v2;
        let headers: Vec<_> = output
            .leaves
            .iter()
            .map(|l| decode_leaf_header_v3(&l.info.leaf_bytes).unwrap())
            .collect();
        // Ordered + non-overlapping: last_key(i) < first_key(i+1) (ordered-key
        // bytes). With the full row count preserved, this proves a gap-free
        // tiling — so first_key(next) slicing routes every key to exactly one
        // leaf (no gap between one leaf's last and the next leaf's first).
        for w in headers.windows(2) {
            assert!(
                w[0].last_key < w[1].first_key,
                "leaf boundaries must be strictly increasing and non-overlapping",
            );
        }
        // The split preserves the full span: first leaf starts at s_id 1, last
        // leaf ends at s_id 400 (the leftmost/rightmost keep their −∞/+∞ reach).
        assert_eq!(
            read_ordered_key_v2(RunSortOrder::Spot, &headers[0].first_key)
                .s_id
                .as_u64(),
            1
        );
        assert_eq!(
            read_ordered_key_v2(RunSortOrder::Spot, &headers.last().unwrap().last_key)
                .s_id
                .as_u64(),
            400
        );
    }

    /// Each new leaflet records the leaflet it came from: untouched ones as
    /// copies at their old index, the touched one (split by the insert) as
    /// re-encoded from its own.
    #[test]
    fn update_records_each_leaflets_origin() {
        let records: Vec<RunRecordV2> = (1..=300).map(|i| rec2(i * 2, 1, 0, 1)).collect();
        let (leaf_bytes, sidecar) = build_test_leaf(&records, RunSortOrder::Spot);
        let novelty = vec![rec2(301, 1, 0, 5)];
        let ops = vec![1u8];
        let input = LeafUpdateInput {
            pool: Default::default(),
            leaf_bytes: &leaf_bytes,
            novelty: &novelty,
            novelty_ops: &ops,
            superseded: &[],
            superseded_ops: &[],
            order: RunSortOrder::Spot,
            g_id: 0,
            zstd_level: 1,
            leaflet_target_rows: 100,
            leaf_target_rows: 10000,
            sidecar_bytes: sidecar.as_deref(),
            history_drop: None,
            rewrite_history: false,
        };
        let output = update_leaf(&input).unwrap();
        let origin = |leaflet_idx, copied| LeafletOrigin {
            leaflet_idx,
            copied,
        };
        assert_eq!(output.leaves.len(), 1);
        assert_eq!(
            output.leaves[0].leaflet_origins,
            vec![
                origin(0, true),
                origin(1, false),
                origin(1, false),
                origin(2, true)
            ]
        );
    }

    #[test]
    fn test_update_insert_new_fact() {
        let records = vec![rec2(1, 1, 10, 1), rec2(3, 1, 30, 1)];
        let (leaf_bytes, sidecar) = build_test_leaf(&records, RunSortOrder::Spot);

        let novelty = vec![rec2(2, 1, 20, 5)]; // insert between
        let ops = vec![1u8];

        let input = LeafUpdateInput {
            pool: Default::default(),
            leaf_bytes: &leaf_bytes,
            novelty: &novelty,
            novelty_ops: &ops,
            superseded: &[],
            superseded_ops: &[],
            order: RunSortOrder::Spot,
            g_id: 0,
            zstd_level: 1,
            leaflet_target_rows: 100,
            leaf_target_rows: 10000,
            sidecar_bytes: sidecar.as_deref(),
            history_drop: None,
            rewrite_history: false,
        };

        let output = update_leaf(&input).unwrap();
        assert_eq!(output.leaves.len(), 1);
        assert_eq!(output.leaves[0].info.total_rows, 3);

        // The inserted row carries its own assert; no history entries exist.
        assert!(output.leaves[0].info.sidecar_bytes.is_none());
    }

    #[test]
    fn test_update_retract_fact() {
        let records = vec![rec2(1, 1, 10, 1), rec2(2, 1, 20, 1), rec2(3, 1, 30, 1)];
        let (leaf_bytes, sidecar) = build_test_leaf(&records, RunSortOrder::Spot);

        let novelty = vec![rec2(2, 1, 20, 5)]; // retract s=2
        let ops = vec![0u8];

        let input = LeafUpdateInput {
            pool: Default::default(),
            leaf_bytes: &leaf_bytes,
            novelty: &novelty,
            novelty_ops: &ops,
            superseded: &[],
            superseded_ops: &[],
            order: RunSortOrder::Spot,
            g_id: 0,
            zstd_level: 1,
            leaflet_target_rows: 100,
            leaf_target_rows: 10000,
            sidecar_bytes: sidecar.as_deref(),
            history_drop: None,
            rewrite_history: false,
        };

        let output = update_leaf(&input).unwrap();
        assert_eq!(output.leaves.len(), 1);
        assert_eq!(output.leaves[0].info.total_rows, 2); // s=2 removed
    }

    #[test]
    fn test_update_retract_all_preserves_history() {
        let records = vec![rec2(1, 1, 10, 1)];
        let (leaf_bytes, sidecar) = build_test_leaf(&records, RunSortOrder::Spot);

        let novelty = vec![rec2(1, 1, 10, 5)]; // retract
        let ops = vec![0u8];

        let input = LeafUpdateInput {
            pool: Default::default(),
            leaf_bytes: &leaf_bytes,
            novelty: &novelty,
            novelty_ops: &ops,
            superseded: &[],
            superseded_ops: &[],
            order: RunSortOrder::Spot,
            g_id: 0,
            zstd_level: 1,
            leaflet_target_rows: 100,
            leaf_target_rows: 10000,
            sidecar_bytes: sidecar.as_deref(),
            history_drop: None,
            rewrite_history: false,
        };

        let output = update_leaf(&input).unwrap();
        assert_eq!(output.leaves.len(), 1);
        // Empty latest-state is valid; total_rows=0
        assert_eq!(output.leaves[0].info.total_rows, 0);
        // But sidecar should have history
        assert!(output.leaves[0].info.sidecar_bytes.is_some());
    }

    /// Regression: empty-after-retract leaflet must preserve the original key range
    /// so branch routing stays correct.
    #[test]
    fn test_retract_all_preserves_key_range() {
        let records = vec![rec2(100, 1, 10, 1), rec2(200, 1, 20, 1)];
        let (leaf_bytes, sidecar) = build_test_leaf(&records, RunSortOrder::Spot);

        // Read original leaf header to capture key range.
        let orig_header = decode_leaf_header_v3(&leaf_bytes).unwrap();

        // Retract all facts.
        let novelty = vec![rec2(100, 1, 10, 5), rec2(200, 1, 20, 5)];
        let ops = vec![0u8, 0];

        let input = LeafUpdateInput {
            pool: Default::default(),
            leaf_bytes: &leaf_bytes,
            novelty: &novelty,
            novelty_ops: &ops,
            superseded: &[],
            superseded_ops: &[],
            order: RunSortOrder::Spot,
            g_id: 0,
            zstd_level: 1,
            leaflet_target_rows: 100,
            leaf_target_rows: 10000,
            sidecar_bytes: sidecar.as_deref(),
            history_drop: None,
            rewrite_history: false,
        };

        let output = update_leaf(&input).unwrap();
        assert_eq!(output.leaves.len(), 1);
        assert_eq!(output.leaves[0].info.total_rows, 0);

        // Verify the new leaf's directory preserves the original key range (not zeroed).
        let new_header = decode_leaf_header_v3(&output.leaves[0].info.leaf_bytes).unwrap();
        // The leaflet directory first_key should be non-zero (preserved from original).
        let dir =
            decode_leaf_dir_v3_with_base(&output.leaves[0].info.leaf_bytes, &new_header).unwrap();
        assert!(!dir.entries.is_empty());
        // Keys should be the same as the original leaflet's keys.
        assert_eq!(
            dir.entries[0].first_key, orig_header.first_key,
            "empty leaflet must preserve original first_key for routing"
        );
    }

    /// Regression: a leaflet emptied by retraction is written with zero column
    /// blocks (`empty_encoded_leaflet_with_keys`). A LATER incremental that
    /// routes novelty back into that leaflet must be able to merge into it —
    /// previously `merge_and_encode_leaflet` demanded `ColumnProjection::all()`
    /// without a row_count==0 guard and failed with
    /// "missing column block for SId", forcing a full rebuild.
    #[test]
    fn test_update_after_retract_all_reinserts_into_empty_leaflet() {
        // Generation 1: build a leaf, retract everything.
        let records = vec![rec2(100, 1, 10, 1), rec2(200, 1, 20, 1)];
        let (leaf_bytes, sidecar) = build_test_leaf(&records, RunSortOrder::Spot);

        let retracts = vec![rec2(100, 1, 10, 5), rec2(200, 1, 20, 5)];
        let ops = vec![0u8, 0];
        let input = LeafUpdateInput {
            pool: Default::default(),
            leaf_bytes: &leaf_bytes,
            novelty: &retracts,
            novelty_ops: &ops,
            superseded: &[],
            superseded_ops: &[],
            order: RunSortOrder::Spot,
            g_id: 0,
            zstd_level: 1,
            leaflet_target_rows: 100,
            leaf_target_rows: 10000,
            sidecar_bytes: sidecar.as_deref(),
            history_drop: None,
            rewrite_history: false,
        };
        let gen1 = update_leaf(&input).unwrap();
        assert_eq!(gen1.leaves.len(), 1);
        assert_eq!(gen1.leaves[0].info.total_rows, 0);

        // Generation 2: insert a new fact into the now-empty leaflet.
        let empty_leaf_bytes = &gen1.leaves[0].info.leaf_bytes;
        let empty_sidecar = gen1.leaves[0].info.sidecar_bytes.clone();
        let novelty = vec![rec2(150, 1, 15, 9)];
        let ops = vec![1u8];
        let input = LeafUpdateInput {
            pool: Default::default(),
            leaf_bytes: empty_leaf_bytes,
            novelty: &novelty,
            novelty_ops: &ops,
            superseded: &[],
            superseded_ops: &[],
            order: RunSortOrder::Spot,
            g_id: 0,
            zstd_level: 1,
            leaflet_target_rows: 100,
            leaf_target_rows: 10000,
            sidecar_bytes: empty_sidecar.as_deref(),
            history_drop: None,
            rewrite_history: false,
        };
        let gen2 = update_leaf(&input)
            .expect("merging novelty into an emptied-by-retract leaflet must not fail");
        assert_eq!(gen2.leaves.len(), 1);
        assert_eq!(gen2.leaves[0].info.total_rows, 1);

        // The re-inserted row must round-trip through the re-encoded leaflet.
        let gen2_bytes = &gen2.leaves[0].info.leaf_bytes;
        let gen2_sidecar = gen2.leaves[0].info.sidecar_bytes.clone();
        assert_eq!(
            live_rows(gen2_bytes),
            vec![(150, ObjKey::encode_i64(15).as_u64(), 9)]
        );

        // Generation 1's retraction history must survive the generation 2 merge,
        // or time travel through the emptied window silently loses facts.
        // A retraction files both the superseded assert and the retract itself.
        let h1 = all_history(empty_leaf_bytes, empty_sidecar.as_deref());
        let mut h1_events: Vec<(u64, u32, u8)> =
            h1.iter().map(|e| (e.s_id.as_u64(), e.t, e.op)).collect();
        h1_events.sort_unstable();
        assert_eq!(
            h1_events,
            vec![(100, 1, 1), (100, 5, 0), (200, 1, 1), (200, 5, 0)],
            "gen1 must record both assert and retract for each row"
        );
        let h2 = all_history(gen2_bytes, gen2_sidecar.as_deref());
        for e in &h1 {
            assert!(
                h2.iter()
                    .any(|x| x.s_id == e.s_id && x.t == e.t && x.op == e.op),
                "gen1 history entry {e:?} lost in gen2 sidecar"
            );
        }

        // Time travel to t=1 must reconstruct the original pre-retraction state.
        assert_eq!(
            replayed_rows(gen2_bytes, gen2_sidecar.as_deref(), 1),
            vec![
                (100, ObjKey::encode_i64(10).as_u64(), 1),
                (200, ObjKey::encode_i64(20).as_u64(), 1),
            ]
        );
        // ...and at t=5 (post-retract, pre-reinsert) the leaflet is empty.
        assert!(replayed_rows(gen2_bytes, gen2_sidecar.as_deref(), 5).is_empty());
    }

    /// Companion to the above with the emptied leaflet in the MIDDLE of a leaf:
    /// key ranges collapse when a repopulated leaflet's span shrinks, so the
    /// merged leaf must still be globally ordered.
    #[test]
    fn test_reinsert_into_emptied_middle_leaflet_preserves_order() {
        // 6 rows at leaflet_target_rows=2 => 3 leaflets: [10,20] [30,40] [50,60].
        let records = vec![
            rec2(10, 1, 10, 1),
            rec2(20, 1, 20, 1),
            rec2(30, 1, 30, 1),
            rec2(40, 1, 40, 1),
            rec2(50, 1, 50, 1),
            rec2(60, 1, 60, 1),
        ];
        let mut writer = LeafWriter::new(RunSortOrder::Spot, 2, 10000, 1);
        writer.set_skip_history(true);
        for rec in &records {
            writer.push_record(*rec).unwrap();
        }
        let leaves = writer.finish().unwrap();
        assert_eq!(leaves.len(), 1);
        let (leaf_bytes, sidecar) = (
            leaves[0].leaf_bytes.clone(),
            leaves[0].sidecar_bytes.clone(),
        );

        // Empty the middle leaflet.
        let retracts = vec![rec2(30, 1, 30, 5), rec2(40, 1, 40, 5)];
        let ops = vec![0u8, 0];
        let input = LeafUpdateInput {
            pool: Default::default(),
            leaf_bytes: &leaf_bytes,
            novelty: &retracts,
            novelty_ops: &ops,
            superseded: &[],
            superseded_ops: &[],
            order: RunSortOrder::Spot,
            g_id: 0,
            zstd_level: 1,
            leaflet_target_rows: 2,
            leaf_target_rows: 10000,
            sidecar_bytes: sidecar.as_deref(),
            history_drop: None,
            rewrite_history: false,
        };
        let gen1 = update_leaf(&input).unwrap();
        assert_eq!(gen1.leaves.len(), 1);
        assert_eq!(gen1.leaves[0].info.total_rows, 4);

        // Re-insert into the emptied middle range.
        let novelty = vec![rec2(35, 1, 35, 9)];
        let ops = vec![1u8];
        let input = LeafUpdateInput {
            pool: Default::default(),
            leaf_bytes: &gen1.leaves[0].info.leaf_bytes,
            novelty: &novelty,
            novelty_ops: &ops,
            superseded: &[],
            superseded_ops: &[],
            order: RunSortOrder::Spot,
            g_id: 0,
            zstd_level: 1,
            leaflet_target_rows: 2,
            leaf_target_rows: 10000,
            sidecar_bytes: gen1.leaves[0].info.sidecar_bytes.as_deref(),
            history_drop: None,
            rewrite_history: false,
        };
        let gen2 = update_leaf(&input)
            .expect("merging novelty into an emptied middle leaflet must not fail");
        assert_eq!(gen2.leaves.len(), 1);

        let s_ids: Vec<u64> = live_rows(&gen2.leaves[0].info.leaf_bytes)
            .into_iter()
            .map(|(s, _, _)| s)
            .collect();
        assert_eq!(s_ids, vec![10, 20, 35, 50, 60]);
    }

    /// Companion to `test_update_after_retract_all_reinserts_into_empty_leaflet`
    /// with generation one produced by the REBUILD writer rather than an
    /// incremental merge.
    ///
    /// A full rebuild preserves a fully-retracted predicate's partition as a
    /// zero-row leaflet so time travel can still reach its history. That
    /// leaflet carries no column blocks, exactly like
    /// `empty_encoded_leaflet_with_keys`, so the next incremental routing
    /// novelty back into it depends on the same `row_count == 0` guard.
    #[test]
    fn test_update_into_rebuild_emitted_empty_partition() {
        // Generation 1, rebuild-side: p_id=1 keeps a live row, p_id=2 is
        // fully retracted and survives only as a zero-row partition.
        let mut writer = LeafWriter::new(RunSortOrder::Psot, 100, 10000, 1);
        writer.push_record(rec2(100, 1, 10, 1)).unwrap();
        for (t, op) in [(1u32, 1u8), (5, 0)] {
            writer.push_history_entry(HistEntryV2 {
                s_id: SubjectId(100),
                p_id: 2,
                o_type: OType::XSD_INTEGER.as_u16(),
                o_key: ObjKey::encode_i64(20).as_u64(),
                o_i: OI_NONE,
                t,
                op,
                g_id: 0,
            });
        }
        let leaves = writer.finish().unwrap();
        assert_eq!(leaves.len(), 1);
        let leaf = &leaves[0];
        assert_eq!(leaf.total_rows, 1, "only p_id=1 has a live row");

        let header = decode_leaf_header_v3(&leaf.leaf_bytes).unwrap();
        let dir = decode_leaf_dir_v3_with_base(&leaf.leaf_bytes, &header).unwrap();
        assert_eq!(
            dir.entries.iter().map(|e| e.p_const).collect::<Vec<_>>(),
            vec![Some(1), Some(2)],
            "the rebuild must preserve the fully-retracted predicate's partition"
        );
        assert_eq!(dir.entries[1].row_count, 0);
        assert!(dir.entries[1].column_refs.is_empty(), "no column blocks");

        // Generation 2: re-assert p_id=2, routing novelty into that partition.
        let novelty = vec![rec2(100, 2, 20, 9)];
        let ops = vec![1u8];
        let input = LeafUpdateInput {
            pool: Default::default(),
            leaf_bytes: &leaf.leaf_bytes,
            novelty: &novelty,
            novelty_ops: &ops,
            superseded: &[],
            superseded_ops: &[],
            order: RunSortOrder::Psot,
            g_id: 0,
            zstd_level: 1,
            leaflet_target_rows: 100,
            leaf_target_rows: 10000,
            sidecar_bytes: leaf.sidecar_bytes.as_deref(),
            history_drop: None,
            rewrite_history: false,
        };
        let gen2 = update_leaf(&input)
            .expect("merging novelty into a rebuild-emitted empty partition must not fail");
        assert_eq!(gen2.leaves.len(), 1);
        assert_eq!(gen2.leaves[0].info.total_rows, 2);
    }

    /// Regression: a leaf bound widened to cover retracted-only history must
    /// survive an incremental update.
    ///
    /// `build_leaf_from_group` re-derives the leaf header's keys from the
    /// leaflet directory entries, and `update_branch` reads the branch entry
    /// back out of that header. So widening only the leaf header is not
    /// durable: the first `update_leaf` narrows it to the leaflets' own keys
    /// and `find_leaves_in_range` starts skipping the leaf again. The
    /// leaflet holding the history must span it too.
    ///
    /// SPOT is the case that bites, because its history commits into the
    /// leaflet holding the neighbouring subject's rows rather than into a
    /// history-only leaflet of its own.
    #[test]
    fn test_update_preserves_widened_bound_for_retracted_subject() {
        // Generation 1, rebuild-side: subject 100 lives, subject 200 is fully
        // retracted and survives only in the sidecar.
        let mut writer = LeafWriter::new(RunSortOrder::Spot, 100, 10000, 1);
        writer.push_record(rec2(100, 1, 10, 1)).unwrap();
        for (t, op) in [(1u32, 1u8), (5, 0)] {
            writer.push_history_entry(HistEntryV2 {
                s_id: SubjectId(200),
                p_id: 1,
                o_type: OType::XSD_INTEGER.as_u16(),
                o_key: ObjKey::encode_i64(20).as_u64(),
                o_i: OI_NONE,
                t,
                op,
                g_id: 0,
            });
        }
        let leaves = writer.finish().unwrap();
        let leaf = &leaves[0];
        assert_eq!(
            leaf.last_key.s_id,
            SubjectId(200),
            "the rebuild's own bound must span the retracted subject"
        );

        // Generation 2: any later incremental touching this leaf.
        let novelty = vec![rec2(100, 2, 11, 9)];
        let ops = vec![1u8];
        let input = LeafUpdateInput {
            pool: Default::default(),
            leaf_bytes: &leaf.leaf_bytes,
            novelty: &novelty,
            novelty_ops: &ops,
            superseded: &[],
            superseded_ops: &[],
            order: RunSortOrder::Spot,
            g_id: 0,
            zstd_level: 1,
            leaflet_target_rows: 100,
            leaf_target_rows: 10000,
            sidecar_bytes: leaf.sidecar_bytes.as_deref(),
            history_drop: None,
            rewrite_history: false,
        };
        let gen2 = update_leaf(&input).unwrap();
        assert_eq!(gen2.leaves.len(), 1);

        let header = decode_leaf_header_v3(&gen2.leaves[0].info.leaf_bytes).unwrap();
        let last = fluree_db_binary_index::format::run_record_v2::read_ordered_key_v2(
            RunSortOrder::Spot,
            &header.last_key,
        );
        assert_eq!(
            last.s_id,
            SubjectId(200),
            "the incremental re-derives the header from leaflet keys, so the \
             leaflet must span the history or the bound is lost"
        );
    }

    /// Each leaflet with rows names its own first and last rows' groups in its
    /// live edges.
    fn assert_live_edges_name_rows(leaf_bytes: &[u8]) {
        use fluree_db_binary_index::format::leaflet::LiveGroup;
        let header = decode_leaf_header_v3(leaf_bytes).unwrap();
        let dir = decode_leaf_dir_v3_with_base(leaf_bytes, &header).unwrap();
        for e in &dir.entries {
            if e.row_count == 0 {
                assert_eq!(e.live_edges, LiveEdges::Empty);
                continue;
            }
            let rows = batch_rows(
                &load_leaflet_columns(
                    leaf_bytes,
                    e,
                    dir.payload_base,
                    &ColumnProjection::all(),
                    header.order,
                )
                .unwrap(),
            );
            let group = |s: u64| LiveGroup::from_bytes(&s.to_be_bytes());
            assert_eq!(
                e.live_edges,
                LiveEdges::Exact {
                    first: group(rows[0].0),
                    last: group(rows[rows.len() - 1].0),
                }
            );
        }
    }

    /// An incremental build that retracts a leaflet's last subject widens that
    /// leaflet's routing key over the retraction, to a subject the next
    /// leaflet holds a row of. The live edges keep the rows' own groups, so a
    /// reader does not take the two leaflets to share that subject.
    #[test]
    fn incremental_live_edges_name_the_rows_past_widened_keys() {
        let mut writer = LeafWriter::new(RunSortOrder::Spot, 2, 10000, 1);
        writer.set_skip_history(true);
        for rec in [
            rec2(1, 1, 10, 1),
            rec2(2, 1, 20, 1),
            rec2(2, 2, 21, 1),
            rec2(3, 1, 30, 1),
        ] {
            writer.push_record(rec).unwrap();
        }
        let leaves = writer.finish().unwrap();
        let base = &leaves[0];

        let novelty = vec![rec2(2, 1, 20, 5)];
        let ops = vec![0u8];
        let input = LeafUpdateInput {
            pool: Default::default(),
            leaf_bytes: &base.leaf_bytes,
            novelty: &novelty,
            novelty_ops: &ops,
            superseded: &[],
            superseded_ops: &[],
            order: RunSortOrder::Spot,
            g_id: 0,
            zstd_level: 1,
            leaflet_target_rows: 2,
            leaf_target_rows: 10000,
            sidecar_bytes: base.sidecar_bytes.as_deref(),
            history_drop: None,
            rewrite_history: false,
        };
        let out = update_leaf(&input).unwrap();
        assert_eq!(out.leaves.len(), 1);
        let bytes = &out.leaves[0].info.leaf_bytes;
        assert_live_edges_name_rows(bytes);

        let header = decode_leaf_header_v3(bytes).unwrap();
        let dir = decode_leaf_dir_v3_with_base(bytes, &header).unwrap();
        assert_eq!(
            fluree_db_binary_index::format::run_record_v2::read_ordered_key_v2(
                RunSortOrder::Spot,
                &dir.entries[0].last_key
            )
            .s_id,
            SubjectId(2),
            "the retraction widens the re-encoded leaflet's routing key to subject 2"
        );
    }

    /// Regression: when a leaflet splits into multiple chunks, history entries
    /// must be partitioned to the correct chunk (not all in chunk 0).
    /// Retracting the lowest and highest existing facts produces entries
    /// (migrated row assert + retract each) at both ends of the key range,
    /// while the inserts force the split.
    #[test]
    fn test_leaflet_split_partitions_history() -> Result<(), Box<dyn std::error::Error>> {
        // Create a leaf with existing records spread across the key range.
        let existing = vec![rec2(1, 1, 10, 1), rec2(5, 1, 50, 1), rec2(9, 1, 90, 1)];
        let (leaf_bytes, sidecar) = build_test_leaf(&existing, RunSortOrder::Spot);

        // Retract both ends; insert enough rows to force a split (target=3).
        let novelty = vec![
            rec2(1, 1, 10, 5),
            rec2(2, 1, 20, 5),
            rec2(3, 1, 30, 5),
            rec2(6, 1, 60, 5),
            rec2(7, 1, 70, 5),
            rec2(9, 1, 90, 5),
        ];
        let ops = vec![0u8, 1, 1, 1, 1, 0];

        let input = LeafUpdateInput {
            pool: Default::default(),
            leaf_bytes: &leaf_bytes,
            novelty: &novelty,
            novelty_ops: &ops,
            superseded: &[],
            superseded_ops: &[],
            order: RunSortOrder::Spot,
            g_id: 0,
            zstd_level: 1,
            leaflet_target_rows: 3, // Force split: 7 rows / 3 = 3 leaflets
            leaf_target_rows: 10000,
            sidecar_bytes: sidecar.as_deref(),
            history_drop: None,
            rewrite_history: false,
        };

        let output = update_leaf(&input).unwrap();
        assert_eq!(output.leaves.len(), 1);

        // The leaf should contain multiple leaflets due to the split.
        let header = decode_leaf_header_v3(&output.leaves[0].info.leaf_bytes).unwrap();
        assert!(
            header.leaflet_count >= 2,
            "expected split into 2+ leaflets, got {}",
            header.leaflet_count
        );

        // Verify sidecar exists (novelty creates history entries).
        assert!(output.leaves[0].info.sidecar_bytes.is_some());

        // Decode sidecar and verify history entries are distributed
        // (not all concentrated in segment 0).
        let sc_bytes = output.leaves[0].info.sidecar_bytes.as_ref().unwrap();
        let dir = decode_leaf_dir_v3_with_base(&output.leaves[0].info.leaf_bytes, &header).unwrap();

        let mut total_history = 0;
        for entry in &dir.entries {
            if entry.history_len > 0 {
                let seg = HistorySegmentRef {
                    offset: entry.history_offset,
                    len: entry.history_len,
                    min_t: entry.history_min_t,
                    max_t: entry.history_max_t,
                };
                let entries = decode_history_segment(sc_bytes, &seg)?;
                total_history += entries.len();
            }
        }

        // All 4 novelty records should produce history entries.
        assert_eq!(
            total_history, 4,
            "expected 4 history entries total, got {total_history}"
        );
        Ok(())
    }

    /// A one-leaf SPOT leaf of `rows` subjects (`s_id` = 10, 20, ...), written
    /// with leaflets of `leaflet_rows`.
    fn leaf_of(rows: u64, leaflet_rows: usize) -> (Vec<u8>, Option<Vec<u8>>) {
        let mut writer = LeafWriter::new(RunSortOrder::Spot, leaflet_rows, 100_000, 1);
        writer.set_skip_history(true);
        for s in 1..=rows {
            writer.push_record(rec2(s * 10, 1, 0, 1)).unwrap();
        }
        let mut leaves = writer.finish().unwrap();
        assert_eq!(leaves.len(), 1);
        let leaf = leaves.remove(0);
        (leaf.leaf_bytes, leaf.sidecar_bytes)
    }

    /// Apply `novelty` to a one-leaf leaf and return the leaf that replaces it.
    fn updated(
        leaf: &(Vec<u8>, Option<Vec<u8>>),
        order: RunSortOrder,
        novelty: &[RunRecordV2],
        ops: &[u8],
        leaflet_target_rows: usize,
    ) -> (Vec<u8>, Option<Vec<u8>>) {
        let mut output = update_leaf(&LeafUpdateInput {
            pool: Default::default(),
            leaf_bytes: &leaf.0,
            novelty,
            novelty_ops: ops,
            superseded: &[],
            superseded_ops: &[],
            order,
            g_id: 0,
            zstd_level: 1,
            leaflet_target_rows,
            leaf_target_rows: 100_000,
            sidecar_bytes: leaf.1.as_deref(),
            history_drop: None,
            rewrite_history: false,
        })
        .unwrap();
        assert_eq!(output.leaves.len(), 1);
        let info = output.leaves.remove(0).info;
        (info.leaf_bytes, info.sidecar_bytes)
    }

    fn leaflet_rows(leaf_bytes: &[u8]) -> Vec<u32> {
        let header = decode_leaf_header_v3(leaf_bytes).unwrap();
        let dir = decode_leaf_dir_v3_with_base(leaf_bytes, &header).unwrap();
        dir.entries.iter().map(|e| e.row_count).collect()
    }

    fn subjects(leaf_bytes: &[u8]) -> Vec<u64> {
        live_rows(leaf_bytes).into_iter().map(|row| row.0).collect()
    }

    /// A row written into a full leaflet halves it, and the halves take the
    /// rows that follow without another leaflet appearing.
    #[test]
    fn a_write_into_a_full_leaflet_halves_it() {
        let spot = RunSortOrder::Spot;
        let leaf = leaf_of(300, 100);
        assert_eq!(leaflet_rows(&leaf.0), [100, 100, 100]);

        let leaf = updated(&leaf, spot, &[rec2(1505, 1, 0, 5)], &[1], 100);
        assert_eq!(leaflet_rows(&leaf.0), [100, 51, 50, 100]);

        let leaf = updated(&leaf, spot, &[rec2(1205, 1, 0, 6)], &[1], 100);
        let leaf = updated(&leaf, spot, &[rec2(1805, 1, 0, 7)], &[1], 100);
        assert_eq!(leaflet_rows(&leaf.0), [100, 52, 51, 100]);

        let mut expected: Vec<u64> = (1..=300).map(|s| s * 10).collect();
        expected.extend([1205, 1505, 1805]);
        expected.sort_unstable();
        assert_eq!(subjects(&leaf.0), expected);
    }

    /// Rows that sort after everything in a full leaflet leave it full: the
    /// rows after them go to the leaflet they start.
    #[test]
    fn rows_appended_to_a_full_leaflet_leave_it_full() {
        let spot = RunSortOrder::Spot;
        let leaf = leaf_of(300, 100);

        let first: Vec<RunRecordV2> = (3001..=3005).map(|s| rec2(s, 1, 0, 5)).collect();
        let leaf = updated(&leaf, spot, &first, &[1; 5], 100);
        assert_eq!(leaflet_rows(&leaf.0), [100, 100, 100, 5]);

        let second: Vec<RunRecordV2> = (3006..=3008).map(|s| rec2(s, 1, 0, 6)).collect();
        let leaf = updated(&leaf, spot, &second, &[1; 3], 100);
        assert_eq!(leaflet_rows(&leaf.0), [100, 100, 100, 8]);
    }

    /// A rewritten leaf folds its small leaflets together, up to four fifths
    /// of the target, and keeps every row.
    #[test]
    fn a_rewritten_leaf_folds_its_small_leaflets() {
        let spot = RunSortOrder::Spot;
        let leaf = leaf_of(300, 10);
        assert_eq!(leaflet_rows(&leaf.0), [10; 30]);

        let leaf = updated(&leaf, spot, &[rec2(1505, 1, 0, 5)], &[1], 100);
        // The leaflet the row went to holds 11, so the second group stops at 71.
        assert_eq!(leaflet_rows(&leaf.0), [80, 71, 80, 70]);

        let mut expected: Vec<u64> = (1..=300).map(|s| s * 10).collect();
        expected.push(1505);
        expected.sort_unstable();
        assert_eq!(subjects(&leaf.0), expected);
    }

    /// Folded leaflets keep the history of each: the leaf answers at every
    /// earlier `t` as it did before the fold.
    #[test]
    fn folded_leaflets_replay_their_history() {
        let spot = RunSortOrder::Spot;
        let leaf = leaf_of(30, 10);
        // The older retraction lands in the first leaflet, the newer in the last.
        let leaf = updated(&leaf, spot, &[rec2(50, 1, 0, 5)], &[0], 10);
        let leaf = updated(&leaf, spot, &[rec2(250, 1, 0, 6)], &[0], 10);
        assert_eq!(leaflet_rows(&leaf.0), [9, 10, 9]);

        let leaf = updated(&leaf, spot, &[rec2(310, 1, 0, 7)], &[1], 100);
        assert_eq!(leaflet_rows(&leaf.0), [29]);

        let at = |t: i64| -> Vec<u64> {
            let mut rows: Vec<u64> = replayed_rows(&leaf.0, leaf.1.as_deref(), t)
                .into_iter()
                .map(|row| row.0)
                .collect();
            rows.sort_unstable();
            rows
        };
        let all: Vec<u64> = (1..=30).map(|s| s * 10).collect();
        let without = |gone: &[u64]| -> Vec<u64> {
            all.iter().copied().filter(|s| !gone.contains(s)).collect()
        };
        assert_eq!(at(4), all);
        assert_eq!(at(5), without(&[50]));
        assert_eq!(at(6), without(&[50, 250]));
        let mut latest = without(&[50, 250]);
        latest.push(310);
        assert_eq!(at(7), latest);
    }

    /// Small leaflets of different predicates stay apart: a leaflet holds one
    /// predicate in PSOT.
    #[test]
    fn small_leaflets_of_two_predicates_are_not_folded() {
        let psot = RunSortOrder::Psot;
        let mut writer = LeafWriter::new(psot, 10, 100_000, 1);
        writer.set_skip_history(true);
        for p in [1, 2] {
            for s in 1..=20 {
                writer.push_record(rec2(s * 10, p, 0, 1)).unwrap();
            }
        }
        let mut leaves = writer.finish().unwrap();
        assert_eq!(leaves.len(), 1);
        let leaf = leaves.remove(0);
        let leaf = (leaf.leaf_bytes, leaf.sidecar_bytes);
        assert_eq!(leaflet_rows(&leaf.0), [10, 10, 10, 10]);

        let leaf = updated(&leaf, psot, &[rec2(55, 1, 0, 5)], &[1], 100);
        assert_eq!(leaflet_rows(&leaf.0), [21, 20]);
        let header = decode_leaf_header_v3(&leaf.0).unwrap();
        let dir = decode_leaf_dir_v3_with_base(&leaf.0, &header).unwrap();
        let predicates: Vec<Option<u32>> = dir.entries.iter().map(|e| e.p_const).collect();
        assert_eq!(predicates, [Some(1), Some(2)]);
    }
}
