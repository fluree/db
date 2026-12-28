//! VALUES operator - injects constant solutions
//!
//! The ValuesOperator injects constant value rows into the solution stream.
//! It implements SPARQL's VALUES clause semantics:
//!
//! - For each input row × each value row, produce an output row
//! - Overlapping variables: filter out rows where values mismatch
//! - Non-clobbering: only adds NEW variables, never overwrites
//!
//! For example, `VALUES ?x ?y { (1 "a") (2 "b") }` joins each value row with input solutions, filtering on overlapping variables.

use crate::binding::{Batch, Binding};
use crate::context::ExecutionContext;
use crate::error::Result;
use crate::group_aggregate::{binding_to_group_key_normalized, CompositeGroupKey, GroupKeyOwned};
use crate::operator::{BoxedOperator, Operator, OperatorState};
use crate::var_registry::VarId;
use async_trait::async_trait;
use rustc_hash::FxHashMap;
use std::sync::Arc;

/// Below this many value rows the plain per-row scan over `value_rows` is
/// cheap enough; the hash lane only pays off when the input × values
/// product is large (a 21k-row UNWIND joined against a broad child scan
/// burned ~30 s in pairwise compatibility checks).
const VALUES_HASH_MIN_ROWS: usize = 16;

/// VALUES operator - injects constant solutions into the stream
///
/// Takes value rows with their variables and joins them with input solutions.
/// Implements SPARQL VALUES semantics with overlap compatibility checking.
pub struct ValuesOperator {
    /// Child operator providing input solutions
    child: BoxedOperator,
    /// Constant rows to inject (each row has one binding per value_var)
    value_rows: Vec<Vec<Binding>>,
    /// Output schema (union of child schema + new value vars)
    schema: Arc<[VarId]>,
    /// Operator state
    state: OperatorState,
    /// Mapping: for each value_var, its position in child schema (None if new var)
    overlap_positions: Vec<Option<usize>>,
    /// Reverse mapping: child column index → index into `overlap_positions` / `value_rows`.
    /// Pre-computed at construction for O(1) lookup in `merge_rows`.
    child_col_to_val_idx: std::collections::HashMap<usize, usize>,
    /// Hash lane over `value_rows`, keyed on the overlapping columns'
    /// representation-normalized keys. Built lazily on the first batch
    /// (normalization needs the execution context) when there is at least
    /// one overlap and [`VALUES_HASH_MIN_ROWS`]+ value rows. A hash hit is
    /// only a PREFILTER — every candidate still passes `is_compatible`, so
    /// the lane can never admit a wrong row; rows that could produce hash
    /// false-negatives are excluded up front (see `hash_fragile`).
    value_index: Option<FxHashMap<CompositeGroupKey, Vec<usize>>>,
    /// Value rows the hash cannot key exactly (an unbound/poisoned overlap
    /// binding is a wildcard; Iri/IriMatch compare through SID decoding) —
    /// always scanned per input row alongside any hash bucket.
    fallback_value_rows: Vec<usize>,
    /// The hash lane for input rows the id lane cannot key: those with an
    /// `Iri`/`IriMatch` overlap binding, which every row of a dataset
    /// spanning ledgers carries. Built on the first such row, so a plan that
    /// never meets one pays nothing; reset at each open.
    iri_lane: std::sync::OnceLock<IriLane>,
    /// The hash lane for input rows whose overlap bindings are all decoded
    /// subjects (`Sid`) where the id lane keys through the store's
    /// dictionaries: there each such row would key by a reverse dictionary
    /// lookup, as rows a `GRAPH` body over another ledger hands to the default
    /// graph are. A ledger codes an IRI one way, so a decoded subject keys by
    /// its `Sid` exactly, and so do the value rows. Built on the first such
    /// row; reset at each open.
    sid_lane: std::sync::OnceLock<IriLane>,
}

/// [`ValuesOperator::iri_lane`] and [`ValuesOperator::sid_lane`]: the value
/// rows keyed as the lane keys its input rows (an entity by its IRI, or a
/// decoded subject by its `Sid`). A prefilter like the id lane: every
/// candidate still passes `is_compatible`.
struct IriLane {
    index: FxHashMap<CompositeGroupKey, Vec<usize>>,
    /// Value rows the lane cannot key, scanned beside each bucket.
    fallback: Vec<usize>,
}

/// Binding classes whose VALUES compatibility goes through decode-based
/// comparison (`Sid` vs `Iri`/`IriMatch`), which a normalized hash key
/// cannot reproduce — such rows keep the scan path.
fn hash_fragile(b: &Binding) -> bool {
    matches!(b, Binding::Iri(_) | Binding::IriMatch { .. })
}

/// `b`'s key in the IRI lane, or `None` when the lane cannot key it exactly
/// (unbound, an encoded id, a path, ...), which leaves its row to the scan.
///
/// An entity keys by its IRI: an `Iri`/`IriMatch` by the one it carries, a
/// `Sid` by the one the active snapshot decodes it to — the decode
/// [`bindings_compatible_for_values`] compares a `Sid` with an IRI through —
/// so every pair of entities that compares equal shares a key. A literal keys
/// as the id lane keys it, and never equals an entity.
fn iri_lane_key(
    b: &Binding,
    ctx: &ExecutionContext<'_>,
    dicts: Option<crate::object_binding::TermDicts<'_>>,
    gv: Option<&fluree_db_binary_index::TermView>,
) -> Result<Option<GroupKeyOwned>> {
    Ok(match b {
        Binding::Iri(iri) | Binding::IriMatch { iri, .. } => {
            Some(GroupKeyOwned::MaterializedSid(0, Arc::clone(iri)))
        }
        Binding::Sid { sid, .. } => ctx
            .active_snapshot
            .decode_sid(sid)
            .map(|iri| GroupKeyOwned::MaterializedSid(0, Arc::from(iri))),
        Binding::Lit { .. } | Binding::EncodedLit { .. } => {
            Some(binding_to_group_key_normalized(b, dicts, gv)?)
        }
        _ => None,
    })
}

impl ValuesOperator {
    /// Create a new VALUES operator
    ///
    /// # Arguments
    ///
    /// * `child` - Child operator providing input solutions
    /// * `value_vars` - Variables being defined by VALUES
    /// * `value_rows` - Constant rows (each row has bindings for value_vars in order)
    pub fn new(
        child: BoxedOperator,
        value_vars: Vec<VarId>,
        value_rows: Vec<Vec<Binding>>,
    ) -> Self {
        let child_schema = child.schema();

        // Compute overlap positions: for each value_var, where is it in child schema?
        let overlap_positions: Vec<Option<usize>> = value_vars
            .iter()
            .map(|var| child_schema.iter().position(|v| v == var))
            .collect();

        // Build output schema: child schema + any new vars from value_vars
        let mut output_vars: Vec<VarId> = child_schema.to_vec();

        for (i, &var) in value_vars.iter().enumerate() {
            if overlap_positions[i].is_none() {
                // This is a new variable
                output_vars.push(var);
            }
        }

        let schema = Arc::from(output_vars.into_boxed_slice());

        // Pre-compute reverse map: child column → value_rows index.
        // Used in `merge_rows` to fill unbound overlap vars in O(1).
        let child_col_to_val_idx: std::collections::HashMap<usize, usize> = overlap_positions
            .iter()
            .enumerate()
            .filter_map(|(val_idx, pos)| pos.map(|col| (col, val_idx)))
            .collect();

        Self {
            child,
            value_rows,
            schema,
            state: OperatorState::Created,
            overlap_positions,
            child_col_to_val_idx,
            value_index: None,
            fallback_value_rows: Vec::new(),
            iri_lane: std::sync::OnceLock::new(),
            sid_lane: std::sync::OnceLock::new(),
        }
    }

    /// Check if a value row is compatible with an input row
    ///
    /// Returns false if any overlapping variable has a mismatched value.
    fn is_compatible(
        &self,
        ctx: &ExecutionContext<'_>,
        norm: &Option<crate::object_binding::EqualityNorm>,
        input_row: &[&Binding],
        value_row: &[Binding],
    ) -> Result<bool> {
        for (val_idx, overlap_pos) in self.overlap_positions.iter().enumerate() {
            if let Some(child_pos) = overlap_pos {
                // This value var exists in child schema - check compatibility
                let child_val = input_row[*child_pos];
                let values_val = &value_row[val_idx];

                // Skip if either side is effectively unbound (compatible with anything).
                // Poisoned arises from failed OPTIONAL — semantically unbound for VALUES.
                if child_val.is_unbound_or_poisoned() || values_val.is_unbound_or_poisoned() {
                    continue;
                }

                // Both bound - must be compatible.
                //
                // Special case: VALUES may contain SID-encoded IRIs (single-ledger lowering),
                // while dataset execution can produce `IriMatch` bindings. We treat
                // Sid vs IriMatch/Iri as comparable by decoding the SID using the
                // primary db in the execution context.
                if !bindings_compatible_for_values(ctx, norm, child_val, values_val)? {
                    return Ok(false);
                }
            }
        }
        Ok(true)
    }

    /// Where every scanned reference carries its ledger
    /// ([`ExecutionContext::stamps_written_iris`]) a VALUES cell does too. Cells
    /// were lowered against the requesting query's snapshot, so they are stamped
    /// in THAT ledger: in a SERVICE body a raw `Sid` would be decoded through
    /// the target's table at the boundary.
    fn stamp_value_rows(&mut self, ctx: &ExecutionContext<'_>) {
        let requester: Arc<str> = Arc::from(ctx.original_snapshot.ledger_id.as_str());
        for row in &mut self.value_rows {
            for cell in row.iter_mut() {
                if let Binding::Sid { sid, .. } = cell {
                    if let Some(iri) = ctx.original_snapshot.decode_sid(sid) {
                        *cell = Binding::iri_match(iri, sid.clone(), Arc::clone(&requester));
                    }
                }
            }
        }
    }

    /// Build the value-row hash lane (see the field docs). Called once per
    /// open, on the first batch.
    fn build_value_index(&mut self, ctx: &ExecutionContext<'_>) -> Result<()> {
        let has_overlap = self.overlap_positions.iter().any(Option::is_some);
        if !has_overlap || self.value_rows.len() < VALUES_HASH_MIN_ROWS {
            return Ok(());
        }
        let norm = crate::object_binding::equality_norm(ctx);
        let (dicts, gv) = crate::object_binding::EqualityNorm::parts(&norm);
        let mut index: FxHashMap<CompositeGroupKey, Vec<usize>> = FxHashMap::default();
        let mut fallback: Vec<usize> = Vec::new();
        'rows: for (i, row) in self.value_rows.iter().enumerate() {
            let mut keys = Vec::new();
            for (val_idx, overlap_pos) in self.overlap_positions.iter().enumerate() {
                if overlap_pos.is_none() {
                    continue;
                }
                let b = &row[val_idx];
                if b.is_unbound_or_poisoned() || hash_fragile(b) {
                    fallback.push(i);
                    continue 'rows;
                }
                keys.push(binding_to_group_key_normalized(b, dicts, gv)?);
            }
            index.entry(CompositeGroupKey(keys)).or_default().push(i);
        }
        self.fallback_value_rows = fallback;
        self.value_index = Some(index);
        Ok(())
    }

    /// Build the IRI lane (see [`Self::iri_lane`]). A value row whose key
    /// cannot be read is left to the scan, which compares it exactly.
    #[inline(never)]
    fn build_iri_index(&self, ctx: &ExecutionContext<'_>) -> IriLane {
        let norm = crate::object_binding::equality_norm(ctx);
        let (dicts, gv) = crate::object_binding::EqualityNorm::parts(&norm);
        let mut index: FxHashMap<CompositeGroupKey, Vec<usize>> = FxHashMap::default();
        let mut fallback: Vec<usize> = Vec::new();
        'rows: for (i, row) in self.value_rows.iter().enumerate() {
            let mut keys = Vec::new();
            for (val_idx, overlap_pos) in self.overlap_positions.iter().enumerate() {
                if overlap_pos.is_none() {
                    continue;
                }
                match iri_lane_key(&row[val_idx], ctx, dicts, gv) {
                    Ok(Some(key)) => keys.push(key),
                    Ok(None) | Err(_) => {
                        fallback.push(i);
                        continue 'rows;
                    }
                }
            }
            index.entry(CompositeGroupKey(keys)).or_default().push(i);
        }
        IriLane { index, fallback }
    }

    /// The candidates the IRI lane gives `input_row` (its bucket and the
    /// lane's fallback), or `None` when one of the row's overlap bindings has
    /// no IRI-lane key, so the row scans every value row. Out of line: it runs
    /// only for rows the id lane cannot key, and the join's loop over the
    /// value rows stays compact without it.
    #[inline(never)]
    fn iri_lane_bucket<'s>(
        &'s self,
        ctx: &ExecutionContext<'_>,
        input_row: &[&Binding],
        dicts: Option<crate::object_binding::TermDicts<'_>>,
        gv: Option<&fluree_db_binary_index::TermView>,
    ) -> Result<Option<(&'s [usize], &'s [usize])>> {
        let mut keys = Vec::new();
        for overlap_pos in self.overlap_positions.iter().flatten() {
            match iri_lane_key(input_row[*overlap_pos], ctx, dicts, gv)? {
                Some(key) => keys.push(key),
                None => return Ok(None),
            }
        }
        let lane = self.iri_lane.get_or_init(|| {
            crate::fast_path_outcome::stamp_fast_path(
                "values_iri_lane",
                crate::fast_path_outcome::FastPathOutcome::Proceed,
            );
            self.build_iri_index(ctx)
        });
        Ok(Some((
            lane.index
                .get(&CompositeGroupKey(keys))
                .map_or(&[][..], Vec::as_slice),
            lane.fallback.as_slice(),
        )))
    }

    /// Whether `input_row` takes the `Sid` lane ([`Self::sid_lane`]): the id
    /// lane keys through the store's dictionaries (`dicts`), and every
    /// overlap binding of the row is a decoded subject.
    #[inline]
    fn takes_sid_lane(
        &self,
        input_row: &[&Binding],
        dicts: Option<crate::object_binding::TermDicts<'_>>,
    ) -> bool {
        dicts.is_some()
            && self
                .overlap_positions
                .iter()
                .flatten()
                .all(|pos| matches!(input_row[*pos], Binding::Sid { .. }))
    }

    /// The candidates the `Sid` lane gives `input_row`, every overlap binding
    /// of which is a decoded subject ([`Self::takes_sid_lane`]): the value rows
    /// with the same `Sid`s, and those the lane cannot key. Out of line, as
    /// [`Self::iri_lane_bucket`] is.
    #[inline(never)]
    fn sid_lane_bucket<'s>(&'s self, input_row: &[&Binding]) -> (&'s [usize], &'s [usize]) {
        let keys = self
            .overlap_positions
            .iter()
            .flatten()
            .map(|pos| crate::group_aggregate::binding_to_group_key_owned(input_row[*pos]))
            .collect();
        let lane = self.sid_lane.get_or_init(|| {
            crate::fast_path_outcome::stamp_fast_path(
                "values_sid_lane",
                crate::fast_path_outcome::FastPathOutcome::Proceed,
            );
            self.build_sid_index()
        });
        (
            lane.index
                .get(&CompositeGroupKey(keys))
                .map_or(&[][..], Vec::as_slice),
            lane.fallback.as_slice(),
        )
    }

    /// Build the `Sid` lane: a value row whose overlap bindings are all
    /// decoded subjects keys by them; every other is scanned beside each
    /// bucket (an unbound binding matches anything, and an IRI or encoded
    /// form compares through decoding).
    #[inline(never)]
    fn build_sid_index(&self) -> IriLane {
        let mut index: FxHashMap<CompositeGroupKey, Vec<usize>> = FxHashMap::default();
        let mut fallback: Vec<usize> = Vec::new();
        'rows: for (i, row) in self.value_rows.iter().enumerate() {
            let mut keys = Vec::new();
            for (val_idx, overlap_pos) in self.overlap_positions.iter().enumerate() {
                if overlap_pos.is_none() {
                    continue;
                }
                let b = &row[val_idx];
                if !matches!(b, Binding::Sid { .. }) {
                    fallback.push(i);
                    continue 'rows;
                }
                keys.push(crate::group_aggregate::binding_to_group_key_owned(b));
            }
            index.entry(CompositeGroupKey(keys)).or_default().push(i);
        }
        IriLane { index, fallback }
    }

    /// Merge an input row with a compatible value row
    ///
    /// Produces an output row with all child columns plus new value columns.
    /// For overlap variables, if the child has an unbound/poisoned value but the
    /// VALUES row has a concrete value, the VALUES value is used (fills in the gap).
    fn merge_rows(&self, input_row: &[&Binding], value_row: &[Binding]) -> Vec<Binding> {
        let mut output = Vec::with_capacity(self.schema.len());

        // Copy child columns, filling unbound overlap vars from VALUES row.
        // The `child_col_to_val_idx` map gives O(1) lookup for overlap vars.
        for (col, binding) in input_row.iter().enumerate() {
            if binding.is_unbound_or_poisoned() {
                if let Some(&val_idx) = self.child_col_to_val_idx.get(&col) {
                    let values_val = &value_row[val_idx];
                    if !values_val.is_unbound_or_poisoned() {
                        output.push(values_val.clone());
                        continue;
                    }
                }
            }
            output.push((*binding).clone());
        }

        // Then, add new value columns (vars not in child schema)
        for (i, overlap_pos) in self.overlap_positions.iter().enumerate() {
            if overlap_pos.is_none() {
                // This is a new variable - add its value
                output.push(value_row[i].clone());
            }
        }

        output
    }
}

#[async_trait]
impl Operator for ValuesOperator {
    fn plan_children(&self) -> Vec<crate::plan_node::PlanChild<'_>> {
        vec![crate::plan_node::PlanChild::child(self.child.as_ref())]
    }
    fn children_mut(&mut self) -> Vec<&mut crate::operator::BoxedOperator> {
        vec![&mut self.child]
    }
    fn schema(&self) -> &[VarId] {
        &self.schema
    }

    async fn open(&mut self, ctx: &ExecutionContext<'_>) -> Result<()> {
        self.child.open(ctx).await?;
        self.state = OperatorState::Open;
        self.value_index = None;
        self.fallback_value_rows.clear();
        self.iri_lane = std::sync::OnceLock::new();
        self.sid_lane = std::sync::OnceLock::new();
        if ctx.stamps_written_iris() {
            self.stamp_value_rows(ctx);
        }
        self.build_value_index(ctx)?;
        Ok(())
    }

    async fn next_batch(&mut self, ctx: &ExecutionContext<'_>) -> Result<Option<Batch>> {
        if self.state != OperatorState::Open {
            return Ok(None);
        }

        // Get next batch from child
        let input_batch = match self.child.next_batch(ctx).await? {
            Some(b) => b,
            None => {
                self.state = OperatorState::Exhausted;
                return Ok(None);
            }
        };

        if input_batch.is_empty() {
            // Return empty batch with our schema
            return Ok(Some(Batch::empty(self.schema.clone())?));
        }

        // Handle special case: no value rows means no output
        if self.value_rows.is_empty() {
            return Ok(Some(Batch::empty(self.schema.clone())?));
        }

        // Build output: for each input row × each value row, check compatibility.
        // The nested match is O(input_rows × value_rows); when a VALUES set is joined
        // against a large (e.g. un-lowered graph-source) child, that product can burn
        // a long uncancelled stretch. Poll cancellation per batch so a deadline /
        // RSS-watchdog signal stops it (W4-3: the round-3b #9 VALUES-over-GlJournal
        // shape). Plain `check_cancelled` — this operator streams and retains no
        // buffer beyond the current batch, so it needs no memory-budget checkpoint.
        ctx.check_cancelled()?;
        // Charge the join's row work here at the batch boundary (one call per
        // input batch, not per row — hot-loop purity): each input row costs
        // one `PER_ROW_MICRO_FUEL` unit. Without this, a VALUES joined
        // against a large child did unbounded in-memory work while reporting
        // floor-level fuel, invisible to `max_fuel` limits.
        ctx.tracker.consume_fuel(
            input_batch.len() as u64 * fluree_db_core::tracking::schedule::PER_ROW_MICRO_FUEL,
        )?;
        let num_cols = self.schema.len();
        let child_num_cols = self.child.schema().len();
        let max_rows = input_batch.len() * self.value_rows.len();
        let mut columns: Vec<Vec<Binding>> = (0..num_cols)
            .map(|_| Vec::with_capacity(max_rows))
            .collect();

        let norm = crate::object_binding::equality_norm(ctx);
        let (dicts, gv) = crate::object_binding::EqualityNorm::parts(&norm);
        for row_idx in 0..input_batch.len() {
            // Get input row as slice of references
            let input_row: Vec<&Binding> = (0..child_num_cols)
                .map(|col| input_batch.get_by_col(row_idx, col))
                .collect();

            // Hash lane: probe only the value rows sharing this row's
            // normalized overlap key (plus the wildcard/fragile fallback
            // set). A hash hit still passes through `is_compatible`, so
            // this only ever removes provably-mismatching candidates. A
            // row whose own overlap bindings are unbound keys nothing
            // exactly — it scans the full set like before — and one with an
            // `Iri`/`IriMatch` binding takes the IRI lane. A row of decoded
            // subjects, which this lane would key by dictionary lookups, takes
            // the `Sid` lane.
            let mut bucket: Option<(&[usize], &[usize])> = None;
            if self.value_index.is_some() && self.takes_sid_lane(&input_row, dicts) {
                bucket = Some(self.sid_lane_bucket(&input_row));
            } else if let Some(index) = self.value_index.as_ref() {
                let mut keys = Some(Vec::new());
                let mut iri_lane = false;
                for overlap_pos in self.overlap_positions.iter().flatten() {
                    let b = input_row[*overlap_pos];
                    if b.is_unbound_or_poisoned() || hash_fragile(b) {
                        iri_lane = hash_fragile(b);
                        keys = None;
                        break;
                    }
                    if let Some(keys) = keys.as_mut() {
                        keys.push(binding_to_group_key_normalized(b, dicts, gv)?);
                    }
                }
                bucket = keys.map(|keys| {
                    (
                        index
                            .get(&CompositeGroupKey(keys))
                            .map_or(&[][..], Vec::as_slice),
                        self.fallback_value_rows.as_slice(),
                    )
                });
                if iri_lane {
                    bucket = self.iri_lane_bucket(ctx, &input_row, dicts, gv)?;
                }
            }

            let check_and_merge =
                |value_row: &[Binding], columns: &mut Vec<Vec<Binding>>| -> Result<()> {
                    if self.is_compatible(ctx, &norm, &input_row, value_row)? {
                        let merged = self.merge_rows(&input_row, value_row);
                        for (col_idx, binding) in merged.into_iter().enumerate() {
                            columns[col_idx].push(binding);
                        }
                    }
                    Ok(())
                };

            if let Some((bucket, fallback)) = bucket {
                // Emit candidates in original value-row order (bucket and
                // fallback are each ascending; merging them keeps the scan
                // path's output order byte-identical).
                let mut idxs: Vec<usize> = bucket.iter().chain(fallback).copied().collect();
                idxs.sort_unstable();
                for i in idxs {
                    check_and_merge(&self.value_rows[i], &mut columns)?;
                }
            } else {
                for value_row in &self.value_rows {
                    check_and_merge(value_row, &mut columns)?;
                }
            }
        }

        if columns.first().map(std::vec::Vec::is_empty).unwrap_or(true) {
            // No compatible rows - return empty batch
            return Ok(Some(Batch::empty(self.schema.clone())?));
        }

        Ok(Some(Batch::new(self.schema.clone(), columns)?))
    }

    fn close(&mut self) {
        self.child.close();
        self.state = OperatorState::Closed;
    }

    fn estimated_rows(&self) -> Option<usize> {
        // Estimate: child rows * value rows (upper bound, actual may be less due to filtering)
        self.child
            .estimated_rows()
            .map(|r| r * self.value_rows.len())
    }
}

fn bindings_compatible_for_values(
    ctx: &ExecutionContext<'_>,
    norm: &Option<crate::object_binding::EqualityNorm>,
    a: &Binding,
    b: &Binding,
) -> Result<bool> {
    // Encoded scan output vs decoded VALUES constants, and arena-backed
    // NUM_BIG scan output vs a decoded decimal/bigint constant: one term in
    // two forms, compared the way every equality surface compares them.
    if crate::object_binding::same_term(a, b, norm)? {
        return Ok(true);
    }

    Ok(match (a, b) {
        // Compare SID to IRI-bearing bindings by decoding SID via primary db.
        (Binding::Sid { sid, .. }, Binding::Iri(iri) | Binding::IriMatch { iri, .. })
        | (Binding::Iri(iri) | Binding::IriMatch { iri, .. }, Binding::Sid { sid, .. }) => ctx
            .active_snapshot
            .decode_sid(sid)
            .map(|decoded| decoded == iri.as_ref())
            .unwrap_or(false),
        _ => false,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use fluree_db_core::{FlakeValue, Sid};

    fn xsd_long() -> Sid {
        Sid::new(2, "long")
    }

    fn xsd_string() -> Sid {
        Sid::new(2, "string")
    }

    #[test]
    fn test_values_operator_schema_no_overlap() {
        // Child has ?a, VALUES adds ?x ?y
        let child_schema: Arc<[VarId]> = Arc::from(vec![VarId(0)].into_boxed_slice());
        let child = Box::new(TestEmptyWithSchema {
            schema: child_schema,
        });

        let value_vars = vec![VarId(1), VarId(2)];
        let value_rows = vec![vec![
            Binding::lit(FlakeValue::Long(1), xsd_long()),
            Binding::lit(FlakeValue::String("a".into()), xsd_string()),
        ]];

        let op = ValuesOperator::new(child, value_vars, value_rows);

        // Output schema should be [?a, ?x, ?y]
        assert_eq!(op.schema().len(), 3);
        assert_eq!(op.schema()[0], VarId(0));
        assert_eq!(op.schema()[1], VarId(1));
        assert_eq!(op.schema()[2], VarId(2));
    }

    #[test]
    fn test_values_operator_schema_with_overlap() {
        // Child has ?a ?b, VALUES uses ?a ?c (overlap on ?a)
        let child_schema: Arc<[VarId]> = Arc::from(vec![VarId(0), VarId(1)].into_boxed_slice());
        let child = Box::new(TestEmptyWithSchema {
            schema: child_schema,
        });

        let value_vars = vec![VarId(0), VarId(2)]; // ?a overlaps, ?c is new
        let value_rows = vec![vec![
            Binding::lit(FlakeValue::Long(1), xsd_long()),
            Binding::lit(FlakeValue::Long(100), xsd_long()),
        ]];

        let op = ValuesOperator::new(child, value_vars, value_rows);

        // Output schema should be [?a, ?b, ?c] - no duplicates
        assert_eq!(op.schema().len(), 3);
        assert_eq!(op.schema()[0], VarId(0)); // ?a
        assert_eq!(op.schema()[1], VarId(1)); // ?b
        assert_eq!(op.schema()[2], VarId(2)); // ?c
    }

    #[test]
    fn test_values_operator_compatibility_check() {
        // Test the compatibility logic directly
        use crate::var_registry::VarRegistry;
        use fluree_db_core::LedgerSnapshot;

        let vars = VarRegistry::new();
        let snapshot = LedgerSnapshot::genesis("values-test:main");
        let ctx = ExecutionContext::new(&snapshot, &vars);

        let child_schema: Arc<[VarId]> = Arc::from(vec![VarId(0)].into_boxed_slice());
        let child = Box::new(TestEmptyWithSchema {
            schema: child_schema,
        });

        let value_vars = vec![VarId(0), VarId(1)]; // ?a overlaps
        let value_rows = vec![vec![
            Binding::lit(FlakeValue::Long(10), xsd_long()),
            Binding::lit(FlakeValue::Long(20), xsd_long()),
        ]];

        let op = ValuesOperator::new(child, value_vars, value_rows);

        // Compatible: child has 10, values has 10
        let binding_10 = Binding::lit(FlakeValue::Long(10), xsd_long());
        let input_row = vec![&binding_10];
        assert!(op
            .is_compatible(
                &ctx,
                &None,
                &input_row,
                &[
                    Binding::lit(FlakeValue::Long(10), xsd_long()),
                    Binding::lit(FlakeValue::Long(20), xsd_long())
                ]
            )
            .unwrap());

        // Incompatible: child has 10, values has 99
        let binding_10 = Binding::lit(FlakeValue::Long(10), xsd_long());
        let input_row = vec![&binding_10];
        assert!(!op
            .is_compatible(
                &ctx,
                &None,
                &input_row,
                &[
                    Binding::lit(FlakeValue::Long(99), xsd_long()),
                    Binding::lit(FlakeValue::Long(20), xsd_long())
                ]
            )
            .unwrap());

        // Compatible: child is Unbound (matches anything)
        let unbound = Binding::Unbound;
        let input_row = vec![&unbound];
        assert!(op
            .is_compatible(
                &ctx,
                &None,
                &input_row,
                &[
                    Binding::lit(FlakeValue::Long(99), xsd_long()),
                    Binding::lit(FlakeValue::Long(20), xsd_long())
                ]
            )
            .unwrap());
    }

    // Helper struct for testing: an operator with a specific schema that returns empty
    struct TestEmptyWithSchema {
        schema: Arc<[VarId]>,
    }

    #[async_trait]
    impl Operator for TestEmptyWithSchema {
        fn schema(&self) -> &[VarId] {
            &self.schema
        }

        async fn open(&mut self, _ctx: &ExecutionContext<'_>) -> Result<()> {
            Ok(())
        }

        async fn next_batch(&mut self, _ctx: &ExecutionContext<'_>) -> Result<Option<Batch>> {
            Ok(None)
        }

        fn close(&mut self) {}
    }
}
