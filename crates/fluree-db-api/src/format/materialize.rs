//! Shared late-materialization helpers for encoded bindings.
//!
//! Binary index scan operators can emit `Binding::Encoded*` values for performance (late
//! materialization). Formatters should materialize these bindings using the `BinaryIndexStore`
//! attached to `QueryResult` before attempting to interpret them.

use super::{FormatError, Result};
use crate::QueryResult;
use fluree_db_binary_index::BinaryGraphView;
use fluree_db_query::binding::Binding;

/// Materialize an encoded binding to a concrete `Binding` (Sid/Lit/etc).
///
/// If `binding` is not encoded, this returns a clone of the binding.
///
/// # Errors
///
/// - If an encoded binding is encountered but `result.binary_graph` is `None`
/// - If the binary store cannot resolve the encoded IDs
pub(crate) fn materialize_binding(result: &QueryResult, binding: &Binding) -> Result<Binding> {
    materialize_with_graph(result.binary_graph.as_ref(), binding)
}

/// [`materialize_binding`] for callers holding the binary graph directly
/// rather than a whole `QueryResult`.
pub(crate) fn materialize_with_graph(
    gv: Option<&BinaryGraphView>,
    binding: &Binding,
) -> Result<Binding> {
    if !binding.is_encoded() {
        return Ok(binding.clone());
    }

    let gv = gv.ok_or_else(|| {
        FormatError::InvalidBinding(
            "Encountered encoded binding during formatting but QueryResult has no binary_graph"
                .to_string(),
        )
    })?;

    fluree_db_query::decode_binding(binding, gv.terms()).map_err(|e| {
        FormatError::InvalidBinding(format!("Failed to materialize encoded binding: {e}"))
    })
}
