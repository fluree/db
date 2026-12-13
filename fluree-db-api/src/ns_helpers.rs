//! Namespace reconciliation helpers shared across load paths.
//!
//! These helpers deduplicate the pattern of syncing namespace codes between
//! a `BinaryIndexStore` (index root) and a `LedgerSnapshot` (commit chain),
//! enforcing that the commit chain is the namespace source of truth and that
//! the bimap uniqueness / immutability invariant holds.

use crate::error::{ApiError, Result};
use fluree_db_binary_index::BinaryIndexStore;
use fluree_db_core::LedgerSnapshot;
use fluree_db_ledger::LedgerState;

/// Put a loaded `BinaryIndexStore` and its `LedgerSnapshot` on one namespace
/// table: the snapshot's, which the store then shares.
///
/// The snapshot is loaded from the store's root and replays the commits past
/// it, so its table holds the root's. An entry of the root's it lacks is
/// registered first; one it names otherwise is an `Err` (an indexer or
/// publisher bug, or storage corruption).
pub fn sync_store_and_snapshot_ns(
    store: &mut BinaryIndexStore,
    snapshot: &mut LedgerSnapshot,
) -> Result<()> {
    if store.namespaces().id() == snapshot.namespaces().id() {
        return Ok(());
    }
    for (code, prefix) in store.namespaces().iter() {
        if snapshot.namespaces().prefix(code) == Some(prefix) {
            continue;
        }
        snapshot
            .insert_namespace_code(code, prefix.to_string())
            .map_err(|e| {
                ApiError::internal(format!(
                    "namespace reconciliation failure: the index root and the commit chain \
                     disagree ({e}) — possible indexer/publisher bug"
                ))
            })?;
    }
    store
        .adopt_namespaces(snapshot.shared_namespaces())
        .map_err(|e| ApiError::internal(format!("namespace reconciliation failure: {e}")))
}

/// Whether the state's store reads a namespace table older than its
/// snapshot's: commits since the store was loaded registered a namespace.
pub fn binary_store_missing_snapshot_namespaces(state: &LedgerState) -> bool {
    let Some(store) = state
        .binary_store
        .as_ref()
        .and_then(|te| te.0.downcast_ref::<BinaryIndexStore>())
    else {
        return false;
    };
    store.namespaces().id() != state.snapshot.namespaces().id()
}
