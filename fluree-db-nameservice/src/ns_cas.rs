//! Name bindings, the dropped-ledger registry, and fenced branch-record
//! writes over any [`StorageCas`], shared by the file and storage-backed
//! nameservices.
//!
//! A binding or registry entry is a small JSON file holding a version and
//! the value. Deleting it leaves the file as a tombstone with the version,
//! so versions never repeat for a key.
//!
//! A branch record is two files: the main record and its index file. The
//! fence is in both, and a deleted record stays as a tombstone.

use crate::binding::{FenceOutcome, RegistryCas, Versioned};
use crate::ns_format::{
    ns_context, IndexRef, NsFileV2, NsIndexFileV2, STATUS_DELETED, STATUS_FROZEN,
};
use crate::{
    deserialize_json, serialize_json, CasResult, Fence, NameServiceError, NsRecord, RefValue,
    Result,
};
use fluree_db_core::{CasAction, CasOutcome, StorageCas, StorageRead};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

#[derive(Serialize, Deserialize)]
struct VersionedFile<T> {
    v: u64,
    #[serde(default = "Option::default", skip_serializing_if = "Option::is_none")]
    value: Option<T>,
}

impl<T> VersionedFile<T> {
    fn live(self) -> Option<Versioned<T>> {
        let version = self.v;
        self.value.map(|value| Versioned { value, version })
    }
}

async fn read_bytes<S: StorageRead + ?Sized>(storage: &S, key: &str) -> Result<Option<Vec<u8>>> {
    match storage.read_bytes(key).await {
        Ok(bytes) => Ok(Some(bytes)),
        Err(fluree_db_core::Error::NotFound(_)) => Ok(None),
        Err(e) => Err(NameServiceError::storage(format!(
            "Failed to read {key}: {e}"
        ))),
    }
}

/// The live item at `key`, if any.
pub(crate) async fn read_versioned<S, T>(storage: &S, key: &str) -> Result<Option<Versioned<T>>>
where
    S: StorageRead + ?Sized,
    T: DeserializeOwned,
{
    let Some(bytes) = read_bytes(storage, key).await? else {
        return Ok(None);
    };
    let file: VersionedFile<T> = serde_json::from_slice(&bytes)?;
    Ok(file.live())
}

/// Compare-and-swap the item at `key`; see
/// [`LedgerRegistry`](crate::LedgerRegistry) for the arguments.
pub(crate) async fn cas_versioned<S, T>(
    storage: &S,
    key: &str,
    expected: Option<u64>,
    new: Option<&T>,
) -> Result<RegistryCas<T>>
where
    S: StorageCas + ?Sized,
    T: Serialize + DeserializeOwned + Clone + Send + Sync + 'static,
{
    let written = Arc::new(AtomicU64::new(0));
    let in_cas = Arc::clone(&written);
    let new_value = new.cloned();
    let outcome = storage
        .compare_and_swap(key, move |bytes| {
            let current: Option<VersionedFile<T>> = bytes.map(deserialize_json).transpose()?;
            let live_version = current.as_ref().and_then(|f| f.value.as_ref().map(|_| f.v));
            if live_version != expected {
                return Ok(CasAction::Abort(current.and_then(VersionedFile::live)));
            }
            let v = current.as_ref().map_or(1, |f| f.v + 1);
            in_cas.store(v, Ordering::SeqCst);
            let file = VersionedFile {
                v,
                value: new_value.clone(),
            };
            Ok(CasAction::Write(serialize_json(&file)?))
        })
        .await?;
    Ok(match outcome {
        CasOutcome::Written => RegistryCas::Updated {
            version: new.map(|_| written.load(Ordering::SeqCst)),
        },
        CasOutcome::Aborted(actual) => RegistryCas::Conflict { actual },
    })
}

/// Where a branch record's two files live.
#[derive(Clone, Copy)]
pub(crate) struct RecordKeys<'a> {
    pub main: &'a str,
    pub index: &'a str,
}

async fn read_record<S: StorageRead + ?Sized>(
    storage: &S,
    keys: RecordKeys<'_>,
) -> Result<Option<NsRecord>> {
    let Some(bytes) = read_bytes(storage, keys.main).await? else {
        return Ok(None);
    };
    // A graph source shares the key space: its file is not a ledger record.
    if !crate::ns_format::is_ledger_main_record(&bytes) {
        return Ok(None);
    }
    let main: NsFileV2 = serde_json::from_slice(&bytes)?;
    let Some(ledger_id) =
        crate::ns_format::persisted_ledger_id(&main.ledger.id, &main.branch, keys.main)
    else {
        return Ok(None);
    };
    let index = match read_bytes(storage, keys.index).await? {
        Some(bytes) => Some(serde_json::from_slice::<NsIndexFileV2>(&bytes)?),
        None => None,
    };
    main.into_record(ledger_id, index)
}

/// The record as stored, live or not; `None` for no file or a tombstone.
pub(crate) async fn raw_record<S: StorageRead + ?Sized>(
    storage: &S,
    keys: RecordKeys<'_>,
) -> Result<Option<NsRecord>> {
    read_record(storage, keys).await
}

fn empty_index_file(fence: Option<Fence>, frozen: bool) -> NsIndexFileV2 {
    NsIndexFileV2 {
        context: ns_context(),
        index: IndexRef { cid: None, t: 0 },
        index_seq: 0,
        fence,
        frozen,
        extra: Default::default(),
    }
}

/// Insert `record` unless a live record holds the key; see
/// [`BranchRecordStore::insert_record`](crate::BranchRecordStore::insert_record).
///
/// The record is created first, and only its creator then resets the index
/// file to its fence, so an insert that loses the race never touches the
/// winner's index file. Until the reset, an index file an earlier
/// incarnation left does not merge into the new record, since reads take an
/// index file only under the record's own fence. An insert repeated under
/// the fence the record already carries redoes the reset, which finishes one
/// a crash interrupted.
pub(crate) async fn insert_record<S>(
    storage: &S,
    keys: RecordKeys<'_>,
    record: &NsRecord,
) -> Result<Option<NsRecord>>
where
    S: StorageCas + StorageRead + ?Sized,
{
    let existing = match read_record(storage, keys).await? {
        None => {
            let main_bytes = serialize_json(&NsFileV2::for_record(record))?;
            let outcome = storage
                .compare_and_swap(keys.main, move |bytes| {
                    if bytes.is_some_and(|b| !crate::ns_format::is_ledger_main_record(b)) {
                        return Ok(CasAction::Abort(()));
                    }
                    let current: Option<NsFileV2> = bytes.map(deserialize_json).transpose()?;
                    match current {
                        Some(file) if !file.is_deleted() => Ok(CasAction::Abort(())),
                        _ => Ok(CasAction::Write(main_bytes.clone())),
                    }
                })
                .await?;
            match outcome {
                CasOutcome::Written => {
                    reset_index_file(storage, keys, record.fence).await?;
                    return Ok(None);
                }
                // Held by a live record, or by something no ledger record
                // reads from: a graph source, or a record whose id no longer
                // parses. Neither is replaced.
                CasOutcome::Aborted(()) => match read_record(storage, keys).await? {
                    Some(existing) => Some(existing),
                    None => {
                        return Err(NameServiceError::ledger_already_exists(format!(
                            "{} (the key holds something other than a ledger record)",
                            record.ledger_id
                        )))
                    }
                },
            }
        }
        existing => existing,
    };
    if let Some(existing) = &existing {
        if existing.fence.is_some() && existing.fence == record.fence {
            reset_index_file(storage, keys, record.fence).await?;
        }
    }
    Ok(existing)
}

/// Give the record at `keys` an index file under `fence` unless it has one:
/// an empty one, replacing any an earlier incarnation left. Returns whether
/// it did.
///
/// Only the record's owner resets it: a caller paused since it saw the
/// record may find it replaced by a later incarnation, whose index file it
/// must not keep. The record is read before the reset, and again after it,
/// since it can be replaced in between; then the file replaced is put back
/// while the reset is still there. A crash in that window leaves the later
/// incarnation's index file under the paused caller's fence, which
/// [`repair_index_file`] undoes on the owner's next index write.
async fn reset_index_file<S>(
    storage: &S,
    keys: RecordKeys<'_>,
    fence: Option<Fence>,
) -> Result<bool>
where
    S: StorageCas + StorageRead + ?Sized,
{
    if read_record(storage, keys).await?.and_then(|r| r.fence) != fence {
        return Ok(false);
    }
    let index_bytes = serialize_json(&empty_index_file(fence, false))?;
    let replaced = Arc::new(parking_lot::Mutex::new(None));
    let (in_cas, reset_bytes) = (Arc::clone(&replaced), index_bytes.clone());
    let outcome = storage
        .compare_and_swap(keys.index, move |bytes| {
            let current: Option<NsIndexFileV2> = bytes.map(deserialize_json).transpose()?;
            match current {
                Some(file) if file.fence == fence => Ok(CasAction::Abort(())),
                _ => {
                    *in_cas.lock() = bytes.map(<[u8]>::to_vec);
                    Ok(CasAction::Write(reset_bytes.clone()))
                }
            }
        })
        .await?;
    if !matches!(outcome, CasOutcome::Written) {
        return Ok(false);
    }
    let owner = read_record(storage, keys).await?.and_then(|r| r.fence);
    if owner == fence {
        return Ok(true);
    }
    let Some(previous) = replaced.lock().take() else {
        return Ok(false);
    };
    storage
        .compare_and_swap(keys.index, move |bytes| match bytes {
            Some(current) if current == index_bytes.as_slice() => {
                Ok(CasAction::Write(previous.clone()))
            }
            _ => Ok(CasAction::<()>::Abort(())),
        })
        .await?;
    Ok(false)
}

/// Compare-and-swap the index head of the record at `keys`, presenting
/// `fence`, from `expected` to `new` (`new.t` at least the current `t`).
///
/// The head compared is the one reads see: the higher of the record's
/// inline index and its index file's. A restore or a mirror writes the head
/// inline beside an empty index file, so the file alone would refuse a swap
/// from the head every reader reports.
pub(crate) async fn cas_index_head<S>(
    storage: &S,
    keys: RecordKeys<'_>,
    ledger_id: &str,
    fence: Option<Fence>,
    expected: Option<&RefValue>,
    new: &RefValue,
) -> Result<CasResult>
where
    S: StorageCas + StorageRead + ?Sized,
{
    let main = read_bytes(storage, keys.main)
        .await?
        .filter(|b| crate::ns_format::is_ledger_main_record(b))
        .map(|b| serde_json::from_slice::<NsFileV2>(&b))
        .transpose()?;
    let Some(main) = main.filter(|main| main.admits(fence)) else {
        return Err(NameServiceError::fenced(ledger_id));
    };
    let inline = main
        .index
        .map_or(RefValue { id: None, t: 0 }, |i| i.to_ref());
    let expected = expected.cloned();
    let new = new.clone();
    let outcome = storage
        .compare_and_swap(keys.index, move |bytes| {
            let existing: Option<NsIndexFileV2> = bytes.map(deserialize_json).transpose()?;
            // Admitted, the file carries the record's fence and so counts.
            let Some(mut file) = existing.filter(|file| file.admits(fence)) else {
                return Ok(CasAction::Abort(Err(FenceRefused)));
            };
            let current = if crate::ns_format::index_file_wins(&file, inline.t) {
                file.index.to_ref()
            } else {
                inline.clone()
            };
            if let Some(conflict) = crate::check_cas_expectation(
                &expected,
                &Some(current.clone()),
                false,
                crate::ref_values_match,
                |actual| CasResult::Conflict { actual },
            ) {
                return Ok(CasAction::Abort(Ok(conflict)));
            }
            if new.t < current.t {
                return Ok(CasAction::Abort(Ok(CasResult::Conflict {
                    actual: Some(current),
                })));
            }
            let index = IndexRef {
                cid: new.id.as_ref().map(ToString::to_string),
                t: new.t,
            };
            if !crate::ns_format::same_index(Some(&file.index), Some(&index)) {
                file.index_seq += 1;
            }
            file.index = index;
            Ok(CasAction::Write(serialize_json(&file)?))
        })
        .await?;
    match outcome {
        CasOutcome::Written => Ok(CasResult::Updated),
        CasOutcome::Aborted(Ok(result)) => Ok(result),
        CasOutcome::Aborted(Err(FenceRefused)) => Err(NameServiceError::fenced(ledger_id)),
    }
}

/// After an index write presenting `fence` was refused: when the record at
/// `keys` carries `fence` and takes writes, its index file under another
/// fence is a stale caller's, left by an interrupted [`reset_index_file`],
/// and is replaced with an empty one under `fence`. Returns whether it was,
/// and the write is worth repeating. Whatever index head the file held is
/// lost; the next index build publishes one.
pub(crate) async fn repair_index_file<S>(
    storage: &S,
    keys: RecordKeys<'_>,
    fence: Option<Fence>,
) -> Result<bool>
where
    S: StorageCas + StorageRead + ?Sized,
{
    match read_record(storage, keys).await? {
        Some(record) if fence.is_some() && record.fence == fence && !record.frozen => {
            let repaired = reset_index_file(storage, keys, fence).await?;
            if repaired {
                tracing::warn!(
                    ledger_id = %record.ledger_id,
                    "replaced an index file a stale writer left under another fence"
                );
            }
            Ok(repaired)
        }
        _ => Ok(false),
    }
}

/// Apply `change` to the main record if it carries `fence`. `change` may
/// refuse with the outcome to report instead.
async fn update_fenced<S, F>(
    storage: &S,
    main_key: &str,
    fence: Fence,
    change: F,
) -> Result<FenceOutcome>
where
    S: StorageCas + ?Sized,
    F: Fn(&mut NsFileV2) -> std::result::Result<(), FenceOutcome> + Send + Sync + 'static,
{
    let outcome = storage
        .compare_and_swap(main_key, move |bytes| {
            // A graph source's file at the key is no ledger record.
            let Some(data) = bytes.filter(|b| crate::ns_format::is_ledger_main_record(b)) else {
                return Ok(CasAction::Abort(FenceOutcome::Missing));
            };
            let mut file: NsFileV2 = deserialize_json(data)?;
            if file.is_deleted() {
                return Ok(CasAction::Abort(FenceOutcome::Missing));
            }
            if file.fence != Some(fence) {
                return Ok(CasAction::Abort(FenceOutcome::Mismatch));
            }
            if let Err(refused) = change(&mut file) {
                return Ok(CasAction::Abort(refused));
            }
            Ok(CasAction::Write(serialize_json(&file)?))
        })
        .await?;
    Ok(match outcome {
        CasOutcome::Written => FenceOutcome::Applied,
        CasOutcome::Aborted(outcome) => outcome,
    })
}

/// Give a record from before fencing its first fence; see
/// [`BranchRecordStore::adopt_record`](crate::BranchRecordStore::adopt_record).
///
/// The index file takes the fence first: once the main record carries one,
/// an index file without it reads as stale, and a fenced index write to a
/// missing one is refused.
pub(crate) async fn adopt_record<S>(
    storage: &S,
    keys: RecordKeys<'_>,
    fence: Fence,
) -> Result<FenceOutcome>
where
    S: StorageCas + StorageRead + ?Sized,
{
    let Some(bytes) = read_bytes(storage, keys.main).await? else {
        return Ok(FenceOutcome::Missing);
    };
    let main: NsFileV2 = deserialize_json(&bytes)?;
    match main.fence {
        _ if main.is_deleted() => return Ok(FenceOutcome::Missing),
        Some(current) if current == fence => return Ok(FenceOutcome::Applied),
        Some(_) => return Ok(FenceOutcome::Mismatch),
        None => {}
    }

    storage
        .compare_and_swap(keys.index, move |bytes| {
            let file = match bytes.map(deserialize_json::<NsIndexFileV2>).transpose()? {
                Some(file) if file.fence == Some(fence) => return Ok(CasAction::Abort(())),
                Some(mut file) if file.fence.is_none() => {
                    file.fence = Some(fence);
                    file
                }
                _ => empty_index_file(Some(fence), false),
            };
            Ok(CasAction::Write(serialize_json(&file)?))
        })
        .await?;

    let outcome = storage
        .compare_and_swap(keys.main, move |bytes| {
            // A graph source's file at the key is no ledger record.
            let Some(data) = bytes.filter(|b| crate::ns_format::is_ledger_main_record(b)) else {
                return Ok(CasAction::Abort(FenceOutcome::Missing));
            };
            let mut file: NsFileV2 = deserialize_json(data)?;
            match file.fence {
                _ if file.is_deleted() => Ok(CasAction::Abort(FenceOutcome::Missing)),
                Some(current) if current == fence => Ok(CasAction::Abort(FenceOutcome::Applied)),
                Some(_) => Ok(CasAction::Abort(FenceOutcome::Mismatch)),
                None => {
                    file.fence = Some(fence);
                    Ok(CasAction::Write(serialize_json(&file)?))
                }
            }
        })
        .await?;
    Ok(match outcome {
        CasOutcome::Written => FenceOutcome::Applied,
        CasOutcome::Aborted(outcome) => outcome,
    })
}

/// Freeze both files of the record, if it carries `fence`.
pub(crate) async fn freeze_record<S>(
    storage: &S,
    keys: RecordKeys<'_>,
    fence: Fence,
) -> Result<FenceOutcome>
where
    S: StorageCas + ?Sized,
{
    let outcome = update_fenced(storage, keys.main, fence, |file| {
        file.status = STATUS_FROZEN.to_string();
        Ok(())
    })
    .await?;
    if outcome == FenceOutcome::Applied {
        storage
            .compare_and_swap(keys.index, move |bytes| {
                let mut file = match bytes.map(deserialize_json::<NsIndexFileV2>).transpose()? {
                    Some(file) if file.fence == Some(fence) => file,
                    // A later incarnation's, if the record was replaced since
                    // its freeze above: it keeps its own.
                    Some(file) if file.fence.is_some() => return Ok(CasAction::Abort(())),
                    _ => empty_index_file(Some(fence), false),
                };
                file.frozen = true;
                Ok(CasAction::<()>::Write(serialize_json(&file)?))
            })
            .await?;
    }
    Ok(outcome)
}

/// Clear the record's frozen mark, if it carries `fence`: the index file
/// first, so a record that still reads frozen is one to thaw again.
pub(crate) async fn thaw_record<S>(
    storage: &S,
    keys: RecordKeys<'_>,
    fence: Fence,
) -> Result<FenceOutcome>
where
    S: StorageCas + ?Sized,
{
    storage
        .compare_and_swap(keys.index, move |bytes| {
            match bytes.map(deserialize_json::<NsIndexFileV2>).transpose()? {
                Some(mut file) if file.fence == Some(fence) && file.frozen => {
                    file.frozen = false;
                    Ok(CasAction::Write(serialize_json(&file)?))
                }
                _ => Ok(CasAction::<()>::Abort(())),
            }
        })
        .await?;
    update_fenced(storage, keys.main, fence, |file| {
        if file.status == STATUS_FROZEN {
            file.status = "ready".to_string();
        }
        Ok(())
    })
    .await
}

/// Turn the record into a tombstone, if it carries `fence`.
pub(crate) async fn delete_record<S>(
    storage: &S,
    main_key: &str,
    fence: Fence,
) -> Result<FenceOutcome>
where
    S: StorageCas + ?Sized,
{
    update_fenced(storage, main_key, fence, |file| {
        file.status = STATUS_DELETED.to_string();
        Ok(())
    })
    .await
}

/// A branch's reasoning-indexes document, read from its main file: `None` when
/// the record is missing or deleted, an empty document when none was written.
pub(crate) async fn read_reasoning_indexes<S>(
    storage: &S,
    main_key: &str,
) -> Result<Option<crate::ReasoningIndexes>>
where
    S: StorageRead + ?Sized,
{
    let Some(bytes) = read_bytes(storage, main_key).await? else {
        return Ok(None);
    };
    let file: NsFileV2 = deserialize_json(&bytes)?;
    if file.is_deleted() {
        return Ok(None);
    }
    Ok(Some(file.reasoning_indexes.unwrap_or_default()))
}

/// Compare-and-swap a branch's reasoning-indexes document in its main file,
/// checked against the fence and the document's version only.
pub(crate) async fn push_reasoning_indexes<S>(
    storage: &S,
    main_key: &str,
    ledger_id: &str,
    fence: Option<Fence>,
    expected_v: i64,
    new: &crate::ReasoningIndexes,
) -> Result<crate::ReasoningIndexesCasResult>
where
    S: StorageCas + ?Sized,
{
    let new = new.clone();
    let outcome = storage
        .compare_and_swap(main_key, move |bytes| {
            let existing: Option<NsFileV2> = bytes.map(deserialize_json).transpose()?;
            if !main_admits(existing.as_ref(), fence) {
                return Ok(CasAction::Abort(Err(FenceRefused)));
            }
            let mut file = existing.expect("admitted, so present");
            let current = file.reasoning_indexes.clone().unwrap_or_default();
            if let Some(conflict) = crate::reasoning_indexes_conflict(&current, expected_v, &new) {
                return Ok(CasAction::Abort(Ok(conflict)));
            }
            file.reasoning_indexes = Some(new.clone());
            Ok(CasAction::Write(serialize_json(&file)?))
        })
        .await?;
    match outcome {
        CasOutcome::Written => Ok(crate::ReasoningIndexesCasResult::Updated),
        CasOutcome::Aborted(Ok(result)) => Ok(result),
        CasOutcome::Aborted(Err(FenceRefused)) => Err(NameServiceError::fenced(ledger_id)),
    }
}

/// Whether a write presenting `fence` may change the main file `current`,
/// its bytes as read: a live record [`admits`](NsFileV2::admits) it, and a
/// missing or deleted one takes nothing, since publication never creates a
/// record.
pub(crate) fn main_admits(current: Option<&NsFileV2>, fence: Option<Fence>) -> bool {
    current
        .filter(|f| !f.is_deleted())
        .is_some_and(|file| file.admits(fence))
}

/// [`main_admits`] for an index file.
pub(crate) fn index_admits(current: Option<&NsIndexFileV2>, fence: Option<Fence>) -> bool {
    current.is_some_and(|file| file.admits(fence))
}

/// A compare-and-swap refused because the write's fence was not admitted.
pub(crate) struct FenceRefused;

#[cfg(test)]
mod tests {
    use super::*;
    use fluree_db_core::storage::MemoryStorage;
    use fluree_db_core::StorageWrite;

    const KEYS: RecordKeys<'static> = RecordKeys {
        main: "fluree:memory://ns@v3/mydb/main.json",
        index: "fluree:memory://ns@v3/mydb/main.index.json",
    };

    fn record() -> NsRecord {
        let mut record = NsRecord::new("mydb:main");
        record.fence = Some(Fence::generate());
        record
    }

    async fn index_fence(storage: &MemoryStorage) -> Option<Fence> {
        let bytes = storage.read_bytes(KEYS.index).await.unwrap();
        serde_json::from_slice::<NsIndexFileV2>(&bytes)
            .unwrap()
            .fence
    }

    /// A freeze whose record was replaced after its main file was frozen
    /// leaves the later incarnation's index file as it is.
    #[tokio::test]
    async fn a_freeze_leaves_a_later_incarnations_index_file_alone() {
        let storage = MemoryStorage::new();
        let record = record();
        insert_record(&storage, KEYS, &record).await.unwrap();
        let later = Fence::generate();
        let theirs = serialize_json(&empty_index_file(Some(later), false)).unwrap();
        storage.write_bytes(KEYS.index, &theirs).await.unwrap();

        let fence = record.fence.unwrap();
        assert_eq!(
            freeze_record(&storage, KEYS, fence).await.unwrap(),
            FenceOutcome::Applied
        );
        assert_eq!(storage.read_bytes(KEYS.index).await.unwrap(), theirs);
    }

    /// A reset by a caller the record no longer carries the fence of, one
    /// paused since another incarnation took the key, touches nothing; the
    /// owner's repair replaces an index file left under another fence.
    #[tokio::test]
    async fn only_the_owner_resets_or_repairs_the_index_file() {
        let storage = MemoryStorage::new();
        let record = record();
        insert_record(&storage, KEYS, &record).await.unwrap();
        let owned = storage.read_bytes(KEYS.index).await.unwrap();

        let stale = Some(Fence::generate());
        assert!(!reset_index_file(&storage, KEYS, stale).await.unwrap());
        assert!(!repair_index_file(&storage, KEYS, stale).await.unwrap());
        assert_eq!(storage.read_bytes(KEYS.index).await.unwrap(), owned);

        let left = serialize_json(&empty_index_file(stale, false)).unwrap();
        storage.write_bytes(KEYS.index, &left).await.unwrap();
        assert!(repair_index_file(&storage, KEYS, record.fence)
            .await
            .unwrap());
        assert_eq!(index_fence(&storage).await, record.fence);
    }

    /// An index file left under another fence, by a crash between the two
    /// writes or by a stale writer, is replaced when the insert is repeated
    /// under the record's own fence; an insert under another fence leaves
    /// the live record's index file alone.
    #[tokio::test]
    async fn only_the_records_own_insert_sets_its_index_file() {
        let storage = MemoryStorage::new();
        let record = record();
        assert!(insert_record(&storage, KEYS, &record)
            .await
            .unwrap()
            .is_none());
        assert_eq!(index_fence(&storage).await, record.fence);

        let stray = serialize_json(&empty_index_file(Some(Fence::generate()), false)).unwrap();
        storage.write_bytes(KEYS.index, &stray).await.unwrap();
        assert!(insert_record(&storage, KEYS, &record)
            .await
            .unwrap()
            .is_some());
        assert_eq!(index_fence(&storage).await, record.fence);

        let rival = self::record();
        let live = insert_record(&storage, KEYS, &rival).await.unwrap();
        assert_eq!(live.and_then(|r| r.fence), record.fence);
        assert_eq!(index_fence(&storage).await, record.fence);
    }
}
