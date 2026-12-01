//! A store's per-graph class tables, when its root keeps them in the
//! statistics store's class family ([`crate::format::class_store`]): read a
//! graph at a time on first use, and kept for the store's lifetime, since a
//! root's tables never change.
//!
//! A graph the store holds no records for has an empty table, which is
//! known, not unknown: the family holds every graph's table. A graph whose
//! table has not been read is unknown, and a reader declines on it.

use std::collections::{HashMap, HashSet};
use std::io;
use std::sync::Arc;

use fluree_db_core::index_stats::{rekey_class_predicates, ClassStatEntry, SharedList};
use fluree_db_core::{ContentStore, GraphId, Sid};
use parking_lot::RwLock;

use crate::format::class_store::{ClassObject, ClassRecord};
use crate::format::stats_store::StoreObjectKind;
use crate::read::written::WrittenObjects;
use crate::ClassStoreRefs;

/// Segments fetched at once: remote reads pay latency, not bandwidth.
const FETCH_WIDTH: usize = 8;

/// One store's class tables: the root's class family, what has been read of
/// it, and the graphs the store no longer serves. Clones share what has
/// been read.
#[derive(Debug, Default, Clone)]
pub struct ClassTables {
    /// What this store has read. A store for a root with the same class
    /// family starts from its predecessor's ([`Self::reusing`]), and keeps
    /// it while it reads under the same predicate keys; under others it
    /// starts its own, leaving the predecessor's as it was.
    slot: Arc<RwLock<Arc<Shared>>>,
    /// Graphs a drop took after the index was built: their tables are
    /// empty here, whatever the family holds.
    dropped: Arc<HashSet<GraphId>>,
}

#[derive(Debug, Default)]
struct Shared {
    refs: Option<ClassStoreRefs>,
    /// The hot object's records, read once however many ask at once.
    hot: tokio::sync::OnceCell<Arc<Vec<ClassRecord>>>,
    tables: RwLock<HashMap<GraphId, SharedList<ClassStatEntry>>>,
    /// The predicate keys `tables` are keyed by.
    keys: RwLock<HashMap<Sid, Sid>>,
}

/// What loading tables read.
#[derive(Debug, Default, Clone, Copy)]
pub struct ClassLoad {
    pub objects_read: usize,
    pub bytes_read: usize,
    pub graphs: usize,
}

impl ClassTables {
    /// The tables of a root whose class family `refs` names; `None` when the
    /// root keeps its class tables inline.
    pub fn new(refs: Option<ClassStoreRefs>) -> Self {
        Self::of(Arc::new(Shared {
            refs,
            ..Shared::default()
        }))
    }

    fn of(shared: Arc<Shared>) -> Self {
        Self {
            slot: Arc::new(RwLock::new(shared)),
            dropped: Arc::default(),
        }
    }

    fn shared(&self) -> Arc<Shared> {
        Arc::clone(&self.slot.read())
    }

    /// What this store has read under `keys`: what it shares, unless that
    /// was keyed by others, in which case a start of its own. A predecessor
    /// sharing it keeps its tables as they were.
    fn keyed(&self, keys: &HashMap<Sid, Sid>) -> Arc<Shared> {
        let current = self.shared();
        if *current.keys.read() == *keys {
            return current;
        }
        let mut slot = self.slot.write();
        if *slot.keys.read() != *keys {
            *slot = Arc::new(Shared {
                refs: slot.refs.clone(),
                keys: RwLock::new(keys.clone()),
                ..Shared::default()
            });
        }
        Arc::clone(&slot)
    }

    /// [`Self::new`], sharing what `prev` has read when it is the same class
    /// family: a root whose build changed no class record reads nothing
    /// again.
    pub fn reusing(refs: Option<ClassStoreRefs>, prev: Option<&ClassTables>) -> Self {
        match prev {
            Some(prev) if refs.is_some() && prev.shared().refs == refs => Self::of(prev.shared()),
            _ => Self::new(refs),
        }
    }

    /// These tables less `g_ids`', which read empty from the result.
    pub fn without(&self, g_ids: &[GraphId]) -> Self {
        let mut dropped = (*self.dropped).clone();
        dropped.extend(g_ids.iter().copied());
        Self {
            slot: Arc::clone(&self.slot),
            dropped: Arc::new(dropped),
        }
    }

    /// The hot object's records, once [`Self::load`] has read it.
    pub fn hot_records(&self) -> Option<Arc<Vec<ClassRecord>>> {
        self.shared().hot.get().cloned()
    }

    /// The predicate keys what has been read was keyed by.
    #[cfg(test)]
    fn keys(&self) -> HashMap<Sid, Sid> {
        self.shared().keys.read().clone()
    }

    /// Whether the root keeps its class tables in the store.
    pub fn in_store(&self) -> bool {
        self.shared().refs.is_some()
    }

    /// `g_id`'s table if it has been read under the predicate keys `keys`;
    /// `None` when it is unknown here, or was read under others (a store
    /// sharing its predecessor's tables before its own first read).
    pub fn cached(
        &self,
        g_id: GraphId,
        keys: &HashMap<Sid, Sid>,
    ) -> Option<SharedList<ClassStatEntry>> {
        if self.dropped.contains(&g_id) {
            return Some(SharedList::default());
        }
        let shared = self.shared();
        shared.refs.as_ref()?;
        if *shared.keys.read() != *keys {
            return None;
        }
        let table = shared.tables.read().get(&g_id).cloned();
        table
    }

    /// Read the tables of `g_ids` not yet read, keying each predicate `keys`
    /// names by the Sid it maps to. Reads the hot object once, and the
    /// segments holding those graphs; keeps every graph those segments hold
    /// whole, since a neighbour is as likely to be asked for next.
    pub async fn load(
        &self,
        cs: &dyn ContentStore,
        written: Option<&WrittenObjects>,
        g_ids: &[GraphId],
        keys: &HashMap<Sid, Sid>,
    ) -> io::Result<ClassLoad> {
        use futures::StreamExt;
        let mut load = ClassLoad::default();
        if self.shared().refs.is_none() {
            return Ok(load);
        }
        let shared = self.keyed(keys);
        let refs = shared.refs.as_ref().expect("checked above");
        let missing: Vec<GraphId> = {
            let tables = shared.tables.read();
            g_ids
                .iter()
                .copied()
                .filter(|g| !self.dropped.contains(g) && !tables.contains_key(g))
                .collect::<std::collections::BTreeSet<_>>()
                .into_iter()
                .collect()
        };
        if missing.is_empty() {
            return Ok(load);
        }

        let hot = Self::hot(&shared, cs, written, &mut load).await?;
        let covers = |i: usize, g: GraphId| {
            let seg = &refs.segments[i];
            seg.first.g_id <= g && g <= seg.last.g_id
        };
        let wanted: Vec<usize> = (0..refs.segments.len())
            .filter(|&i| missing.iter().any(|&g| covers(i, g)))
            .collect();
        let reads: Vec<_> = wanted
            .into_iter()
            .map(|i| (i, refs.segments[i].cid.clone()))
            .collect();
        let fetched = futures::stream::iter(reads.into_iter().map(|(i, cid)| async move {
            read_object(cs, written, &cid, StoreObjectKind::Segment)
                .await
                .map(|read| (i, read))
        }))
        .buffer_unordered(FETCH_WIDTH)
        .collect::<Vec<_>>()
        .await;
        let mut segments: Vec<(usize, Vec<ClassRecord>)> = Vec::with_capacity(fetched.len());
        for read in fetched {
            let (i, (records, len)) = read?;
            load.objects_read += 1;
            load.bytes_read += len;
            segments.push((i, records));
        }
        segments.sort_unstable_by_key(|(i, _)| *i);

        // A graph is read whole when every segment that holds any of it was
        // fetched; a segment's first or last graph may continue in a
        // neighbour that was not.
        let fetched: HashSet<usize> = segments.iter().map(|(i, _)| *i).collect();
        let whole = |g: GraphId| {
            (0..refs.segments.len())
                .filter(|&i| covers(i, g))
                .all(|i| fetched.contains(&i))
        };
        let mut tables: HashMap<GraphId, Vec<ClassStatEntry>> =
            missing.iter().map(|&g| (g, Vec::new())).collect();
        for record in segments.into_iter().flat_map(|(_, records)| records) {
            if self.dropped.contains(&record.g_id) {
                continue;
            }
            if !tables.contains_key(&record.g_id) && !whole(record.g_id) {
                continue;
            }
            tables.entry(record.g_id).or_default().push(record.entry);
        }
        // The hot object shadows the segments' records by key; a tombstone
        // says the class is gone.
        for record in hot.iter() {
            let Some(table) = tables.get_mut(&record.g_id) else {
                continue;
            };
            let at = table.binary_search_by(|e| e.class_sid.cmp(&record.entry.class_sid));
            match (at, record.is_tombstone()) {
                (Ok(i), true) => {
                    table.remove(i);
                }
                (Ok(i), false) => table[i] = record.entry.clone(),
                (Err(_), true) => {}
                (Err(i), false) => table.insert(i, record.entry.clone()),
            }
        }

        load.graphs = tables.len();
        let mut cache = shared.tables.write();
        for (g_id, mut table) in tables {
            rekey_class_predicates(&mut table, keys);
            cache.entry(g_id).or_insert_with(|| table.into());
        }
        Ok(load)
    }

    async fn hot(
        shared: &Shared,
        cs: &dyn ContentStore,
        written: Option<&WrittenObjects>,
        load: &mut ClassLoad,
    ) -> io::Result<Arc<Vec<ClassRecord>>> {
        let refs = shared.refs.as_ref().expect("a class family");
        shared
            .hot
            .get_or_try_init(|| async {
                let records = match &refs.hot {
                    Some(cid) => {
                        let (records, len) =
                            read_object(cs, written, cid, StoreObjectKind::Hot).await?;
                        load.objects_read += 1;
                        load.bytes_read += len;
                        records
                    }
                    None => Vec::new(),
                };
                Ok(Arc::new(records))
            })
            .await
            .cloned()
    }
}

/// [`ClassTables`] with the content store they are read from: the source a
/// snapshot reads its class tables through
/// (`LedgerSnapshot::set_class_table_source`).
#[derive(Clone)]
pub struct StoredClassTables {
    tables: ClassTables,
    cs: Arc<dyn ContentStore>,
}

impl StoredClassTables {
    pub fn new(tables: ClassTables, cs: Arc<dyn ContentStore>) -> Self {
        Self { tables, cs }
    }
}

#[async_trait::async_trait]
impl fluree_db_core::index_stats::ClassTableSource for StoredClassTables {
    fn class_table(
        &self,
        g_id: GraphId,
        keys: &HashMap<Sid, Sid>,
    ) -> Option<SharedList<ClassStatEntry>> {
        self.tables.cached(g_id, keys)
    }

    async fn read(&self, g_ids: &[GraphId], keys: &HashMap<Sid, Sid>) -> io::Result<()> {
        self.tables
            .load(self.cs.as_ref(), None, g_ids, keys)
            .await
            .map(|_| ())
    }
}

async fn read_object(
    cs: &dyn ContentStore,
    written: Option<&WrittenObjects>,
    cid: &fluree_db_core::ContentId,
    kind: StoreObjectKind,
) -> io::Result<(Vec<ClassRecord>, usize)> {
    let what = match kind {
        StoreObjectKind::Hot => "hot object",
        StoreObjectKind::Segment => "segment",
    };
    let bytes = super::written::fetch(cs, written, cid)
        .await
        .map_err(|e| io::Error::other(format!("class store {what} {cid}: {e}")))?;
    let object = ClassObject::decode(&bytes).map_err(|e| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            format!("class store {what} {cid}: {e}"),
        )
    })?;
    if object.kind != kind {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("class store {what} {cid}: wrong object kind"),
        ));
    }
    Ok((object.records, bytes.len()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::format::class_store::encode_records;
    use fluree_db_core::index_stats::ClassPropertyUsage;
    use fluree_db_core::{ContentKind, MemoryContentStore};

    async fn family(cs: &MemoryContentStore) -> ClassStoreRefs {
        let records = vec![ClassRecord {
            g_id: 3,
            entry: ClassStatEntry {
                class_sid: Sid::new(100, "Doc"),
                count: 1,
                properties: vec![ClassPropertyUsage {
                    property_sid: Sid::new(101, "title"),
                    datatypes: vec![(1, 1)],
                    langs: Vec::new(),
                    ref_classes: Vec::new(),
                }],
            },
        }];
        let bytes = encode_records(StoreObjectKind::Hot, &records, 1).unwrap();
        ClassStoreRefs {
            hot: Some(cs.put(ContentKind::StatsSketch, &bytes).await.unwrap()),
            segments: Vec::new(),
        }
    }

    fn property(tables: &ClassTables) -> Sid {
        tables.cached(3, &tables.keys()).unwrap()[0].properties[0]
            .property_sid
            .clone()
    }

    /// A store reading under other predicate keys than the store it
    /// succeeds starts its own tables, and leaves its predecessor's as they
    /// were; under the same keys it reads nothing again.
    #[tokio::test]
    async fn a_successor_under_other_keys_leaves_its_predecessors_tables() {
        let cs = MemoryContentStore::new();
        let refs = family(&cs).await;
        let older = ClassTables::new(Some(refs.clone()));
        let none = HashMap::new();
        older.load(&cs, None, &[3], &none).await.unwrap();
        assert_eq!(property(&older), Sid::new(101, "title"));

        let same = ClassTables::reusing(Some(refs.clone()), Some(&older));
        let load = same.load(&cs, None, &[3], &none).await.unwrap();
        assert_eq!(load.objects_read, 0, "shared, not read again");

        let rekeyed: HashMap<Sid, Sid> = [(Sid::new(101, "title"), Sid::new(102, "title"))].into();
        let newer = ClassTables::reusing(Some(refs), Some(&older));
        assert!(
            newer.cached(3, &rekeyed).is_none(),
            "the predecessor's tables are not the successor's under other keys"
        );
        newer.load(&cs, None, &[3], &rekeyed).await.unwrap();
        assert_eq!(property(&newer), Sid::new(102, "title"));
        assert_eq!(property(&older), Sid::new(101, "title"), "as it was");
        assert_eq!(property(&same), Sid::new(101, "title"));
    }
}
