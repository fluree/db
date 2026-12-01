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
    shared: Arc<Shared>,
    /// Graphs a drop took after the index was built: their tables are
    /// empty here, whatever the family holds.
    dropped: Arc<HashSet<GraphId>>,
}

#[derive(Debug, Default)]
struct Shared {
    refs: Option<ClassStoreRefs>,
    /// The hot object's records, once read.
    hot: RwLock<Option<Arc<Vec<ClassRecord>>>>,
    tables: RwLock<HashMap<GraphId, SharedList<ClassStatEntry>>>,
    /// The predicate keys the cached tables were keyed by; a load under
    /// others starts the cache over.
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
        Self {
            shared: Arc::new(Shared {
                refs,
                ..Shared::default()
            }),
            dropped: Arc::default(),
        }
    }

    /// [`Self::new`], sharing what `prev` has read when it is the same class
    /// family: a root whose build changed no class record reads nothing
    /// again.
    pub fn reusing(refs: Option<ClassStoreRefs>, prev: Option<&ClassTables>) -> Self {
        match prev {
            Some(prev) if refs.is_some() && prev.shared.refs == refs => Self {
                shared: Arc::clone(&prev.shared),
                dropped: Arc::default(),
            },
            _ => Self::new(refs),
        }
    }

    /// These tables less `g_ids`', which read empty from the result.
    pub fn without(&self, g_ids: &[GraphId]) -> Self {
        let mut dropped = (*self.dropped).clone();
        dropped.extend(g_ids.iter().copied());
        Self {
            shared: Arc::clone(&self.shared),
            dropped: Arc::new(dropped),
        }
    }

    /// The hot object's records, once [`Self::load`] has read it.
    pub fn hot_records(&self) -> Option<Arc<Vec<ClassRecord>>> {
        self.shared.hot.read().clone()
    }

    /// Whether the root keeps its class tables in the store.
    pub fn in_store(&self) -> bool {
        self.shared.refs.is_some()
    }

    /// `g_id`'s table if it has been read; `None` when it is unknown here.
    pub fn cached(&self, g_id: GraphId) -> Option<SharedList<ClassStatEntry>> {
        if self.dropped.contains(&g_id) {
            return Some(SharedList::default());
        }
        self.shared.refs.as_ref()?;
        self.shared.tables.read().get(&g_id).cloned()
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
        let Some(refs) = &self.shared.refs else {
            return Ok(load);
        };
        if *self.shared.keys.read() != *keys {
            let mut cached = self.shared.tables.write();
            let mut keyed = self.shared.keys.write();
            if *keyed != *keys {
                cached.clear();
                *keyed = keys.clone();
            }
        }
        let missing: Vec<GraphId> = {
            let tables = self.shared.tables.read();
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

        let hot = self.hot(cs, written, refs, &mut load).await?;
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
        let mut cache = self.shared.tables.write();
        for (g_id, mut table) in tables {
            rekey_class_predicates(&mut table, keys);
            cache.entry(g_id).or_insert_with(|| table.into());
        }
        Ok(load)
    }

    async fn hot(
        &self,
        cs: &dyn ContentStore,
        written: Option<&WrittenObjects>,
        refs: &ClassStoreRefs,
        load: &mut ClassLoad,
    ) -> io::Result<Arc<Vec<ClassRecord>>> {
        if let Some(hot) = self.shared.hot.read().as_ref() {
            return Ok(Arc::clone(hot));
        }
        let records = match &refs.hot {
            Some(cid) => {
                let (records, len) = read_object(cs, written, cid, StoreObjectKind::Hot).await?;
                load.objects_read += 1;
                load.bytes_read += len;
                records
            }
            None => Vec::new(),
        };
        let records = Arc::new(records);
        *self.shared.hot.write() = Some(Arc::clone(&records));
        Ok(records)
    }
}

impl fluree_db_core::index_stats::ClassTableSource for ClassTables {
    fn class_table(&self, g_id: GraphId) -> Option<SharedList<ClassStatEntry>> {
        self.cached(g_id)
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
