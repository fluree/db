//! The statistics store's class objects: per-graph class statistics, one
//! record per (graph, class), kept outside the index root once they outgrow
//! it.
//!
//! A class family has its own hot object and base segments, beside the
//! property entries' ([`super::stats_store`]), and follows the same rules: a
//! base segment owns a key range and is rewritten only by compaction; the hot
//! object holds every record changed since its segment was written, which
//! shadows the segment's. A record with a zero count and no properties is a
//! tombstone: the class left its graph, or the graph was dropped. Compaction
//! drops tombstones with what they shadow, so the family needs no drop
//! markers.
//!
//! The ledger-wide union of the per-graph tables, when it is kept in the
//! store, is a graph of its own, [`UNION_GRAPH`], last in key order.
//!
//! # Format
//!
//! Little-endian. An uncompressed 20-byte header:
//!
//! | field              | type     |
//! |--------------------|----------|
//! | magic              | `FSC1`   |
//! | kind               | u8: 0 segment, 1 hot |
//! | flags              | u8: bit 0, holds union records |
//! | reserved           | 2 bytes, zero |
//! | record count       | u32      |
//! | body length        | u32, decompressed |
//! | body frame length  | u32      |
//!
//! then one zstd frame: the records as the index root's class tail
//! ([`fluree_db_core::stats_wire::encode_class_tail`]) writes per-graph class
//! tables, graphs ascending and each graph's classes by `Sid`.

use std::cmp::Ordering;

use fluree_db_core::index_stats::ClassStatEntry;
use fluree_db_core::{GraphId, Sid};

use super::stats_store::{
    decompress, malformed, StoreDecodeError, StoreObjectKind, MAX_SECTION_BYTES,
};

const MAGIC: [u8; 4] = *b"FSC1";
const HEADER_LEN: usize = 20;
/// Header flag: the object holds [`UNION_GRAPH`] records, which an install
/// reads; it reads no other class object.
const FLAG_UNION: u8 = 1;

/// Whether `bytes` are a class object that holds union records: one an
/// install reads, unlike the per-graph detail it reads on demand.
pub fn holds_union(bytes: &[u8]) -> bool {
    bytes.get(..4) == Some(MAGIC.as_slice())
        && bytes.get(5).is_some_and(|flags| flags & FLAG_UNION != 0)
}

/// Whether `bytes` are a class object.
pub fn is_class_object(bytes: &[u8]) -> bool {
    bytes.get(..4) == Some(MAGIC.as_slice())
}

/// The graph id the ledger-wide union's records are kept under.
pub const UNION_GRAPH: GraphId = fluree_db_core::index_stats::CLASS_UNION_GRAPH;

/// A class record's key: graph, then class, the order of every class
/// object.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct ClassKey {
    pub g_id: GraphId,
    pub class: Sid,
}

impl Ord for ClassKey {
    fn cmp(&self, other: &Self) -> Ordering {
        self.g_id
            .cmp(&other.g_id)
            .then_with(|| self.class.cmp(&other.class))
    }
}

impl PartialOrd for ClassKey {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

/// One graph's statistics for one class.
#[derive(Debug, Clone, PartialEq)]
pub struct ClassRecord {
    pub g_id: GraphId,
    pub entry: ClassStatEntry,
}

impl ClassRecord {
    pub fn key(&self) -> ClassKey {
        ClassKey {
            g_id: self.g_id,
            class: self.entry.class_sid.clone(),
        }
    }

    /// The record that says `class` is gone from graph `g_id`.
    pub fn tombstone(g_id: GraphId, class: Sid) -> Self {
        Self {
            g_id,
            entry: ClassStatEntry {
                class_sid: class,
                count: 0,
                properties: Vec::new(),
            },
        }
    }

    /// Whether this record says its class is gone from its graph.
    pub fn is_tombstone(&self) -> bool {
        self.entry.count == 0 && self.entry.properties.is_empty()
    }
}

/// A decoded class segment or hot object.
#[derive(Debug, Clone, PartialEq)]
pub struct ClassObject {
    pub kind: StoreObjectKind,
    /// Strictly ascending by key.
    pub records: Vec<ClassRecord>,
}

impl ClassObject {
    /// Encode, compressing at `zstd_level`. Records must already be in key
    /// order; the encoder checks rather than sorts, so a caller's ordering
    /// bug surfaces at write time.
    pub fn encode(&self, zstd_level: i32) -> std::io::Result<Vec<u8>> {
        encode_records(self.kind, &self.records, zstd_level)
    }

    /// Decode every record.
    pub fn decode(bytes: &[u8]) -> Result<Self, StoreDecodeError> {
        let mut r = bytes;
        let mut take = |n: usize| -> Result<&[u8], StoreDecodeError> {
            if r.len() < n {
                return Err(malformed("class object truncated"));
            }
            let (head, rest) = r.split_at(n);
            r = rest;
            Ok(head)
        };
        if take(4)? != MAGIC {
            return Err(malformed("not a class store object"));
        }
        let kind = match take(1)?[0] {
            0 => StoreObjectKind::Segment,
            1 => StoreObjectKind::Hot,
            k => return Err(malformed(format!("unknown class object kind {k}"))),
        };
        let flags = take(1)?[0];
        if flags & !FLAG_UNION != 0 || take(2)? != [0; 2] {
            return Err(malformed("reserved class object header bits set"));
        }
        let u32_at = |b: &[u8]| u32::from_le_bytes(b.try_into().expect("4 bytes")) as usize;
        let records = u32_at(take(4)?);
        let body_len = u32_at(take(4)?);
        let frame_len = u32_at(take(4)?);
        if HEADER_LEN + frame_len != bytes.len() {
            return Err(malformed(format!(
                "class object frame ends at {}, object is {} bytes",
                HEADER_LEN + frame_len,
                bytes.len()
            )));
        }
        let body = decompress(&bytes[HEADER_LEN..], body_len)?;
        let tables = fluree_db_core::stats_wire::decode_class_tables(&body)
            .map_err(|e| malformed(format!("class records: {e}")))?;
        let mut out: Vec<ClassRecord> = Vec::with_capacity(records.min(body.len()));
        for (g_id, entries) in tables {
            for entry in entries {
                let record = ClassRecord { g_id, entry };
                if out.last().is_some_and(|prev| prev.key() >= record.key()) {
                    return Err(malformed(format!("{:?} out of order", record.key())));
                }
                out.push(record);
            }
        }
        if (flags & FLAG_UNION != 0) != out.iter().any(|r| r.g_id == UNION_GRAPH) {
            return Err(malformed(
                "class object union flag disagrees with its records",
            ));
        }
        if out.len() != records {
            return Err(malformed(format!(
                "class object declares {records} records, holds {}",
                out.len()
            )));
        }
        Ok(Self { kind, records: out })
    }
}

/// Encode an object from records in key order, compressing at
/// `zstd_level`. Records whose body passes the section ceiling a reader
/// accepts are refused with [`std::io::ErrorKind::FileTooLarge`], which a
/// writer answers by splitting them.
pub fn encode_records(
    kind: StoreObjectKind,
    records: &[ClassRecord],
    zstd_level: i32,
) -> std::io::Result<Vec<u8>> {
    encode_records_within(kind, records, zstd_level, MAX_SECTION_BYTES)
}

/// [`encode_records`] under a body ceiling of `max_body` bytes.
pub fn encode_records_within(
    kind: StoreObjectKind,
    records: &[ClassRecord],
    zstd_level: i32,
    max_body: usize,
) -> std::io::Result<Vec<u8>> {
    let invalid = |msg: String| {
        std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            format!("class store: {msg}"),
        )
    };
    if let Some(w) = records.windows(2).find(|w| w[0].key() >= w[1].key()) {
        return Err(invalid(format!("{:?} out of key order", w[1].key())));
    }
    let mut graphs: Vec<(GraphId, Vec<&ClassStatEntry>)> = Vec::new();
    for record in records {
        match graphs.last_mut() {
            Some((g_id, entries)) if *g_id == record.g_id => entries.push(&record.entry),
            _ => graphs.push((record.g_id, vec![&record.entry])),
        }
    }
    let mut body = Vec::new();
    fluree_db_core::stats_wire::encode_class_tail_refs(&mut body, &graphs);
    // What the reader will decompress: a larger body would be written and
    // then refused.
    if body.len() > max_body {
        return Err(std::io::Error::new(
            std::io::ErrorKind::FileTooLarge,
            format!(
                "class store: {} records encode to {} bytes, past the {max_body}-byte section ceiling",
                records.len(),
                body.len()
            ),
        ));
    }
    let frame = zstd::bulk::compress(&body, zstd_level)?;
    let len = |n: usize, what: &str| {
        u32::try_from(n).map_err(|_| invalid(format!("{what} of {n} exceeds u32")))
    };
    let mut out = Vec::with_capacity(HEADER_LEN + frame.len());
    out.extend_from_slice(&MAGIC);
    out.push(kind as u8);
    let union = records.last().is_some_and(|r| r.g_id == UNION_GRAPH);
    out.push(if union { FLAG_UNION } else { 0 });
    out.extend_from_slice(&[0; 2]);
    out.extend_from_slice(&len(records.len(), "record count")?.to_le_bytes());
    out.extend_from_slice(&len(body.len(), "body")?.to_le_bytes());
    out.extend_from_slice(&len(frame.len(), "body frame")?.to_le_bytes());
    out.extend_from_slice(&frame);
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use fluree_db_core::index_stats::{ClassPropertyUsage, ClassRefCount};

    fn sid(n: &str) -> Sid {
        Sid::new(100, n)
    }

    fn entry(class: &str, count: u64) -> ClassStatEntry {
        ClassStatEntry {
            class_sid: sid(class),
            count,
            properties: vec![ClassPropertyUsage {
                property_sid: sid("name"),
                datatypes: vec![(1, count)],
                langs: vec![("en".to_string(), 1)],
                ref_classes: vec![ClassRefCount {
                    class_sid: sid("Place"),
                    count: 2,
                }],
            }],
        }
    }

    #[test]
    fn a_class_object_round_trips_with_tombstones_and_the_union() {
        let records = vec![
            ClassRecord {
                g_id: 0,
                entry: entry("Org", 3),
            },
            ClassRecord {
                g_id: 0,
                entry: entry("Person", 5),
            },
            ClassRecord::tombstone(7, sid("Person")),
            ClassRecord {
                g_id: UNION_GRAPH,
                entry: entry("Person", 5),
            },
        ];
        for kind in [StoreObjectKind::Hot, StoreObjectKind::Segment] {
            let object = ClassObject {
                kind,
                records: records.clone(),
            };
            let bytes = object.encode(3).unwrap();
            assert!(holds_union(&bytes));
            let decoded = ClassObject::decode(&bytes).unwrap();
            assert_eq!(decoded, object);
            assert!(decoded.records[2].is_tombstone());
            assert!(!decoded.records[1].is_tombstone());
        }
    }

    #[test]
    fn records_out_of_key_order_are_refused() {
        let records = vec![
            ClassRecord {
                g_id: 1,
                entry: entry("Person", 1),
            },
            ClassRecord {
                g_id: 0,
                entry: entry("Org", 1),
            },
        ];
        assert!(encode_records(StoreObjectKind::Hot, &records, 1).is_err());
    }

    #[test]
    fn a_corrupt_class_object_is_refused() {
        let object = ClassObject {
            kind: StoreObjectKind::Hot,
            records: vec![ClassRecord {
                g_id: 0,
                entry: entry("Person", 1),
            }],
        };
        let bytes = object.encode(1).unwrap();
        assert!(is_class_object(&bytes) && !holds_union(&bytes));
        assert!(ClassObject::decode(&bytes[..bytes.len() - 1]).is_err());
        let mut wrong_flag = bytes.clone();
        wrong_flag[5] = FLAG_UNION;
        assert!(ClassObject::decode(&wrong_flag).is_err());
        let mut wrong_count = bytes.clone();
        wrong_count[8] = 2;
        assert!(ClassObject::decode(&wrong_count).is_err());
        let mut wrong_magic = bytes;
        wrong_magic[0] = b'X';
        assert!(ClassObject::decode(&wrong_magic).is_err());
    }
}
